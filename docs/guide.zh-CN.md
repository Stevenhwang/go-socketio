# 使用与部署指南

[English](guide.md) | **简体中文**

本文档面向准备将 `go-socketio` 接入实际项目的开发者，涵盖客户端对接、分层鉴权、并发模型、连接状态恢复、Redis 集群部署与常见问题排查。具体字段与方法签名见 [api.zh-CN.md](api.zh-CN.md)。

---

## 1. 客户端兼容与前端对接

`go-socketio` 仅实现 **Engine.IO v4**（`EIO=4`，拒绝 `EIO=3`）与 **Socket.IO v5**。

### 1.1 客户端版本兼容

| 服务端包 | 推荐 JS 客户端 | 说明 |
| --- | --- | --- |
| `github.com/Stevenhwang/go-socketio/socketio` | `socket.io-client@4.x` | 完整支持长轮询、直连 WS、升级、鉴权、二进制事件/ACK、连接状态恢复 |
| `github.com/Stevenhwang/go-socketio/engineio` | `engine.io-client@6.x` | 完整支持长轮询、直连 WS、`forceBase64` 与升级 |

安装服务端包：

```bash
go get github.com/Stevenhwang/go-socketio@latest
```

### 1.2 前端连接示例（`socket.io-client@4`）

```js
import { io } from "socket.io-client";

const socket = io("https://api.example.com", {
  path: "/socket.io",                  // 与服务端 Config.Path 保持一致
  auth: { token: "jwt-token-here" },   // 在服务端通过 sock.Handshake().DecodeAuth(&dst) 读取
  transports: ["polling", "websocket"], // 默认先 polling 后升级 WS；也可仅用 ["websocket"]
});

socket.on("connect", () => {
  console.log("sid:", socket.id, "recovered:", socket.recovered);
});

socket.on("connect_error", (err) => {
  // 对应服务端 ConnectError：err.message 与结构化 err.data
  console.error(err.message, err.data);
});

// 二进制发送（自动触发 Socket.IO v5 BINARY_EVENT / BINARY_ACK）；
// 回调接收全部多参数 ACK；await emitWithAck(...) 仅返回第一个 ACK 参数（与官方客户端一致）
socket.emit("file", new Uint8Array([1, 2, 3]), (status, size) => console.log(status, size));
const firstArg = await socket.emitWithAck("ping");
```

> **自定义路径注意**：若修改了 `Config.Path`（例如 `Path: "/ws"`），服务端会自动补全前导 `/`，前端也必须传入相同的 `path: "/ws"`。运行期也可调用 `io.SetPath("/ws")` 动态切换路径，服务端会同步更新底层 Engine.IO 路由并立即生效。

---

## 2. 四层中间件与鉴权执行顺序

一次 HTTP / WebSocket 连接请求在服务端严格按以下顺序处理：

```text
路径匹配 (PathMatches)
  → 1. Origin 语法校验（非法控制字符直接 400 INVALID_ORIGIN）
  → 2. CORS 响应头写入 & OPTIONS 预检处理
  → 3. Engine.IO HTTPMiddleware（可写自定义状态码/响应头/JSON，return true 立即终止）
  → 4. Engine.IO RequestMiddleware（Server.Use，返回非 nil 时 400 Bad Request / code 3 `MIDDLEWARE_FAILURE`）
  → 5. Engine.IO verify（Transport、CheckOrigin、SID、EIO=4、AllowRequestWithContext / GenerateIDWithContext）
  → 6. Socket.IO Namespace.Use（连接鉴权，返回 ConnectError 下发 44{message, data} CONNECT_ERROR）
  → 7. Socket.IO OnConnection 建立连接
  → 8. Socket.IO Socket.Use（每条入站事件执行，返回错误触发 Socket.OnError）
```

### 2.1 各层适用场景

1. **`HTTPMiddleware`（`engineio.Config.HTTPMiddlewares` / `Server.UseHTTP` / `socketio.Config.HTTPMiddlewares` / `socketio.Server.UseHTTP`）**
   - 适用：IP 白名单、限流（429）、统一安全头、拦截所有 `/socket.io/*` 请求并返回自定义 JSON。
   - 注意：执行在 CORS 写入之后，因此返回自定义 401/403 响应时浏览器仍可正常读取响应体。
2. **`RequestMiddleware`（`engineio.Server.Use`）与 `AllowRequestWithContext` / `GenerateIDWithContext`**
   - 适用：协议层握手前拦截、基于 `context.Context` 查 Redis/DB 校验握手或生成自定义 `sid`（`Server.Shutdown` 会自动取消传入的 `ctx`）。
3. **`Namespace.Use`（`socketio.Server.Use` / `Namespace.Use`）**
   - 适用：业务级连接鉴权（JWT、Cookie、房间权限）。返回 `*socketio.ConnectError` 可携带结构化 `Data`（如 `{"code": 401}`），前端 `connect_error` 可直接读取 `err.data`。
4. **`Socket.Use`（`Socket.Use`）**
   - 适用：逐事件参数校验、事件级限流。返回 `error` 将中止该事件回调，并触发该 `Socket` 注册的 `OnError`。

---

## 3. 并发模型与优雅停机

### 3.1 事件顺序与 `EmitWithAck`

- 每个 `Socket` 拥有独立的按需启动 FIFO 事件队列：**来自同一客户端的 `EVENT` 与 `BINARY_EVENT` 严格按发送顺序串行执行**。
- 入站 `ACK` / `BINARY_ACK` 由底层即时分发，因此**在 `s.On(...)` 回调内部可以直接同步调用 `sock.EmitWithAck(...)` 或 `sock.Local().EmitWithAck(...)`**，不会阻塞传输层也不会死锁。
- 在 `OnDisconnecting` 回调期间 `sock.Connected()` 仍为 `true` 且房间尚未清理，可调用 `sock.Emit("goodbye", reason)` 发送离线通知（客户端断开或传输异常关闭时下发；服务端主动 `Disconnect(false)` 按官方语义先发 `41` 再触发回调）；期间调用 `Join` / `Leave` / `Disconnect` 会返回 `ErrNotConnected` 以防重入。
- 广播、房间操作、`SetData` / `GetData` 均并发安全，可在任意 goroutine（如后台任务、HTTP Handler）中调用。
- **压缩范围说明**：`.Compress(bool)` 控制 HTTP 长轮询下的单消息 `gzip`/`deflate` 压缩；在基于 `github.com/coder/websocket` 的 WebSocket 连接上，`permessage-deflate` 由连接级 `Engine.PerMessageDeflate` 控制，不支持按单条消息关闭单帧压缩。

### 3.2 优雅停机（`Shutdown`）

生产服务推荐在收到系统退出信号时按以下顺序优雅关闭：

```go
ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
defer stop()

// ... 启动 HTTP 服务或 ListenAndServe ...
<-ctx.Done()

shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if err := io.Shutdown(shutdownCtx); err != nil {
    log.Printf("shutdown error: %v", err)
}
```

`socketio.Server.Shutdown(ctx)` 会先向活跃 Socket.IO 连接派发 `ReasonServerShutdown`，并始终关闭全部命名空间适配器（即使 `ctx` 已取消或过期也会完成适配器清理，避免 Redis 订阅与后台协程泄漏），随后**先关闭底层 Engine.IO 会话**（立即释放 WebSocket 与长轮询连接），最后再调用内部 `http.Server.Shutdown(ctx)`，确保存在活跃长连接时也能毫秒级干净退出而不超时。

---

## 4. 连接状态恢复使用实践

### 4.1 工作机制

开启 `Config.ConnectionStateRecovery.Enabled = true` 后：

1. 服务端在 `CONNECT` 确认包中下发 `{"sid":"...","pid":"..."}`，并在每条非 ACK、非 `Volatile` 的 `EVENT` 末尾附带单调 `offset`；
2. 当发生**可恢复断线**（网络闪断 `transport close` / `transport error` / `ping timeout` 等）时，服务端在清理房间前自动持久化该连接的 `sid`、`pid`、房间集合与 `socket.Data`；
3. 若客户端主动发送 `41`（DISCONNECT）、服务端调用 `sock.Disconnect(false)` 或因协议解析错误（`ReasonParseError`）关闭连接，均视为不可恢复下线，**不持久化**恢复会话；
4. 官方 `socket.io-client@4` 重连时自动通过 `auth` 携带 `{ pid, offset }`：服务端验证有效后恢复原 `sid`、房间与 `data`，在 `CONNECT` 确认包之前补发错过的消息，且 `sock.Recovered()` 返回 `true`；
5. 若 `SkipMiddlewares` 显式设为 `false`，恢复连接也会经过 `Namespace.Use` 中间件，且在中间件执行时已能看到恢复后的 `sock.Rooms()` 与 `sock.AllData()`；若中间件返回 `ConnectError` 拒绝本次恢复，原持久化会话不会被销毁，客户端后续仍可用同一 `pid` 重试。恢复成功后 `pid` 会被消费删除，防止重放。

### 4.2 配置建议

- **单节点**：默认内置 `MemoryAdapter` 即可工作。
- **多节点集群**：必须**同时开启** `socketio.Config.ConnectionStateRecovery.Enabled = true` 与 `redisadapter.Config.EnableRecoveryStore = true`，启动时建议使用 `socketio.NewServerWithError(cfg)`，以便 Redis 订阅初始化失败时立即报错而非静默降级运行。
- **`Local().Emit()` 投递与恢复**：`Local().Emit()` 与 `sock.Local().Emit()` 仅向本节点投递、不跨节点广播，但会将偏移记入共享 `RecoveryStore`（与官方 `SessionAwareAdapter` 一致），确保客户端带新偏移重连任意节点时均可正常恢复。
- **容量控制**：高吞吐广播服务务必设置合理的 `MaxBufferedPackets`（默认 `10_000`）与 `MaxDisconnectionDuration`（默认 `2m`），控制内存与 Redis 占用。

---

## 5. Redis 集群部署与选型

> **适用范围说明**：`redisadapter` 与 `redisemitter` 面向**纯 Go 技术栈**设计，Go 服务端与 Go 独立 Emitter 之间完全互通，不与 Node.js 官方 `@socket.io/redis-streams-*` 混布线协议互通。

### 5.1 `ModePubSub` vs `ModeStreams`

| 场景 | 推荐模式 | 原因 |
| --- | --- | --- |
| 单机 Redis / Redis Sentinel、常规业务 | `ModePubSub`（默认） | 推送延迟最低、不留存历史消息、Redis 开销最小 |
| 多分片 Redis Cluster、海量动态命名空间、或更看重短时抖动续读 | `ModeStreams` | Stream key 按 hash slot 收敛，无集群总线广播扩散；所有命名空间共用普通连接池；含每节点独立响应 Stream 防 N² 读放大 |

### 5.2 不同 Redis 拓扑的接入方式

#### 单机 Redis（最简单）

```go
rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
io := socketio.NewServer(socketio.Config{
	AdapterFactory: redisadapter.NewAdapterFactory(rdb, nil, redisadapter.Config{
		Mode:                redisadapter.ModePubSub,
		EnableRecoveryStore: true,
	}),
	ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{Enabled: true},
})
```

- `ModePubSub` 且 `subClient == nil` 时，只要 `pubClient` 是 `*redis.Client`，内部会自动克隆一条独立订阅连接并在 `Close()` 时回收。
- `ModeStreams` 时 `subClient` 可直接传 `nil`，所有命令复用 `rdb`。

#### Redis Sentinel（主从哨兵）

```go
rdb := redis.NewFailoverClient(&redis.FailoverOptions{
	MasterName:    "mymaster",
	SentinelAddrs: []string{"127.0.0.1:26379"},
})
// ModePubSub 传入独立 subClient；ModeStreams 可传 nil
sub := redis.NewFailoverClient(&redis.FailoverOptions{
	MasterName:    "mymaster",
	SentinelAddrs: []string{"127.0.0.1:26379"},
})
adapterFac := redisadapter.NewAdapterFactory(rdb, sub, redisadapter.Config{
	Mode:                redisadapter.ModePubSub,
	EnableRecoveryStore: true,
})
```

#### Redis Cluster（多分片集群）

- **推荐直接使用 `ModeStreams`**（`subClient` 传 `nil`）：

```go
rdb := redis.NewClusterClient(&redis.ClusterOptions{
	Addrs: []string{"10.0.0.1:6379", "10.0.0.2:6379", "10.0.0.3:6379"},
})
adapterFac := redisadapter.NewAdapterFactory(rdb, nil, redisadapter.Config{
	Mode:                redisadapter.ModeStreams,
	StreamName:          "myapp:sio",
	StreamMaxLen:        10_000,
	EnableRecoveryStore: true,
})
```

> 说明：开启 `EnableRecoveryStore: true` 时，`RecoveryStore` 内部已为同一命名空间的所有 Redis key 自动添加 `{<nsp>}` hash tag（如 `sio:rec:{/chat}:sess:<pid>`），Lua 脚本与批量操作不会触发 `CROSSSLOT` 错误。
> 若在 `*redis.ClusterClient` 上使用 `ModePubSub`，必须显式传入非 `nil` 的 `subClient`（否则返回 `ErrSubClientNeeded`），且普通 `PUBLISH` 在集群下会经集群总线扩散到全部分片。

### 5.3 独立 `redisemitter` 接入规则

- `Mode`、`ChannelPrefix`（`ModePubSub`）或 `StreamName`（`ModeStreams`）必须与服务端 `redisadapter.Config` **完全一致**，否则服务端收不到消息。
- 支持所有发布类操作（`Emit` / `SocketsJoin` / `SocketsLeave` / `DisconnectSockets` / `ServerSideEmit`，含二进制），与官方语义一致，独立 Emitter 不支持 ACK。开启连接状态恢复时，非 `Volatile` 的独立 Emitter 广播同样支持跨节点漏包补发与自动去重；`ModeStreams` 下每节点响应 Stream 自带 TTL 并在节点退订/关闭时自动清理。

```go
emitter := redisemitter.NewEmitter(rdb, redisemitter.Config{
	Mode:          redisemitter.ModeStreams, // 或 redisemitter.ModePubSub
	ChannelPrefix: "socket.io",              // 与服务端 ModePubSub 一致
	StreamName:    "myapp:sio",              // 与服务端 ModeStreams 一致
	StreamMaxLen:  10_000,
})
_ = emitter.To("lobby").Emit(ctx, "notice", "hello cluster")
_ = emitter.ServerSideEmit(ctx, "cache:reload", "v2")
```

---

## 6. 常见问题排查（FAQ）

1. **挂载到 `http.ServeMux` 后客户端报 `301 Moved Permanently` 或 404**
   - `engineio` 默认 `AddTrailingSlash = true`（匹配 `/socket.io/`）。在 `ServeMux` 中同时注册 `mux.Handle("/socket.io/", io)` 与 `mux.Handle("/socket.io", io)`（或前端显式设置 `addTrailingSlash: false` 且服务端配置一致）即可避免重定向。
2. **跨域浏览器请求被拦截或看不到错误详情**
   - 配置 `Config.CORS`（如 `AllowOrigins` 或 `AllowOriginFunc`）。服务端在 `HTTPMiddleware`、`RequestMiddleware` 拒绝请求前已先写入 CORS 头；若配置了 `CheckOrigin`，请确保与 `AllowOrigins` 保持一致。
3. **如何托管前端静态客户端（如 `/socket.io/socket.io.js`）？**
   - 本库专注协议服务端，不内置静态客户端托管与 Brotli 依赖。开发联调或演示页面需要托管客户端脚本时，直接在标准库 `http.ServeMux` 中挂载静态路由或交给 Nginx / CDN 即可：
     ```go
     mux := http.NewServeMux()
     mux.HandleFunc("/socket.io/socket.io.js", func(w http.ResponseWriter, r *http.Request) {
         http.ServeFile(w, r, "./static/socket.io.js")
     })
     mux.Handle("/socket.io/", io)
     mux.Handle("/socket.io", io)
     ```
4. **跨节点连接状态恢复没有生效**
   - 请确认两处配置同时打开：`socketio.Config.ConnectionStateRecovery.Enabled = true` **且** `redisadapter.Config.EnableRecoveryStore = true`；同时 `redisemitter` / 服务端各节点的 `RecoveryKeyPrefix` 必须一致。
5. **如何接入自定义日志系统？**
   - 在 `socketio.Config.Logger` 或 `engineio.Config.Logger` 传入标准库 `*slog.Logger` 即可。
