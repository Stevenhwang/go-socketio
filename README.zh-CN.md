# go-socketio

[English](README.md) | **简体中文**

基于 Go 标准库（`net/http`）实现的 **Engine.IO v4**（`EIO=4`）与 **Socket.IO v5** 服务端库，提供原生 `http.Handler`、goroutine/channel 并发模型、`context.Context`、`log/slog` 与可插拔集群架构。

> **协议范围**：仅支持 **Engine.IO v4**（拒绝 `EIO=3`）与 **Socket.IO v5**。已通过官方 Engine.IO v4（25/25）与 Socket.IO v5（32/32）协议合规测试套件，以及真实 `engine.io-client@6` / `socket.io-client@4` 端到端互操作验证。

---

## 核心特性

- **Engine.IO v4（`github.com/Stevenhwang/go-socketio/engineio`）**
  - HTTP 长轮询 + WebSocket（直连 WS 握手、polling → WS 自动升级、`DestroyUpgrade`、拒绝 `EIO=3`、`Path` / `SetPath` 动态路径）
  - 心跳保活（`PingInterval` / `PingTimeout`）、HTTP `gzip`/`deflate`（支持 `x-gzip`）与单消息 `Compress`、WS `permessage-deflate`
  - 分层前置拦截：`Origin` 语法校验 → `CORS`（动态 `AllowOriginFunc` / `AllowPrivateNetwork` / `OptionsSuccessStatus`） → `HTTPMiddleware`（可直写状态码与 JSON 响应体） → `RequestMiddleware`（`Use`，拒绝返回 `400` / `code 3` `MIDDLEWARE_FAILURE`） → `CheckOrigin` / `AllowRequestWithContext` / `GenerateIDWithContext`
  - 粘性会话 Cookie（含 `Priority`）、`InitialPacket`、首包/常规响应头钩子（`OnInitialHeaders` / `OnHeaders`）、`OnOpen` / `OnError` / `OnPacketCreate` / `OnFlush` / `OnDrain`、协议错误码 `0..5`
- **Socket.IO v5（`github.com/Stevenhwang/go-socketio/socketio`）**
  - 完整 v5 协议与二进制事件/ACK（`[]byte` / `socketio.Binary` 自动编解码，支持结构体 `any` 与命名 `[]byte`）
  - 多命名空间复用：静态 `Of(name, onConn...)`、动态 `OfRegExp(re, onConn...)` / `OfMatch(fn, onConn...)`、`ParentNamespace` 跨子命名空间广播 / `FetchSockets` / `AllSockets` / `ServerSideEmit`、空动态子命名空间自动回收（支持全局/父/单子命名空间三级覆盖）
  - 分层中间件：连接鉴权 `Use`（返回 `ConnectError` 含结构化 `Data`）、单事件中间件 `Socket.Use`（错误路由至 `Socket.OnError`）
  - 房间与广播：房间管理与生命周期钩子（`OnCreateRoom` / `OnJoinRoom` / `OnLeaveRoom` / `OnDeleteRoom`）、不可变链式操作（`To`/`In`/`Except`/`Local`/`Volatile`/`Compress`/`Timeout`）、`EmitWithAck`、`FetchSockets`（本地返回活 `*Socket`，集群远端返回快照）、保留生命周期事件绑定（`On("disconnect"/"disconnecting"/"error")`）与监听器按函数移除（`Off` / `OffAny` / `OffAnyOutgoing` / `OffConnection` / `OffNewNamespace`）
  - **连接状态恢复（Connection State Recovery）**：`pid` + 单调 `offset` + 断线漏包补发 + `MaxBufferedPackets` 缓冲上限 + 恢复房间/数据 + `Socket.Recovered()`（`Local().Emit()` 不污染共享恢复存储，独立 Emitter 广播各节点使用确定性偏移自动去重）
  - **通用集群适配与 `serverSideEmit`**：`ClusterAdapter`、`ClusterAdapterWithHeartbeat`（官方同构按需刷新空闲心跳）、`InMemoryClusterBus`、`ClusterEmitter`、`OnServerSideEvent` / `ServerSideEmit` / `ServerSideEmitWithAck`、`Bind` 与动态配置方法（`SetPath` 同步更新底层路由 / `SetConnectTimeout` / `SetAdapter` / `SetCleanupEmptyChildNamespaces`）
- **Redis 集群与独立 Emitter**
  - `github.com/Stevenhwang/go-socketio/redisadapter`：基于 `github.com/redis/go-redis/v9` 的集群适配器，同时支持 **`ModePubSub`（推荐单机/Sentinel）** 与 **`ModeStreams`（推荐多分片 Cluster / 海量动态命名空间，含每节点独立响应 Stream 与 TTL 自动清理，消除 N² 读放大）**，以及**跨节点分布式连接状态恢复（`RecoveryStore`，自带 `{hash_tag}` 防 `CROSSSLOT` 与 Lua 原子去重）**
  - `github.com/Stevenhwang/go-socketio/redisemitter`：不依赖 `*socketio.Server` 的独立 Redis Emitter，支持房间推送、批量操作、二进制事件、`ServerSideEmit` 与开启恢复时的漏包补发
- **严格官方对齐**：执行流程、错误码与生命周期顺序严格对齐官方 `engine.io` v4 与 `socket.io` v5 实现，内置自动化 goroutine 泄漏与执行流程顺序回归测试。

---

## 包结构与依赖

| 包路径 | 说明 | 直接依赖 |
| --- | --- | --- |
| `github.com/Stevenhwang/go-socketio/engineio` | 底层 Engine.IO v4 服务端（实现 `http.Handler`） | Go 标准库 + `github.com/coder/websocket` |
| `github.com/Stevenhwang/go-socketio/socketio` | Socket.IO v5 服务端、房间/广播、连接状态恢复、通用集群适配 | `github.com/Stevenhwang/go-socketio/engineio`（零第三方依赖） |
| `github.com/Stevenhwang/go-socketio/redisadapter` | Redis 集群适配器（`ModePubSub` & `ModeStreams`）与分布式 `RecoveryStore` | `github.com/Stevenhwang/go-socketio/socketio` + `github.com/redis/go-redis/v9` |
| `github.com/Stevenhwang/go-socketio/redisemitter` | 独立 Redis Emitter（无需运行 `*socketio.Server`） | `github.com/Stevenhwang/go-socketio/socketio` + `github.com/redis/go-redis/v9` |

- **文档导航**：
  - 项目概览与快速开始：**`README.zh-CN.md`**（本文档 · [English](README.md)）
  - 接入、中间件、恢复与集群部署实战指南：**[docs/guide.zh-CN.md](docs/guide.zh-CN.md)**（[English](docs/guide.md)）
  - 完整 Go API 参考：**[docs/api.zh-CN.md](docs/api.zh-CN.md)**（[English](docs/api.md)）

---

## 快速开始

> **环境要求**：Go 1.26+。推荐前端搭配官方 `socket.io-client@4.x`（连接 `socketio.Server`）或 `engine.io-client@6.x`（连接 `engineio.Server`）。

在新目录新建项目并直接引入本库：

```bash
mkdir myapp && cd myapp
go mod init example.com/myapp
go get github.com/Stevenhwang/go-socketio@latest
```

> 如需本地开发联调尚未推送的本地目录，可改用 `go mod edit -require=github.com/Stevenhwang/go-socketio@v0.0.0 -replace=github.com/Stevenhwang/go-socketio=/path/to/go-socketio`。

### 1. 最小可运行 Socket.IO v5 服务端（含优雅关闭）

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	io := socketio.NewServer(socketio.Config{
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
		Engine: engineio.Config{
			PingInterval: 25 * time.Second,
			PingTimeout:  20 * time.Second,
		},
	})
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = io.Shutdown(ctx)
	}()

	io.OnConnection(func(sock *socketio.Socket) {
		_ = sock.Join("lobby")
		_ = sock.Emit("welcome", map[string]any{"id": sock.ID()})

		sock.On("chat", func(ev socketio.Event) {
			var text string
			_ = ev.Decode(&text)
			_ = io.To("lobby").Emit("chat", sock.ID(), text)
		})

		sock.On("ping", func(ev socketio.Event) {
			if ev.HasAck {
				_ = ev.Ack("pong")
			}
		})
	})

	log.Println("Socket.IO v5 server listening on :3000")
	if err := io.ListenAndServe(":3000"); err != nil {
		log.Fatal(err)
	}
}
```

配套 JS 客户端（`socket.io-client@4`）：

```js
import { io } from "socket.io-client";

const socket = io("http://localhost:3000");
socket.on("welcome", (data) => console.log("connected:", data));
socket.on("chat", (from, text) => console.log(`[${from}] ${text}`));

socket.emit("chat", "hello from browser!");
const reply = await socket.emitWithAck("ping"); // "pong"
```

### 2. 挂载到标准库 `http.ServeMux`

`socketio.Server` 与 `engineio.Server` 均实现 `http.Handler`：

```go
mux := http.NewServeMux()
mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
})
mux.Handle("/socket.io/", io)
mux.Handle("/socket.io", io) // 兼容客户端 addTrailingSlash: false，避免 301 重定向
_ = http.ListenAndServe(":3000", mux)
```

### 3. 鉴权中间件、二进制事件与 `EmitWithAck`

```go
io := socketio.NewServer(socketio.Config{
	// 1. HTTP 前置中间件（CORS 之后执行，可直接写自定义状态码与 JSON 响应体）
	HTTPMiddlewares: []engineio.HTTPMiddleware{
		func(w http.ResponseWriter, r *http.Request) bool {
			w.Header().Set("X-Powered-By", "go-socketio")
			return false // 放行；返回 true 表示已写完响应并中止
		},
	},
})

// 2. Socket.IO 命名空间连接鉴权
io.Use(func(sock *socketio.Socket) error {
	var auth struct {
		Token string `json:"token"`
	}
	_ = sock.Handshake().DecodeAuth(&auth)
	if auth.Token != "valid-token" {
		return socketio.NewConnectError("Unauthorized", map[string]any{"code": 401})
	}
	sock.SetData("user", "alice")
	return nil
})

io.OnConnection(func(sock *socketio.Socket) {
	// 接收与发送二进制（[]byte 与 socketio.Binary 自动编解码）
	sock.On("upload", func(ev socketio.Event) {
		if len(ev.Binaries) > 0 {
			_ = ev.Ack("received", len(ev.Binaries[0]))
		}
	})
	_ = sock.Emit("bin", []byte{0x01, 0x02, 0x03})

	// 服务端发起带 ACK 调用（支持在 s.On 回调内直接调用，无死锁）
	sock.On("ask-client", func(ev socketio.Event) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		res, err := sock.EmitWithAck(ctx, "question", "ready?")
		if err == nil && len(res.Args) > 0 {
			_ = ev.Ack(res.Args[0])
		}
	})
})
```

### 4. 连接状态恢复（Connection State Recovery）

```go
io := socketio.NewServer(socketio.Config{
	ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
		Enabled:                  true,          // 启用连接状态恢复
		MaxDisconnectionDuration: 2 * time.Minute,
		MaxBufferedPackets:       10_000,        // 恢复缓冲包上限
		SkipMiddlewares:          nil,           // nil 默认 true；false 时恢复也会执行中间件（可见已恢复房间/数据）
	},
})

io.OnConnection(func(sock *socketio.Socket) {
	if sock.Recovered() {
		log.Printf("session recovered: sid=%s rooms=%v", sock.ID(), sock.Rooms())
	}
})
```

官方 `socket.io-client@4` 无需修改代码即可在网络闪断后自动携带 `pid` 与 `offset` 恢复原 `sid`、房间、`socket.data` 并接收断线期间漏掉的事件。

### 5. 通用内存集群（免 Redis）与 `ServerSideEmit`

```go
ctx := context.Background()
bus := socketio.NewInMemoryClusterBus()
defer bus.Close()

// 多节点互联时，多个 Server 共享同一 bus，各自使用不同的 ServerID
io := socketio.NewServer(socketio.Config{
	AdapterFactory: func(nsp *socketio.Namespace) socketio.Adapter {
		return socketio.NewClusterAdapterWithHeartbeat(nsp, bus, socketio.ClusterAdapterOptions{
			ServerID: "node-1",
		})
	},
})
io.OnServerSideEvent("cfg:reload", func(ev socketio.ServerSideEvent) {
	if ev.HasAck {
		_ = ev.Ack("ok")
	}
})
_ = io.ServerSideEmit("cfg:reload", "v2")
// ServerSideEmitWithAck 仅收集集群中其他节点的回复（单节点下 replies 为空切片）
replies, _ := io.ServerSideEmitWithAck(ctx, "cfg:reload", "v3")
```

### 6. Redis 多节点集群 + 跨节点状态恢复 + 独立 Redis Emitter

```go
// 集群节点（可在 :3001、:3002 启动多个实例；ModePubSub 配 ChannelPrefix，ModeStreams 配 StreamName）
ctx := context.Background()
rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
io := socketio.NewServer(socketio.Config{
	AdapterFactory: redisadapter.NewAdapterFactory(rdb, nil, redisadapter.Config{
		Mode:                redisadapter.ModePubSub, // 或 redisadapter.ModeStreams
		ChannelPrefix:       "myapp:sio",             // ModePubSub 生效
		StreamName:          "myapp:sio",             // ModeStreams 生效
		EnableRecoveryStore: true,                    // 跨节点分布式连接状态恢复（key 自带 {hash_tag}）
	}),
	ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{Enabled: true},
})

// 任意独立服务 / 后台任务（无需 *socketio.Server；Mode 与 ChannelPrefix / StreamName 需与服务端一致）
emitter := redisemitter.NewEmitter(rdb, redisemitter.Config{
	Mode:          redisemitter.ModePubSub,
	ChannelPrefix: "myapp:sio",
	StreamName:    "myapp:sio",
})
_ = emitter.To("lobby").Emit(ctx, "notice", "hello all nodes")
_ = emitter.ServerSideEmit(ctx, "cache:reload", "v2")
```

---

## Redis 传输模式快速选型

| 场景 | 推荐模式 | 说明 |
| --- | --- | --- |
| 单机 Redis / Redis Sentinel、常规业务 | `ModePubSub`（默认） | 纯内存推送、延迟最低、零历史留存、运维最简 |
| 多分片 Redis Cluster、海量动态命名空间、或看重短时抖动续读 | `ModeStreams` | 按 slot 收敛无集群广播风暴、共用普通连接池、保留游标支持抖动续读（含每节点独立响应 Stream） |

---

## 可运行示例

| 目录 | 覆盖内容 |
| --- | --- |
| `examples/standalone` | 独立启动 Socket.IO v5 服务端、文本/二进制回显（含 ACK）与优雅关闭 |
| `examples/mux` | 挂载到标准库 `http.ServeMux`（含 `/health` 与 `/socket.io/`） |
| `examples/chat` | 鉴权中间件（`ConnectError`）、房间聊天、二进制回显与 `/admin` 命名空间 |
| `examples/features` | 动态 `ParentNamespace` 跨子命名空间广播、连接状态恢复（`MaxBufferedPackets`）、房间钩子、内存双节点集群 + `ServerSideEmitWithAck` + 独立 `ClusterEmitter`、请求前置中间件 |
| `examples/cluster_redis` | Redis 多节点集群（`ModePubSub` & `ModeStreams`、跨节点连接状态恢复 + `MaxBufferedPackets`、`ServerSideEmitWithAck`、`FetchSockets`）+ 独立 Redis Emitter |

### 运行 `examples/standalone`、`examples/mux` 与 `examples/chat`

```bash
go run ./examples/standalone
go run ./examples/mux      # 可 curl http://127.0.0.1:3000/health
go run ./examples/chat     # 支持 auth: {user:"alice"} 与 /admin 命名空间 {role:"admin"}
```

### 运行 `examples/features`（无需 Redis）

```bash
go run ./examples/features -addr=:3000

# 另开终端验证健康检查、集群与 serverSideEmit：
curl -s http://127.0.0.1:3000/health
curl -s -X POST http://127.0.0.1:3000/server-side-emit-ack
curl -s -X POST http://127.0.0.1:3000/emitter-broadcast
curl -s -X POST http://127.0.0.1:3000/emit-parent-rooms
```

### 运行 `examples/cluster_redis`（需本地 Redis）

先确保本地 Redis（默认 `127.0.0.1:6379`）已启动，然后在多个终端中分别执行：

```bash
# 终端 1：启动集群节点 1（默认 pubsub，可用 -transport=streams 切换为 Streams 模式）
go run ./examples/cluster_redis -mode=server -addr=:3001 -node=node-1 -recovery=true

# 终端 2：启动集群节点 2
go run ./examples/cluster_redis -mode=server -addr=:3002 -node=node-2 -recovery=true

# 终端 3：使用独立 Redis Emitter 与 HTTP 接口测试集群广播和 ServerSideEmitWithAck
go run ./examples/cluster_redis -mode=emitter -event=notice -msg="hello cluster"
go run ./examples/cluster_redis -mode=emitter -server-side=true -event=cluster-notice -msg="reload config"
# 若节点以 -transport=streams 启动，Emitter 同样加 -transport=streams：
# go run ./examples/cluster_redis -mode=emitter -transport=streams -event=notice -msg="hello streams"
curl -s http://127.0.0.1:3001/health
curl -s -X POST http://127.0.0.1:3001/server-side-emit-ack
curl -s -X POST http://127.0.0.1:3001/broadcast -d '{"event":"notice","text":"hi from http"}'
```

---

## 构建与测试

```bash
# 格式检查、静态检查与编译
gofmt -l .
go vet ./... && go build ./...

# 全量 Go 竞态测试（含 goroutine 泄漏稳定性、执行流程顺序回归及临时本地 redis-server 测试）
go test -race -count=1 ./...
```

官方协议合规测试服务与真实 JS 客户端互操作脚本位于 `test/compliance/` 与 `test/interop/`，详细使用说明见 [docs/guide.zh-CN.md](docs/guide.zh-CN.md) 与 [docs/api.zh-CN.md](docs/api.zh-CN.md)。
