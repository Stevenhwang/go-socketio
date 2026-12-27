# Go API 参考文档

[English](api.md) | **简体中文**

本文档以当前源码与 `go doc` 为准，整理 `go-socketio` 四个公开包的导出类型、配置项、方法签名与错误值。接入与部署实践见 [guide.zh-CN.md](guide.zh-CN.md)。

- `github.com/Stevenhwang/go-socketio/engineio` — Engine.IO v4 服务端
- `github.com/Stevenhwang/go-socketio/socketio` — Socket.IO v5 服务端、房间/广播、连接状态恢复与通用集群适配器
- `github.com/Stevenhwang/go-socketio/redisadapter` — Redis 集群适配器（`ModePubSub` & `ModeStreams`）与分布式连接状态恢复
- `github.com/Stevenhwang/go-socketio/redisemitter` — 独立 Redis Emitter

---

## 1. `github.com/Stevenhwang/go-socketio/engineio`

实现 **Engine.IO v4**（`ProtocolVersion = 4`，拒绝 `EIO=3`），提供 HTTP 长轮询、WebSocket 直连与升级、心跳、CORS、Cookie 与压缩。

### 1.1 `Config` 与子配置

零值使用协议默认值；超时与限制字段为 `0` 时取默认值，设为 `< 0` 时关闭限制：

| 字段 | 类型 | 默认值 / 说明 |
| --- | --- | --- |
| `Path` | `string` | `"/engine.io"` |
| `AddTrailingSlash` | `*bool` | `nil` 默认 `true` |
| `DestroyUpgrade` | `*bool` | `nil` 默认 `true`（未匹配路径的 Upgrade 连接超时关闭） |
| `DestroyUpgradeTimeout` | `time.Duration` | `1s` |
| `PingInterval` | `time.Duration` | `25s`（`< 0` 关闭） |
| `PingTimeout` | `time.Duration` | `20s`（`< 0` 关闭） |
| `UpgradeTimeout` | `time.Duration` | `10s`（`< 0` 关闭） |
| `MaxHTTPBufferSize` | `int64` | `1_000_000`（`< 0` 不限制） |
| `MaxBufferedChunks` | `int` | `10_000`（`< 0` 不限制） |
| `HTTPRequestBodyTimeout` | `time.Duration` | `30s`（`< 0` 关闭） |
| `AllowUpgrades` | `*bool` | `nil` 默认 `true` |
| `Transports` | `[]TransportName` | 默认 `["polling", "websocket"]` |
| `DisableHTTPCompression` | `bool` | 关闭 HTTP 长轮询 `gzip`/`deflate` 压缩 |
| `CompressionThreshold` | `int` | `0` 默认 `1024` 字节，`< 0` 关闭，`> 0` 显式阈值 |
| `HTTPCompression` | `*HTTPCompressionConfig` | 显式配置 `{Threshold, Level}`（支持 `Threshold: 0` 全压缩） |
| `PerMessageDeflate` | `bool` | 启用 WebSocket `permessage-deflate` |
| `PerMessageDeflateOptions` | `*PerMessageDeflateConfig` | `{Threshold (默认 1024), NoContextTakeover}` |
| `CORS` | `*CORSConfig` | `{AllowOrigins, AllowMethods, AllowHeaders, ExposeHeaders, AllowCredentials, MaxAge, OptionsSuccessStatus, AllowOriginFunc, AllowAnyOrigin, AllowPrivateNetwork}` |
| `Cookie` | `*CookieConfig` | `{Name, Path, Domain, MaxAge, Secure, HTTPOnly (*bool), SameSite, DisableSameSite, DisablePath, Expires, Partitioned, Priority}` |
| `CheckOrigin` | `func(*http.Request) bool` | 自定义 Origin 校验（同时校验长轮询、OPTIONS 与 WS 升级） |
| `HTTPMiddlewares` | `[]HTTPMiddleware` | `func(w http.ResponseWriter, r *http.Request) bool`，CORS 之后执行，返回 `true` 中止处理 |
| `AllowRequest` | `func(*http.Request) error` | 握手前置鉴权钩子 |
| `AllowRequestWithContext` | `func(context.Context, *http.Request) error` | 带上下文的异步握手鉴权钩子（请求取消或 `Shutdown` 时取消） |
| `GenerateID` | `func(*http.Request) (string, error)` | 自定义 `sid` 生成器 |
| `GenerateIDWithContext` | `func(context.Context, *http.Request) (string, error)` | 带上下文的自定义 `sid` 生成器 |
| `InitialPacket` | `string` | 握手 `open` 包后紧跟下发的初始消息包 |
| `Logger` | `*slog.Logger` | 结构化日志 |
| `OnConnectionError` | `func(*http.Request, *ProtocolError)` | 握手/协议错误回调 |
| `OnInitialHeaders` / `OnHeaders` | `func(http.Header, *http.Request)` | 响应头钩子 |

### 1.2 `Server` 与 `Socket`

```go
// Server（实现 http.Handler）
eio := engineio.NewServer(engineio.Config{...})
eio.Path() string / eio.SetPath(p string)                          // 查询/动态切换路由路径
eio.Use(func(r *http.Request) error)                            // 请求前置中间件（长轮询与 WS 升级均生效，返回 400 / code 3 MIDDLEWARE_FAILURE）
eio.UseHTTP(func(w http.ResponseWriter, r *http.Request) bool)  // 可写响应体的 HTTP 前置中间件
eio.RunHTTPMiddlewares(w, r) bool                               // 手动执行已注册 HTTPMiddleware
eio.Context() context.Context                                   // Shutdown/Close 时取消（Reset 后重建）
eio.ListenAndServe(":3000") / eio.Serve(ln) / eio.Shutdown(ctx) / eio.Close() / eio.Reset()
eio.OnConnection(func(sock *engineio.Socket))                   // 支持多监听
eio.OnConnectionError(func(r *http.Request, err *engineio.ProtocolError)) // 支持多监听
eio.OnInitialHeaders(fn) / eio.OnHeaders(fn) / eio.OnFlush(fn) / eio.OnDrain(fn)
eio.Clients() []*Socket / eio.ClientIDs() []string / eio.ClientsCount() int
eio.GetClient(sid string) (*Socket, bool)
eio.Upgrades(from TransportName) []TransportName

// Socket
sock.ID() / sock.Protocol() / sock.ReadyState() / sock.Transport() / sock.IsUpgraded() / sock.IsWritable()
sock.Context() / sock.Done() / sock.InitialRequest() / sock.RemoteAddr() / sock.RemoteIP() / sock.Server()
sock.Send([]byte) / sock.Write([]byte) / sock.SendText(string) / sock.SendBinary([]byte)
sock.SendMessage(Message, ...SendOptions) / sock.SendPacket(Packet, ...SendOptions)
sock.Close() / sock.Disconnect(discard bool) / sock.DisconnectWithReason(reason CloseReason, discard bool, errVal error)
sock.OnOpen(fn) / sock.OnError(fn) / sock.OnMessage(func(engineio.Message)) / sock.OnClose(func(CloseReason, error))
sock.OnUpgrade(fn) / sock.OnUpgrading(fn) / sock.OnHeartbeat(fn) / sock.OnPacket(fn) / sock.OnPacketCreate(fn)
sock.OnFlush(fn) / sock.OnDrain(fn) / sock.WriteBuffer() []Packet
```

### 1.3 数据包、状态、断连原因与编解码

- **二进制消息**：`Message{Data []byte, IsBinary bool}`；`SendOptions{Compress *bool, OnSent func(Transport)}`（`Compress` 控制 HTTP 长轮询单消息压缩；在基于 `github.com/coder/websocket` 的 WebSocket 连接上，`permessage-deflate` 按连接级配置而非单帧切换）。
- **协议包**：`Packet{Type PacketType, Data []byte, IsBinary bool}`；`PacketType` 为 `'0'`(`Open`)、`'1'`(`Close`)、`'2'`(`Ping`)、`'3'`(`Pong`)、`'4'`(`Message`)、`'5'`(`Upgrade`)、`'6'`(`Noop`)。
- **传输状态与连接状态**：`TransportState`（`TransportOpen`/`TransportClosing`/`TransportClosed`）、`ReadyState`（`StateOpening`/`StateOpen`/`StateClosing`/`StateClosed`）。
- **关闭原因 `CloseReason`**：`CloseReasonTransportClose` (`"transport close"`)、`CloseReasonTransportError` (`"transport error"`)、`CloseReasonForcedClose` (`"forced close"`)、`CloseReasonPingTimeout` (`"ping timeout"`)、`CloseReasonParseError` (`"parse error"`)、`CloseReasonServerShutdown` (`"server shutting down"`)。
- **协议错误码 `ErrorCode`**：`0`(`ErrCodeUnknownTransport`)、`1`(`ErrCodeUnknownSID`)、`2`(`ErrCodeBadHandshakeMethod`)、`3`(`ErrCodeBadRequest`)、`4`(`ErrCodeForbidden`)、`5`(`ErrCodeUnsupportedProtocolVersion`)；结构体 `*ProtocolError{Code, Message, Status, Context}`，构造函数 `NewProtocolError` / `NewProtocolErrorWithContext`。
- **编解码工具**：`EncodePacket`、`EncodePayload`、`DecodePacketText`、`DecodePacketBinary`、`DecodePayload`、`EncodeOpenPacket`、`TextPacket`、`BinaryPacket`。

---

## 2. `github.com/Stevenhwang/go-socketio/socketio`

实现 **Socket.IO v5**，内置默认 `"/"` 命名空间、多命名空间复用、房间广播、连接状态恢复与通用集群适配器。

### 2.1 `Config` 与 `Server`

```go
type Config struct {
	Path                        string                        // 默认 "/socket.io"（自动补全前导 "/"）
	ConnectTimeout              time.Duration                 // 默认 45s（0 取默认 45s；< 0 或 SetConnectTimeout(<=0) 立即超时）
	MaxHTTPBufferSize           int64                         // 便捷字段，透传给 Engine.MaxHTTPBufferSize
	CORS                        *engineio.CORSConfig
	HTTPMiddlewares             []engineio.HTTPMiddleware     // 透传至 Engine
	Engine                      engineio.Config
	AdapterFactory              AdapterFactory                // func(*Namespace) Adapter，默认 NewMemoryAdapter
	MaxAttachments              int                           // 默认 10
	MaxPayloadElements          int                           // 默认 100
	MaxBinaryDepth              int                           // 默认 100
	CleanupEmptyChildNamespaces bool                          // 动态子命名空间空时自动清理
	ConnectionStateRecovery     *ConnectionStateRecoveryConfig
	Logger                      *slog.Logger
}
```

`Server` 核心方法（实现 `http.Handler`）：

- **构造、生命周期与绑定**：`NewServer(cfg)` / `NewServerWithError(cfg) (*Server, error)`（默认 `"/"` 适配器 `Init()` 失败时直接返回错误，推荐在 Redis/集群场景使用）/ `InitError() error` / `ListenAndServe(addr)` / `Serve(ln)` / `Shutdown(ctx)`（无论 `ctx` 是否取消或过期，始终关闭全部命名空间适配器）/ `Close()` / `HTTPServer()` / `Bind(eio *engineio.Server)`（应在开始服务前调用一次，不支持运行中有活跃连接时热切换旧 Engine.IO）/ `Engine() *engineio.Server`
- **动态配置与中间件**：`Path()` / `SetPath(p)`（同步更新底层 Engine.IO 路由并立即生效） / `ConnectTimeout()` / `SetConnectTimeout(d)` / `Adapter()` / `SetAdapter(f) error`（新适配器 `Init()` 失败时关闭新建实例并保留原有可用适配器） / `CleanupEmptyChildNamespaces()` / `SetCleanupEmptyChildNamespaces(v)` / `UseHTTP(mw)`
- **命名空间**：`Of(name, onConn...)` / `OfRegExp(re, onConn...)` / `OfMatch(fn, onConn...)` / `OnNewNamespace(fn)` / `OffNewNamespace(fn...)` / `Namespaces()` / `Sockets()` / `AllSockets()`
- **连接与房间钩子**：`Use(mw)` / `OnConnection(fn)` / `OffConnection(fn...)` / `OnCreateRoom(fn)` / `OnDeleteRoom(fn)` / `OnJoinRoom(fn)` / `OnLeaveRoom(fn)`
- **广播与集群快捷方法**：`Emit` / `EmitWithAck` / `Send` / `Write` / `SendWithAck` / `WriteWithAck` / `To` / `In` / `Except` / `Local` / `Volatile` / `Compress` / `Timeout` / `SocketsJoin` / `SocketsLeave` / `DisconnectSockets` / `FetchSockets`
- **服务端事件**：`OnServerSideEvent(ev, fn)` / `OnceServerSideEvent(ev, fn)` / `OffServerSideEvent(ev)` / `ServerSideEmit(ev, args...)` / `ServerSideEmitWithAck(ctx, ev, args...)`
- **恢复配置查询**：`RecoveryMaxDisconnectionDuration()` / `RecoveryMaxBufferedPackets()`

### 2.2 `Namespace` 与动态命名空间 `ParentNamespace`

```go
nsp := io.Of("/chat")                           // 自动补全前导 "/"，"" 归一化为 "/"
nsp.Use(mw).OnConnection(fn).OffConnection(fn...) // 返回 *Namespace 可链式调用
nsp.Name() / nsp.Server() / nsp.Adapter() / nsp.Sockets() / nsp.AllSockets() / nsp.Count()
nsp.SetCleanupEmpty(bool)                       // 显式覆盖单子命名空间清理策略
nsp.OnCreateRoom / nsp.OnDeleteRoom / nsp.OnJoinRoom / nsp.OnLeaveRoom
nsp.Emit / nsp.EmitWithAck / nsp.Send / nsp.Write / nsp.To / nsp.In / nsp.Except / nsp.Local / nsp.Volatile / nsp.Compress / nsp.Timeout
nsp.SocketsJoin / nsp.SocketsLeave / nsp.DisconnectSockets / nsp.FetchSockets
nsp.OnServerSideEvent / nsp.OnceServerSideEvent / nsp.OffServerSideEvent
nsp.ServerSideEmit / nsp.ServerSideEmitWithAck

// 动态正则/匹配命名空间（支持跨全部子命名空间广播、AllSockets 与 serverSideEmit；FetchSockets 返回 ErrParentFetchUnsupported，与官方一致）
rooms := io.OfRegExp(regexp.MustCompile(`^/room-\d+$`), onConn) // 或 io.OfMatch(NamespaceMatcher, onConn)
rooms.Use(mw).OnConnection(fn).OffConnection(fn...).OnServerSideEvent(ev, fn).OnceServerSideEvent(ev, fn).OffServerSideEvent(ev).SetCleanupEmpty(true)
rooms.Children() []*Namespace / rooms.AllSockets() []string / rooms.FetchSockets(ctx) ([]*RemoteSocket, error) // ErrParentFetchUnsupported
rooms.Emit / rooms.EmitWithAck / rooms.Send / rooms.Write / rooms.SendWithAck / rooms.WriteWithAck
rooms.To / rooms.In / rooms.Except / rooms.Local / rooms.Volatile / rooms.Compress / rooms.Timeout
rooms.SocketsJoin / rooms.SocketsLeave / rooms.DisconnectSockets / rooms.ServerSideEmit / rooms.ServerSideEmitWithAck
```

### 2.3 `Socket`、事件、二进制与断连原因

```go
io.OnConnection(func(sock *socketio.Socket) {
	sock.ID() / sock.EngineID() / sock.Namespace() / sock.Conn() / sock.Transport()
	sock.Handshake() // Headers, Query, Auth, RemoteAddr, Secure, XDomain, Time, URL, Issued, Request
	hs.DecodeAuth(&dst)
	sock.Connected() / sock.Disconnected() / sock.Context() / sock.Recovered()

	// 自定义数据（连接状态恢复开启时随会话持久化）
	sock.SetData("user", "alice") / sock.GetData("user") / sock.AllData()

	// 房间与断开
	sock.Join("r1", "r2") / sock.Leave("r1", "r2") / sock.Rooms() []string
	sock.Disconnect(closeTransport bool) // false 仅断该命名空间，true 断整个 Engine.IO 连接

	// 事件与中间件（Off* 不传回调时清空全部，传回调时仅移除指定单个回调；
	// "disconnect" / "disconnecting" / "error" 会路由至对应生命周期回调，对齐官方 socket.ts）
	sock.On("ev", fn) / sock.Once("ev", fn) / sock.Off("ev", fn...) / sock.Listeners("ev") / sock.ListenerCount("ev")
	sock.OnAny(fn) / sock.PrependAny(fn) / sock.OffAny(fn...) / sock.ListenersAny()
	sock.OnAnyOutgoing(fn) / sock.PrependAnyOutgoing(fn) / sock.OffAnyOutgoing(fn...) / sock.ListenersAnyOutgoing()
	sock.Use(EventMiddlewareFunc) / sock.OnError(fn)
	sock.OnDisconnecting(fn) / sock.OnDisconnectingWithError(fn) / sock.OnDisconnect(fn) / sock.OnDisconnectWithError(fn)
	// OnDisconnecting 执行期间 Connected() 仍为 true 且房间未清空，允许发送告别消息；Join/Leave/Disconnect 返回 ErrNotConnected

	// 发送与链式选项（返回不可变 *SocketEmitter）
	sock.Emit("msg", "hi", []byte{1, 2}) // []byte 与 socketio.Binary 自动编码为二进制附件
	sock.EmitWithAck(ctx, "ping", "hi") // 返回 (AckResult, error)
	sock.SendWithAck(ctx, "hi")         // 等价于 EmitWithAck(ctx, "message", "hi")
	sock.Local().Emit("ev")             // 发往当前 socket 自身（与官方 socket.local 一致）
	sock.To("room").Emit("ev", 1)       // 排除自身的房间广播
	sock.Volatile().Compress(false).Local().Timeout(time.Second).Emit("ev")
	sock.WithOptions(socketio.EmitOptions{Volatile: true, Local: true})
	sock.Broadcast() / sock.In(...) / sock.Except(...)
})
```

- **入站 `Event`**：`Name`、`Args []json.RawMessage`、`Binaries [][]byte`、`HasAck`、`AckID`；方法 `Decode(dst...)`、`ReconstructedArgs()`、`Binary(i)`、`Ack(args...)`（单次安全，重复调用为 no-op）。
- **出站 ACK `AckResult`**：`Args []json.RawMessage`、`Binaries [][]byte`；方法 `Decode(dst...)`、`ReconstructedArgs()`、`Binary(i)`。
- **拒绝连接**：在 `Namespace.Use` 中返回 `socketio.NewConnectError("Unauthorized", map[string]any{"code": 401})`，客户端收到结构化 `CONNECT_ERROR`。
- **断连原因 `DisconnectReason`**：`ReasonTransportClose` (`"transport close"`)、`ReasonTransportError` (`"transport error"`)、`ReasonForcedClose` (`"forced close"`)、`ReasonPingTimeout` (`"ping timeout"`)、`ReasonParseError` (`"parse error"`)、`ReasonServerShutdown` (`"server shutting down"`)、`ReasonForcedServerClose` (`"forced server close"`)、`ReasonClientNamespaceDisconn` (`"client namespace disconnect"`)、`ReasonServerNamespaceDisconn` (`"server namespace disconnect"`)。
- **保留事件名**：`IsReservedEvent(name)`（拒绝 `"connect"`、`"connect_error"`、`"disconnect"`、`"disconnecting"`、`"newListener"`、`"removeListener"`）与 `IsReservedServerSideEvent(name)`（拒绝 `"connection"`、`"new_namespace"`）。
- **压缩范围说明**：`.Compress(bool)` / `SendOptions.Compress` 控制 HTTP 长轮询的单消息 `gzip`/`deflate` 压缩；在基于 `github.com/coder/websocket` 的 WebSocket 连接上，`permessage-deflate` 由连接级 `Engine.PerMessageDeflate` 统一控制，不按单条消息开关。

### 2.4 `BroadcastOperator` 与 `RemoteSocket`

由 `Server` / `Namespace` / `Socket` 的 `To` / `In` / `Except` / `Local` / `Volatile` / `Compress` / `Timeout` / `Broadcast` 返回（每次链式调用返回新副本）：

```go
op := io.To("a").Except("bot").Local().Volatile().Compress(true).Timeout(time.Second)
op.Emit("ev", args...)
op.EmitWithAck(ctx, "ev", args...)   // 返回 ([]AckResult, error)，超时返回 (partial, ErrAckTimeout)
op.Send(args...) / op.Write(args...) / op.SendWithAck(ctx, args...) / op.WriteWithAck(ctx, args...)
op.SocketsJoin("r1") / op.SocketsLeave("r1") / op.DisconnectSockets(closeTransport bool)
remotes, err := op.FetchSockets(ctx) // 返回 []*RemoteSocket（本地活 *Socket + 集群远端快照）
```

`*RemoteSocket` 提供 `ID()`、`Handshake()`、`Rooms()`、`Data()`、`IsLocal()`、`LocalSocket()`、`Timeout(d)`、`Emit`、`Send`、`Write`、`EmitWithAck`、`SendWithAck`、`WriteWithAck`、`Join`、`Leave`、`Disconnect`。本地节点的 socket 绑定活 `*Socket`（`IsLocal() == true`，`LocalSocket() != nil`，房间/数据/事件/断开操作直接作用于本地实例）；远端集群节点返回快照并通过集群总线操作。

### 2.5 连接状态恢复（Connection State Recovery）

```go
io := socketio.NewServer(socketio.Config{
	ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
		Enabled:                  true,          // 默认 false
		MaxDisconnectionDuration: 2 * time.Minute,
		MaxBufferedPackets:       10_000,        // 恢复包缓冲上限，< 0 不限制
		SkipMiddlewares:          nil,           // nil 默认 true（恢复成功且连接打开时跳过连接中间件）
	},
})
```

- 服务端在 `CONNECT` 确认包中下发 `{"sid":"...","pid":"..."}`，在非 ACK 且非 `Volatile` 的 `EVENT`/`BINARY_EVENT` 末尾追加单调偏移。
- 可恢复断线（`transport close` / `transport error` / `ping timeout` / `forced close` / `server shutting down` / `forced server close`）会在清理房间前自动持久化 `sid`/`pid`/`rooms`/`data`；主动客户端 `41`、`Disconnect(false)` 与 `ReasonParseError` 不持久化。
- 客户端重连携带 `auth: { pid, offset }`（两者均须为字符串且 `offset` 命中已记录的包偏移，与官方 `socket.io` 一致）时自动恢复原 `sid`、`rooms`、`data` 并在 `CONNECT` 前补发漏包，`sock.Recovered()` 返回 `true`；恢复成功后消费删除 `pid` 防重放，若 `SkipMiddlewares: false` 且中间件拒绝则保留会话供后续重试。
- `Local().Emit()` 与 `sock.Local().Emit()` 仅向本节点投递、不跨节点广播，但会将偏移记入共享 `SessionStore`（与官方 `SessionAwareAdapter` 一致）；独立 Emitter 广播在各集群节点生成确定性唯一偏移，共享存储自动去重。
- 默认使用 `MemoryAdapter` 内存存储；配合 `redisadapter` 且开启 `EnableRecoveryStore: true` 可跨集群节点恢复。

### 2.6 通用集群适配器、`InMemoryClusterBus` 与 `ClusterEmitter`

核心包不引入 Redis 依赖，可直接用于单进程多节点或自定义消息总线：

```go
bus := socketio.NewInMemoryClusterBus()
defer bus.Close()

io := socketio.NewServer(socketio.Config{
	AdapterFactory: func(nsp *socketio.Namespace) socketio.Adapter {
		return socketio.NewClusterAdapterWithHeartbeat(nsp, bus, socketio.ClusterAdapterOptions{
			ServerID:          "node-1",
			HeartbeatInterval: 5 * time.Second,
			HeartbeatTimeout:  10 * time.Second,
			RequestTimeout:    5 * time.Second,
		})
	},
})

io.OnServerSideEvent("cfg:reload", func(ev socketio.ServerSideEvent) {
	var ver string
	_ = ev.Decode(&ver)
	if ev.HasAck {
		_ = ev.Ack("ok")
	}
})
_ = io.ServerSideEmit("cfg:reload", "v2")
replies, err := io.ServerSideEmitWithAck(ctx, "cfg:reload", "v2")
```

- **通用集群适配器**：`NewClusterAdapter`（无心跳轻量适配器，配合 `InMemoryClusterBus` 可通过 `PeerCounter` 自动感知对端数量）与 `NewClusterAdapterWithHeartbeat`（心跳节点发现 + 按需刷新空闲心跳 + 失联剔除）。
- **自定义总线**：实现 `ClusterMessageBus`（`ClusterPublisher` + `ClusterSubscriber`）即可接入任意消息中间件；若总线支持精确统计对端数量，可额外实现可选接口 `PeerCounter`（`PeerCount(nsp, excludeUID string) int`）。
- **通用独立 Emitter**：`socketio.NewClusterEmitter(pub EmitterPublisher)` 提供 `Of`、`Namespace`、`Emit`、`To`、`In`、`Except`、`Volatile`、`Compress`、`Timeout`、`SocketsJoin`、`SocketsLeave`、`DisconnectSockets`、`ServerSideEmit`。
- **自定义 Adapter / SessionStore**：实现 `Adapter` 接口可替换房间与广播后端；额外实现 `SessionStore` 与可选 `SessionConsumer`（`DeleteSession`）即可接入自定义分布式连接状态恢复存储。

---

## 3. `github.com/Stevenhwang/go-socketio/redisadapter`

基于 `github.com/redis/go-redis/v9` 的集群适配器与跨节点分布式恢复存储（面向纯 Go 集群）。

### 3.1 传输模式与 `Config`

```go
const (
	redisadapter.ModePubSub  // Redis PUBLISH / SUBSCRIBE（默认，适合单机/Sentinel）
	redisadapter.ModeStreams // Redis Streams XADD / XREAD（适合多分片 Cluster / 海量动态命名空间）
)

type Config struct {
	Mode                TransportMode                  // ModePubSub（默认）或 ModeStreams
	ChannelPrefix       string                         // 默认 "socket.io"（ModePubSub）
	StreamName          string                         // 默认 "socket.io"（ModeStreams）
	StreamMaxLen        int64                          // 默认 10000（XADD MAXLEN ~ N）
	XReadBlock          time.Duration                  // 默认 2s
	XReadCount          int64                          // 默认 100
	EnableRecoveryStore bool                           // 启用跨节点分布式连接状态恢复
	RecoveryKeyPrefix   string                         // 默认 "sio:rec"
	Cluster             socketio.ClusterAdapterOptions // 心跳与请求超时配置
}
```

### 3.2 构造与使用

```go
// 方式一：通过 AdapterFactory 配置所有静态/动态命名空间
io := socketio.NewServer(socketio.Config{
	AdapterFactory: redisadapter.NewAdapterFactory(pubClient, subClient, cfg),
})

// 方式二：直接为单个 Namespace 构造
ad := redisadapter.NewAdapter(nsp, pubClient, subClient, cfg)
defer ad.Close()
```

- **连接说明**：参数类型为 `redis.UniversalClient`（兼容单机 `*redis.Client`、Sentinel `*redis.FailoverClient` 与 `*redis.ClusterClient`）：
  - `ModeStreams`：`subClient` 可传 `nil`，复用 `pubClient`；点对点响应写入请求节点专属响应 Stream（`RedisStreamResponseKey`，自带 TTL 并在 `Unsubscribe`/`Close` 时清理），不污染广播 Stream。
  - `ModePubSub`：需独立订阅连接；若 `subClient` 为 `nil` 且 `pubClient` 是 `*redis.Client`，内部自动克隆专用订阅连接并在 `Close()` 时关闭；订阅通道断线时自动指数退避重连。若 `pubClient` 为非 `*redis.Client`（如 `*redis.ClusterClient`），必须显式传入 `subClient`。
- **跨节点恢复（`RecoveryStore`）**：同时设置 `socketio.Config.ConnectionStateRecovery.Enabled = true` 与 `redisadapter.Config.EnableRecoveryStore = true`。Redis key 自动带 `{<nsp>}` hash tag 规避 `CROSSSLOT`，通过 Lua 脚本原子去重并强制 `MaxBufferedPackets` 上限，保留 `Socket.Data` 的 Go 基础/二进制类型与纳秒级时间精度，`Local().Emit()` 的偏移同样记入共享 Redis 存储（与官方 `SessionAwareAdapter` 一致），恢复后 `DeleteSession` 删除 `pid` 防重放。也可通过 `redisadapter.NewRecoveryStore(client, nsp, keyPrefix)` 单独构造。

---

## 4. `github.com/Stevenhwang/go-socketio/redisemitter`

独立于 `*socketio.Server` 的 Redis Emitter，可在任意后台服务、定时任务或 HTTP 控制器中直接向集群推送事件，与 `redisadapter` 在 `ModePubSub` 和 `ModeStreams` 下完全互通（需保持 `Mode` 及 `ChannelPrefix` / `StreamName` 一致）。

```go
emitter := redisemitter.NewEmitter(rdb, redisemitter.Config{
	Mode:          redisemitter.ModePubSub, // 或 redisemitter.ModeStreams
	ChannelPrefix: "socket.io",             // 需与 redisadapter 一致
	StreamName:    "socket.io",             // 需与 redisadapter 一致（ModeStreams）
	StreamMaxLen:  10000,
})
```

所有网络写操作均接收 `context.Context` 并返回 `error`：

```go
emitter.Of("/chat")                                        // 切换命名空间（自动归一化）
emitter.Namespace() / emitter.Mode()                       // 查询当前命名空间与传输模式
emitter.Emit(ctx, "notice", "hi", []byte{1, 2})            // 全命名空间广播（支持二进制）
emitter.To("room1", "room2").Except("bot").Emit(ctx, "ev") // 房间定向广播（In 为 To 别名）
emitter.Volatile().Compress(true).Emit(ctx, "ev")
emitter.SocketsJoin(ctx, "vip")                            // 批量让匹配 socket 加入房间
emitter.In("room1").SocketsLeave(ctx, "vip")               // 批量让匹配 socket 离开房间
emitter.DisconnectSockets(ctx, false)                      // 批量断开匹配 socket
emitter.ServerSideEmit(ctx, "cache:reload", "v2")          // 向集群全部 Socket.IO 节点发送服务端事件（不支持 ACK）
```

---

## 5. 常见错误值速查

| 包 | 导出错误变量 |
| --- | --- |
| `engineio` | `ErrClosed`、`ErrInvalidPacket`、`ErrPayloadTooLarge`、`ErrTooManyChunks`、`ErrTransportClosed`、`ErrUpgradeTimeout`、`ErrDuplicateSID`、`ErrHTTPRequestTimeout`、`ErrInvalidContent` |
| `socketio` | `ErrReservedEvent`、`ErrAckTimeout`、`ErrSocketClosed`、`ErrNotConnected`、`ErrNoAckExpected`、`ErrInvalidPacket`、`ErrInvalidPayload`、`ErrTooManyAttachments`、`ErrMaxDepthExceeded`、`ErrUnsupported`、`ErrClusterTimeout` |
| `redisadapter` | `ErrNilRedisClient`、`ErrSubClientNeeded`、`ErrInvalidMode`、`ErrBusClosed` |
| `redisemitter` | `ErrNilRedisClient` |
