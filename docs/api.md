# Go API Reference

**English** | [简体中文](api.zh-CN.md)

Source-verified API reference (matching the codebase and `go doc`) for all four public packages in `go-socketio`. For integration and deployment guidance, see [guide.md](guide.md).

- `github.com/Stevenhwang/go-socketio/engineio` — Engine.IO v4 server
- `github.com/Stevenhwang/go-socketio/socketio` — Socket.IO v5 server, rooms/broadcasts, recovery, and generic cluster adapters
- `github.com/Stevenhwang/go-socketio/redisadapter` — Redis cluster adapter (`ModePubSub` & `ModeStreams`) and distributed Connection State Recovery
- `github.com/Stevenhwang/go-socketio/redisemitter` — Standalone Redis Emitter

---

## 1. `github.com/Stevenhwang/go-socketio/engineio`

Implements **Engine.IO v4** (`ProtocolVersion = 4`, rejects `EIO=3`) with HTTP long-polling, WebSocket direct connections and upgrades, heartbeats, CORS, cookies, and compression.

### 1.1 `Config` & Sub-Configs

Zero values apply safe protocol defaults. `0` selects the default value; negative timeout durations (`< 0`) clamp to `0` (immediate trigger, matching official `setTimeout(..., <0)`); negative size limits disable the limit:

| Field | Type | Default / Description |
| --- | --- | --- |
| `Path` | `string` | `"/engine.io"` |
| `AddTrailingSlash` | `*bool` | `nil` defaults to `true` (requires trailing slash e.g. `"/engine.io/"`; set `false` to accept `"/engine.io"` without trailing slash) |
| `DestroyUpgrade` | `*bool` | `nil` defaults to `true` (closes unmatched `Upgrade` connections on timeout) |
| `DestroyUpgradeTimeout` | `time.Duration` | `1s` |
| `PingInterval` | `time.Duration` | `25s` (`< 0` clamps to `0`, immediate trigger) |
| `PingTimeout` | `time.Duration` | `20s` (`< 0` clamps to `0`, immediate timeout) |
| `UpgradeTimeout` | `time.Duration` | `10s` (`< 0` clamps to `0`, immediate timeout) |
| `MaxHTTPBufferSize` | `int64` | `1_000_000` (`< 0` unlimited) |
| `MaxBufferedChunks` | `int` | `10_000` (`< 0` unlimited) |
| `HTTPRequestBodyTimeout` | `time.Duration` | `30s` (`< 0` clamps to `0`, immediate timeout) |
| `AllowUpgrades` | `*bool` | `nil` defaults to `true` |
| `Transports` | `[]TransportName` | defaults to `["polling", "websocket"]` |
| `DisableHTTPCompression` | `bool` | disables `gzip`/`deflate` compression on HTTP long-polling |
| `CompressionThreshold` | `int` | `0` defaults to `1024` bytes, `< 0` disables, `> 0` explicit threshold |
| `HTTPCompression` | `*HTTPCompressionConfig` | explicit `{Threshold, Level}` config (supports `Threshold: 0`) |
| `PerMessageDeflate` | `bool` | enables WebSocket `permessage-deflate` |
| `PerMessageDeflateOptions` | `*PerMessageDeflateConfig` | `{Threshold (default 1024), NoContextTakeover}` |
| `CORS` | `*CORSConfig` | `{AllowOrigins, AllowMethods, AllowHeaders, ExposeHeaders, AllowCredentials, MaxAge, OptionsSuccessStatus, AllowOriginFunc, AllowAnyOrigin, AllowPrivateNetwork}` |
| `Cookie` | `*CookieConfig` | `{Name, Path, Domain, MaxAge, Secure, HTTPOnly (*bool), SameSite, DisableSameSite, DisablePath, Expires, Partitioned, Priority}` |
| `CheckOrigin` | `func(*http.Request) bool` | custom Origin validator (applies to polling, OPTIONS, and WS upgrades) |
| `HTTPMiddlewares` | `[]HTTPMiddleware` | `func(w http.ResponseWriter, r *http.Request) bool`, runs after CORS; return `true` to halt |
| `AllowRequest` | `func(*http.Request) error` | handshake authorization hook |
| `AllowRequestWithContext` | `func(context.Context, *http.Request) error` | context-aware async handshake auth hook (canceled on request cancel or `Shutdown`) |
| `GenerateID` | `func(*http.Request) (string, error)` | custom `sid` generator |
| `GenerateIDWithContext` | `func(context.Context, *http.Request) (string, error)` | context-aware custom `sid` generator |
| `InitialPacket` | `string` | optional Engine.IO message packet sent immediately after `open` |
| `Logger` | `*slog.Logger` | structured logger |
| `OnConnectionError` | `func(*http.Request, *ProtocolError)` | handshake / protocol error hook |
| `OnInitialHeaders` / `OnHeaders` | `func(http.Header, *http.Request)` | response header hooks |

### 1.2 `Server` & `Socket`

```go
// Server (implements http.Handler)
eio := engineio.NewServer(engineio.Config{...})
eio.Path() string / eio.SetPath(p string)                          // query / dynamically switch route path
eio.Use(func(r *http.Request) error)                            // request middleware (polling & WS; 400 / code 3 MIDDLEWARE_FAILURE on error)
eio.UseHTTP(func(w http.ResponseWriter, r *http.Request) bool)  // HTTP middleware able to write response body
eio.RunHTTPMiddlewares(w, r) bool                               // manually run registered HTTPMiddlewares
eio.Context() context.Context                                   // canceled on Shutdown/Close (recreated on Reset)
eio.ListenAndServe(":3000") / eio.Serve(ln) / eio.Shutdown(ctx) / eio.Close() / eio.Reset()
eio.OnConnection(func(sock *engineio.Socket))                   // supports multiple listeners
eio.OnConnectionError(func(r *http.Request, err *engineio.ProtocolError))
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

### 1.3 Packets, States, Close Reasons & Codecs

- **Binary messages**: `Message{Data []byte, IsBinary bool}`; `SendOptions{Compress *bool, OnSent func(Transport)}` (`Compress` controls per-message HTTP long-polling compression; on WebSocket connections using `github.com/coder/websocket`, `permessage-deflate` is configured per connection rather than per frame).
- **Protocol packets**: `Packet{Type PacketType, Data []byte, IsBinary bool}`; `PacketType` values are `'0'` (`Open`), `'1'` (`Close`), `'2'` (`Ping`), `'3'` (`Pong`), `'4'` (`Message`), `'5'` (`Upgrade`), `'6'` (`Noop`).
- **Transport & ready states**: `TransportState` (`TransportOpen`/`TransportClosing`/`TransportClosed`), `ReadyState` (`StateOpening`/`StateOpen`/`StateClosing`/`StateClosed`).
- **Close reasons (`CloseReason`)**: `CloseReasonTransportClose` (`"transport close"`), `CloseReasonTransportError` (`"transport error"`), `CloseReasonForcedClose` (`"forced close"`), `CloseReasonPingTimeout` (`"ping timeout"`), `CloseReasonParseError` (`"parse error"`), `CloseReasonServerShutdown` (`"server shutting down"`).
- **Protocol error codes (`ErrorCode`)**: `0` (`ErrCodeUnknownTransport`), `1` (`ErrCodeUnknownSID`), `2` (`ErrCodeBadHandshakeMethod`), `3` (`ErrCodeBadRequest`), `4` (`ErrCodeForbidden`), `5` (`ErrCodeUnsupportedProtocolVersion`); `*ProtocolError{Code, Message, Status, Context}` constructed via `NewProtocolError` / `NewProtocolErrorWithContext`.
- **Codec helpers**: `EncodePacket`, `EncodePayload`, `DecodePacketText`, `DecodePacketBinary`, `DecodePayload`, `EncodeOpenPacket`, `TextPacket`, `BinaryPacket`.

---

## 2. `github.com/Stevenhwang/go-socketio/socketio`

Implements **Socket.IO v5** with built-in `"/"` namespace, multiplexed namespaces, rooms/broadcasting, Connection State Recovery, and generic cluster adapters.

### 2.1 `Config` & `Server`

```go
type Config struct {
	Path                        string                        // default "/socket.io" (normalizes leading "/")
	ConnectTimeout              time.Duration                 // default 45s (0 uses default 45s; < 0 or SetConnectTimeout(<=0) times out immediately)
	MaxHTTPBufferSize           int64                         // convenience shortcut for Engine.MaxHTTPBufferSize
	CORS                        *engineio.CORSConfig
	HTTPMiddlewares             []engineio.HTTPMiddleware     // forwarded to Engine
	Engine                      engineio.Config
	AdapterFactory              AdapterFactory                // func(*Namespace) Adapter, defaults to NewMemoryAdapter
	MaxAttachments              int                           // default 10
	MaxPayloadElements          int                           // default 100
	MaxBinaryDepth              int                           // default 100
	CleanupEmptyChildNamespaces bool                          // auto-remove empty dynamic child namespaces
	ConnectionStateRecovery     *ConnectionStateRecoveryConfig
	Logger                      *slog.Logger
}
```

Core `Server` methods (implements `http.Handler`):

- **Construction & lifecycle**: `NewServer(cfg)` / `NewServerWithError(cfg) (*Server, error)` (returns an error if default `"/"` adapter `Init()` fails; recommended for Redis/cluster setups) / `InitError() error` / `ListenAndServe(addr)` / `Serve(ln)` / `Shutdown(ctx)` (always closes all namespace adapters even if `ctx` is canceled/expired) / `Close()` / `HTTPServer()` / `Bind(eio *engineio.Server)` (call once before serving traffic; hot-rebinding while active connections exist is not supported) / `Engine() *engineio.Server`
- **Runtime config & middleware**: `Path()` / `SetPath(p)` (propagates live to Engine.IO) / `ConnectTimeout()` / `SetConnectTimeout(d)` / `Adapter()` / `SetAdapter(f) error` (rolls back and preserves existing working adapters if `Init()` fails) / `CleanupEmptyChildNamespaces()` / `SetCleanupEmptyChildNamespaces(v)` / `UseHTTP(mw)`
- **Namespaces**: `Of(name, onConn...)` / `OfRegExp(re, onConn...)` / `OfMatch(fn, onConn...)` / `OnNewNamespace(fn)` / `OffNewNamespace(fn...)` / `Namespaces()` / `Sockets()` / `AllSockets()`
- **Connection & room hooks**: `Use(mw)` / `OnConnection(fn)` / `OffConnection(fn...)` / `OnCreateRoom(fn)` / `OnDeleteRoom(fn)` / `OnJoinRoom(fn)` / `OnLeaveRoom(fn)`
- **Broadcast & cluster shortcuts**: `Emit` / `EmitWithAck` / `Send` / `Write` / `SendWithAck` / `WriteWithAck` / `To` / `In` / `Except` / `Local` / `Volatile` / `Compress` / `Timeout` / `SocketsJoin` / `SocketsLeave` / `DisconnectSockets` / `FetchSockets`
- **Server-side events**: `OnServerSideEvent(ev, fn)` / `OnceServerSideEvent(ev, fn)` / `OffServerSideEvent(ev)` / `ServerSideEmit(ev, args...)` / `ServerSideEmitWithAck(ctx, ev, args...)`
- **Recovery settings**: `RecoveryMaxDisconnectionDuration()` / `RecoveryMaxBufferedPackets()`

### 2.2 `Namespace` & Dynamic `ParentNamespace`

```go
nsp := io.Of("/chat")                           // normalizes leading "/"; "" -> "/"
nsp.Use(mw).OnConnection(fn).OffConnection(fn...) // chainable *Namespace
nsp.Name() / nsp.Server() / nsp.Adapter() / nsp.Sockets() / nsp.AllSockets() / nsp.Count()
nsp.SetCleanupEmpty(bool)                       // per-child cleanup override
nsp.OnCreateRoom / nsp.OnDeleteRoom / nsp.OnJoinRoom / nsp.OnLeaveRoom
nsp.Emit / nsp.EmitWithAck / nsp.Send / nsp.Write / nsp.To / nsp.In / nsp.Except / nsp.Local / nsp.Volatile / nsp.Compress / nsp.Timeout
nsp.SocketsJoin / nsp.SocketsLeave / nsp.DisconnectSockets / nsp.FetchSockets
nsp.OnServerSideEvent / nsp.OnceServerSideEvent / nsp.OffServerSideEvent
nsp.ServerSideEmit / nsp.ServerSideEmitWithAck

// Dynamic regexp / predicate parent namespace (cross-child broadcast, AllSockets, serverSideEmit; FetchSockets returns ErrParentFetchUnsupported matching official socket.io)
rooms := io.OfRegExp(regexp.MustCompile(`^/room-\d+$`), onConn) // or io.OfMatch(NamespaceMatcher, onConn)
rooms.Use(mw).OnConnection(fn).OffConnection(fn...).OnServerSideEvent(ev, fn).OnceServerSideEvent(ev, fn).OffServerSideEvent(ev).SetCleanupEmpty(true)
rooms.Children() []*Namespace / rooms.AllSockets() []string / rooms.FetchSockets(ctx) ([]*RemoteSocket, error) // ErrParentFetchUnsupported
rooms.Emit / rooms.EmitWithAck / rooms.Send / rooms.Write / rooms.SendWithAck / rooms.WriteWithAck
rooms.To / rooms.In / rooms.Except / rooms.Local / rooms.Volatile / rooms.Compress / rooms.Timeout
rooms.SocketsJoin / rooms.SocketsLeave / rooms.DisconnectSockets / rooms.ServerSideEmit / rooms.ServerSideEmitWithAck
```

### 2.3 `Socket`, Events, Binaries & Disconnect Reasons

```go
io.OnConnection(func(sock *socketio.Socket) {
	sock.ID() / sock.EngineID() / sock.Namespace() / sock.Conn() / sock.Transport()
	sock.Handshake() // Headers, Query, Auth, RemoteAddr, Secure, XDomain, Time, URL, Issued, Request
	hs.DecodeAuth(&dst)
	sock.Connected() / sock.Disconnected() / sock.Context() / sock.Recovered()

	// Per-socket data (persisted across Connection State Recovery when enabled)
	sock.SetData("user", "alice") / sock.GetData("user") / sock.AllData()

	// Rooms & disconnect
	sock.Join("r1", "r2") / sock.Leave("r1", "r2") / sock.Rooms() []string
	sock.Disconnect(closeTransport bool) // false closes namespace only; true closes Engine.IO session too

	// Events & middleware (Off* clears all when omitted, or removes matching callbacks;
	// "disconnect" / "disconnecting" / "error" route to lifecycle hooks matching official socket.ts)
	sock.On("ev", fn) / sock.Once("ev", fn) / sock.Off("ev", fn...) / sock.Listeners("ev") / sock.ListenerCount("ev")
	sock.OnAny(fn) / sock.PrependAny(fn) / sock.OffAny(fn...) / sock.ListenersAny()
	sock.OnAnyOutgoing(fn) / sock.PrependAnyOutgoing(fn) / sock.OffAnyOutgoing(fn...) / sock.ListenersAnyOutgoing()
	sock.Use(EventMiddlewareFunc) / sock.OnError(fn)
	sock.OnDisconnecting(fn) / sock.OnDisconnectingWithError(fn) / sock.OnDisconnect(fn) / sock.OnDisconnectWithError(fn)
	// During OnDisconnecting, Connected() remains true and rooms stay intact for goodbye emits; Join/Leave/Disconnect return ErrNotConnected

	// Emitting & chainable flags (immutable *SocketEmitter)
	sock.Emit("msg", "hi", []byte{1, 2}) // []byte and socketio.Binary auto-encode as binary attachments
	sock.EmitWithAck(ctx, "ping", "hi") // returns (AckResult, error)
	sock.SendWithAck(ctx, "hi")         // alias for EmitWithAck(ctx, "message", "hi")
	sock.Local().Emit("ev")             // targets this socket itself (matches official socket.local)
	sock.To("room").Emit("ev", 1)       // broadcasts to room excluding this socket
	sock.Volatile().Compress(false).Local().Timeout(time.Second).Emit("ev")
	sock.WithOptions(socketio.EmitOptions{Volatile: true, Local: true})
	sock.Broadcast() / sock.In(...) / sock.Except(...)
})
```

- **Inbound `Event`**: `Name`, `Args []json.RawMessage`, `Binaries [][]byte`, `HasAck`, `AckID`; methods `Decode(dst...)`, `ReconstructedArgs()`, `Binary(i)`, `Ack(args...)` (idempotent one-shot).
- **Outbound `AckResult`**: `Args []json.RawMessage`, `Binaries [][]byte`; methods `Decode(dst...)`, `ReconstructedArgs()`, `Binary(i)`.
- **Connection rejection**: return `socketio.NewConnectError("Unauthorized", map[string]any{"code": 401})` inside `Namespace.Use` to emit structured `CONNECT_ERROR`.
- **Disconnect reasons (`DisconnectReason`)**: `ReasonTransportClose` (`"transport close"`), `ReasonTransportError` (`"transport error"`), `ReasonForcedClose` (`"forced close"`), `ReasonPingTimeout` (`"ping timeout"`), `ReasonParseError` (`"parse error"`), `ReasonServerShutdown` (`"server shutting down"`), `ReasonForcedServerClose` (`"forced server close"`), `ReasonClientNamespaceDisconn` (`"client namespace disconnect"`), `ReasonServerNamespaceDisconn` (`"server namespace disconnect"`).
- **Reserved event names**: `IsReservedEvent(name)` (rejects `"connect"`, `"connect_error"`, `"disconnect"`, `"disconnecting"`, `"newListener"`, `"removeListener"`) and `IsReservedServerSideEvent(name)` (rejects `"connection"`, `"new_namespace"`).
- **Compression scope**: `.Compress(bool)` / `SendOptions.Compress` controls per-message HTTP long-polling compression (`gzip`/`deflate`). On WebSocket connections using `github.com/coder/websocket`, `permessage-deflate` compression is governed at the connection level via `Engine.PerMessageDeflate` rather than toggled per individual message.

### 2.4 `BroadcastOperator` & `RemoteSocket`

Returned by `To` / `In` / `Except` / `Local` / `Volatile` / `Compress` / `Timeout` / `Broadcast` on `Server`, `Namespace`, and `Socket` (immutable copies per call):

```go
op := io.To("a").Except("bot").Local().Volatile().Compress(true).Timeout(time.Second)
op.Emit("ev", args...)
op.EmitWithAck(ctx, "ev", args...)   // returns ([]AckResult, error); on timeout returns (partial, ErrAckTimeout)
op.Send(args...) / op.Write(args...) / op.SendWithAck(ctx, args...) / op.WriteWithAck(ctx, args...)
op.SocketsJoin("r1") / op.SocketsLeave("r1") / op.DisconnectSockets(closeTransport bool)
remotes, err := op.FetchSockets(ctx) // returns []*RemoteSocket (live local *Socket + remote cluster snapshots)
```

`*RemoteSocket` exposes `ID()`, `Handshake()`, `Rooms()`, `Data()`, `IsLocal()`, `LocalSocket()`, `Timeout(d)`, `Emit`, `Send`, `Write`, `EmitWithAck`, `SendWithAck`, `WriteWithAck`, `Join`, `Leave`, and `Disconnect`. Sockets on the local node bind to the live `*Socket` (`IsLocal() == true`, `LocalSocket() != nil`) so room, data, event, and disconnect actions act directly on the local instance; remote cluster nodes return snapshots operated through the cluster bus.

### 2.5 Connection State Recovery

```go
io := socketio.NewServer(socketio.Config{
	ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
		Enabled:                  true,          // default false
		MaxDisconnectionDuration: 2 * time.Minute,
		MaxBufferedPackets:       10_000,        // < 0 for unlimited
		SkipMiddlewares:          nil,           // nil defaults to true (skips namespace middleware on valid recovery)
	},
})
```

- The server sends `{"sid":"...","pid":"..."}` in `CONNECT` acks and appends a monotonic offset to every non-ACK, non-`Volatile` `EVENT`/`BINARY_EVENT`.
- Recoverable disconnects (`transport close`, `transport error`, `ping timeout`, `forced close`, `server shutting down`, `forced server close`) persist `sid`/`pid`/`rooms`/`data` before clearing rooms; client `41`, `Disconnect(false)`, and `ReasonParseError` are non-recoverable.
- Reconnecting clients passing `auth: { pid, offset }` (both strings, matching a recorded packet offset per official `socket.io`) restore their original `sid`, `rooms`, and `data`, receive missed packets before the `CONNECT` ack, and get `sock.Recovered() == true`. Upon completion `pid` is consumed and deleted; if `SkipMiddlewares: false` and middleware rejects, the session stays persisted for retry.
- `Local().Emit()` and `sock.Local().Emit()` deliver only to local sockets on this node without broadcasting to remote peers, while recording their offset in the shared `SessionStore` (matching official `SessionAwareAdapter`); standalone emitter broadcasts generate unique deterministic offsets across cluster nodes for atomic deduplication.
- Uses in-memory `MemoryAdapter` by default; pair with `redisadapter` and `EnableRecoveryStore: true` for cross-node cluster recovery.

### 2.6 Generic Cluster Adapters, `InMemoryClusterBus` & `ClusterEmitter`

The core `socketio` package has zero Redis dependencies and supports multi-node in-process clusters or custom message buses:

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

- **Generic cluster adapters**: `NewClusterAdapter` (lightweight, heartbeat-free; discovers peer count via `PeerCounter` on `InMemoryClusterBus`) and `NewClusterAdapterWithHeartbeat` (peer discovery, idle-deferred heartbeat refresh, dead-peer eviction).
- **Custom message bus**: implement `ClusterMessageBus` (`ClusterPublisher` + `ClusterSubscriber`) to integrate any message broker; optionally implement `PeerCounter` (`PeerCount(nsp, excludeUID string) int`) for exact peer counts.
- **Generic standalone emitter**: `socketio.NewClusterEmitter(pub EmitterPublisher)` provides `Of`, `Namespace`, `Emit`, `To`, `In`, `Except`, `Volatile`, `Compress`, `Timeout`, `SocketsJoin`, `SocketsLeave`, `DisconnectSockets`, and `ServerSideEmit`.
- **Custom `Adapter` / `SessionStore`**: implement `Adapter` to replace the room/broadcast backend; implement `SessionStore` and optional `SessionConsumer` (`DeleteSession`) for custom distributed recovery storage.

---

## 3. `github.com/Stevenhwang/go-socketio/redisadapter`

Redis cluster adapter and distributed recovery store backed by `github.com/redis/go-redis/v9` (pure-Go cluster stack).

### 3.1 Transport Modes & `Config`

```go
const (
	redisadapter.ModePubSub  // Redis PUBLISH / SUBSCRIBE (default; single-node / Sentinel)
	redisadapter.ModeStreams // Redis Streams XADD / XREAD (multi-shard Cluster / high-cardinality dynamic namespaces)
)

type Config struct {
	Mode                TransportMode                  // ModePubSub (default) or ModeStreams
	ChannelPrefix       string                         // default "socket.io" (ModePubSub)
	StreamName          string                         // default "socket.io" (ModeStreams)
	StreamMaxLen        int64                          // default 10000 (XADD MAXLEN ~ N)
	XReadBlock          time.Duration                  // default 2s
	XReadCount          int64                          // default 100
	EnableRecoveryStore bool                           // enables distributed Redis Connection State Recovery
	RecoveryKeyPrefix   string                         // default "sio:rec"
	Cluster             socketio.ClusterAdapterOptions // heartbeat and request timeout settings
}
```

### 3.2 Construction & Usage

```go
// Option 1: configure all static and dynamic namespaces via AdapterFactory
io := socketio.NewServer(socketio.Config{
	AdapterFactory: redisadapter.NewAdapterFactory(pubClient, subClient, cfg),
})

// Option 2: construct directly for a single Namespace
ad := redisadapter.NewAdapter(nsp, pubClient, subClient, cfg)
defer ad.Close()
```

- **Connection rules**: accepts `redis.UniversalClient` (`*redis.Client`, `*redis.FailoverClient`, `*redis.ClusterClient`):
  - `ModeStreams`: `subClient` may be `nil` (reuses `pubClient`); targeted responses are written to a per-requester response stream (`RedisStreamResponseKey`) with TTL and cleaned up on `Unsubscribe`/`Close`.
  - `ModePubSub`: requires a dedicated subscription connection. If `subClient == nil` and `pubClient` is a `*redis.Client`, a dedicated connection is cloned automatically and closed in `Close()`. Broken Pub/Sub connections reconnect with exponential backoff. For non-`*redis.Client` clients (e.g. `*redis.ClusterClient`), `subClient` must be explicitly supplied.
- **Cross-node recovery (`RecoveryStore`)**: enable both `socketio.Config.ConnectionStateRecovery.Enabled = true` and `redisadapter.Config.EnableRecoveryStore = true`. Redis keys automatically include a `{<nsp>}` hash tag to avoid `CROSSSLOT` errors, Lua scripts deduplicate offsets atomically and enforce `MaxBufferedPackets`, `Socket.Data` preserves Go scalar/binary types with nanosecond timestamps, `Local().Emit()` records its offset in the shared Redis store (matching official `SessionAwareAdapter`), and `DeleteSession` consumes `pid` after recovery. You can also construct a store directly via `redisadapter.NewRecoveryStore(client, nsp, keyPrefix)`.

---

## 4. `github.com/Stevenhwang/go-socketio/redisemitter`

Standalone Redis Emitter independent of `*socketio.Server`, usable from background workers, cron jobs, or HTTP handlers. Fully interoperable with `redisadapter` in both `ModePubSub` and `ModeStreams` (with matching `Mode` and `ChannelPrefix` / `StreamName`).

```go
emitter := redisemitter.NewEmitter(rdb, redisemitter.Config{
	Mode:          redisemitter.ModePubSub, // or redisemitter.ModeStreams
	ChannelPrefix: "socket.io",             // must match redisadapter
	StreamName:    "socket.io",             // must match redisadapter (ModeStreams)
	StreamMaxLen:  10000,
})
```

All network publishing methods accept `context.Context` and return `error`:

```go
emitter.Of("/chat")                                        // switch namespace (normalized automatically)
emitter.Namespace() / emitter.Mode()                       // inspect target namespace and transport mode
emitter.Emit(ctx, "notice", "hi", []byte{1, 2})            // namespace-wide broadcast (binary supported)
emitter.To("room1", "room2").Except("bot").Emit(ctx, "ev") // room-targeted broadcast (In is an alias for To)
emitter.Volatile().Compress(true).Emit(ctx, "ev")
emitter.SocketsJoin(ctx, "vip")                            // add matching sockets to rooms
emitter.In("room1").SocketsLeave(ctx, "vip")               // remove matching sockets from rooms
emitter.DisconnectSockets(ctx, false)                      // disconnect matching sockets
emitter.ServerSideEmit(ctx, "cache:reload", "v2")          // server-to-server event to all Socket.IO nodes (no ACKs)
```

---

## 5. Exported Error Values

| Package | Exported Errors |
| --- | --- |
| `engineio` | `ErrClosed`, `ErrInvalidPacket`, `ErrPayloadTooLarge`, `ErrTooManyChunks`, `ErrTransportClosed`, `ErrUpgradeTimeout`, `ErrDuplicateSID`, `ErrHTTPRequestTimeout`, `ErrInvalidContent` |
| `socketio` | `ErrReservedEvent`, `ErrAckTimeout`, `ErrSocketClosed`, `ErrNotConnected`, `ErrNoAckExpected`, `ErrInvalidPacket`, `ErrInvalidPayload`, `ErrTooManyAttachments`, `ErrMaxDepthExceeded`, `ErrUnsupported`, `ErrClusterTimeout` |
| `redisadapter` | `ErrNilRedisClient`, `ErrSubClientNeeded`, `ErrInvalidMode`, `ErrBusClosed` |
| `redisemitter` | `ErrNilRedisClient` |
