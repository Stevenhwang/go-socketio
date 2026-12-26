# Integration & Deployment Guide

**English** | [简体中文](guide.zh-CN.md)

This guide covers integrating `go-socketio` into production Go applications: client compatibility, layered authentication, concurrency model, Connection State Recovery, Redis cluster topologies, and FAQ. For exact types and method signatures, see [api.md](api.md).

---

## 1. Client Compatibility & Frontend Integration

`go-socketio` implements **Engine.IO v4** (`EIO=4`, rejects `EIO=3`) and **Socket.IO v5** exclusively.

### 1.1 Compatible Client Versions

| Server Package | Recommended JS Client | Capabilities |
| --- | --- | --- |
| `github.com/Stevenhwang/go-socketio/socketio` | `socket.io-client@4.x` | Long-polling, direct WS, upgrade, auth, binary events/ACKs, Connection State Recovery |
| `github.com/Stevenhwang/go-socketio/engineio` | `engine.io-client@6.x` | Long-polling, direct WS, `forceBase64`, and transport upgrade |

Install the server package:

```bash
go get github.com/Stevenhwang/go-socketio@latest
```

### 1.2 Frontend Connection Example (`socket.io-client@4`)

```js
import { io } from "socket.io-client";

const socket = io("https://api.example.com", {
  path: "/socket.io",                  // must match server Config.Path
  auth: { token: "jwt-token-here" },   // read on server via sock.Handshake().DecodeAuth(&dst)
  transports: ["polling", "websocket"], // defaults to polling -> WS upgrade; or use ["websocket"]
});

socket.on("connect", () => {
  console.log("sid:", socket.id, "recovered:", socket.recovered);
});

socket.on("connect_error", (err) => {
  // matches server ConnectError: err.message and structured err.data
  console.error(err.message, err.data);
});

// Binary emit (triggers Socket.IO v5 BINARY_EVENT / BINARY_ACK);
// callback receives all multi-arg ACKs; await emitWithAck(...) resolves only the first ACK arg
socket.emit("file", new Uint8Array([1, 2, 3]), (status, size) => console.log(status, size));
const firstArg = await socket.emitWithAck("ping");
```

> **Custom paths**: If you customize `Config.Path` (for example `Path: "/ws"`), the server normalizes a leading `/` and the frontend must pass the matching `path: "/ws"`. You can also call `io.SetPath("/ws")` at runtime to update both the Socket.IO and underlying Engine.IO routing immediately.

---

## 2. Four-Layer Middleware & Auth Execution Order

Every incoming HTTP / WebSocket connection request executes in this exact order:

```text
Path match (PathMatches)
  → 1. Origin syntax validation (control chars rejected with 400 INVALID_ORIGIN)
  → 2. CORS response headers & OPTIONS preflight handling
  → 3. Engine.IO HTTPMiddleware (may write custom status/headers/JSON; return true to halt)
  → 4. Engine.IO RequestMiddleware (Server.Use; non-nil error returns 400 Bad Request / code 3 MIDDLEWARE_FAILURE)
  → 5. Engine.IO verify (Transport, CheckOrigin, SID, EIO=4, AllowRequestWithContext / GenerateIDWithContext)
  → 6. Socket.IO Namespace.Use (connection auth; ConnectError emits 44{message, data} CONNECT_ERROR)
  → 7. Socket.IO OnConnection established
  → 8. Socket.IO Socket.Use (runs on every inbound event; error routes to Socket.OnError)
```

### 2.1 When to Use Each Layer

1. **`HTTPMiddleware` (`engineio.Config.HTTPMiddlewares` / `Server.UseHTTP` / `socketio.Config.HTTPMiddlewares` / `socketio.Server.UseHTTP`)**
   - Best for: IP allowlists, rate limiting (429), security headers, intercepting `/socket.io/*` with custom JSON responses.
   - Runs after CORS headers are applied, so browsers can read custom 401/403 response bodies on cross-origin requests.
2. **`RequestMiddleware` (`engineio.Server.Use`) & `AllowRequestWithContext` / `GenerateIDWithContext`**
   - Best for: transport-level handshake gating and async Redis/DB validation or custom `sid` generation using `context.Context` (automatically canceled on `Server.Shutdown`).
3. **`Namespace.Use` (`socketio.Server.Use` / `Namespace.Use`)**
   - Best for: application-level connection auth (JWT, cookies, room permissions). Returning `*socketio.ConnectError` carries structured `Data` (e.g. `{"code": 401}`) accessible on the frontend via `err.data`.
4. **`Socket.Use` (`Socket.Use`)**
   - Best for: per-event payload validation and per-event rate limiting. Returning an `error` aborts the event callback and fires `Socket.OnError`.

---

## 3. Concurrency Model & Graceful Shutdown

### 3.1 Event Ordering & `EmitWithAck`

- Each `Socket` has an on-demand FIFO event queue: **inbound `EVENT` and `BINARY_EVENT` packets from the same client execute strictly in order**.
- Inbound `ACK` / `BINARY_ACK` packets are dispatched inline, so **calling `sock.EmitWithAck(...)` or `sock.Local().EmitWithAck(...)` synchronously inside `s.On(...)` handlers is safe and deadlock-free**.
- During `OnDisconnecting`, `sock.Connected()` remains `true` while rooms are still intact, allowing `sock.Emit("goodbye", reason)` notifications (delivered on client-initiated disconnects or transport drops; on server-initiated `Disconnect(false)`, `41` is sent first per official semantics). Calling `Join` / `Leave` / `Disconnect` during `OnDisconnecting` returns `ErrNotConnected` to prevent re-entrancy.
- Broadcasting, room operations, and `SetData` / `GetData` are concurrency-safe and may be called from any goroutine (e.g. background workers or HTTP handlers).
- **Compression note**: `.Compress(bool)` controls per-message `gzip`/`deflate` compression on HTTP long-polling. On WebSocket connections using `github.com/coder/websocket`, `permessage-deflate` is configured at the connection level (`Engine.PerMessageDeflate`) and cannot be disabled per individual frame.

### 3.2 Graceful Shutdown (`Shutdown`)

Recommended graceful shutdown on OS signals:

```go
ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
defer stop()

// ... start HTTP server or ListenAndServe ...
<-ctx.Done()

shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if err := io.Shutdown(shutdownCtx); err != nil {
    log.Printf("shutdown error: %v", err)
}
```

`socketio.Server.Shutdown(ctx)` disconnects active Socket.IO connections with `ReasonServerShutdown`, closes all namespace adapters, **shuts down the underlying Engine.IO sessions first** (immediately releasing hijacked WebSocket and long-polling connections), and finally shuts down any internally owned `http.Server` so active connections exit cleanly without timing out.

---

## 4. Connection State Recovery in Practice

### 4.1 How It Works

When `Config.ConnectionStateRecovery.Enabled = true`:

1. The server includes `{"sid":"...","pid":"..."}` in the `CONNECT` ack and appends a monotonic `offset` to every non-ACK, non-`Volatile` `EVENT`;
2. On a **recoverable disconnect** (`transport close`, `transport error`, `ping timeout`, etc.), the server persists `sid`, `pid`, rooms, and `socket.Data` before clearing rooms;
3. Client-initiated `41` (DISCONNECT), server `sock.Disconnect(false)`, and protocol errors (`ReasonParseError`) are non-recoverable and do **not** persist a session;
4. Official `socket.io-client@4` automatically sends `{ pid, offset }` in `auth` on reconnect: the server restores the original `sid`, rooms, and `data`, replays missed events strictly before the `CONNECT` ack, and sets `sock.Recovered() == true`;
5. If `SkipMiddlewares` is explicitly set to `false`, recovered connections still run `Namespace.Use` middleware (observing restored `sock.Rooms()` and `sock.AllData()`). If middleware rejects with a `ConnectError`, the persisted session is preserved for retry. Once recovery succeeds, `pid` is consumed and deleted to prevent replay.

### 4.2 Configuration Recommendations

- **Single node**: Built-in `MemoryAdapter` works out of the box.
- **Multi-node cluster**: Enable **both** `socketio.Config.ConnectionStateRecovery.Enabled = true` and `redisadapter.Config.EnableRecoveryStore = true` so a client disconnecting from Node 1 and reconnecting to Node 2 recovers its session and receives missed events emitted from any node or standalone `redisemitter` (standalone emitter broadcasts use unique deterministic offsets across cluster nodes and are deduplicated atomically in Redis).
- **`Local().Emit()` delivery vs. recovery**: `Local().Emit()` and `sock.Local().Emit()` deliver only to sockets on the local node without broadcasting to remote peers, while recording their offset in the shared `RecoveryStore` (matching official `SessionAwareAdapter`) so reconnects to any node can recover cleanly.
- **Capacity limits**: For high-throughput broadcasts, configure `MaxBufferedPackets` (default `10_000`) and `MaxDisconnectionDuration` (default `2m`) to bound memory and Redis usage.

---

## 5. Redis Cluster Deployment & Mode Selection

> **Scope note**: `redisadapter` and `redisemitter` are designed for pure-Go stacks and are fully wire-compatible with each other; they do not implement Node.js `@socket.io/redis-streams-*` cross-language wire compatibility.

### 5.1 `ModePubSub` vs `ModeStreams`

| Scenario | Recommended Mode | Why |
| --- | --- | --- |
| Single Redis / Redis Sentinel, standard workloads | `ModePubSub` (default) | Lowest push latency, zero history retention, minimal Redis overhead |
| Multi-shard Redis Cluster, high-cardinality dynamic namespaces, short-jitter resume | `ModeStreams` | Slot-local stream keys avoid cluster-wide broadcast storms, shared connection pool across namespaces, dedicated per-node response streams avoid N² read amplification |

### 5.2 Connecting Different Redis Topologies

#### Standalone Redis (Simplest)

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

- For `ModePubSub` with `subClient == nil`, if `pubClient` is a `*redis.Client`, a dedicated Pub/Sub connection is cloned automatically and closed in `Close()`.
- For `ModeStreams`, `subClient` can be `nil`; all commands share `rdb`.

#### Redis Sentinel

```go
rdb := redis.NewFailoverClient(&redis.FailoverOptions{
	MasterName:    "mymaster",
	SentinelAddrs: []string{"127.0.0.1:26379"},
})
// Pass a dedicated subClient for ModePubSub; nil is fine for ModeStreams
sub := redis.NewFailoverClient(&redis.FailoverOptions{
	MasterName:    "mymaster",
	SentinelAddrs: []string{"127.0.0.1:26379"},
})
adapterFac := redisadapter.NewAdapterFactory(rdb, sub, redisadapter.Config{
	Mode:                redisadapter.ModePubSub,
	EnableRecoveryStore: true,
})
```

#### Redis Cluster (Multi-Shard)

- **Use `ModeStreams`** (`subClient: nil`):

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

> Note: When `EnableRecoveryStore: true`, `RecoveryStore` automatically adds a `{<nsp>}` hash tag to all keys for a namespace (e.g. `sio:rec:{/chat}:sess:<pid>`) so Lua scripts and pipelines never hit `CROSSSLOT` errors.
> If you use `ModePubSub` on `*redis.ClusterClient`, you must supply a non-nil `subClient` (otherwise `ErrSubClientNeeded` is returned), and standard `PUBLISH` fans out across cluster shards.

### 5.3 Standalone `redisemitter` Integration Rules

- `Mode`, `ChannelPrefix` (for `ModePubSub`), or `StreamName` (for `ModeStreams`) must **match** the server's `redisadapter.Config` exactly.
- Supports all publishing operations (`Emit` / `SocketsJoin` / `SocketsLeave` / `DisconnectSockets` / `ServerSideEmit`, including binary payloads). In accordance with official semantics, standalone emitters do not support ACKs. When recovery is enabled, non-`Volatile` emitter broadcasts support cross-node missed-packet replay with automatic deduplication; in `ModeStreams`, per-node response streams carry a TTL and are cleaned up on unsubscribe/close.

```go
emitter := redisemitter.NewEmitter(rdb, redisemitter.Config{
	Mode:          redisemitter.ModeStreams, // or redisemitter.ModePubSub
	ChannelPrefix: "socket.io",              // matches server ModePubSub
	StreamName:    "myapp:sio",              // matches server ModeStreams
	StreamMaxLen:  10_000,
})
_ = emitter.To("lobby").Emit(ctx, "notice", "hello cluster")
_ = emitter.ServerSideEmit(ctx, "cache:reload", "v2")
```

---

## 6. FAQ & Troubleshooting

1. **Clients get `301 Moved Permanently` or `404` when mounted on `http.ServeMux`**
   - `engineio` defaults to `AddTrailingSlash = true` (matching `/socket.io/`). Register both `mux.Handle("/socket.io/", io)` and `mux.Handle("/socket.io", io)` (or configure `addTrailingSlash: false` on the client) to avoid redirects.
2. **Browser CORS blocks requests or hides error details**
   - Configure `Config.CORS` (e.g. `AllowOrigins` or `AllowOriginFunc`). The server writes CORS headers before `HTTPMiddleware` and `RequestMiddleware` rejections. If `CheckOrigin` is also set, keep it consistent with `AllowOrigins`.
3. **How do I serve the frontend client bundle (e.g. `/socket.io/socket.io.js`)?**
   - This library focuses strictly on the protocol server and does not embed static client serving or a Brotli dependency. Serve your frontend bundle via standard `http.ServeFile` or behind Nginx / CDN:
     ```go
     mux := http.NewServeMux()
     mux.HandleFunc("/socket.io/socket.io.js", func(w http.ResponseWriter, r *http.Request) {
         http.ServeFile(w, r, "./static/socket.io.js")
     })
     mux.Handle("/socket.io/", io)
     mux.Handle("/socket.io", io)
     ```
4. **Cross-node Connection State Recovery is not triggering**
   - Verify that **both** `socketio.Config.ConnectionStateRecovery.Enabled = true` and `redisadapter.Config.EnableRecoveryStore = true` are set, and that `RecoveryKeyPrefix` matches across all server nodes and `redisemitter`.
5. **How do I plug in a custom logger?**
   - Pass a standard `*slog.Logger` to `socketio.Config.Logger` or `engineio.Config.Logger`.
