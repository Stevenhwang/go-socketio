# go-socketio

**English** | [简体中文](README.zh-CN.md)

Idiomatic Go (`net/http`) server-side implementation of **Engine.IO v4** (`EIO=4`) and **Socket.IO v5**, providing a native `http.Handler`, goroutine/channel concurrency, `context.Context`, `log/slog`, and pluggable clustering.

> **Protocol scope**: Supports **Engine.IO v4** (rejects `EIO=3`) and **Socket.IO v5** only. Verified against the official Engine.IO v4 (25/25) and Socket.IO v5 (32/32) protocol compliance test suites, as well as end-to-end interoperability tests with official `engine.io-client@6` and `socket.io-client@4`.

---

## Key Features

- **Engine.IO v4 (`github.com/Stevenhwang/go-socketio/engineio`)**
  - HTTP long-polling + WebSocket (direct WS handshake, automatic polling → WS upgrade, `DestroyUpgrade`, rejects `EIO=3`, dynamic `Path` / `SetPath`)
  - Heartbeat keep-alive (`PingInterval` / `PingTimeout`), HTTP `gzip`/`deflate` (including `x-gzip`) and per-message `Compress`, WebSocket `permessage-deflate`
  - Layered request pipeline: `Origin` syntax validation → `CORS` (`AllowOriginFunc` / `AllowPrivateNetwork` / `OptionsSuccessStatus`) → `HTTPMiddleware` (custom status codes & JSON bodies) → `RequestMiddleware` (`Use`, rejects with `400` / `code 3` `MIDDLEWARE_FAILURE`) → `CheckOrigin` / `AllowRequestWithContext` / `GenerateIDWithContext`
  - Sticky session cookies (with `Priority`), `InitialPacket`, response header hooks (`OnInitialHeaders` / `OnHeaders`), lifecycle callbacks (`OnOpen` / `OnError` / `OnPacketCreate` / `OnFlush` / `OnDrain`), protocol error codes `0..5`
- **Socket.IO v5 (`github.com/Stevenhwang/go-socketio/socketio`)**
  - Full v5 wire protocol and binary events/ACKs (`[]byte` and `socketio.Binary` auto-encoded, including structs and named `[]byte`)
  - Multiplexed namespaces: static `Of(name, onConn...)`, dynamic `OfRegExp(re, onConn...)` / `OfMatch(fn, onConn...)`, `ParentNamespace` cross-child broadcasting / `FetchSockets` / `AllSockets` / `ServerSideEmit`, automatic empty dynamic child namespace cleanup (global, parent, and per-child overrides)
  - Layered middleware: namespace auth `Use` (returns `ConnectError` with structured `Data`) and per-event middleware `Socket.Use` (errors routed to `Socket.OnError`)
  - Rooms & broadcasting: room lifecycle hooks (`OnCreateRoom` / `OnJoinRoom` / `OnLeaveRoom` / `OnDeleteRoom`), immutable chainable operators (`To`/`In`/`Except`/`Local`/`Volatile`/`Compress`/`Timeout`), `EmitWithAck`, `FetchSockets` (live local `*Socket` + remote cluster snapshots), reserved lifecycle event binding (`On("disconnect"/"disconnecting"/"error")`), and per-callback listener removal (`Off` / `OffAny` / `OffAnyOutgoing` / `OffConnection` / `OffNewNamespace`)
  - **Connection State Recovery**: `pid` + monotonic `offset` + missed packet replay + `MaxBufferedPackets` cap + restored rooms/data + `Socket.Recovered()` (`Local().Emit()` isolated from shared recovery store; standalone emitter broadcasts use deterministic deduplicated offsets across nodes)
  - **Generic cluster adapters & `serverSideEmit`**: `ClusterAdapter`, `ClusterAdapterWithHeartbeat` (official idle-deferred heartbeat refresh), `InMemoryClusterBus`, `ClusterEmitter`, `OnServerSideEvent` / `ServerSideEmit` / `ServerSideEmitWithAck`, `Bind`, and runtime configuration methods (`SetPath` propagates live to Engine.IO / `SetConnectTimeout` / `SetAdapter` / `SetCleanupEmptyChildNamespaces`)
- **Redis Clustering & Standalone Emitter**
  - `github.com/Stevenhwang/go-socketio/redisadapter`: `github.com/redis/go-redis/v9`-backed cluster adapter supporting both **`ModePubSub` (single-node / Sentinel)** and **`ModeStreams` (multi-shard Cluster / high-cardinality dynamic namespaces, with dedicated per-node response streams and TTL cleanup to avoid N² read amplification)**, plus distributed Connection State Recovery (`RecoveryStore` with `{hash_tag}` slot safety and atomic Lua deduplication)
  - `github.com/Stevenhwang/go-socketio/redisemitter`: standalone Redis Emitter requiring no `*socketio.Server`, supporting room broadcasts, bulk operations, binary events, `ServerSideEmit`, and missed-packet replay when recovery is enabled
- **Strict official alignment**: Execution flow, error codes, and lifecycle ordering match official `engine.io` v4 and `socket.io` v5, backed by automated goroutine-leak and execution-flow regression tests.

---

## Packages & Dependencies

| Package | Description | Direct Dependencies |
| --- | --- | --- |
| `github.com/Stevenhwang/go-socketio/engineio` | Engine.IO v4 server (`http.Handler`) | Go stdlib + `github.com/coder/websocket` |
| `github.com/Stevenhwang/go-socketio/socketio` | Socket.IO v5 server, rooms/broadcasts, recovery, generic cluster adapters | `github.com/Stevenhwang/go-socketio/engineio` (zero third-party deps) |
| `github.com/Stevenhwang/go-socketio/redisadapter` | Redis cluster adapter (`ModePubSub` & `ModeStreams`) and distributed `RecoveryStore` | `github.com/Stevenhwang/go-socketio/socketio` + `github.com/redis/go-redis/v9` |
| `github.com/Stevenhwang/go-socketio/redisemitter` | Standalone Redis Emitter (no `*socketio.Server` required) | `github.com/Stevenhwang/go-socketio/socketio` + `github.com/redis/go-redis/v9` |

- **Documentation**:
  - Overview & Quick Start: **`README.md`** (this file · [简体中文](README.zh-CN.md))
  - Integration, Middleware, Recovery & Cluster Guide: **[docs/guide.md](docs/guide.md)** ([简体中文](docs/guide.zh-CN.md))
  - Complete Go API Reference: **[docs/api.md](docs/api.md)** ([简体中文](docs/api.zh-CN.md))

---

## Quick Start

> **Requirements**: Go 1.26+. Pair on the frontend with official `socket.io-client@4.x` (for `socketio.Server`) or `engine.io-client@6.x` (for `engineio.Server`).

Create a new module and install the library:

```bash
mkdir myapp && cd myapp
go mod init example.com/myapp
go get github.com/Stevenhwang/go-socketio@latest
```

> For local development against an unpushed checkout, use `go mod edit -require=github.com/Stevenhwang/go-socketio@v0.0.0 -replace=github.com/Stevenhwang/go-socketio=/path/to/go-socketio`.

### 1. Minimal Socket.IO v5 Server (with Graceful Shutdown)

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

Matching JS client (`socket.io-client@4`):

```js
import { io } from "socket.io-client";

const socket = io("http://localhost:3000");
socket.on("welcome", (data) => console.log("connected:", data));
socket.on("chat", (from, text) => console.log(`[${from}] ${text}`));

socket.emit("chat", "hello from browser!");
const reply = await socket.emitWithAck("ping"); // "pong"
```

### 2. Mounting on Standard `http.ServeMux`

Both `socketio.Server` and `engineio.Server` implement `http.Handler`:

```go
mux := http.NewServeMux()
mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
})
mux.Handle("/socket.io/", io)
mux.Handle("/socket.io", io) // supports clients with addTrailingSlash: false without 301 redirects
_ = http.ListenAndServe(":3000", mux)
```

### 3. Auth Middleware, Binary Events & `EmitWithAck`

```go
io := socketio.NewServer(socketio.Config{
	// 1. HTTP middleware (runs after CORS; may write custom status codes and JSON bodies)
	HTTPMiddlewares: []engineio.HTTPMiddleware{
		func(w http.ResponseWriter, r *http.Request) bool {
			w.Header().Set("X-Powered-By", "go-socketio")
			return false // continue; return true to halt after writing the response
		},
	},
})

// 2. Socket.IO namespace connection auth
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
	// Send and receive binary payloads ([]byte and socketio.Binary are encoded automatically)
	sock.On("upload", func(ev socketio.Event) {
		if len(ev.Binaries) > 0 {
			_ = ev.Ack("received", len(ev.Binaries[0]))
		}
	})
	_ = sock.Emit("bin", []byte{0x01, 0x02, 0x03})

	// Server-initiated EmitWithAck (safe to call synchronously inside s.On handlers)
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

### 4. Connection State Recovery

```go
io := socketio.NewServer(socketio.Config{
	ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
		Enabled:                  true,          // enable recovery
		MaxDisconnectionDuration: 2 * time.Minute,
		MaxBufferedPackets:       10_000,        // max buffered recovery packets
		SkipMiddlewares:          nil,           // nil defaults to true; false runs middleware on recovery (with restored rooms/data)
	},
})

io.OnConnection(func(sock *socketio.Socket) {
	if sock.Recovered() {
		log.Printf("session recovered: sid=%s rooms=%v", sock.ID(), sock.Rooms())
	}
})
```

Official `socket.io-client@4` automatically sends `pid` and `offset` on reconnect to restore the original `sid`, rooms, and `socket.data`, and receive missed events emitted while disconnected.

### 5. In-Memory Cluster (No Redis) & `ServerSideEmit`

```go
ctx := context.Background()
bus := socketio.NewInMemoryClusterBus()
defer bus.Close()

// In a multi-node setup, share the same bus across servers with distinct ServerIDs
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
// ServerSideEmitWithAck collects replies from OTHER nodes in the cluster (empty slice on a single node)
replies, _ := io.ServerSideEmitWithAck(ctx, "cfg:reload", "v3")
```

### 6. Redis Multi-Node Cluster + Cross-Node Recovery + Standalone Emitter

```go
// Cluster nodes (run multiple instances on :3001, :3002; set ChannelPrefix for ModePubSub or StreamName for ModeStreams)
ctx := context.Background()
rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
io := socketio.NewServer(socketio.Config{
	AdapterFactory: redisadapter.NewAdapterFactory(rdb, nil, redisadapter.Config{
		Mode:                redisadapter.ModePubSub, // or redisadapter.ModeStreams
		ChannelPrefix:       "myapp:sio",             // used by ModePubSub
		StreamName:          "myapp:sio",             // used by ModeStreams
		EnableRecoveryStore: true,                    // cross-node recovery ({hash_tag} keys)
	}),
	ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{Enabled: true},
})

// Standalone service / background job (no *socketio.Server required; Mode and ChannelPrefix/StreamName must match)
emitter := redisemitter.NewEmitter(rdb, redisemitter.Config{
	Mode:          redisemitter.ModePubSub,
	ChannelPrefix: "myapp:sio",
	StreamName:    "myapp:sio",
})
_ = emitter.To("lobby").Emit(ctx, "notice", "hello all nodes")
_ = emitter.ServerSideEmit(ctx, "cache:reload", "v2")
```

---

## Redis Transport Mode Selection

| Scenario | Recommended Mode | Notes |
| --- | --- | --- |
| Single Redis / Redis Sentinel, standard workloads | `ModePubSub` (default) | In-memory fan-out, lowest latency, zero history retention, simplest ops |
| Multi-shard Redis Cluster, high-cardinality dynamic namespaces, short-jitter resume | `ModeStreams` | Slot-local keys avoid cluster-wide broadcast storms, shared connection pool, per-node response streams |

---

## Runnable Examples

| Directory | What It Demonstrates |
| --- | --- |
| `examples/standalone` | Standalone Socket.IO v5 server, text/binary echo (with ACKs), graceful shutdown |
| `examples/mux` | Mounting on standard `http.ServeMux` (with `/health` and `/socket.io/`) |
| `examples/chat` | Auth middleware (`ConnectError`), room chat, binary echo, and `/admin` namespace |
| `examples/features` | Dynamic `ParentNamespace` cross-child broadcast, Connection State Recovery (`MaxBufferedPackets`), room hooks, in-memory dual-node cluster + `ServerSideEmitWithAck` + standalone `ClusterEmitter`, request middleware |
| `examples/cluster_redis` | Redis multi-node cluster (`ModePubSub` & `ModeStreams`, cross-node recovery + `MaxBufferedPackets`, `ServerSideEmitWithAck`, `FetchSockets`) + standalone Redis Emitter |

### Run `examples/standalone`, `examples/mux`, and `examples/chat`

```bash
go run ./examples/standalone
go run ./examples/mux      # try curl http://127.0.0.1:3000/health
go run ./examples/chat     # supports auth: {user:"alice"} and /admin namespace with {role:"admin"}
```

### Run `examples/features` (No Redis Required)

```bash
go run ./examples/features -addr=:3000

# In another terminal, verify health, clustering, and serverSideEmit:
curl -s http://127.0.0.1:3000/health
curl -s -X POST http://127.0.0.1:3000/server-side-emit-ack
curl -s -X POST http://127.0.0.1:3000/emitter-broadcast
curl -s -X POST http://127.0.0.1:3000/emit-parent-rooms
```

### Run `examples/cluster_redis` (Requires Local Redis)

Ensure local Redis is running (default `127.0.0.1:6379`), then run in separate terminals:

```bash
# Terminal 1: start cluster node 1 (defaults to pubsub; pass -transport=streams for Redis Streams)
go run ./examples/cluster_redis -mode=server -addr=:3001 -node=node-1 -recovery=true

# Terminal 2: start cluster node 2
go run ./examples/cluster_redis -mode=server -addr=:3002 -node=node-2 -recovery=true

# Terminal 3: use the standalone Redis Emitter and HTTP endpoints
go run ./examples/cluster_redis -mode=emitter -event=notice -msg="hello cluster"
go run ./examples/cluster_redis -mode=emitter -server-side=true -event=cluster-notice -msg="reload config"
# If nodes were started with -transport=streams, pass -transport=streams to the emitter as well:
# go run ./examples/cluster_redis -mode=emitter -transport=streams -event=notice -msg="hello streams"
curl -s http://127.0.0.1:3001/health
curl -s -X POST http://127.0.0.1:3001/server-side-emit-ack
curl -s -X POST http://127.0.0.1:3001/broadcast -d '{"event":"notice","text":"hi from http"}'
```

---

## Build & Test

```bash
# Format check, static analysis, and build
gofmt -l .
go vet ./... && go build ./...

# Full Go race test suite (includes goroutine-leak stability, execution-flow order regressions, and ephemeral local redis-server tests)
go test -race -count=1 ./...
```

Official protocol compliance servers and real JS client interop scripts live in `test/compliance/` and `test/interop/`. See [docs/guide.md](docs/guide.md) and [docs/api.md](docs/api.md) for details.
