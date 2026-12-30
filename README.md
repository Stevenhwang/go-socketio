# go-socketio

**English** | [简体中文](README.zh-CN.md)

Idiomatic Go implementations of **Engine.IO v4** and **Socket.IO v5** servers, translated 1:1 from the official TypeScript sources, with optional Redis cluster transport and cross-node Connection State Recovery.

## Packages

| Package | Import Path | Description |
| --- | --- | --- |
| `engineio` | `github.com/Stevenhwang/go-socketio/engineio` | Engine.IO v4 server (HTTP long-polling, WebSocket, upgrade, binary/base64, CORS, cookies, gzip & `permessage-deflate`) |
| `socketio` | `github.com/Stevenhwang/go-socketio/socketio` | Socket.IO v5 server (namespaces, dynamic namespaces, middleware, rooms, broadcasting, bidirectional ACKs, binary packets, Connection State Recovery, pluggable adapters & cluster protocol) |
| `redisbus` | `github.com/Stevenhwang/go-socketio/redisbus` | Optional Redis-backed `ClusterBus` (standard Pub/Sub & Redis 7+ Sharded Pub/Sub) and `RedisSessionStore` for cross-node CSR |
| `interop` | `github.com/Stevenhwang/go-socketio/interop` | Official Engine.IO v4 / Socket.IO v5 protocol compliance suites and official JS client interoperability tests |

The core `engineio` and `socketio` packages import **only** [`github.com/coder/websocket`](https://github.com/coder/websocket). Redis support is isolated in the `redisbus` subpackage via [`github.com/redis/go-redis/v9`](https://github.com/redis/go-redis) in the same Go module: applications that only import `socketio` / `engineio` will not compile or link Redis code into their binary, though `go.mod` includes `go-redis` as a module-level dependency.

## Installation

```bash
# Core Engine.IO / Socket.IO server
go get github.com/Stevenhwang/go-socketio/socketio

# Redis-backed cluster bus and session store (same module)
go get github.com/Stevenhwang/go-socketio/redisbus
```

## Quick Start

### Engine.IO v4 Server

```go
package main

import (
	"log"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func main() {
	srv := engineio.NewServer(engineio.Config{
		Path:              "/engine.io",
		PingInterval:      25 * time.Second,
		PingTimeout:       20 * time.Second,
		MaxHTTPBufferSize: 1_000_000,
		CORS:              &engineio.CORSConfig{AllowOrigins: []string{"*"}},
	})
	defer srv.Close()

	srv.OnConnection = func(sock *engineio.Socket) {
		log.Printf("connected sid=%s transport=%s", sock.ID(), sock.TransportName())

		sock.SetOnMessage(func(msg engineio.Message) {
			if msg.IsBinary {
				sock.SendBinary(msg.Data)
			} else {
				sock.SendText("echo: " + string(msg.Data))
			}
		})
	}

	log.Println("listening on :3000")
	log.Fatal(srv.ListenAndServe(":3000"))
}
```

### Socket.IO v5 Server (Rooms, ACKs, Binary, CSR)

```go
package main

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	srv := socketio.NewServer(socketio.Config{
		ConnectionStateRecovery: socketio.RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 2 * time.Minute,
		},
	})
	defer srv.Close()

	srv.Use(func(s *socketio.Socket, next func(err error)) {
		if token, _ := s.Handshake().Auth["token"].(string); token != "secret" {
			next(socketio.ConnectError{
				Message: "unauthorized",
				Data:    map[string]any{"code": 401},
			})
			return
		}
		next(nil)
	})

	srv.OnConnection(func(s *socketio.Socket) {
		log.Printf("connected id=%s recovered=%v", s.ID(), s.Recovered())

		s.On("join", func(args []any, ack socketio.AckFunc) {
			if len(args) > 0 {
				if room, ok := args[0].(string); ok {
					_ = s.Join(room)
				}
			}
			if ack != nil {
				ack(s.Rooms())
			}
		})

		s.On("chat", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 2 {
				room, _ := args[0].(string)
				msg := args[1]
				_ = srv.To(room).Emit("chat", s.ID(), msg)
			}
			if ack != nil {
				ack("delivered")
			}
		})

		s.On("ping-peer", func(args []any, ack socketio.AckFunc) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = s.EmitWithAck(ctx, "client-confirm", args...)
			if ack != nil {
				ack("ok")
			}
		})
	})

	if err := srv.ListenAndServe(":3000"); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
```

### Multi-Node Cluster with Redis (`redisbus`)

```go
package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/Stevenhwang/go-socketio/redisbus"
	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/redis/go-redis/v9"
)

func main() {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
	defer rdb.Close()

	bus, err := redisbus.NewPubSubBus(rdb, redisbus.Options{
		ChannelPrefix: "myapp:socket.io",
		// Set ShardedPubSub: true on Redis 7.0+ Cluster deployments (SPUBLISH / SSUBSCRIBE).
		ShardedPubSub: false,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer bus.Close()

	store, err := redisbus.NewRedisSessionStore(rdb, redisbus.SessionStoreOptions{
		KeyPrefix:  "myapp:socketio",
		SessionTTL: 2 * time.Minute,
	})
	if err != nil {
		log.Fatal(err)
	}

	srv, err := socketio.NewServerWithError(socketio.Config{
		ConnectionStateRecovery: socketio.RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 2 * time.Minute,
		},
		Adapter: socketio.NewClusterAdapterFactoryWithSessionStore(
			bus,
			socketio.ClusterAdapterOptions{
				HeartbeatInterval: 5 * time.Second,
				HeartbeatTimeout:  10 * time.Second,
			},
			store,
		),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer srv.Close()

	// Cluster-wide server-side events across all Go nodes.
	srv.OnServerSideEvent("reload-config", func(args []any, ack socketio.AckFunc) {
		log.Printf("reloading config: %v", args)
		if ack != nil {
			ack("reloaded")
		}
	})

	_ = srv.To("lobby").Emit("server-online", os.Getenv("HOSTNAME"))

	log.Fatal(srv.ListenAndServe(":3000"))
}
```

#### Standalone Process Emitter (`ClusterEmitter`)

Background workers or microservices can broadcast events and mutate rooms across the cluster without starting an HTTP server:

```go
emitterBus, err := redisbus.NewPubSubBus(rdb, redisbus.Options{ChannelPrefix: "myapp:socket.io"})
if err != nil {
	log.Fatal(err)
}
defer emitterBus.Close()

emitter := socketio.NewClusterEmitter(emitterBus, "/")
_ = emitter.To("room-1").Emit("notification", map[string]any{"title": "Hello"})
_ = emitter.ServerSideEmit("reload-config", "v2")
```

### Sharing a Standard `net/http` Server (`http.ServeMux`)

Both `*engineio.Server` and `*socketio.Server` implement `http.Handler`, so they mount directly into Go's standard `http.ServeMux` (or any `http.Handler`-compatible router such as `chi` or `gin`):

```go
mux := http.NewServeMux()

mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
})

// Broadcast directly from regular HTTP REST handlers.
mux.HandleFunc("POST /api/notify", func(w http.ResponseWriter, r *http.Request) {
	_ = sio.To("lobby").Emit("alert", "hello from REST")
	w.WriteHeader(http.StatusAccepted)
})

// Register BOTH "/socket.io" and "/socket.io/" (with DisableTrailingSlash: true in socketio.Config)
// so clients can connect to either /socket.io or /socket.io/ without a ServeMux 301 redirect.
// With default DisableTrailingSlash: false, clients connect to /socket.io/ and mux.Handle("/socket.io/", sio) suffices.
mux.Handle("/socket.io", sio)
mux.Handle("/socket.io/", sio)

// Optional: mount under a custom prefix using http.StripPrefix:
//   Option 1 (with IgnorePath: true in socketio.Config):
//     mux.Handle("/ws/", http.StripPrefix("/ws", sio)) // accepts any stripped subpath
//   Option 2 (keeping default Path: "/socket.io"):
//     mux.Handle("/ws/", http.StripPrefix("/ws", sio)) // clients connect with { path: "/ws/socket.io" }

httpSrv := &http.Server{Addr: ":8080", Handler: mux}

// Coordinated graceful shutdown when managing your own *http.Server:
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
_ = sio.Shutdown(ctx)
_ = httpSrv.Shutdown(ctx)
```

If you need custom Engine.IO middleware or header hooks alongside `net/http`, bind an explicit `*engineio.Server` via `sio.Bind(eio)`:

```go
eio := engineio.NewServer(engineio.Config{Path: "/socket.io"})
eio.Use(func(w http.ResponseWriter, r *http.Request) error { /* custom HTTP check */ return nil })
sio.Bind(eio)
mux.Handle("/socket.io", eio)
mux.Handle("/socket.io/", eio)
```

## Features

### Engine.IO v4 (`engineio`)
- HTTP long-polling and WebSocket transports, seamless polling-to-WebSocket upgrade, `DisableUpgrades`, `tryAllTransports` (client-side compatible)
- Text and binary packets (`ArrayBuffer` / `Buffer` and base64 `b...` fallback), RS `0x1e` payload framing, `InitialPacket`
- Heartbeat (`PingInterval` / `PingTimeout`) with single-refresh semantics, orderly and forced close, `connectTimeout`
- Express `cors` v2.8.5-compatible CORS headers & `OPTIONS` preflight, wildcard subdomain origins (`https://*.example.com`), dynamic per-request `CORSConfig.AllowOriginFunc`, plus optional `CORS.EnforceOrigin` to reject disallowed origins on HTTP & WS upgrades against CSWSH; `CookieConfig` handshake cookies
- Reverse proxy awareness (`TrustedProxies` CIDR/IP whitelist, `TrustProxyHeaders`, `RemoteAddrFunc`) for accurate client IP and TLS status behind Nginx / Envoy / cloud load balancers
- HTTP long-polling `gzip` / `deflate` compression and RFC 7692 WebSocket `permessage-deflate`
- `MaxHTTPBufferSize` (HTTP `413` flush & WS RFC 6455 `1009` close code), `MaxConnections`, `MaxBufferedChunks`, `HTTPRequestBodyTimeout`, `ReadHeaderTimeout` / `IdleTimeout`, `IgnorePath` (for `http.StripPrefix`), `AllowRequest`, server middlewares
- Pluggable `Transport` interface (`TransportCallbackSetter` / `TransportSIDSetter`)

### Socket.IO v5 (`socketio`)
- Full Socket.IO v5 wire protocol (`0`..`6`), binary attachments (`BINARY_EVENT` / `BINARY_ACK`) including nested structs, slices, arrays, and maps, custom `Replacer` / `Reviver`, configurable decoder limits, runtime `SetParser`
- Static namespaces (`Of`), dynamic parent namespaces (`OfRegexp`, `OfFunc`, `OfFuncAsync`, `CleanupEmptyChildNamespaces`), `MaxNamespacesPerClient`, namespace & per-event middlewares, structured `ConnectError` with `.Data`
- Reverse proxy handshake support (`TrustedProxies`, `TrustProxyHeaders`, `RemoteAddrFunc`) and direct Engine.IO hook passthrough on `socketio.Config` (`AllowRequest`, `OnInitialHeaders`, `OnHeaders`, `OnConnectionError`, `OnFlush`, `OnDrain`, `GenerateID`)
- Rooms (`Join`, `Leave`, `Rooms`), `BroadcastOperator` (`To`, `In`, `Except`, `Compress`, `Volatile`, `Local`, `Timeout`), `FetchSockets` & `RemoteSocket`
- Bidirectional acknowledgements (`AckFunc`, `EmitWithAck`, `EmitWithAckArgs`, non-blocking `EmitWithAckCallback`, broadcast `EmitWithAck`), Go generics helpers (`EmitWithAckAs[T]`, `EmitWithAckArgsAs[T]`, `RemoteEmitWithAckAs[T]`, `RemoteEmitWithAckArgsAs[T]`, `BroadcastEmitWithAckAs[T]`, `ServerEmitWithAckAs[T]`, `SocketDataAs[T]`, `RemoteSocketDataAs[T]`), per-socket FIFO dispatch with deadlock-free in-handler `EmitWithAck`
- `ServerSideEmit` / `ServerSideEmitWithAck`, symmetric listener APIs (`On`, `Once`, `Off`, `PrependListener`, `PrependOnceListener`, `EventNames`, `OnAny`, `OnAnyOutgoing`, `Socket.Emitter()`, `Namespace.OnceConnection` / `OffConnection(fn)` / `ConnectionListenerCount`, `Server.OnceServerSideEvent` / `HasServerSideListeners` / `ConnectionListenerCount`), `ReadHeaderTimeout` / `IdleTimeout`, `IgnorePath`
- Connection State Recovery (`RecoveryConfig`, `SessionAwareAdapter`, `SkipMiddlewares`, bounded `MaxPacketsPerNamespace`) with automatic missed packet replay

### Cluster & Redis (`socketio` + `redisbus`)
- `ClusterAdapterWithHeartbeat`: node discovery (`INITIAL_HEARTBEAT` / `HEARTBEAT` / `ADAPTER_CLOSE` + expiry), cross-node broadcasting, `EmitWithAck`, `SocketsJoin` / `SocketsLeave` / `DisconnectSockets`, `FetchSockets`, `ServerSideEmit` / `ServerSideEmitWithAck`, configurable `ClusterAdapterOptions.Timeout`
- Standalone `ClusterEmitter` (no `socketio.Server` required) with `Emit`, `EmitWithAck`, `SocketsJoin`, `SocketsLeave`, `DisconnectSockets`, `FetchSocketsContext`, `ServerSideEmit`, and `ServerSideEmitWithAck`
- `InMemoryClusterBus` (zero-dependency, zero-value safe, per-subscriber FIFO async delivery) for tests and single-process multi-instance setups
- `redisbus.PubSubBus`: works with standalone Redis, Sentinel (`FailoverClient`), and Redis Cluster (`ClusterClient`) via a single `redis.UniversalClient`; supports RESP2 & RESP3, optional Redis 7.0+ Sharded Pub/Sub (`SPUBLISH` / `SSUBSCRIBE`) with slot-safe per-UID response channels, synchronous subscribe confirmation, FIFO delivery, exponential-backoff auto-reconnect, plus `Ping(ctx)` health check and `Stats()` snapshot
- `redisbus.RedisSessionStore`: cross-node Connection State Recovery backed by Redis, using namespace-scoped Redis Cluster hash tags, idempotent Lua packet storage, TTL coordination with `RecoveryConfig.MaxDisconnectionDuration`, `DeleteSession(ctx, nsp, pid)` & `ClearNamespace(ctx, nsp)` revocation/cleanup, `MaxPacketsPerNamespace` trimming, binary-safe session/packet encoding, `Ping(ctx)` health check, and `Stats()` counters (`PersistedSessions`, `RecordedPackets`, `RestoredSessions`, `DeletedSessions`, `EvictedPackets`, `Errors`)

## Intentional Scope Decisions

To keep the Go implementation clean, idiomatic, and free of Node.js-specific baggage, the following features are intentionally omitted:

- **Built-in TLS termination (`ListenAndServeTLS` / certificate management)**: in production Go deployments, TLS certificates are typically terminated at Nginx, Envoy, Ingress, or cloud load balancers (configure `TrustedProxies` / `TrustProxyHeaders` for accurate `Handshake().Address` and `Handshake().Secure`). Services requiring direct TLS can mount `engineio.Server` / `socketio.Server` (`http.Handler`) on a standard `http.Server` with custom `TLSConfig`.
- **Engine.IO WebTransport (HTTP/3 QUIC) & `allowEIO3` (Engine.IO v3 / Socket.IO v2 legacy mode)**: WebTransport requires external QUIC/HTTP3 dependencies outside the Go standard library, and this library focuses cleanly on Engine.IO v4 / Socket.IO v5 without EIO v3 legacy compatibility.
- **Engine.IO JSONP polling transport**: legacy cross-domain workaround superseded by standard CORS in modern browsers and Go clients.
- **Socket.IO `serveClient` static file hosting**: Go services typically serve static assets via `http.FileServer` or a CDN.
- **Node.js IPC cluster adapter (`NodeClusterAdapter`) & non-sticky `cluster-engine`**: Node.js is single-threaded and requires multi-process IPC to utilize multi-core CPUs; Go is natively multi-core concurrent and achieves high throughput in a single process using `MemoryAdapter`, scaling out horizontally across hosts via `ClusterAdapterWithHeartbeat` + `ClusterBus`.
- **Redis Streams mode (`StreamsBus`) & Node.js Redis MessagePack wire compatibility**: standalone Redis uses standard Pub/Sub and Redis Cluster uses Sharded Pub/Sub; cluster messages use self-consistent JSON + binary sentinel encoding across Go nodes and Go `ClusterEmitter`s.

## Official Interoperability & Testing

This repository includes four layers of verification in addition to unit and regression tests:

1. **Verbatim Official Protocol Compliance Suites** (`interop/protocol_suites_test.go`): runs the unmodified official Engine.IO v4 (`./socket.io/docs/engine.io-protocol/v4-test-suite`) and Socket.IO v5 (`./socket.io/docs/socket.io-protocol/v5-test-suite`) suites directly against Go servers.
2. **Official JS Client Interop** (`interop/`): runs official `engine.io-client@6.6.9` and `socket.io-client@4.8.4` against single-node Go servers and a 2-node Redis cluster (standard Pub/Sub, Sharded Pub/Sub, `ClusterEmitter`, and cross-node CSR).

```bash
# Run all unit, regression, and Redis integration tests with the race detector
go test -race ./...

# Run official protocol and JS client interoperability tests
npm --prefix interop/js install
go test -v -race ./interop/...

# Run static analysis
go vet ./...
```

If `node`, `interop/js/node_modules`, or `redis-server` / `REDIS_URL` are not present in a given environment, the corresponding integration/interop tests skip cleanly.

## Examples

Runnable examples live in [`examples/`](examples/README.md):
- [`examples/engineio`](examples/engineio/main.go) — Engine.IO v4 server
- [`examples/chat`](examples/chat/main.go) — Socket.IO v5 chat server with rooms, ACKs, binary, and CSR
- [`examples/http-server`](examples/http-server/main.go) — Sharing a standard `net/http` `http.ServeMux`, REST API, middleware, and graceful shutdown
- [`examples/redis-cluster`](examples/redis-cluster/main.go) — Multi-node Socket.IO v5 cluster + standalone `ClusterEmitter` backed by Redis

## License

MIT
