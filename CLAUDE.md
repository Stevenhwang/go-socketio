# CLAUDE.md

Guidance for Claude Code working in `github.com/Stevenhwang/go-socketio`.

## Project Goal & Architecture

Idiomatic Go 1:1 server-side reimplementation of **Engine.IO v4** and **Socket.IO v5**, plus optional Redis cluster transport and cross-node Connection State Recovery (CSR).

### Package Layout

- `engineio/` — Engine.IO v4 server (HTTP long-polling, WebSocket, upgrade, binary/base64, CORS/cookies, gzip/deflate, `permessage-deflate`, `net/http.Handler`). Imports only `github.com/coder/websocket`.
- `socketio/` — Socket.IO v5 server (namespaces, dynamic parent namespaces, middleware, rooms, broadcasting, bidirectional ACKs, binary attachments, CSR, pluggable adapters, cluster protocol, `ClusterEmitter`). Imports only `engineio`.
- `redisbus/` — Optional Redis `ClusterBus` (standard Pub/Sub + Redis 7+ Sharded Pub/Sub) and `RedisSessionStore` for cross-node CSR, backed by `github.com/redis/go-redis/v9`. Same Go module as `engineio` and `socketio`.
- `interop/` — Verbatim official Engine.IO v4 & Socket.IO v5 protocol compliance suites and real official JS client interoperability tests (`engine.io-client@6.6.9`, `socket.io-client@4.8.4`, single-node & 2-node Redis cluster, `net/http` integration).
- `examples/` — Runnable examples (`engineio`, `chat`, `http-server`, `redis-cluster`).

## Mandatory Rules & Boundaries

1. **Do NOT modify `./socket.io/`**: The `./socket.io/` directory (git-ignored) contains the unmodified official TypeScript sources for reference and official protocol test suites. Clone it when absent (`git clone --depth 1 https://github.com/socketio/socket.io.git socket.io`).
2. **Explicitly omitted features (do NOT add unless the user changes scope)**:
   - Engine.IO JSONP polling transport
   - Socket.IO `serveClient` static file hosting
   - Node.js `NodeClusterAdapter` / `cluster-engine` IPC adapter
   - Redis Streams (`StreamsBus`)
   - Wire-format compatibility with Node.js `@socket.io/redis-adapter` MessagePack (`redisbus` is strictly for Go-to-Go cluster interop using internal JSON + binary sentinel encoding)
   - Full Go Engine.IO/Socket.IO client packages (server-side focus)
3. **Go concurrency & race safety**: Official JS/TS sources are single-threaded; every Go change must be strictly race-free under `go test -race`.
4. **Idiomatic Go & zero diagnostics**: Follow Go 1.26+ idioms (`context.Context`, `net/http.Handler`, typed atomics, `errors.Is`/`AsType`, clear sentinel errors). Keep `gofmt`, `go vet`, `staticcheck -checks=all`, and `gopls` diagnostics at **0**.

## Key Concurrency Invariants

- **Per-client FIFO dispatch (`socketio/client.go`)**: Non-ACK decoded packets are delivered serially in arrival order; `PacketAck` / `PacketBinaryAck` are dispatched outside the serial queue so calling `EmitWithAck` synchronously inside `Socket.On` never deadlocks.
- **Upgrade abort (`engineio/socket.go`)**: `claimAbort()` atomically guards upgrade completion vs cancellation under `upgMu`.
- **Polling close (`engineio/transport_polling.go`)**: `wsTransport` / `pollingTransport` guard nil connections and coordinate close callbacks without stalling `Close()`/`Shutdown()`.
- **ClusterBus ordering & cleanup**: `InMemoryClusterBus` and `redisbus.PubSubBus` deliver asynchronously in per-subscriber FIFO order; `subOpMu` in `redisbus.PubSubBus` serializes subscription topology changes without ever being held on the dispatch hot path.
- **Pending RPCs**: `ClusterAdapterWithHeartbeat.removeNode` and `Close()` (`cancelAllPending`) unblock in-flight `FetchSockets` / `ServerSideEmitWithAck` calls cleanly.

## Verification Commands

Run these before considering any change complete:

```bash
# Format & static analysis (all must exit 0 with zero diagnostics)
gofmt -l .
go vet ./...
staticcheck -checks=all ./...
govulncheck ./...

# Unit, regression, Redis integration & official JS client interop tests with race detector
go test -race -cover ./...
go test -race -count=3 ./engineio ./socketio ./redisbus

# Official JS client & verbatim protocol interop (requires node, `npm --prefix interop/js install`, redis-server, and ./socket.io/ for protocol suites)
go test -v -race ./interop/...
```

## Environment Notes (Cloud Server Setup)

- Go version required by `go.mod`: `go 1.26.0` (tested with `go1.27.5`).
- Redis tests (`redisbus/`, `interop/sio_cluster_test.go`) use `REDIS_URL` if set, otherwise spawn an ephemeral local `redis-server` and skip cleanly if unavailable.
- Official JS client interop tests require `node` in `PATH` and `npm --prefix interop/js install`; protocol suites in `interop/protocol_suites_test.go` also require `./socket.io/docs/...` and auto-skip if absent or if port `3000` is unavailable.
