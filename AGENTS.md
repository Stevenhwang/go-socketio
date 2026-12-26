# Repository Guide (`go-socketio`)

- **Module**: `github.com/Stevenhwang/go-socketio` — Idiomatic Go server-side implementation of **Engine.IO protocol v4** (`EIO=4`) and **Socket.IO protocol v5** built on top of it, including Connection State Recovery, cluster adapters (`serverSideEmit`), and Redis adapter / standalone emitter.
- **Language & design rule**: Write idiomatic Go (`net/http` `http.Handler`, goroutines/channels/`context.Context`, typed errors, `log/slog`) — do **not** mechanically translate the Node.js/TypeScript reference code.
- **Scope**: Support Engine.IO v4 (reject `EIO=3`) and Socket.IO v5 only. Dependencies: Go stdlib + `github.com/coder/websocket` (`engineio/`, `socketio/`) + `github.com/redis/go-redis/v9` (`redisadapter/`, `redisemitter/`).

## Layout & Reference Sources

- `engineio/` — Engine.IO v4 server (HTTP long-polling, WebSocket, upgrade, heartbeat, CORS, cookie, compression, `HTTPMiddleware`/`RequestMiddleware`, `Path`/`SetPath`, `destroyUpgrade`, leak & flow regression tests).
- `socketio/` — Socket.IO v5 server on top of `engineio/` (packet/binary parser, namespaces, dynamic namespaces, middleware, auth/ack, rooms/broadcast, Connection State Recovery, `serverSideEmit`, `SetPath`/`SetAdapter`, pluggable `Adapter` + `MemoryAdapter` + `ClusterAdapterWithHeartbeat` + `InMemoryClusterBus` + `ClusterEmitter`, leak & flow regression tests).
- `redisadapter/` — Redis cluster adapter (`ModePubSub` & `ModeStreams`, response stream TTL/cleanup) and distributed Redis `RecoveryStore`.
- `redisemitter/` — Standalone Redis Emitter (`ModePubSub` & `ModeStreams`, wire-compatible with `redisadapter`).
- `internal/` — shared helpers (`idgen`, `cors`).
- `examples/` — `standalone`, `mux` (`http.ServeMux`), `chat`, `features` (dynamic `ParentNamespace`, recovery, in-memory dual-node cluster + `ServerSideEmitWithAck`, `ClusterEmitter`, request middleware), and `cluster_redis` (Redis multi-node cluster + standalone emitter) demos.
- `README.md`, `docs/guide.md` & `docs/api.md` — English default documentation (project overview & quick start, integration/deployment guide, and source-verified Go API reference), with Simplified Chinese mirrors preserved at `README.zh-CN.md`, `docs/guide.zh-CN.md`, and `docs/api.zh-CN.md`.
- `test/compliance/` & `test/interop/` — Go servers and JS client scripts for the official protocol compliance suites and real JS interop tests.
- `./socket.io/` — **read-only** clone of official `socketio/socket.io` used strictly for protocol specs, package API docs, JS reference code, and compliance suites. **Do not modify `./socket.io/`.**
  - Engine.IO v4 spec & suite: `socket.io/docs/engine.io-protocol/v4-current.md`, `socket.io/docs/engine.io-protocol/v4-test-suite/test-suite.js`
  - Engine.IO API doc & JS reference: `socket.io/packages/engine.io/docs/API.md`, `socket.io/packages/engine.io/lib/`
  - Socket.IO v5 spec & suite: `socket.io/docs/socket.io-protocol/v5-current.md`, `socket.io/docs/socket.io-protocol/v5-test-suite/test-suite.js`
  - Socket.IO JS reference: `socket.io/packages/socket.io/lib/`, `socket.io/packages/socket.io-parser/lib/`, `socket.io/packages/socket.io-adapter/lib/`

## Commands

- Build & vet: `go vet ./... && go build ./...`
- Run all Go tests (always with race detector): `go test -race -count=1 ./...`
- Single package / test: `go test -race -v ./socketio -run TestName` or `go test -race -v ./redisadapter`
- Run Redis cluster example: `go run ./examples/cluster_redis -mode=server -addr=:3001 -node=node-1 -redis=127.0.0.1:6379` and `go run ./examples/cluster_redis -mode=emitter -redis=127.0.0.1:6379`
- Official v4 compliance & JS interop: run `go run ./test/compliance/engineio_v4_server` on `:3000`, execute `socket.io/docs/engine.io-protocol/v4-test-suite/test-suite.js` and `NO_PROXY='*' no_proxy='*' node test/interop/engineio_client.mjs`.
- Official v5 compliance & JS interop: run `go run ./test/compliance/socketio_v5_server` on `:3000` (and `./test/interop/{socketio_features_server,socketio_recovery_server,socketio_cluster_redis_server}`), execute `socket.io/docs/socket.io-protocol/v5-test-suite/test-suite.js` and `NO_PROXY='*' no_proxy='*' node test/interop/socketio_client.mjs` / `socketio_cluster_client.mjs`.
