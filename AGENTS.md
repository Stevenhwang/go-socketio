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

## AI Coding Review & Fix Rules

在开发、代码审查和 Bug 修复过程中，必须遵循以下规则：

### 1. 审查原则
- 禁止未经授权对整个项目进行大规模重构。
- 优先检查当前任务涉及的模块及其直接依赖。
- 区分真实 Bug、潜在风险、代码规范问题和优化建议。
- 不要把理论上的风险直接认定为实际 Bug。
- 每个问题必须提供具体代码位置、触发条件和影响分析。

### 2. 问题优先级
- P0：严重安全漏洞、数据完整性问题。
- P1：核心业务功能错误。
- P2：边界条件、异常处理和稳定性问题。
- P3：代码规范、可维护性和性能优化建议。

优先处理 P0 和 P1，不要为了追求代码完美而不断扩大修改范围。

### 3. 修复原则
- 一次只修复一组相关问题。
- 尽可能采用最小化修改。
- 不要擅自改变已有业务逻辑和 API 契约。
- 不要为了消除静态检查警告而引入不必要的复杂性。
- 修改前先理解相关模块的上下文和依赖关系。

### 4. 验证原则
每次修改后：
- 运行相关单元测试。
- 运行必要的集成测试。
- 运行编译和静态检查。
- 检查 Git Diff。
- 确认没有引入新的回归问题。

### 5. 审查结束条件
- 所有 P0、P1 问题均已解决。
- 相关测试全部通过。
- 没有新增的严重回归问题。
- P2、P3 问题可以记录为后续任务。

达到上述条件后，应当结束本轮审查，不得自行扩大审查范围或反复寻找低优先级问题。

### 6. 工作方式
发现问题时，先输出问题清单和修复计划。
得到确认后再执行修复。
修复完成后报告修改内容、测试结果和遗留问题。
