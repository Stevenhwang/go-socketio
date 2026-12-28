# Official Engine.IO & Socket.IO Interoperability Suite

This directory runs unmodified official protocol test suites and official JavaScript clients against our Go implementations:

1. **Verbatim Official Protocol Compliance Suites** (unmodified files in `./socket.io/docs/`):
   - `socket.io/docs/engine.io-protocol/v4-test-suite/test-suite.js` -> `TestInteropOfficialEngineIOv4ProtocolSuite`
   - `socket.io/docs/socket.io-protocol/v5-test-suite/test-suite.js` -> `TestInteropOfficialSocketIOv5ProtocolSuite`

2. **Official `engine.io-client` v6.6.9 Interop Suite**:
   - `TestInteropOfficialEngineIOClient` (polling, WebSocket, auto-upgrade, binary/base64, cookies, compression, heartbeat, `MaxHTTPBufferSize` 413/1009, rejections, orderly/forced close).

3. **Official `socket.io-client` v4.8.4 Interop Suites**:
   - `TestInteropOfficialSocketIOClient` (transports, multiplexing, dynamic namespaces, middleware/`ConnectError`, UTF-8/binary/200KB, bidirectional ACKs/`timeout()`, rooms/utilities, volatile, compression, reconnect, single-node CSR with `SkipMiddlewares` true/false, protocol edge cases).
   - `TestInteropOfficialSocketIOClusterWithRedis` (2-node Go cluster + real Redis `redisbus.PubSubBus` standard & sharded + `redisbus.RedisSessionStore` + standalone `ClusterEmitter` + cross-node CSR recovery; uses `REDIS_URL` or local `redis-server`, skips cleanly if unavailable).

## Running

```bash
npm --prefix interop/js install
go test -v -race ./interop/...
```

If `node` or `interop/js/node_modules` is not installed, the interop tests skip cleanly during `go test ./...`.
