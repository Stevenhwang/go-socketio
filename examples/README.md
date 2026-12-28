# Examples

**English** | [简体中文](README.zh-CN.md)

Runnable Go examples demonstrating `engineio`, `socketio`, and `redisbus`.

## 1. Engine.IO v4 Echo Server (`examples/engineio`)

```bash
go run ./examples/engineio -addr :3001
```

## 2. Socket.IO v5 Chat Server (`examples/chat`)

Demonstrates authentication middleware, rooms, broadcasting, bidirectional ACKs, binary payloads, dynamic namespaces, and Connection State Recovery:

```bash
go run ./examples/chat -addr :3000 -token secret
```

## 3. Sharing a `net/http` Server & REST API (`examples/http-server`)

Demonstrates mounting Socket.IO v5 onto Go's standard `http.ServeMux` alongside REST API endpoints, HTTP middleware, `http.StripPrefix`, and coordinated graceful shutdown:

```bash
go run ./examples/http-server -addr :8080

curl http://localhost:8080/healthz
curl -X POST http://localhost:8080/api/notify \
  -H 'Content-Type: application/json' \
  -d '{"room":"lobby","event":"alert","message":"hello from REST"}'
```

## 4. Redis Multi-Node Cluster & Standalone Emitter (`examples/redis-cluster`)

Start two Go nodes connected via Redis (add `-sharded` on Redis 7.0+ Cluster to enable `SPUBLISH`/`SSUBSCRIBE`):

```bash
go run ./examples/redis-cluster -addr :3001 -redis 127.0.0.1:6379
go run ./examples/redis-cluster -addr :3002 -redis 127.0.0.1:6379
```

Publish from a standalone process using `ClusterEmitter` (no HTTP server required):

```bash
go run ./examples/redis-cluster -emitter -redis 127.0.0.1:6379 -room lobby -msg "hello cluster"
```
