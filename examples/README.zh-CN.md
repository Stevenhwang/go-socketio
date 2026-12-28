# 可运行示例

[English](README.md) | **简体中文**

演示 `engineio`、`socketio` 与 `redisbus` 用法的完整可运行示例。

## 1. Engine.IO v4 回显服务（`examples/engineio`）

```bash
go run ./examples/engineio -addr :3001
```

## 2. Socket.IO v5 聊天服务（`examples/chat`）

演示鉴权中间件、房间、广播、双向 ACK、二进制消息、动态命名空间以及连接状态恢复（CSR）：

```bash
go run ./examples/chat -addr :3000 -token secret
```

## 3. 与标准库 `net/http` 共享端口和 REST API（`examples/http-server`）

演示将 Socket.IO v5 挂载到 Go 标准库 `http.ServeMux`，与 REST 接口、HTTP 中间件和优雅停机共享同一个 `http.Server`：

```bash
go run ./examples/http-server -addr :8080

curl http://localhost:8080/healthz
curl -X POST http://localhost:8080/api/notify \
  -H 'Content-Type: application/json' \
  -d '{"room":"lobby","event":"alert","message":"hello from REST"}'
```

## 4. Redis 多节点集群与独立发射器（`examples/redis-cluster`）

启动两个通过 Redis 互联的 Go 节点（Redis 7.0+ 集群环境可加 `-sharded` 启用 `SPUBLISH`/`SSUBSCRIBE`）：

```bash
go run ./examples/redis-cluster -addr :3001 -redis 127.0.0.1:6379
go run ./examples/redis-cluster -addr :3002 -redis 127.0.0.1:6379
```

通过独立进程 `ClusterEmitter` 向集群广播消息（无需启动 HTTP 服务）：

```bash
go run ./examples/redis-cluster -emitter -redis 127.0.0.1:6379 -room lobby -msg "hello cluster"
```
