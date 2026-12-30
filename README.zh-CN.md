# go-socketio

[English](README.md) | **简体中文**

基于官方 TypeScript 源码 1:1 复刻的 Go 语言 **Engine.IO v4** 与 **Socket.IO v5** 服务端实现，提供可选的 Redis 集群通信总线与跨节点连接状态恢复（Connection State Recovery, CSR）。

## 包结构

| 包 | 导入路径 | 说明 |
| --- | --- | --- |
| `engineio` | `github.com/Stevenhwang/go-socketio/engineio` | Engine.IO v4 服务端（HTTP 长轮询、WebSocket、升级、二进制/Base64、CORS、Cookie、gzip 与 `permessage-deflate` 压缩） |
| `socketio` | `github.com/Stevenhwang/go-socketio/socketio` | Socket.IO v5 服务端（命名空间、动态命名空间、中间件、房间、广播、双向 ACK、二进制包、连接状态恢复、可插拔 Adapter 与集群协议层） |
| `redisbus` | `github.com/Stevenhwang/go-socketio/redisbus` | 可选的 Redis `ClusterBus`（普通 Pub/Sub 与 Redis 7+ Sharded Pub/Sub）及用于跨节点 CSR 的 `RedisSessionStore` |
| `interop` | `github.com/Stevenhwang/go-socketio/interop` | 官方 Engine.IO v4 / Socket.IO v5 协议合规测试套件与官方 JS 客户端互操作测试 |

核心包 `engineio` 和 `socketio` 代码本身**仅导入** [`github.com/coder/websocket`](https://github.com/coder/websocket)；Redis 支持独立封装在同一模块的 `redisbus` 子包中（基于 [`github.com/redis/go-redis/v9`](https://github.com/redis/go-redis)）。单机服务只要不导入 `redisbus`，编译产物不会链接 Redis 相关代码，但由于两者位于同一 Go module 中，项目的 `go.mod` 仍会包含 `go-redis` 依赖。

## 安装

```bash
# 核心 Engine.IO / Socket.IO 服务端
go get github.com/Stevenhwang/go-socketio/socketio

# 使用 Redis 多节点集群与跨节点状态恢复（同一模块下的子包）
go get github.com/Stevenhwang/go-socketio/redisbus
```

## 快速开始

### Engine.IO v4 服务端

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

### Socket.IO v5 服务端（房间、ACK、二进制、CSR）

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

### Redis 多节点集群（`redisbus`）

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
		// 在 Redis 7.0+ Cluster 环境下可设为 true，启用 SPUBLISH / SSUBSCRIBE。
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

	// 监听来自集群任意 Go 节点的 serverSideEmit。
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

#### 独立进程发射器（`ClusterEmitter`）

后台任务或业务微服务无需启动 HTTP / Socket.IO 服务端，即可直接向整个集群广播事件与操作房间：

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

### 与标准库 `net/http` 共享端口（`http.ServeMux`）

`*engineio.Server` 与 `*socketio.Server` 均实现了 `http.Handler`，可直接挂载到 Go 标准库 `http.ServeMux`（以及 `chi`、`gin` 等兼容 `http.Handler` 的路由）：

```go
mux := http.NewServeMux()

mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
})

// 直接在普通 HTTP REST 接口中向 Socket.IO 房间推送实时事件。
mux.HandleFunc("POST /api/notify", func(w http.ResponseWriter, r *http.Request) {
	_ = sio.To("lobby").Emit("alert", "hello from REST")
	w.WriteHeader(http.StatusAccepted)
})

// 在 socketio.Config 中设置 DisableTrailingSlash: true，并同时注册 "/socket.io" 和 "/socket.io/"，
// 使客户端无论连接 /socket.io 还是 /socket.io/ 都不会触发 Go ServeMux 的 301 重定向。
// （保持默认 DisableTrailingSlash: false 时，客户端连接 /socket.io/ 并只注册 mux.Handle("/socket.io/", sio) 即可。）
mux.Handle("/socket.io", sio)
mux.Handle("/socket.io/", sio)

// 可选：通过 http.StripPrefix 挂载到自定义前缀路径：
//   方式 1（在 socketio.Config 中设置 IgnorePath: true）：
//     mux.Handle("/ws/", http.StripPrefix("/ws", sio)) // 接受任意剥离后的子路径
//   方式 2（保持默认 Path: "/socket.io"）：
//     mux.Handle("/ws/", http.StripPrefix("/ws", sio)) // 客户端连接时设置 { path: "/ws/socket.io" }

httpSrv := &http.Server{Addr: ":8080", Handler: mux}

// 自建 *http.Server 时的优雅停机：先关闭 Socket.IO，再关闭 HTTP Server。
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
_ = sio.Shutdown(ctx)
_ = httpSrv.Shutdown(ctx)
```

如需自定义 Engine.IO 中间件或响应头钩子，可通过 `sio.Bind(eio)` 绑定显式的 `*engineio.Server`：

```go
eio := engineio.NewServer(engineio.Config{Path: "/socket.io"})
eio.Use(func(w http.ResponseWriter, r *http.Request) error { /* 自定义校验 */ return nil })
sio.Bind(eio)
mux.Handle("/socket.io", eio)
mux.Handle("/socket.io/", eio)
```

## 功能特性

### Engine.IO v4 (`engineio`)
- HTTP 长轮询与 WebSocket 传输，轮询到 WebSocket 无缝升级，`DisableUpgrades`，`tryAllTransports`（兼容客户端回退）
- 文本与二进制包（`ArrayBuffer` / `Buffer` 与 Base64 `b...` 回退），RS `0x1e` 载荷分帧，`InitialPacket`
- 心跳保活（`PingInterval` / `PingTimeout`）、单次刷新语义、优雅关闭与强制关闭、`connectTimeout`
- 兼容 Express `cors` v2.8.5 的 CORS 响应头与 `OPTIONS` 预检、通配子域匹配（`https://*.example.com`）、按请求动态校验 `CORSConfig.AllowOriginFunc`（可选 `CORS.EnforceOrigin` 在 HTTP 与 WebSocket 升级阶段直接拦截非白名单 `Origin`，防跨站 WebSocket 劫持 CSWSH）、`CookieConfig` 握手 Cookie
- 反向代理感知（`TrustedProxies` CIDR/IP 白名单、`TrustProxyHeaders`、`RemoteAddrFunc`），在 Nginx / Envoy / 云负载均衡后准确获取真实客户端 IP 与 HTTPS 状态
- HTTP 长轮询 `gzip` / `deflate` 压缩与 RFC 7692 WebSocket `permessage-deflate`
- `MaxHTTPBufferSize`（HTTP `413` 刷新与 WS RFC 6455 `1009` 关闭码）、`MaxConnections`、`MaxBufferedChunks`、`HTTPRequestBodyTimeout`、`ReadHeaderTimeout` / `IdleTimeout`、`IgnorePath`（适配 `http.StripPrefix`）、`AllowRequest`、服务端中间件
- 可插拔 `Transport` 接口（`TransportCallbackSetter` / `TransportSIDSetter`）

### Socket.IO v5 (`socketio`)
- 完整 Socket.IO v5 线协议（`0`..`6`）、二进制附件（`BINARY_EVENT` / `BINARY_ACK`，支持嵌套结构体/切片/数组/Map）、自定义 `Replacer` / `Reviver`、解码器上限与运行期 `SetParser`
- 静态命名空间（`Of`）、动态父命名空间（`OfRegexp`、`OfFunc`、`OfFuncAsync`、`CleanupEmptyChildNamespaces`）、`MaxNamespacesPerClient`、命名空间与单事件中间件、带 `.Data` 的结构化 `ConnectError`
- 反向代理握手支持（`TrustedProxies`、`TrustProxyHeaders`、`RemoteAddrFunc`）及 `socketio.Config` 直接透传常用 Engine.IO 钩子（`AllowRequest`、`OnInitialHeaders`、`OnHeaders`、`OnConnectionError`、`OnFlush`、`OnDrain`、`GenerateID`）
- 房间管理（`Join`、`Leave`、`Rooms`）、`BroadcastOperator`（`To`、`In`、`Except`、`Compress`、`Volatile`、`Local`、`Timeout`）、`FetchSockets` 与 `RemoteSocket`
- 双向确认（`AckFunc`、`EmitWithAck`、`EmitWithAckArgs`、非阻塞回调式 `EmitWithAckCallback`、广播 `EmitWithAck`）、Go 泛型辅助函数（`EmitWithAckAs[T]`、`EmitWithAckArgsAs[T]`、`RemoteEmitWithAckAs[T]`、`RemoteEmitWithAckArgsAs[T]`、`BroadcastEmitWithAckAs[T]`、`ServerEmitWithAckAs[T]`、`SocketDataAs[T]`、`RemoteSocketDataAs[T]`）、每连接严格 FIFO 事件分发且回调内调用 `EmitWithAck` 无死锁
- `ServerSideEmit` / `ServerSideEmitWithAck`、对称的事件监听管理 API（`On`、`Once`、`Off`、`PrependListener`、`PrependOnceListener`、`EventNames`、`OnAny`、`OnAnyOutgoing`、`Socket.Emitter()`、`Namespace.OnceConnection` / `OffConnection(fn)` / `ConnectionListenerCount`、`Server.OnceServerSideEvent` / `HasServerSideListeners` / `ConnectionListenerCount`）、`ReadHeaderTimeout` / `IdleTimeout`、`IgnorePath`
- 连接状态恢复（`RecoveryConfig`、`SessionAwareAdapter`、`SkipMiddlewares`、支持 `MaxPacketsPerNamespace` 内存包数量上限）与漏收事件回放

### 集群与 Redis (`socketio` + `redisbus`)
- `ClusterAdapterWithHeartbeat`：节点发现与上下线检测（`INITIAL_HEARTBEAT` / `HEARTBEAT` / `ADAPTER_CLOSE` + 过期剔除）、跨节点广播、`EmitWithAck`、`SocketsJoin` / `SocketsLeave` / `DisconnectSockets`、`FetchSockets`、`ServerSideEmit` / `ServerSideEmitWithAck`、可配置 `ClusterAdapterOptions.Timeout`
- 独立进程 `ClusterEmitter`（无需启动 `socketio.Server`），支持 `Emit`、`EmitWithAck`、`SocketsJoin`、`SocketsLeave`、`DisconnectSockets`、`FetchSocketsContext`、`ServerSideEmit` 与 `ServerSideEmitWithAck`
- `InMemoryClusterBus`（零外部依赖、零值安全、单订阅者 FIFO 异步投递），适用于测试与单进程多实例场景
- `redisbus.PubSubBus`：单个 `redis.UniversalClient` 同时支持单机 Redis、哨兵（`FailoverClient`）和 Redis Cluster（`ClusterClient`）；兼容 RESP2 / RESP3，支持 Redis 7.0+ Sharded Pub/Sub（`SPUBLISH` / `SSUBSCRIBE`）与按 hash slot 隔离的定向响应频道、同步订阅确认、FIFO 投递、指数退避自动重连，并提供 `Ping(ctx)` 健康检查与 `Stats()` 状态快照
- `redisbus.RedisSessionStore`：基于 Redis 的跨节点连接状态恢复，采用命名空间级 Redis Cluster hash tag、幂等原子 Lua 消息存储、与 `RecoveryConfig.MaxDisconnectionDuration` 自动协同的 TTL、`DeleteSession(ctx, nsp, pid)` 与 `ClearNamespace(ctx, nsp)` 吊销/清理接口、`MaxPacketsPerNamespace` 裁剪、二进制安全编解码、`Ping(ctx)` 健康检查与 `Stats()` 计数器（`PersistedSessions`、`RecordedPackets`、`RestoredSessions`、`DeletedSessions`、`EvictedPackets`、`Errors`）

## 明确不做 / 架构边界说明

为保持 Go 实现简洁、符合 Go 语言习惯且不背负 Node.js 历史包袱，以下功能明确不包含在本项目中：

- **内置 TLS 终结与证书管理**：生产环境通常由 Nginx、Envoy、Ingress 或云负载均衡完成 TLS 终结（配置 `TrustedProxies` / `TrustProxyHeaders` 即可准确还原 `Handshake().Address` 与 `Handshake().Secure`）；若需直连 HTTPS/WSS，可直接将 `engineio.Server` / `socketio.Server`（`http.Handler`）挂载到标准库 `http.Server` 并配置 `TLSConfig`。
- **Engine.IO `WebTransport`（HTTP/3 QUIC）与 `allowEIO3`（兼容 EIO v3 / Socket.IO v2 旧协议）**：`WebTransport` 需要引入标准库之外的 QUIC/HTTP3 依赖；本项目聚焦 Engine.IO v4 / Socket.IO v5，不兼容 EIO v3 旧客户端。
- **Engine.IO JSONP 轮询传输**：现代浏览器与 Go 客户端均已使用标准 CORS，不再需要历史遗留的 JSONP 方案。
- **Socket.IO `serveClient` 静态客户端托管**：Go 服务通常通过 `http.FileServer` 或 CDN 托管静态资源。
- **Node.js 同机多进程 IPC 适配器（`NodeClusterAdapter`）与非粘性引擎（`cluster-engine`）**：Node.js 单线程模型需要多进程 IPC 利用多核，而 Go 原生多核并发，单进程使用 `MemoryAdapter` 即可发挥多核性能，跨机扩展直接使用 `ClusterAdapterWithHeartbeat` + `ClusterBus`。
- **Redis Streams 模式（`StreamsBus`）及与 Node.js Redis MessagePack 线格式互通**：单机 Redis 使用标准 Pub/Sub，Redis 集群使用 Sharded Pub/Sub；集群消息采用 Go 节点与 Go `ClusterEmitter` 自洽互通的 JSON + 二进制标记编码。

## 官方互操作与测试

除完整的单元测试与回归测试外，本项目在 `interop/` 中包含四层互操作验证：

1. **官方原始协议测试套件**（`interop/protocol_suites_test.go`）：原封不动运行 `./socket.io/docs/engine.io-protocol/v4-test-suite` 与 `./socket.io/docs/socket.io-protocol/v5-test-suite` 直接对接 Go 服务端。
2. **官方 JS 客户端互操作测试**（`interop/`）：使用官方 `engine.io-client@6.6.9` 与 `socket.io-client@4.8.4` 对接单机 Go 服务端及 2 节点 Redis 集群（含普通 Pub/Sub、Sharded Pub/Sub、`ClusterEmitter` 与跨节点 CSR）。

```bash
# 运行全部单元测试、回归测试与 Redis 集成测试（开启竞态检测）
go test -race ./...

# 运行官方协议套件与官方 JS 客户端互操作测试
npm --prefix interop/js install
go test -v -race ./interop/...

# 静态分析检查
go vet ./...
```

若运行环境未安装 `node`、`interop/js/node_modules` 或 `redis-server` / 未设置 `REDIS_URL`，对应的集成/互操作测试会自动跳过。

## 可运行示例

完整可运行代码位于 [`examples/`](examples/README.zh-CN.md)：
- [`examples/engineio`](examples/engineio/main.go) — Engine.IO v4 服务端
- [`examples/chat`](examples/chat/main.go) — Socket.IO v5 聊天室服务端（房间、ACK、二进制、CSR）
- [`examples/http-server`](examples/http-server/main.go) — 与标准库 `net/http` 的 `http.ServeMux`、REST API、中间件及优雅停机共享端口
- [`examples/redis-cluster`](examples/redis-cluster/main.go) — 基于 Redis 的 Socket.IO v5 多节点集群与独立 `ClusterEmitter`

## 许可证

MIT
