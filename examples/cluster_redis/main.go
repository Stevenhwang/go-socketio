package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/redisadapter"
	"github.com/Stevenhwang/go-socketio/redisemitter"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	mode := flag.String("mode", "server", "运行模式: server (集群节点) 或 emitter (独立 Redis Emitter)")
	addr := flag.String("addr", ":3001", "server 模式的 HTTP 监听地址")
	nodeName := flag.String("node", "node-1", "集群节点名称标识")
	redisAddr := flag.String("redis", "127.0.0.1:6379", "Redis 地址")
	transportMode := flag.String("transport", "pubsub", "Redis 传输模式: pubsub 或 streams")
	enableRecovery := flag.Bool("recovery", true, "是否启用跨节点连接状态恢复")
	recoveryMaxBuf := flag.Int("recovery-max-buf", 10000, "连接状态恢复最大缓存包数（<0 表示不限制）")

	// Standalone emitter flags
	nsp := flag.String("nsp", "/", "emitter 模式目标命名空间")
	event := flag.String("event", "notice", "emitter 模式事件名")
	room := flag.String("room", "", "emitter 模式目标房间（留空表示全命名空间广播）")
	message := flag.String("msg", "hello from standalone redis emitter", "emitter 模式发送的文本消息")
	serverSide := flag.Bool("server-side", false, "emitter 模式是否发送 serverSideEmit 服务端事件")
	joinRoom := flag.String("join-room", "", "emitter 模式让目标房间内客户端加入的新房间名")
	disconnectSockets := flag.Bool("disconnect", false, "emitter 模式是否断开匹配客户端")
	flag.Parse()

	if *transportMode != "pubsub" && *transportMode != "streams" {
		log.Fatalf("invalid -transport=%q (expected pubsub or streams)", *transportMode)
	}

	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("connect redis (%s) failed: %v", *redisAddr, err)
	}
	defer rdb.Close()

	switch *mode {
	case "server":
		runServer(rdb, *addr, *nodeName, redisadapter.TransportMode(*transportMode), *enableRecovery, *recoveryMaxBuf)
	case "emitter":
		runEmitter(rdb, redisemitter.TransportMode(*transportMode), *nsp, *event, *room, *message, *serverSide, *joinRoom, *disconnectSockets)
	default:
		log.Fatalf("invalid -mode=%q (expected server or emitter)", *mode)
	}
}

func runServer(rdb *redis.Client, addr, nodeName string, mode redisadapter.TransportMode, enableRecovery bool, recoveryMaxBuf int) {
	cfg := redisadapter.Config{
		Mode:                mode,
		EnableRecoveryStore: enableRecovery,
		Cluster: socketio.ClusterAdapterOptions{
			HeartbeatInterval: 5 * time.Second,
			HeartbeatTimeout:  10 * time.Second,
			RequestTimeout:    3 * time.Second,
		},
	}

	sioCfg := socketio.Config{
		AdapterFactory: redisadapter.NewAdapterFactory(rdb, nil, cfg),
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
		Engine: engineio.Config{
			PingInterval: 25 * time.Second,
			PingTimeout:  20 * time.Second,
		},
	}
	if enableRecovery {
		sioCfg.ConnectionStateRecovery = &socketio.ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 2 * time.Minute,
			MaxBufferedPackets:       recoveryMaxBuf,
		}
	}

	io := socketio.NewServer(sioCfg)
	defer io.Close()

	io.OnConnection(func(sock *socketio.Socket) {
		log.Printf("[%s] connected: sid=%s recovered=%v auth=%s", nodeName, sock.ID(), sock.Recovered(), string(sock.Handshake().Auth))

		var auth struct {
			User string `json:"user"`
		}
		_ = sock.Handshake().DecodeAuth(&auth)
		if auth.User != "" {
			sock.SetData("user", auth.User)
		}
		_ = sock.Emit("welcome", map[string]any{
			"node":      nodeName,
			"sid":       sock.ID(),
			"recovered": sock.Recovered(),
		})

		sock.On("join", func(ev socketio.Event) {
			var r string
			_ = ev.Decode(&r)
			_ = sock.Join(r)
			if ev.HasAck {
				_ = ev.Ack(nodeName, r)
			}
		})

		sock.On("leave", func(ev socketio.Event) {
			var r string
			_ = ev.Decode(&r)
			_ = sock.Leave(r)
			if ev.HasAck {
				_ = ev.Ack("left", r)
			}
		})

		sock.On("room-msg", func(ev socketio.Event) {
			var r, text string
			_ = ev.Decode(&r, &text)
			user, _ := sock.GetData("user")
			_ = io.To(r).Emit("room-msg", map[string]any{
				"from": user,
				"node": nodeName,
				"text": text,
			})
		})

		sock.On("cluster-ping", func(ev socketio.Event) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			replies, err := io.Timeout(2*time.Second).EmitWithAck(ctx, "cluster-echo", nodeName)
			if ev.HasAck {
				if err != nil {
					_ = ev.Ack(map[string]any{"error": err.Error(), "replies": len(replies)})
					return
				}
				var nodes []string
				for _, rep := range replies {
					var n string
					_ = rep.Decode(&n)
					nodes = append(nodes, n)
				}
				_ = ev.Ack(map[string]any{"from": nodeName, "acked": nodes})
			}
		})

		sock.On("cluster-echo", func(ev socketio.Event) {
			if ev.HasAck {
				_ = ev.Ack(nodeName)
			}
		})

		sock.On("cluster-sockets", func(ev socketio.Event) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			remotes, err := io.FetchSockets(ctx)
			if ev.HasAck {
				if err != nil {
					_ = ev.Ack(map[string]any{"error": err.Error()})
					return
				}
				var ids []string
				for _, r := range remotes {
					ids = append(ids, r.ID())
				}
				_ = ev.Ack(map[string]any{"count": len(ids), "ids": ids})
			}
		})

		sock.OnDisconnect(func(reason socketio.DisconnectReason) {
			log.Printf("[%s] disconnected: sid=%s reason=%s", nodeName, sock.ID(), reason)
		})
	})

	// Server-to-server events (received from other cluster nodes or standalone RedisEmitter).
	io.OnServerSideEvent("cluster-notice", func(ev socketio.ServerSideEvent) {
		var text string
		_ = ev.Decode(&text)
		log.Printf("[%s] serverSideEmit received from=%s msg=%q", nodeName, ev.SourceUID, text)
		if ev.HasAck {
			_ = ev.Ack("ack-" + nodeName)
		}
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		ad := io.Sockets().Adapter()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"node":        nodeName,
			"transport":   mode,
			"recovery":    enableRecovery,
			"serverCount": ad.ServerCount(),
			"peerNodes":   io.Sockets().Adapter().(*redisadapter.Adapter).Nodes(),
			"localCount":  io.Sockets().Count(),
		})
	})
	mux.HandleFunc("POST /server-side-emit-ack", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		replies, err := io.ServerSideEmitWithAck(ctx, "cluster-notice", "ping-with-ack")
		if err != nil {
			http.Error(w, err.Error(), http.StatusGatewayTimeout)
			return
		}
		var out []string
		for _, rep := range replies {
			var s string
			_ = rep.Decode(&s)
			out = append(out, s)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"from": nodeName, "replies": out})
	})
	mux.HandleFunc("POST /broadcast", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Event               string `json:"event"`
			Room                string `json:"room"`
			Text                string `json:"text"`
			BroadcastServerSide bool   `json:"serverSide"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Event == "" {
			body.Event = "notice"
		}
		var err error
		if body.BroadcastServerSide {
			err = io.ServerSideEmit(body.Event, body.Text)
		} else if body.Room != "" {
			err = io.To(body.Room).Emit(body.Event, body.Text)
		} else {
			err = io.Emit(body.Event, body.Text)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("/socket.io/", io)
	mux.Handle("/socket.io", io)

	httpSrv := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	go func() {
		log.Printf("[%s] Redis cluster server (%s) listening on http://localhost%s/socket.io/", nodeName, mode, addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[%s] http serve failed: %v", nodeName, err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = io.Shutdown(shutCtx)
	_ = httpSrv.Shutdown(shutCtx)
	log.Printf("[%s] shutdown complete", nodeName)
}

func runEmitter(
	rdb *redis.Client,
	mode redisemitter.TransportMode,
	nsp, event, room, message string,
	serverSide bool,
	joinRoom string,
	disconnect bool,
) {
	emitter := redisemitter.NewEmitter(rdb, redisemitter.Config{
		Mode:          mode,
		ChannelPrefix: socketio.DefaultRedisChannelPrefix,
		StreamName:    socketio.DefaultRedisStreamName,
	}).Of(nsp)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	op := emitter.To()
	if room != "" {
		op = emitter.To(room)
	}

	switch {
	case serverSide:
		if err := emitter.ServerSideEmit(ctx, event, message); err != nil {
			log.Fatalf("serverSideEmit failed: %v", err)
		}
		log.Printf("published serverSideEmit(%q, %q) to namespace %s via %s", event, message, emitter.Namespace(), mode)
	case joinRoom != "":
		if err := op.SocketsJoin(ctx, joinRoom); err != nil {
			log.Fatalf("SocketsJoin failed: %v", err)
		}
		log.Printf("published SocketsJoin(%q) to room=%q in %s via %s", joinRoom, room, emitter.Namespace(), mode)
	case disconnect:
		if err := op.DisconnectSockets(ctx, false); err != nil {
			log.Fatalf("DisconnectSockets failed: %v", err)
		}
		log.Printf("published DisconnectSockets(room=%q) in %s via %s", room, emitter.Namespace(), mode)
	default:
		if err := op.Emit(ctx, event, message); err != nil {
			log.Fatalf("Emit failed: %v", err)
		}
		log.Printf("published Emit(%q, %q) to room=%q in %s via %s", event, message, room, emitter.Namespace(), mode)
	}
}
