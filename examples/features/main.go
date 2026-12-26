package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	addr := flag.String("addr", ":3000", "HTTP 监听地址")
	flag.Parse()

	// 1. 免 Redis 的内存集群总线 + 双节点 ClusterAdapterWithHeartbeat + 独立 ClusterEmitter
	bus := socketio.NewInMemoryClusterBus()
	defer bus.Close()

	makeClusterNode := func(nodeID string) *socketio.Server {
		io := socketio.NewServer(socketio.Config{
			CORS: &engineio.CORSConfig{
				AllowOriginFunc: func(origin string) (bool, error) {
					return origin == "" || strings.HasSuffix(origin, ".example.com") || strings.HasPrefix(origin, "http://localhost"), nil
				},
				OptionsSuccessStatus: http.StatusOK,
				AllowPrivateNetwork:  true,
			},
			Engine: engineio.Config{
				InitialPacket: "welcome-from-engineio",
				PingInterval:  25 * time.Second,
				PingTimeout:   20 * time.Second,
			},
			AdapterFactory: func(nsp *socketio.Namespace) socketio.Adapter {
				return socketio.NewClusterAdapterWithHeartbeat(nsp, bus, socketio.ClusterAdapterOptions{
					ServerID:          nodeID,
					HeartbeatInterval: 1 * time.Second,
					HeartbeatTimeout:  3 * time.Second,
					RequestTimeout:    2 * time.Second,
				})
			},
			ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: 2 * time.Minute,
				MaxBufferedPackets:       10_000,
			},
		})

		// Engine.IO 请求前置中间件（返回非 nil 时返回 400 Bad Request / code 3 MIDDLEWARE_FAILURE）
		io.Engine().Use(func(r *http.Request) error {
			if r.URL.Query().Get("block") == "1" {
				return errors.New("blocked by request middleware")
			}
			return nil
		})

		// 房间生命周期钩子
		io.OnCreateRoom(func(room string) {
			log.Printf("[%s] room created: %s", nodeID, room)
		})

		io.OnConnection(func(sock *socketio.Socket) {
			var auth struct {
				User string `json:"user"`
			}
			_ = sock.Handshake().DecodeAuth(&auth)
			if auth.User != "" {
				sock.SetData("user", auth.User)
			}
			_ = sock.Join("lobby")
			_ = sock.Emit("ready", map[string]any{
				"node":      nodeID,
				"sid":       sock.ID(),
				"recovered": sock.Recovered(),
			})

			sock.On("chat", func(ev socketio.Event) {
				var text string
				_ = ev.Decode(&text)
				user, _ := sock.GetData("user")
				_ = io.To("lobby").Emit("chat", map[string]any{
					"node": nodeID,
					"user": user,
					"text": text,
				})
				if ev.HasAck {
					_ = ev.Ack("delivered-by-" + nodeID)
				}
			})
		})

		// Server-to-server 事件监听（集群内其他节点或独立 Emitter 发送时触发）
		io.OnServerSideEvent("cluster:ping", func(ev socketio.ServerSideEvent) {
			var msg string
			_ = ev.Decode(&msg)
			log.Printf("[%s] serverSideEvent from=%s msg=%q", nodeID, ev.SourceUID, msg)
			if ev.HasAck {
				_ = ev.Ack("pong-" + nodeID)
			}
		})

		return io
	}

	// 主节点挂载到 HTTP 路由；辅助节点驻留内存，用于演示双节点集群发现与 ServerSideEmitWithAck
	mainNode := makeClusterNode("node-a")
	peerNode := makeClusterNode("node-b")
	defer mainNode.Close()
	defer peerNode.Close()

	// 2. 动态命名空间 + ParentNamespace 跨子命名空间广播
	roomsParent := mainNode.OfRegExp(regexp.MustCompile(`^/room-\d+$`), func(sock *socketio.Socket) {
		_ = sock.Join("shared")
		_ = sock.Emit("room-welcome", sock.Namespace().Name(), sock.Recovered())
	})

	// 等待双节点互发现
	time.Sleep(50 * time.Millisecond)

	// 3. 独立 ClusterEmitter（无需 *socketio.Server）
	emitter := socketio.NewClusterEmitter(bus)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"path":        mainNode.Path(),
			"serverCount": mainNode.Sockets().Adapter().ServerCount(),
			"peerNodes":   mainNode.Sockets().Adapter().(*socketio.ClusterAdapterWithHeartbeat).Nodes(),
		})
	})
	mux.HandleFunc("POST /emit-parent-rooms", func(w http.ResponseWriter, r *http.Request) {
		if err := roomsParent.To("shared").Emit("announce", "hello all dynamic rooms"); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /server-side-emit-ack", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		replies, err := mainNode.ServerSideEmitWithAck(ctx, "cluster:ping", "hello-peers")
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
		_ = json.NewEncoder(w).Encode(map[string]any{"replies": out})
	})
	mux.HandleFunc("POST /emitter-broadcast", func(w http.ResponseWriter, r *http.Request) {
		if err := emitter.To("lobby").Emit(r.Context(), "notice", "from standalone ClusterEmitter"); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("/socket.io/", mainNode)
	mux.Handle("/socket.io", mainNode)

	httpSrv := &http.Server{
		Addr:    *addr,
		Handler: mux,
	}

	go func() {
		log.Printf("features example listening on http://localhost%s/socket.io/ (health: /health)", *addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http serve failed: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = mainNode.Shutdown(ctx)
	_ = peerNode.Shutdown(ctx)
	_ = httpSrv.Shutdown(ctx)
}
