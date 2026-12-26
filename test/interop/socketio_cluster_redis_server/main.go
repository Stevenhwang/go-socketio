package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/redisadapter"
	"github.com/Stevenhwang/go-socketio/redisemitter"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	port1 := flag.String("port1", "3101", "")
	port2 := flag.String("port2", "3102", "")
	portEmit := flag.String("port-emitter", "3103", "")
	redisAddr := flag.String("redis", "127.0.0.1:6379", "")
	modeFlag := flag.String("mode", "pubsub", "")
	flag.Parse()

	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis ping failed: %v", err)
	}
	_ = rdb.FlushDB(ctx).Err()

	mode := redisadapter.ModePubSub
	if *modeFlag == "streams" {
		mode = redisadapter.ModeStreams
	}

	ns := "interop-" + string(mode)
	adCfg := redisadapter.Config{
		Mode:                mode,
		ChannelPrefix:       ns,
		StreamName:          ns,
		StreamMaxLen:        1000,
		EnableRecoveryStore: true,
		RecoveryKeyPrefix:   ns + ":rec",
		Cluster: socketio.ClusterAdapterOptions{
			HeartbeatInterval: 100 * time.Millisecond,
			HeartbeatTimeout:  2 * time.Second,
			RequestTimeout:    2 * time.Second,
		},
	}
	emCfg := redisemitter.Config{
		Mode:          redisemitter.TransportMode(mode),
		ChannelPrefix: ns,
		StreamName:    ns,
		StreamMaxLen:  1000,
	}

	var mu sync.Mutex
	var node1Sock *socketio.Socket
	var ssEvents []string

	makeNode := func(id string) *socketio.Server {
		srv := socketio.NewServer(socketio.Config{
			ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: 15 * time.Second,
			},
			AdapterFactory: redisadapter.NewAdapterFactory(rdb, nil, adCfg),
			CORS: &engineio.CORSConfig{
				AllowOrigins: []string{"*"},
			},
			Engine: engineio.Config{
				PingInterval: 5 * time.Second,
				PingTimeout:  2 * time.Second,
			},
		})

		srv.OnConnection(func(sock *socketio.Socket) {
			if id == "node-1" {
				mu.Lock()
				node1Sock = sock
				mu.Unlock()
			}
			sock.SetData("user", "alice")
			_ = sock.Join("room-dist")
			_ = sock.Emit("ready", id)

			sock.On("join", func(ev socketio.Event) {
				var rm string
				_ = ev.Decode(&rm)
				_ = sock.Join(rm)
			})
			sock.On("drop-node1", func(ev socketio.Event) {
				mu.Lock()
				s := node1Sock
				mu.Unlock()
				if s != nil {
					_ = s.Conn().DisconnectWithReason(engineio.CloseReasonTransportClose, true, nil)
				}
			})
			sock.On("whoami", func(ev socketio.Event) {
				u, _ := sock.GetData("user")
				_ = ev.Ack(u, sock.ID(), sock.Rooms(), sock.Recovered(), id)
			})
		})
		srv.OnServerSideEvent("admin-ping", func(ev socketio.ServerSideEvent) {
			var msg string
			_ = ev.Decode(&msg)
			mu.Lock()
			ssEvents = append(ssEvents, id+":"+msg)
			mu.Unlock()
		})
		return srv
	}

	srv1 := makeNode("node-1")
	srv2 := makeNode("node-2")
	defer srv1.Close()
	defer srv2.Close()

	go func() {
		if err := srv1.ListenAndServe(":" + *port1); err != nil {
			log.Printf("srv1 stopped: %v", err)
		}
	}()
	go func() {
		if err := srv2.ListenAndServe(":" + *port2); err != nil {
			log.Printf("srv2 stopped: %v", err)
		}
	}()

	// Wait for 2-node cluster discovery.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (srv1.Sockets().Adapter().ServerCount() != 2 || srv2.Sockets().Adapter().ServerCount() != 2) {
		time.Sleep(25 * time.Millisecond)
	}

	// Standalone Emitter HTTP control plane (NO Socket.IO server attached!).
	emitter := redisemitter.NewEmitter(rdb, emCfg)
	mux := http.NewServeMux()
	mux.HandleFunc("/emit", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Event string `json:"event"`
			Room  string `json:"room"`
			Text  string `json:"text"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		var err error
		if body.Room != "" {
			err = emitter.To(body.Room).Emit(r.Context(), body.Event, body.Text, []byte{1, 2, 3})
		} else {
			err = emitter.Emit(r.Context(), body.Event, body.Text, []byte{4, 5, 6})
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/server-side-emit", func(w http.ResponseWriter, r *http.Request) {
		if err := emitter.ServerSideEmit(r.Context(), "admin-ping", "reload-now"); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/server-side-events", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		out := append([]string(nil), ssEvents...)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("/cross-node-emit", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Event string `json:"event"`
			Text  string `json:"text"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if err := srv1.Emit(body.Event, body.Text); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"mode":       mode,
			"node1Count": srv1.Sockets().Adapter().ServerCount(),
			"node2Count": srv2.Sockets().Adapter().ServerCount(),
			"ready":      srv1.Sockets().Adapter().ServerCount() == 2 && srv2.Sockets().Adapter().ServerCount() == 2,
		})
	})

	log.Printf("Redis cluster (%s) ready on :%s, :%s; standalone emitter control on :%s (pid=%d)",
		mode, *port1, *port2, *portEmit, os.Getpid())
	if err := http.ListenAndServe(":"+*portEmit, mux); err != nil {
		log.Fatal(err)
	}
}
