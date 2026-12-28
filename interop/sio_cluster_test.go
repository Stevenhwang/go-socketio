package interop

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/redisbus"
	"github.com/Stevenhwang/go-socketio/socketio"
)

type sioClusterInfo struct {
	Node1URL       string `json:"node1Url"`
	Node2URL       string `json:"node2Url"`
	TriggerBaseURL string `json:"triggerBaseUrl"`
}

// TestInteropOfficialSocketIOClusterWithRedis runs real official socket.io-client v4.8.4 instances
// against a 2-node Go socketio.Server cluster backed by real Redis (redisbus.PubSubBus +
// redisbus.RedisSessionStore + standalone ClusterEmitter), covering both standard Pub/Sub and Sharded Pub/Sub,
// cross-node broadcasts, EmitWithAck, FetchSockets/RemoteSocket, ClusterEmitter, and cross-node CSR recovery.
func TestInteropOfficialSocketIOClusterWithRedis(t *testing.T) {
	for _, sharded := range []bool{false, true} {
		mode := "standard-pubsub"
		if sharded {
			mode = "sharded-pubsub"
		}
		t.Run(mode, func(t *testing.T) {
			client := requireRedisClient(t)
			prefix := fmt.Sprintf("gosio:interop:cluster:%s:%d", mode, time.Now().UnixNano())

			busOpts := redisbus.Options{
				ChannelPrefix:       prefix,
				ShardedPubSub:       sharded,
				MinReconnectBackoff: 25 * time.Millisecond,
				MaxReconnectBackoff: 200 * time.Millisecond,
			}
			storeOpts := redisbus.SessionStoreOptions{
				KeyPrefix:              prefix,
				SessionTTL:             5 * time.Second,
				DefaultPacketTTL:       5 * time.Second,
				MaxPacketsPerNamespace: 100,
			}
			clusterOpts := socketio.ClusterAdapterOptions{
				HeartbeatInterval: 100 * time.Millisecond,
				HeartbeatTimeout:  600 * time.Millisecond,
			}
			recCfg := socketio.RecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: 5 * time.Second,
			}

			bus1, err := redisbus.NewPubSubBus(client, busOpts)
			if err != nil {
				t.Fatal(err)
			}
			defer bus1.Close()
			bus2, err := redisbus.NewPubSubBus(client, busOpts)
			if err != nil {
				t.Fatal(err)
			}
			defer bus2.Close()

			store1, err := redisbus.NewRedisSessionStore(client, storeOpts)
			if err != nil {
				t.Fatal(err)
			}
			store2, err := redisbus.NewRedisSessionStore(client, storeOpts)
			if err != nil {
				t.Fatal(err)
			}

			var sockMu sync.Mutex
			var clientD *socketio.Socket

			configureNode := func(srv *socketio.Server, nodeLabel string) {
				srv.OnServerSideEvent("worker-ping", func(args []any, ack socketio.AckFunc) {
					if ack != nil {
						ack(nodeLabel + ":" + fmt.Sprint(args[0]))
					}
				})
				srv.OnConnection(func(s *socketio.Socket) {
					s.On("join", func(args []any, ack socketio.AckFunc) {
						for _, a := range args {
							if r, ok := a.(string); ok && r != "" {
								_ = s.Join(r)
							}
						}
						if ack != nil {
							ack(s.Rooms())
						}
					})
					s.On("fetchAll", func(_ []any, ack socketio.AckFunc) {
						socks, err := srv.FetchSockets()
						if err != nil {
							if ack != nil {
								ack("ERR:" + err.Error())
							}
							return
						}
						ids := make([]string, 0, len(socks))
						for _, rs := range socks {
							ids = append(ids, rs.ID)
						}
						if ack != nil {
							ack(ids)
						}
					})
					s.On("clusterBroadcast", func(args []any, ack socketio.AckFunc) {
						if len(args) >= 2 {
							room, _ := args[0].(string)
							ev, _ := args[1].(string)
							_ = srv.To(room).Emit(ev, args[2:]...)
						}
						if ack != nil {
							ack("ok")
						}
					})
					s.On("clusterBroadcastWithAck", func(args []any, ack socketio.AckFunc) {
						if len(args) >= 2 {
							room, _ := args[0].(string)
							ev, _ := args[1].(string)
							ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
							defer cancel()
							resps, err := srv.To(room).EmitWithAck(ctx, ev, args[2:]...)
							if err != nil {
								if ack != nil {
									ack("ERR:" + err.Error())
								}
								return
							}
							if ack != nil {
								ack(resps)
							}
							return
						}
						if ack != nil {
							ack(nil)
						}
					})
					s.On("remoteEmitAndAck", func(args []any, ack socketio.AckFunc) {
						if len(args) >= 2 {
							targetID, _ := args[0].(string)
							socks, err := srv.To(targetID).FetchSockets()
							if err != nil || len(socks) == 0 {
								if ack != nil {
									ack("ERR:not-found")
								}
								return
							}
							_ = socks[0].Emit("remote-direct", "hi-from-n1")
							ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
							defer cancel()
							ans, err := socks[0].EmitWithAck(ctx, "remote-ask", args[2:]...)
							if err != nil {
								if ack != nil {
									ack("ERR:" + err.Error())
								}
								return
							}
							if ack != nil {
								ack(ans)
							}
							return
						}
						if ack != nil {
							ack(nil)
						}
					})
					s.On("serverCount", func(_ []any, ack socketio.AckFunc) {
						cnt, _ := srv.Sockets().Adapter().ServerCount(context.Background())
						if ack != nil {
							ack(cnt)
						}
					})
				})
			}

			var node1, node2 *socketio.Server
			node1 = socketio.NewServer(socketio.Config{
				ConnectionStateRecovery: recCfg,
				Adapter: func(nsp *socketio.Namespace) socketio.Adapter {
					return socketio.NewClusterAdapterWithHeartbeat(nsp, bus1, clusterOpts, store1)
				},
			})
			defer node1.Close()
			configureNode(node1, "node1")

			node2 = socketio.NewServer(socketio.Config{
				ConnectionStateRecovery: recCfg,
				Adapter: func(nsp *socketio.Namespace) socketio.Adapter {
					return socketio.NewClusterAdapterWithHeartbeat(nsp, bus2, clusterOpts, store2)
				},
			})
			defer node2.Close()
			configureNode(node2, "node2")

			ts1 := httptest.NewServer(node1)
			defer ts1.Close()
			ts2 := httptest.NewServer(node2)
			defer ts2.Close()

			// Wait for 2-node Redis cluster discovery BEFORE accepting JS clients.
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				c1, _ := node1.Sockets().Adapter().ServerCount(context.Background())
				c2, _ := node2.Sockets().Adapter().ServerCount(context.Background())
				if c1 == 2 && c2 == 2 {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}

			// Standalone ClusterEmitter (Go process without a socketio.Server).
			emitterBus, err := redisbus.NewPubSubBus(client, busOpts)
			if err != nil {
				t.Fatal(err)
			}
			defer emitterBus.Close()
			emitter := socketio.NewClusterEmitter(emitterBus, "/")

			// Control HTTP server so JS tests can invoke Go-side cluster actions directly!
			ctrlMux := http.NewServeMux()
			ctrlMux.HandleFunc("/capture-d-on-node2", func(w http.ResponseWriter, r *http.Request) {
				sockMu.Lock()
				clientD = nil
				sockMu.Unlock()
				// Wire Node 2 to initialize Client D and Node 1 to inspect the recovered Client D session!
				node2.OffConnection()
				node2.OnConnection(func(s *socketio.Socket) {
					s.SetData(map[string]any{"origin": "node2", "blob": []byte{4, 5, 6}})
					s.On("initOffset", func(_ []any, ack socketio.AckFunc) {
						_ = s.Emit("init-ready", "node2")
						if ack != nil {
							ack(s.ID())
						}
					})
					s.On("dropRecoverable", func(_ []any, ack socketio.AckFunc) {
						if ack != nil {
							ack("dropping")
						}
						go func() {
							time.Sleep(20 * time.Millisecond)
							if conn := s.Conn(); conn != nil {
								conn.Close(true)
							}
						}()
					})
					s.On("join", func(args []any, ack socketio.AckFunc) {
						for _, a := range args {
							if r, ok := a.(string); ok && r != "" {
								_ = s.Join(r)
							}
						}
						if ack != nil {
							ack(s.Rooms())
						}
					})
					sockMu.Lock()
					clientD = s
					sockMu.Unlock()
				})
				node1.OffConnection()
				node1.OnConnection(func(s *socketio.Socket) {
					s.On("getServerInfo", func(_ []any, ack socketio.AckFunc) {
						if ack != nil {
							ack(map[string]any{
								"id":        s.ID(),
								"recovered": s.Recovered(),
								"rooms":     s.Rooms(),
								"data":      s.Data(),
							})
						}
					})
				})
				w.WriteHeader(http.StatusOK)
			})
			ctrlMux.HandleFunc("/trigger-cross-node-csr", func(w http.ResponseWriter, r *http.Request) {
				// Wait briefly until Client D is disconnected on Node 2.
				dl := time.Now().Add(time.Second)
				for time.Now().Before(dl) {
					sockMu.Lock()
					sd := clientD
					sockMu.Unlock()
					if sd != nil && !sd.Connected() {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				// Emit from Node 1 to "vip" (text + binary) and to "other" (must NOT replay).
				_ = node1.To("vip").Emit("missed-from-n1", []byte{0x11, 0x22, 0x33})
				_ = node1.To("other").Emit("missed-other", "do-not-replay")
				// Emit from standalone ClusterEmitter to "vip".
				_ = emitter.To("vip").Emit("missed-from-emitter", "from-worker")
				time.Sleep(80 * time.Millisecond)
				w.WriteHeader(http.StatusOK)
			})
			ctrlMux.HandleFunc("/emitter-broadcast", func(w http.ResponseWriter, r *http.Request) {
				_ = emitter.To("room-1").Emit("from-go-emitter", "emitter-hello", []byte{0xde, 0xad})
				w.WriteHeader(http.StatusOK)
			})
			ctrlMux.HandleFunc("/emitter-sse", func(w http.ResponseWriter, r *http.Request) {
				_ = emitter.ServerSideEmit("worker-ping", "check")
				w.WriteHeader(http.StatusOK)
			})
			ctrlSrv := httptest.NewServer(ctrlMux)
			defer ctrlSrv.Close()

			_ = strings.TrimSpace

			info := sioClusterInfo{
				Node1URL:       ts1.URL,
				Node2URL:       ts2.URL,
				TriggerBaseURL: ctrlSrv.URL,
			}
			raw, err := json.Marshal(info)
			if err != nil {
				t.Fatal(err)
			}

			script := jsHarnessDir(t) + "/sio_cluster_interop.mjs"
			runNodeScript(t, script, string(raw))
		})
	}
}
