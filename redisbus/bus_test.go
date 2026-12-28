package redisbus

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/redis/go-redis/v9"
)

func TestNewPubSubBusValidationAndDefaults(t *testing.T) {
	if _, err := NewPubSubBus(nil, Options{}); !errors.Is(err, ErrNilClient) {
		t.Fatalf("expected ErrNilClient, got %v", err)
	}

	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	defer client.Close()

	bus, err := NewPubSubBus(client, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if bus.MainChannel() != DefaultChannelPrefix {
		t.Fatalf("expected default main channel %q, got %q", DefaultChannelPrefix, bus.MainChannel())
	}
	if bus.ResponseChannel("node-1") != "socket.io:resp:node-1" {
		t.Fatalf("unexpected response channel: %q", bus.ResponseChannel("node-1"))
	}

	// Custom channel prefix and inverted backoff clamp.
	bus2, err := NewPubSubBus(client, Options{
		ChannelPrefix:       "myapp:sio",
		MinReconnectBackoff: 2 * time.Second,
		MaxReconnectBackoff: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if bus2.MainChannel() != "myapp:sio" || bus2.ResponseChannel("u1") != "myapp:sio:resp:u1" {
		t.Fatalf("unexpected custom channels: main=%q resp=%q", bus2.MainChannel(), bus2.ResponseChannel("u1"))
	}
	if bus2.opts.MaxReconnectBackoff < bus2.opts.MinReconnectBackoff {
		t.Fatalf("expected MaxReconnectBackoff >= MinReconnectBackoff, got %v < %v", bus2.opts.MaxReconnectBackoff, bus2.opts.MinReconnectBackoff)
	}

	// Nil/nil subscribe is a safe no-op.
	unsub, err := bus.Subscribe(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	unsub()

	// Close is idempotent and subsequent operations return ErrBusClosed.
	if err := bus.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bus.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := bus.Publish(context.Background(), socketio.ClusterMessage{Type: socketio.MessageTypeHeartbeat}); !errors.Is(err, ErrBusClosed) {
		t.Fatalf("expected ErrBusClosed on Publish, got %v", err)
	}
	if err := bus.PublishResponse(context.Background(), "u1", socketio.ClusterResponse{Type: socketio.MessageTypeHeartbeat}); !errors.Is(err, ErrBusClosed) {
		t.Fatalf("expected ErrBusClosed on PublishResponse, got %v", err)
	}
	if _, err := bus.Subscribe(nil, nil); !errors.Is(err, ErrBusClosed) {
		t.Fatalf("expected ErrBusClosed on Subscribe, got %v", err)
	}
}

func TestCodecAndKeyPartSafety(t *testing.T) {
	if normalizeNSP("") != "/" || normalizeNSP("chat") != "/chat" || normalizeNSP("/room/1") != "/room/1" {
		t.Fatalf("unexpected normalizeNSP results")
	}
	// Hash tag characters in namespace must never leak into encoded key parts.
	weird := "/org/{tenant}:v1/room"
	enc := encodeKeyPart(weird)
	if strings.ContainsAny(enc, "{}:/ ") {
		t.Fatalf("encoded key part must not contain Redis cluster hash-tag or delimiter chars, got %q", enc)
	}
	if encodeKeyPart(weird) == encodeKeyPart("/org/tenant/v1/room") {
		t.Fatalf("encodeKeyPart must be injective")
	}
}

func TestPubSubBusBroadcastAndDirectedResponse(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := uniqueTestPrefix(t, "pubsub")

	busA, err := NewPubSubBus(client, Options{ChannelPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer busA.Close()

	busB, err := NewPubSubBus(client, Options{ChannelPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer busB.Close()

	var mu sync.Mutex
	var gotOnA []socketio.ClusterMessage
	var gotRespA []socketio.ClusterResponse
	var gotOnB []socketio.ClusterMessage
	var gotRespB []socketio.ClusterResponse
	var gotPlainMsg []socketio.ClusterMessage
	var gotPlainRespOnA []socketio.ClusterResponse

	unsubA, err := busA.SubscribeNode("node-a",
		func(msg socketio.ClusterMessage, offset string) {
			mu.Lock()
			gotOnA = append(gotOnA, msg)
			mu.Unlock()
		},
		func(resp socketio.ClusterResponse) {
			mu.Lock()
			gotRespA = append(gotRespA, resp)
			mu.Unlock()
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	unsubB, err := busB.SubscribeNode("node-b",
		func(msg socketio.ClusterMessage, offset string) {
			mu.Lock()
			gotOnB = append(gotOnB, msg)
			mu.Unlock()
		},
		func(resp socketio.ClusterResponse) {
			mu.Lock()
			gotRespB = append(gotRespB, resp)
			mu.Unlock()
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer unsubB()

	unsubPlainB, err := busB.Subscribe(
		func(msg socketio.ClusterMessage, offset string) {
			mu.Lock()
			gotPlainMsg = append(gotPlainMsg, msg)
			mu.Unlock()
		},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer unsubPlainB()

	unsubPlainA, err := busA.Subscribe(
		nil,
		func(resp socketio.ClusterResponse) {
			mu.Lock()
			gotPlainRespOnA = append(gotPlainRespOnA, resp)
			mu.Unlock()
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer unsubPlainA()

	// 1. Broadcast with binary payload from node-a -> reaches node-b and plain subscriber on busB, NOT node-a itself.
	binPayload := []byte{0x00, 0x01, 0x7f, 0xff}
	if _, err := busA.Publish(context.Background(), socketio.ClusterMessage{
		UID:  "node-a",
		NSP:  "/chat",
		Type: socketio.MessageTypeBroadcast,
		Data: binPayload,
	}); err != nil {
		t.Fatal(err)
	}

	// 2. Directed response to node-a -> reaches ONLY node-a (and plain response subscriber on busA), NOT node-b.
	if err := busB.PublishResponse(context.Background(), "node-a", socketio.ClusterResponse{
		UID:          "node-b",
		RequesterUID: "node-a",
		NSP:          "/chat",
		Type:         socketio.MessageTypeFetchSocketsResponse,
		Data:         "only-for-a",
	}); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(gotOnB) == 1 && len(gotPlainMsg) == 1 && len(gotRespA) == 1 && len(gotPlainRespOnA) == 1
	}, "expected broadcast and directed response delivered")

	time.Sleep(30 * time.Millisecond)

	mu.Lock()
	if len(gotOnA) != 0 {
		t.Fatalf("expected node-a not to receive its own broadcast, got %+v", gotOnA)
	}
	if len(gotRespB) != 0 {
		t.Fatalf("expected node-b not to receive node-a's directed response, got %+v", gotRespB)
	}
	gotBin, ok := gotOnB[0].Data.([]byte)
	if !ok || string(gotBin) != string(binPayload) {
		t.Fatalf("expected binary payload preserved across Redis, got %T %v", gotOnB[0].Data, gotOnB[0].Data)
	}
	if gotRespA[0].Data != "only-for-a" || gotRespA[0].RequesterUID != "node-a" {
		t.Fatalf("unexpected directed response on node-a: %+v", gotRespA[0])
	}
	mu.Unlock()

	// 3. Unsubscribe node-a (idempotent); further responses to node-a must not be received.
	unsubA()
	unsubA()
	if err := busB.PublishResponse(context.Background(), "node-a", socketio.ClusterResponse{
		UID:          "node-b",
		RequesterUID: "node-a",
		Type:         socketio.MessageTypeServerSideEmitResponse,
		Data:         "after-unsub",
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	if len(gotRespA) != 1 {
		t.Fatalf("expected no response after unsubA, got %d", len(gotRespA))
	}
	mu.Unlock()
}

func TestPubSubBusShardedPubSub(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := uniqueTestPrefix(t, "sharded")

	busA, err := NewPubSubBus(client, Options{
		ChannelPrefix: prefix,
		ShardedPubSub: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer busA.Close()

	busB, err := NewPubSubBus(client, Options{
		ChannelPrefix: prefix,
		ShardedPubSub: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer busB.Close()

	var mu sync.Mutex
	var gotOnB []socketio.ClusterMessage
	var gotResp1, gotResp2 []socketio.ClusterResponse

	unsubA, err := busA.SubscribeNode("shard-node-1", nil, func(resp socketio.ClusterResponse) {
		mu.Lock()
		gotResp1 = append(gotResp1, resp)
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("SubscribeNode sharded node-1 failed: %v", err)
	}

	unsubA2, err := busA.SubscribeNode("shard-node-2", nil, func(resp socketio.ClusterResponse) {
		mu.Lock()
		gotResp2 = append(gotResp2, resp)
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("SubscribeNode sharded node-2 failed: %v", err)
	}

	unsubB, err := busB.SubscribeNode("shard-node-3", func(msg socketio.ClusterMessage, offset string) {
		mu.Lock()
		gotOnB = append(gotOnB, msg)
		mu.Unlock()
	}, nil)
	if err != nil {
		t.Fatalf("SubscribeNode sharded node-3 failed: %v", err)
	}
	defer unsubB()

	// 1. SPUBLISH broadcast with binary payload.
	bin := []byte{1, 2, 3, 4}
	if _, err := busA.Publish(context.Background(), socketio.ClusterMessage{
		UID:  "shard-node-1",
		NSP:  "/",
		Type: socketio.MessageTypeBroadcast,
		Data: bin,
	}); err != nil {
		t.Fatalf("SPublish failed: %v", err)
	}

	// 2. SPUBLISH directed response to shard-node-2 only.
	if err := busB.PublishResponse(context.Background(), "shard-node-2", socketio.ClusterResponse{
		UID:          "shard-node-3",
		RequesterUID: "shard-node-2",
		NSP:          "/",
		Type:         socketio.MessageTypeServerSideEmitResponse,
		Data:         "sharded-reply",
	}); err != nil {
		t.Fatalf("SPublish response failed: %v", err)
	}

	waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(gotOnB) == 1 && len(gotResp2) == 1
	}, "expected sharded pubsub broadcast and directed response")

	mu.Lock()
	if len(gotResp1) != 0 {
		t.Fatalf("expected shard-node-1 not to receive shard-node-2 response, got %+v", gotResp1)
	}
	if gotResp2[0].Data != "sharded-reply" {
		t.Fatalf("unexpected sharded response: %+v", gotResp2[0])
	}
	mu.Unlock()

	unsubA()
	unsubA2()
}

func TestPubSubBusRESP2AndRESP3AndFIFO(t *testing.T) {
	for _, proto := range []int{2, 3} {
		t.Run(fmt.Sprintf("resp%d", proto), func(t *testing.T) {
			base := newTestRedisClient(t)
			// Extract addr from either REDIS_URL or ephemeral client options.
			var opts redis.Options
			if rawURL := redisURLFromEnv(); rawURL != "" {
				parsed, err := redis.ParseURL(rawURL)
				if err != nil {
					t.Fatal(err)
				}
				opts = *parsed
			} else if rc, ok := base.(*redis.Client); ok {
				opts = *rc.Options()
			}
			opts.Protocol = proto
			client := redis.NewClient(&opts)
			defer client.Close()

			prefix := uniqueTestPrefix(t, fmt.Sprintf("fifo-resp%d", proto))
			busA, err := NewPubSubBus(client, Options{ChannelPrefix: prefix})
			if err != nil {
				t.Fatal(err)
			}
			defer busA.Close()
			busB, err := NewPubSubBus(client, Options{ChannelPrefix: prefix})
			if err != nil {
				t.Fatal(err)
			}
			defer busB.Close()

			var mu sync.Mutex
			var got []int
			var gotResp []string
			unsubB, err := busB.SubscribeNode("node-b", func(msg socketio.ClusterMessage, _ string) {
				mu.Lock()
				got = append(got, int(msg.Data.(float64)))
				mu.Unlock()
			}, func(resp socketio.ClusterResponse) {
				mu.Lock()
				gotResp = append(gotResp, resp.Data.(string))
				mu.Unlock()
			})
			if err != nil {
				t.Fatal(err)
			}
			defer unsubB()

			// Burst 40 messages -> verify strict FIFO delivery order.
			const count = 40
			for i := 0; i < count; i++ {
				if _, err := busA.Publish(context.Background(), socketio.ClusterMessage{
					UID:  "node-a",
					NSP:  "/",
					Type: socketio.MessageTypeBroadcast,
					Data: i,
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := busA.PublishResponse(context.Background(), "node-b", socketio.ClusterResponse{
				UID:          "node-a",
				RequesterUID: "node-b",
				Type:         socketio.MessageTypeFetchSocketsResponse,
				Data:         "resp-ok",
			}); err != nil {
				t.Fatal(err)
			}

			waitUntil(t, 2*time.Second, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(got) == count && len(gotResp) == 1
			}, "expected all burst messages and directed response delivered")

			mu.Lock()
			for i := 0; i < count; i++ {
				if got[i] != i {
					mu.Unlock()
					t.Fatalf("FIFO violation on RESP%d at %d: got %d", proto, i, got[i])
				}
			}
			if gotResp[0] != "resp-ok" {
				mu.Unlock()
				t.Fatalf("unexpected response on RESP%d: %q", proto, gotResp[0])
			}
			mu.Unlock()
		})
	}
}

func TestPubSubBusReconnectAfterRedisRestart(t *testing.T) {
	for _, sharded := range []bool{false, true} {
		name := "standard"
		if sharded {
			name = "sharded"
		}
		t.Run(name, func(t *testing.T) {
			bin, err := exec.LookPath("redis-server")
			if err != nil {
				t.Skip("redis-server binary not found; skipping reconnect test")
			}

			port := freeTCPPort(t)
			addr := fmt.Sprintf("127.0.0.1:%d", port)
			startRedis := func() *exec.Cmd {
				cmd := exec.Command(bin,
					"--port", strconv.Itoa(port),
					"--bind", "127.0.0.1",
					"--save", "",
					"--appendonly", "no",
					"--loglevel", "warning",
				)
				if err := cmd.Start(); err != nil {
					t.Fatalf("start redis-server: %v", err)
				}
				return cmd
			}

			cmd1 := startRedis()
			defer func() {
				if cmd1 != nil && cmd1.Process != nil {
					_ = cmd1.Process.Kill()
					_, _ = cmd1.Process.Wait()
				}
			}()

			client := redis.NewClient(&redis.Options{Addr: addr})
			defer client.Close()
			waitForRedisReady(t, client)

			var errSeen atomic.Int32
			busA, err := NewPubSubBus(client, Options{
				ChannelPrefix:       uniqueTestPrefix(t, "reconnect-"+name),
				ShardedPubSub:       sharded,
				MinReconnectBackoff: 25 * time.Millisecond,
				MaxReconnectBackoff: 100 * time.Millisecond,
				OnError:             func(error) { errSeen.Add(1) },
			})
			if err != nil {
				t.Fatal(err)
			}
			defer busA.Close()

			busB, err := NewPubSubBus(client, Options{
				ChannelPrefix:       busA.opts.ChannelPrefix,
				ShardedPubSub:       sharded,
				MinReconnectBackoff: 25 * time.Millisecond,
				MaxReconnectBackoff: 100 * time.Millisecond,
				OnError:             func(error) { errSeen.Add(1) },
			})
			if err != nil {
				t.Fatal(err)
			}
			defer busB.Close()

			var mu sync.Mutex
			var received []string
			var receivedResp []string
			_, err = busB.SubscribeNode("node-b", func(msg socketio.ClusterMessage, _ string) {
				mu.Lock()
				received = append(received, msg.Data.(string))
				mu.Unlock()
			}, func(resp socketio.ClusterResponse) {
				mu.Lock()
				receivedResp = append(receivedResp, resp.Data.(string))
				mu.Unlock()
			})
			if err != nil {
				t.Fatal(err)
			}

			// Verify baseline delivery before restart.
			if _, err := busA.Publish(context.Background(), socketio.ClusterMessage{
				UID:  "node-a",
				NSP:  "/",
				Type: socketio.MessageTypeBroadcast,
				Data: "before-restart",
			}); err != nil {
				t.Fatal(err)
			}
			if err := busA.PublishResponse(context.Background(), "node-b", socketio.ClusterResponse{
				UID:          "node-a",
				RequesterUID: "node-b",
				Type:         socketio.MessageTypeFetchSocketsResponse,
				Data:         "resp-before",
			}); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, time.Second, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(received) == 1 && received[0] == "before-restart" && len(receivedResp) == 1 && receivedResp[0] == "resp-before"
			}, "expected baseline message and response before Redis restart")

			// Kill Redis and restart on the same port to simulate failover / restart.
			_ = cmd1.Process.Kill()
			_, _ = cmd1.Process.Wait()
			cmd1 = nil

			time.Sleep(60 * time.Millisecond)
			cmd2 := startRedis()
			cmd1 = cmd2
			waitForRedisReady(t, client)

			// Wait until busB reconnects BOTH main channel and directed response channel.
			waitUntil(t, 3*time.Second, func() bool {
				_, pubErr := busA.Publish(context.Background(), socketio.ClusterMessage{
					UID:  "node-a",
					NSP:  "/",
					Type: socketio.MessageTypeBroadcast,
					Data: "after-restart",
				})
				respErr := busA.PublishResponse(context.Background(), "node-b", socketio.ClusterResponse{
					UID:          "node-a",
					RequesterUID: "node-b",
					Type:         socketio.MessageTypeFetchSocketsResponse,
					Data:         "resp-after",
				})
				if pubErr != nil || respErr != nil {
					return false
				}
				mu.Lock()
				defer mu.Unlock()
				gotMsg := false
				for _, s := range received {
					if s == "after-restart" {
						gotMsg = true
					}
				}
				gotResp := false
				for _, s := range receivedResp {
					if s == "resp-after" {
						gotResp = true
					}
				}
				if gotMsg && gotResp {
					return true
				}
				time.Sleep(25 * time.Millisecond)
				return false
			}, "expected busB to reconnect and receive both broadcast and directed response after Redis restart")

			// Closing buses must NOT close the caller's Redis client.
			if err := busA.Close(); err != nil {
				t.Fatal(err)
			}
			if err := busB.Close(); err != nil {
				t.Fatal(err)
			}
			if err := client.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("expected caller's redis client to remain open after bus.Close(), got %v", err)
			}
		})
	}
}

func TestRedisClusterMultiNamespaceIsolation(t *testing.T) {
	client := newTestRedisClient(t)
	opts := Options{ChannelPrefix: uniqueTestPrefix(t, "multinsp")}
	bus1, err := NewPubSubBus(client, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer bus1.Close()
	bus2, err := NewPubSubBus(client, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer bus2.Close()

	cOpts := socketio.ClusterAdapterOptions{
		HeartbeatInterval: 100 * time.Millisecond,
		HeartbeatTimeout:  600 * time.Millisecond,
	}
	srv1 := socketio.NewServer(socketio.Config{Adapter: socketio.NewClusterAdapterFactory(bus1, cOpts)})
	defer srv1.Close()
	srv2 := socketio.NewServer(socketio.Config{Adapter: socketio.NewClusterAdapterFactory(bus2, cOpts)})
	defer srv2.Close()

	// Open "/chat" on both nodes; leave "/" empty.
	chat1 := srv1.Of("/chat")
	chat2 := srv2.Of("/chat")

	waitUntil(t, 3*time.Second, func() bool {
		cRoot1, _ := srv1.Sockets().Adapter().ServerCount(context.Background())
		cRoot2, _ := srv2.Sockets().Adapter().ServerCount(context.Background())
		cChat1, _ := chat1.Adapter().ServerCount(context.Background())
		cChat2, _ := chat2.Adapter().ServerCount(context.Background())
		return cRoot1 == 2 && cRoot2 == 2 && cChat1 == 2 && cChat2 == 2
	}, "expected both / and /chat namespaces discovered across Redis")

	// Connect 1 client to "/chat" on each node.
	ts1 := httptest.NewServer(srv1)
	defer ts1.Close()
	ts2 := httptest.NewServer(srv2)
	defer ts2.Close()

	c1, _ := dialTestSocketIO(t, ts1.URL, "/chat", `{}`)
	defer c1.CloseNow()
	c2, _ := dialTestSocketIO(t, ts2.URL, "/chat", `{}`)
	defer c2.CloseNow()

	waitUntil(t, 2*time.Second, func() bool {
		remotes, err := chat1.FetchSockets()
		return err == nil && len(remotes) == 2
	}, "expected 2 sockets in /chat across Redis")

	// Root "/" FetchSockets must return 0 (no cross-namespace response leak on shared PubSubBus!).
	rootRemotes, err := srv1.FetchSockets()
	if err != nil || len(rootRemotes) != 0 {
		t.Fatalf("expected 0 sockets on / (no cross-nsp leak), got len=%d err=%v", len(rootRemotes), err)
	}
}

func TestRedisClusterEndToEnd(t *testing.T) {
	for _, sharded := range []bool{false, true} {
		name := "standard-pubsub"
		if sharded {
			name = "sharded-pubsub"
		}
		t.Run(name, func(t *testing.T) {
			client := newTestRedisClient(t)
			prefix := uniqueTestPrefix(t, "cluster-"+name)
			opts := Options{
				ChannelPrefix:      prefix,
				ShardedPubSub:      sharded,
				MinReconnectBackoff: 25 * time.Millisecond,
				MaxReconnectBackoff: 200 * time.Millisecond,
			}

			bus1, err := NewPubSubBus(client, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer bus1.Close()
			bus2, err := NewPubSubBus(client, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer bus2.Close()
			bus3, err := NewPubSubBus(client, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer bus3.Close()

			clusterAdapterOpts := socketio.ClusterAdapterOptions{
				HeartbeatInterval: 100 * time.Millisecond,
				HeartbeatTimeout:  600 * time.Millisecond,
			}
			newNode := func(bus *PubSubBus) (*socketio.Server, *httptest.Server) {
				srv := socketio.NewServer(socketio.Config{
					Adapter: socketio.NewClusterAdapterFactory(bus, clusterAdapterOpts),
				})
				ts := httptest.NewServer(srv)
				t.Cleanup(func() {
					ts.Close()
					_ = srv.Close()
				})
				return srv, ts
			}

			srv1, ts1 := newNode(bus1)
			srv2, ts2 := newNode(bus2)
			srv3, _ := newNode(bus3)

			// 1. Verify cluster discovery across all 3 nodes via Redis Pub/Sub.
			waitUntil(t, 3*time.Second, func() bool {
				c1, _ := srv1.Sockets().Adapter().ServerCount(context.Background())
				c2, _ := srv2.Sockets().Adapter().ServerCount(context.Background())
				c3, _ := srv3.Sockets().Adapter().ServerCount(context.Background())
				return c1 == 3 && c2 == 3 && c3 == 3
			}, "expected 3 cluster nodes discovered via Redis")

			// 2. Connect clients to Node 1 and Node 2, verify Emit + EmitWithAck + binary + FetchSockets + ServerSideEmit.
			sseCh := make(chan string, 4)
			srv2.OnServerSideEvent("cluster-ping", func(args []any, ack socketio.AckFunc) {
				if len(args) > 0 {
					sseCh <- fmt.Sprint(args[0])
				}
				if ack != nil {
					ack("pong-from-2")
				}
			})
			srv3.OnServerSideEvent("cluster-ping", func(args []any, ack socketio.AckFunc) {
				if ack != nil {
					ack("pong-from-3")
				}
			})

			ackHandler := func(s *socketio.Socket) {
				s.On("ping-ack", func(args []any, ack socketio.AckFunc) {
					if ack != nil {
						ack("ack:" + fmt.Sprint(args[0]))
					}
				})
			}
			srv1.OnConnection(ackHandler)
			srv2.OnConnection(ackHandler)

			c1, resp1 := dialTestSocketIO(t, ts1.URL, "/", "")
			defer c1.CloseNow()
			c2, resp2 := dialTestSocketIO(t, ts2.URL, "/", "")
			defer c2.CloseNow()
			_ = resp1
			_ = resp2

			waitUntil(t, 2*time.Second, func() bool {
				socks, err := srv1.FetchSockets()
				return err == nil && len(socks) == 2
			}, "expected FetchSockets across Redis cluster to return 2 sockets")

			// Emit binary from Node 1 -> both Node 1 and Node 2 clients receive header + binary attachment!
			binMsg := []byte{0xde, 0xad, 0xbe, 0xef}
			if err := srv1.Emit("bin-ev", binMsg); err != nil {
				t.Fatal(err)
			}
			_, hdr1 := readNonPing(t, c1)
			_, att1 := readNonPing(t, c1)
			_, hdr2 := readNonPing(t, c2)
			_, att2 := readNonPing(t, c2)
			if !strings.Contains(string(hdr1), "bin-ev") || string(att1) != string(binMsg) {
				t.Fatalf("expected bin-ev + binary payload on c1: hdr=%q att=%x", hdr1, att1)
			}
			if !strings.Contains(string(hdr2), "bin-ev") || string(att2) != string(binMsg) {
				t.Fatalf("expected bin-ev + binary payload on c2: hdr=%q att=%x", hdr2, att2)
			}

			// ServerSideEmitWithAck across Redis cluster (Node 1 -> Node 2 & Node 3).
			resps, err := srv1.ServerSideEmitWithAck(context.Background(), "cluster-ping", 2*time.Second, "hello-peers")
			if err != nil {
				t.Fatalf("ServerSideEmitWithAck failed: %v", err)
			}
			if len(resps) != 2 {
				t.Fatalf("expected 2 ServerSideEmitWithAck responses, got %#v", resps)
			}

			// 3. Standalone ClusterEmitter via Redis (no socketio.Server needed!).
			emitterBus, err := NewPubSubBus(client, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer emitterBus.Close()
			emitter := socketio.NewClusterEmitter(emitterBus, "/")
			if err := emitter.Emit("from-emitter", "redis-payload"); err != nil {
				t.Fatal(err)
			}
			_, gotEm1 := readNonPing(t, c1)
			_, gotEm2 := readNonPing(t, c2)
			if !strings.Contains(string(gotEm1), "from-emitter") || !strings.Contains(string(gotEm2), "from-emitter") {
				t.Fatalf("expected ClusterEmitter broadcast on both clients: c1=%q c2=%q", gotEm1, gotEm2)
			}

			// 4. Closing Node 3 broadcasts ADAPTER_CLOSE -> ServerCount drops to 2 on Node 1 & Node 2.
			_ = srv3.Close()
			waitUntil(t, 2*time.Second, func() bool {
				cnt, _ := srv1.Sockets().Adapter().ServerCount(context.Background())
				return cnt == 2
			}, "expected ServerCount to drop to 2 after Node 3 closes")
		})
	}
}
