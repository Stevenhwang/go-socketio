package redisadapter_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/redisadapter"
	"github.com/Stevenhwang/go-socketio/redisemitter"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func waitRedisGoroutinesToSettle(t *testing.T, baseline, tolerance int) int {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var cur int
	for time.Now().Before(deadline) {
		runtime.GC()
		time.Sleep(30 * time.Millisecond)
		cur = runtime.NumGoroutine()
		if cur <= baseline+tolerance {
			return cur
		}
	}
	runtime.GC()
	time.Sleep(30 * time.Millisecond)
	return runtime.NumGoroutine()
}

func TestRedisFlowDeterministicEmitterRecoveryLocalIsolationAndStreamTTL(t *testing.T) {
	flushTestRedis(t)
	rdb := newRedisClient(t)
	ctx := context.Background()

	// 1. RecoveryStore preserves Go int/int64/float64/[]byte/string types, skips Local: true writes,
	//    and preserves sub-millisecond ConnectedAt precision!
	srvRec := socketio.NewServer(socketio.Config{
		ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
		},
	})
	defer srvRec.Close()
	store := redisadapter.NewRecoveryStore(rdb, srvRec.Of("/types"), "test:rec")

	now := time.Now()
	binVal := []byte{0x01, 0x02, 0xAB, 0xCD}
	err := store.PersistSession(socketio.PersistedSession{
		SID:            "sid-1",
		PID:            "pid-types-1",
		Rooms:          []string{"sid-1", "r1"},
		ConnectedAt:    now,
		DisconnectedAt: now,
		Data: map[string]any{
			"i":   42,
			"i64": int64(9007199254740993),
			"f64": 3.5,
			"bin": binVal,
			"str": "ok",
			"bad": make(chan int), // non-JSON-serializable: skipped without failing PersistSession!
		},
	})
	if err != nil {
		t.Fatalf("PersistSession failed: %v", err)
	}
	// Local: true packet must NOT be recorded in shared Redis RecoveryStore!
	_ = store.RecordPacket("local-off", socketio.EncodedPacket{Header: `2["local-only"]`}, socketio.BroadcastOptions{
		Rooms: []string{"r1"},
		Flags: socketio.BroadcastFlags{Local: true},
	})
	// Packet emitted 200us AFTER ConnectedAt must be included even within the same millisecond!
	_ = store.RecordPacket("after-conn", socketio.EncodedPacket{Header: `2["after"]`}, socketio.BroadcastOptions{
		Rooms: []string{"r1"},
	})
	restored, ok := store.RestoreSession("pid-types-1", "")
	if !ok || restored == nil {
		t.Fatalf("expected RestoreSession to succeed")
	}
	if len(restored.MissedPackets) != 1 || restored.MissedPackets[0].Header != `2["after"]` {
		t.Fatalf("expected only non-local packet ['after'], got %+v", restored.MissedPackets)
	}
	if v, ok := restored.Data["i"].(int); !ok || v != 42 {
		t.Fatalf("restored Data[i] = (%T, %v), want int(42)", restored.Data["i"], restored.Data["i"])
	}
	if v, ok := restored.Data["i64"].(int64); !ok || v != 9007199254740993 {
		t.Fatalf("restored Data[i64] = (%T, %v), want int64(9007199254740993)", restored.Data["i64"], restored.Data["i64"])
	}
	if v, ok := restored.Data["f64"].(float64); !ok || v != 3.5 {
		t.Fatalf("restored Data[f64] = (%T, %v), want float64(3.5)", restored.Data["f64"], restored.Data["f64"])
	}
	if v, ok := restored.Data["bin"].([]byte); !ok || !bytes.Equal(v, binVal) {
		t.Fatalf("restored Data[bin] = (%T, %x), want []byte(%x)", restored.Data["bin"], v, binVal)
	}
	if v, ok := restored.Data["str"].(string); !ok || v != "ok" {
		t.Fatalf("restored Data[str] = (%T, %v), want string(ok)", restored.Data["str"], restored.Data["str"])
	}

	// 2. ModeStreams targeted response stream has TTL > 0 and is deleted on Unsubscribe!
	streamBus := redisadapter.NewBus(rdb, nil, redisadapter.Config{
		Mode:       redisadapter.ModeStreams,
		StreamName: "test:ttl-stream",
	})
	var gotResp = make(chan socketio.ClusterResponse, 1)
	if err := streamBus.Subscribe(ctx, "node-ttl", "/ttl",
		func(msg socketio.ClusterMessage) {},
		func(resp socketio.ClusterResponse) { gotResp <- resp },
	); err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	if err := streamBus.PublishResponse(ctx, "node-ttl", socketio.ClusterResponse{
		Type:      socketio.MsgFetchSocketsResponse,
		UID:       "peer",
		TargetUID: "node-ttl",
		NSP:       "/ttl",
		RequestID: "req-1",
	}); err != nil {
		t.Fatalf("PublishResponse failed: %v", err)
	}
	select {
	case <-gotResp:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for targeted stream response")
	}
	respKey := socketio.RedisStreamResponseKey("test:ttl-stream", "node-ttl", "/ttl")
	pttl, err := rdb.PTTL(ctx, respKey).Result()
	if err != nil || pttl <= 0 {
		t.Fatalf("expected positive PTTL on response stream key %q, got (%v, %v)", respKey, pttl, err)
	}
	if err := streamBus.Unsubscribe(ctx, "node-ttl", "/ttl"); err != nil {
		t.Fatalf("Unsubscribe failed: %v", err)
	}
	exists, err := rdb.Exists(ctx, respKey).Result()
	if err != nil || exists != 0 {
		t.Fatalf("expected response stream key %q deleted on Unsubscribe, exists=%d err=%v", respKey, exists, err)
	}
	// Publish after Bus.Close() must return ErrBusClosed!
	_ = streamBus.Close()
	if _, err := streamBus.Publish(ctx, socketio.ClusterMessage{Type: socketio.MsgBroadcast, NSP: "/ttl"}); err != redisadapter.ErrBusClosed {
		t.Fatalf("Publish after Close = %v, want ErrBusClosed", err)
	}
}

func TestRedisStandaloneEmitterDeterministicRecoveryOffsetNoDuplicateRedisEntries(t *testing.T) {
	for _, mode := range []redisadapter.TransportMode{redisadapter.ModePubSub, redisadapter.ModeStreams} {
		t.Run(string(mode), func(t *testing.T) {
			flushTestRedis(t)
			rdb := newRedisClient(t)

			makeNode := func(id string) (*socketio.Server, *httptest.Server) {
				s := socketio.NewServer(socketio.Config{
					ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
						Enabled:                  true,
						MaxDisconnectionDuration: 5 * time.Second,
					},
					AdapterFactory: func(n *socketio.Namespace) socketio.Adapter {
						return redisadapter.NewAdapter(n, rdb, nil, redisadapter.Config{
							Mode:                mode,
							ChannelPrefix:       "test:emrec-" + string(mode),
							StreamName:          "test:emrec-stream-" + string(mode),
							EnableRecoveryStore: true,
							RecoveryKeyPrefix:   "test:emreckey:" + string(mode),
							Cluster: socketio.ClusterAdapterOptions{
								ServerID:          id,
								HeartbeatInterval: 50 * time.Millisecond,
								HeartbeatTimeout:  300 * time.Millisecond,
							},
						})
					},
					Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
				})
				return s, httptest.NewServer(s)
			}

			n1, ts1 := makeNode("emrec-1")
			n2, ts2 := makeNode("emrec-2")
			defer func() {
				_ = n1.Close()
				ts1.Close()
				_ = n2.Close()
				ts2.Close()
			}()

			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) && (n1.Sockets().Adapter().ServerCount() != 2 || n2.Sockets().Adapter().ServerCount() != 2) {
				time.Sleep(15 * time.Millisecond)
			}

			// Connect client to node 1, disconnect recoverably, then emit ONCE via standalone RedisEmitter!
			w1 := dialWS(t, ts1.URL)
			defer w1.conn.CloseNow()
			origSID, origPID := w1.connectMain("")
			n1Sock := n1.Sockets().Sockets()[0]
			_ = n1Sock.Conn().DisconnectWithReason(engineio.CloseReasonTransportClose, true, nil)
			_ = w1.conn.CloseNow()
			time.Sleep(30 * time.Millisecond)

			em := redisemitter.NewEmitter(rdb, redisemitter.Config{
				Mode:          redisemitter.TransportMode(mode),
				ChannelPrefix: "test:emrec-" + string(mode),
				StreamName:    "test:emrec-stream-" + string(mode),
			})
			if err := em.Emit(context.Background(), "once-only", "payload"); err != nil {
				t.Fatalf("redisemitter Emit failed: %v", err)
			}
			time.Sleep(60 * time.Millisecond)

			// Verify Redis ZSET has strictly ONE entry for the single emitter broadcast (NO N× duplicate writes!).
			pktsKey := "test:emreckey:" + string(mode) + ":{/}:pkts"
			offsKey := "test:emreckey:" + string(mode) + ":{/}:offs"
			if cnt, err := rdb.ZCard(context.Background(), offsKey).Result(); err != nil || cnt != 1 {
				t.Fatalf("expected strictly 1 deduplicated offset in Redis (%s), got cnt=%d err=%v", offsKey, cnt, err)
			}
			if cnt, err := rdb.ZCard(context.Background(), pktsKey).Result(); err != nil || cnt != 1 {
				t.Fatalf("expected strictly 1 deduplicated packet in Redis (%s), got cnt=%d err=%v", pktsKey, cnt, err)
			}

			// Recover on NODE 2 with offset="" -> receives strictly ONE "once-only" packet and restores origSID!
			w2 := dialWS(t, ts2.URL)
			defer w2.conn.CloseNow()
			w2.sendText("40" + fmt.Sprintf(`{"pid":%q,"offset":""}`, origPID))
			_, missedFrame := w2.readNonPing()
			_, ackFrame := w2.readNonPing()
			if !strings.Contains(missedFrame, "once-only") {
				t.Fatalf("expected once-only missed packet, got %q", missedFrame)
			}
			if !strings.Contains(ackFrame, origSID) {
				t.Fatalf("expected restored origSID %s, got %q", origSID, ackFrame)
			}
		})
	}
}

func TestRedisAdapterGoroutineLeakStability(t *testing.T) {
	flushTestRedis(t)
	rdb := newRedisClient(t)

	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	for cycle := 0; cycle < 3; cycle++ {
		for _, mode := range []redisadapter.TransportMode{redisadapter.ModePubSub, redisadapter.ModeStreams} {
			prefix := fmt.Sprintf("test:leak:%d:%s", cycle, mode)
			sName := fmt.Sprintf("test:leakstream:%d:%s", cycle, mode)

			srv := socketio.NewServer(socketio.Config{
				ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
					Enabled:                  true,
					MaxDisconnectionDuration: 2 * time.Second,
				},
				AdapterFactory: func(n *socketio.Namespace) socketio.Adapter {
					return redisadapter.NewAdapter(n, rdb, nil, redisadapter.Config{
						Mode:                mode,
						ChannelPrefix:       prefix,
						StreamName:          sName,
						EnableRecoveryStore: true,
						RecoveryKeyPrefix:   prefix + ":rec",
						Cluster: socketio.ClusterAdapterOptions{
							HeartbeatInterval: 50 * time.Millisecond,
							HeartbeatTimeout:  200 * time.Millisecond,
							RequestTimeout:    200 * time.Millisecond,
						},
					})
				},
				Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
			})
			srv.OnConnection(func(s *socketio.Socket) {
				_ = s.Join("room1")
			})
			ts := httptest.NewServer(srv)

			c := dialWS(t, ts.URL)
			c.connectMain("")
			em := redisemitter.NewEmitter(rdb, redisemitter.Config{
				Mode:          redisemitter.TransportMode(mode),
				ChannelPrefix: prefix,
				StreamName:    sName,
			})
			_ = em.To("room1").Emit(context.Background(), "hello", "world")
			_, _ = c.readNonPing()
			_ = c.conn.Close(websocket.StatusNormalClosure, "")

			shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = srv.Shutdown(shutCtx)
			shutCancel()
			ts.Close()
		}
	}

	after := waitRedisGoroutinesToSettle(t, baseline, 3)
	if after > baseline+3 {
		t.Fatalf("goroutine leak detected in redisadapter (PubSub & Streams): baseline=%d after=%d", baseline, after)
	}
}
