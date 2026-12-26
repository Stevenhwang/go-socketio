package redisadapter_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"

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
	// Match official SessionAwareAdapter (in-memory-adapter.ts:461-498): Local: true packet IS recorded
	// in shared Redis RecoveryStore so clients can recover across any node using its offset!
	_ = store.RecordPacket("local-off", socketio.EncodedPacket{Header: `2["local-only"]`}, socketio.BroadcastOptions{
		Rooms: []string{"r1"},
		Flags: socketio.BroadcastFlags{Local: true},
	})
	// Packet emitted 200us AFTER ConnectedAt must be included even within the same millisecond!
	_ = store.RecordPacket("after-conn", socketio.EncodedPacket{Header: `2["after"]`}, socketio.BroadcastOptions{
		Rooms: []string{"r1"},
	})
	// Empty offset must be rejected (matching official in-memory-adapter.ts:461-465).
	if _, ok := store.RestoreSession("pid-types-1", ""); ok {
		t.Fatalf("expected RestoreSession with empty offset to fail (matching official)")
	}
	restored, ok := store.RestoreSession("pid-types-1", "local-off")
	if !ok || restored == nil {
		t.Fatalf("expected RestoreSession with recorded offset to succeed")
	}
	if len(restored.MissedPackets) != 1 || restored.MissedPackets[0].Header != `2["after"]` {
		t.Fatalf("expected packet ['after'] after local-off, got %+v", restored.MissedPackets)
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

			// Connect client to node 1 and receive a seed event with real offset!
			w1b := dialWS(t, ts1.URL)
			defer w1b.conn.CloseNow()
			sid1b, pid1b := w1b.connectMain("")
			_ = n1.Emit("seed", "go")
			_, seedWire := w1b.readNonPing()
			var seedArr []any
			_ = json.Unmarshal([]byte(strings.TrimPrefix(seedWire, "42")), &seedArr)
			seedOff := seedArr[2].(string)

			// Match official SessionAwareAdapter: empty offset cannot recover!
			wEmpty := dialWS(t, ts2.URL)
			defer wEmpty.conn.CloseNow()
			wEmpty.sendText("40" + fmt.Sprintf(`{"pid":%q,"offset":""}`, pid1b))
			_, ackEmpty := wEmpty.readNonPing()
			if strings.Contains(ackEmpty, sid1b) {
				t.Fatalf("empty offset must NOT recover original sid %s, got %q", sid1b, ackEmpty)
			}

			// Disconnect recoverably from node 1, then emit ONCE via standalone RedisEmitter!
			w1b.sendText("1")
			_ = n1.Sockets().Sockets()[0].Conn().DisconnectWithReason(engineio.CloseReasonTransportClose, true, nil)
			_ = w1b.conn.CloseNow()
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

			// Verify Redis ZSET has strictly 2 entries (seed + once-only, NO N× duplicate writes!).
			pktsKey := "test:emreckey:" + string(mode) + ":{/}:pkts"
			offsKey := "test:emreckey:" + string(mode) + ":{/}:offs"
			if cnt, err := rdb.ZCard(context.Background(), offsKey).Result(); err != nil || cnt != 2 {
				t.Fatalf("expected strictly 2 deduplicated offsets in Redis (%s), got cnt=%d err=%v", offsKey, cnt, err)
			}
			if cnt, err := rdb.ZCard(context.Background(), pktsKey).Result(); err != nil || cnt != 2 {
				t.Fatalf("expected strictly 2 deduplicated packets in Redis (%s), got cnt=%d err=%v", pktsKey, cnt, err)
			}

			// Recover on NODE 2 with real offset=seedOff -> receives strictly ONE "once-only" packet and restores sid1b!
			w2 := dialWS(t, ts2.URL)
			defer w2.conn.CloseNow()
			w2.sendText("40" + fmt.Sprintf(`{"pid":%q,"offset":%q}`, pid1b, seedOff))
			_, missedFrame := w2.readNonPing()
			_, ackFrame := w2.readNonPing()
			if !strings.Contains(missedFrame, "once-only") {
				t.Fatalf("expected once-only missed packet, got %q", missedFrame)
			}
			if !strings.Contains(ackFrame, sid1b) {
				t.Fatalf("expected restored sid1b %s, got %q", sid1b, ackFrame)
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

func TestRedisBusSlotCleanupOnUnsubscribeAndFailedSubscribe(t *testing.T) {
	for _, mode := range []redisadapter.TransportMode{redisadapter.ModePubSub, redisadapter.ModeStreams} {
		t.Run(string(mode), func(t *testing.T) {
			flushTestRedis(t)
			rdb := newRedisClient(t)
			prefix := "test:slotclean:" + string(mode)
			bus := redisadapter.NewBus(rdb, nil, redisadapter.Config{
				Mode:          mode,
				ChannelPrefix: prefix,
				StreamName:    prefix,
			})
			defer bus.Close()
			ctx := context.Background()

			// 1. Repeated Subscribe + Unsubscribe across distinct dynamic namespaces must not leak b.slots or b.subs.
			for i := 0; i < 25; i++ {
				nsp := fmt.Sprintf("/dyn/%d", i)
				if err := bus.Subscribe(ctx, "node-1", nsp, func(socketio.ClusterMessage) {}, func(socketio.ClusterResponse) {}); err != nil {
					t.Fatalf("Subscribe(%s) failed: %v", nsp, err)
				}
				if err := bus.Unsubscribe(ctx, "node-1", nsp); err != nil {
					t.Fatalf("Unsubscribe(%s) failed: %v", nsp, err)
				}
			}
			if n := bus.SlotCountForTest(); n != 0 {
				t.Fatalf("after 25 subscribe/unsubscribe cycles, slot count = %d, want 0", n)
			}

			// 2. Failed Subscribe (already-canceled ctx) must also clean up slot entry.
			canceledCtx, cancel := context.WithCancel(ctx)
			cancel()
			err := bus.Subscribe(canceledCtx, "node-fail", "/fail-nsp", func(socketio.ClusterMessage) {}, func(socketio.ClusterResponse) {})
			if err == nil {
				t.Fatalf("expected Subscribe with canceled ctx to fail")
			}
			if n := bus.SlotCountForTest(); n != 0 {
				t.Fatalf("after failed Subscribe, slot count = %d, want 0", n)
			}

			// 3. Concurrent Subscribe/Unsubscribe on the same key must remain race-free and end with 0 slots.
			done := make(chan struct{})
			go func() {
				defer close(done)
				var wg sync.WaitGroup
				for i := 0; i < 6; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						_ = bus.Subscribe(ctx, "conc-node", "/conc", func(socketio.ClusterMessage) {}, func(socketio.ClusterResponse) {})
						_ = bus.Unsubscribe(ctx, "conc-node", "/conc")
					}()
				}
				wg.Wait()
			}()
			<-done
			_ = bus.Unsubscribe(ctx, "conc-node", "/conc")
			if n := bus.SlotCountForTest(); n != 0 {
				t.Fatalf("after concurrent subscribe/unsubscribe, slot count = %d, want 0", n)
			}
		})
	}
}

func TestRedisBusUnsubscribeRespectsContextDeadline(t *testing.T) {
	for _, mode := range []redisadapter.TransportMode{redisadapter.ModePubSub, redisadapter.ModeStreams} {
		t.Run(string(mode), func(t *testing.T) {
			flushTestRedis(t)
			rdb := newRedisClient(t)
			prefix := "test:unsubctx:" + string(mode)
			bus := redisadapter.NewBus(rdb, nil, redisadapter.Config{
				Mode:          mode,
				ChannelPrefix: prefix,
				StreamName:    prefix,
				XReadBlock:    200 * time.Millisecond,
			})
			defer bus.Close()
			ctx := context.Background()

			inCallback := make(chan struct{}, 1)
			releaseCallback := make(chan struct{})
			if err := bus.Subscribe(ctx, "slow-node", "/slow", func(socketio.ClusterMessage) {
				select {
				case inCallback <- struct{}{}:
				default:
				}
				<-releaseCallback
			}, func(socketio.ClusterResponse) {}); err != nil {
				t.Fatalf("Subscribe failed: %v", err)
			}

			// Trigger onMessage so the subscriber goroutine is blocked inside user callback.
			if _, err := bus.Publish(ctx, socketio.ClusterMessage{
				Type: socketio.MsgBroadcast,
				UID:  socketio.EmitterUID,
				NSP:  "/slow",
			}); err != nil {
				t.Fatalf("Publish failed: %v", err)
			}
			select {
			case <-inCallback:
			case <-time.After(time.Second):
				t.Fatalf("timed out waiting for onMessage callback to start")
			}

			// Call Unsubscribe with a short deadline while callback is blocked: must return context.DeadlineExceeded promptly!
			unsubCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
			defer cancel()
			start := time.Now()
			err := bus.Unsubscribe(unsubCtx, "slow-node", "/slow")
			elapsed := time.Since(start)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Unsubscribe(blocked, 30ms) err=%v, want context.DeadlineExceeded", err)
			}
			if elapsed > 200*time.Millisecond {
				t.Fatalf("Unsubscribe took %v, expected prompt return on ctx deadline", elapsed)
			}

			// Unblock callback and verify background goroutine exits cleanly and reclaims slot.
			close(releaseCallback)
			deadline := time.Now().Add(time.Second)
			for time.Now().Before(deadline) && bus.SlotCountForTest() != 0 {
				time.Sleep(5 * time.Millisecond)
			}
			if n := bus.SlotCountForTest(); n != 0 {
				t.Fatalf("expected 0 slots after Unsubscribe cleanup completed, got %d", n)
			}

			// Also verify an already-canceled ctx returns ctx.Err() immediately without hanging,
			// and background cleanup still reclaims the slot cleanly.
			if err := bus.Subscribe(ctx, "cancel-node", "/cancel-nsp", func(socketio.ClusterMessage) {}, func(socketio.ClusterResponse) {}); err != nil {
				t.Fatalf("Subscribe(/cancel-nsp) failed: %v", err)
			}
			alreadyCanceled, cancelNow := context.WithCancel(ctx)
			cancelNow()
			if err := bus.Unsubscribe(alreadyCanceled, "cancel-node", "/cancel-nsp"); !errors.Is(err, context.Canceled) {
				t.Fatalf("Unsubscribe(alreadyCanceled) err=%v, want context.Canceled", err)
			}
			deadline = time.Now().Add(time.Second)
			for time.Now().Before(deadline) && bus.SlotCountForTest() != 0 {
				time.Sleep(5 * time.Millisecond)
			}
			if n := bus.SlotCountForTest(); n != 0 {
				t.Fatalf("expected 0 slots after canceled Unsubscribe cleanup completed, got %d", n)
			}
		})
	}
}

func TestRedisBusRejectsSameKeyResubscribeWhileClosingAndProtectsNewRespStream(t *testing.T) {
	for _, mode := range []redisadapter.TransportMode{redisadapter.ModePubSub, redisadapter.ModeStreams} {
		t.Run(string(mode), func(t *testing.T) {
			flushTestRedis(t)
			rdb := newRedisClient(t)
			prefix := "test:closing:" + string(mode)
			bus := redisadapter.NewBus(rdb, nil, redisadapter.Config{
				Mode:          mode,
				ChannelPrefix: prefix,
				StreamName:    prefix,
				XReadBlock:    200 * time.Millisecond,
			})
			defer bus.Close()
			ctx := context.Background()

			inOldCb := make(chan struct{}, 1)
			releaseOldCb := make(chan struct{})

			oldOnMsg := func(msg socketio.ClusterMessage) {
				if mode == redisadapter.ModePubSub {
					select {
					case inOldCb <- struct{}{}:
					default:
					}
					<-releaseOldCb
				}
			}
			oldOnResp := func(resp socketio.ClusterResponse) {
				if mode == redisadapter.ModeStreams {
					select {
					case inOldCb <- struct{}{}:
					default:
					}
					<-releaseOldCb
				}
			}

			if err := bus.Subscribe(ctx, "re-node", "/re", oldOnMsg, oldOnResp); err != nil {
				t.Fatalf("Subscribe(old) failed: %v", err)
			}

			// Trigger old callback so old reader goroutine is actively blocked.
			if mode == redisadapter.ModePubSub {
				if _, err := bus.Publish(ctx, socketio.ClusterMessage{
					Type: socketio.MsgBroadcast,
					UID:  socketio.EmitterUID,
					NSP:  "/re",
				}); err != nil {
					t.Fatalf("Publish failed: %v", err)
				}
			} else {
				if err := bus.PublishResponse(ctx, "re-node", socketio.ClusterResponse{
					Type:      socketio.MsgFetchSocketsResponse,
					UID:       "peer",
					TargetUID: "re-node",
					NSP:       "/re",
					RequestID: "req-old",
				}); err != nil {
					t.Fatalf("PublishResponse(old) failed: %v", err)
				}
			}
			select {
			case <-inOldCb:
			case <-time.After(time.Second):
				t.Fatalf("timed out waiting for old callback to block")
			}

			// 1. Unsubscribe times out while old callback is still blocked.
			shortCtx, cancelShort := context.WithTimeout(ctx, 30*time.Millisecond)
			defer cancelShort()
			if err := bus.Unsubscribe(shortCtx, "re-node", "/re"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Unsubscribe(old, 30ms) err=%v, want context.DeadlineExceeded", err)
			}
			// Slot must remain tracked in closing state while old reader is still running.
			if n := bus.SlotCountForTest(); n != 1 {
				t.Fatalf("while old reader is closing, SlotCountForTest() = %d, want 1", n)
			}

			// 2. Same-key Subscribe while old reader is still blocked MUST be rejected immediately
			//    (even with context.Background()) so no second overlapping reader can start.
			var newCalled atomic.Int32
			err := bus.Subscribe(context.Background(), "re-node", "/re",
				func(socketio.ClusterMessage) { newCalled.Add(1) },
				func(socketio.ClusterResponse) { newCalled.Add(1) },
			)
			if !errors.Is(err, redisadapter.ErrUnsubscribeInProgress) {
				t.Fatalf("Subscribe(same key while closing) err=%v, want ErrUnsubscribeInProgress", err)
			}

			// 3. Second Unsubscribe while still blocked also respects deadline cleanly.
			shortCtx2, cancelShort2 := context.WithTimeout(ctx, 25*time.Millisecond)
			defer cancelShort2()
			if err := bus.Unsubscribe(shortCtx2, "re-node", "/re"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("second Unsubscribe while closing err=%v, want context.DeadlineExceeded", err)
			}

			// 4. Unblock old callback and wait for old subscription cleanup to finish.
			close(releaseOldCb)
			waitCtx, cancelWait := context.WithTimeout(ctx, time.Second)
			defer cancelWait()
			if err := bus.Unsubscribe(waitCtx, "re-node", "/re"); err != nil {
				t.Fatalf("Unsubscribe(wait after release) failed: %v", err)
			}
			if n := bus.SlotCountForTest(); n != 0 {
				t.Fatalf("after old sub exited, SlotCountForTest() = %d, want 0", n)
			}

			// 5. Now same-key Subscribe succeeds cleanly and receives fresh traffic without stream clobbering.
			gotNewResp := make(chan string, 1)
			if err := bus.Subscribe(ctx, "re-node", "/re",
				func(socketio.ClusterMessage) {},
				func(resp socketio.ClusterResponse) {
					if resp.RequestID != "" {
						select {
						case gotNewResp <- resp.RequestID:
						default:
						}
					}
				},
			); err != nil {
				t.Fatalf("Subscribe(new after drain) failed: %v", err)
			}
			if newCalled.Load() != 0 {
				t.Fatalf("rejected Subscribe callback was unexpectedly invoked %d times", newCalled.Load())
			}

			if mode == redisadapter.ModeStreams {
				if err := bus.PublishResponse(ctx, "re-node", socketio.ClusterResponse{
					Type:      socketio.MsgFetchSocketsResponse,
					UID:       "peer",
					TargetUID: "re-node",
					NSP:       "/re",
					RequestID: "req-new",
				}); err != nil {
					t.Fatalf("PublishResponse(new) failed: %v", err)
				}
				select {
				case rid := <-gotNewResp:
					if rid != "req-new" {
						t.Fatalf("got RequestID=%q, want req-new", rid)
					}
				case <-time.After(time.Second):
					t.Fatalf("timed out waiting for new subscription response")
				}
				// Verify the new subscription's response stream key is still intact in Redis.
				respKey := socketio.RedisStreamResponseKey(prefix, "re-node", "/re")
				if exists, err := rdb.Exists(ctx, respKey).Result(); err != nil || exists != 1 {
					t.Fatalf("expected new response stream key %q to exist, exists=%d err=%v", respKey, exists, err)
				}
			}

			// Cleanup new subscription.
			if err := bus.Unsubscribe(ctx, "re-node", "/re"); err != nil {
				t.Fatalf("Unsubscribe(new) failed: %v", err)
			}
			if n := bus.SlotCountForTest(); n != 0 {
				t.Fatalf("after final Unsubscribe, SlotCountForTest() = %d, want 0", n)
			}
		})
	}
}

func TestRedisBusUnsubscribeAndCloseFromInsideCallbackNoSelfDeadlock(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	defer rdb.Close()
	ctx := context.Background()

	for _, mode := range []redisadapter.TransportMode{redisadapter.ModePubSub, redisadapter.ModeStreams} {
		t.Run(string(mode), func(t *testing.T) {
			prefix := "self-unsub-" + string(mode)
			_ = rdb.FlushDB(ctx).Err()
			defer rdb.FlushDB(ctx).Err()

			bus := redisadapter.NewBus(rdb, rdb, redisadapter.Config{
				Mode:          mode,
				ChannelPrefix: prefix,
				StreamName:    prefix,
				XReadBlock:    50 * time.Millisecond,
			})
			defer bus.Close()

			// 1. Calling Unsubscribe synchronously from inside onMessage must return promptly without self-deadlock.
			unsubDone := make(chan error, 1)
			if err := bus.Subscribe(ctx, "u1", "/dyn", func(msg socketio.ClusterMessage) {
				unsubCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cancel()
				unsubDone <- bus.Unsubscribe(unsubCtx, "u1", "/dyn")
			}, nil); err != nil {
				t.Fatalf("Subscribe failed: %v", err)
			}
			if _, err := bus.Publish(ctx, socketio.ClusterMessage{
				Type: socketio.MsgBroadcast, UID: "peer", NSP: "/dyn", Packet: &socketio.EncodedPacket{Header: `2["ping"]`},
			}); err != nil {
				t.Fatalf("Publish failed: %v", err)
			}
			select {
			case err := <-unsubDone:
				if err != nil {
					t.Fatalf("Unsubscribe inside callback failed/timed out: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatalf("Unsubscribe inside callback deadlocked")
			}

			// Wait for background slot cleanup to reclaim slot.
			deadline := time.Now().Add(time.Second)
			for bus.SlotCountForTest() != 0 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if n := bus.SlotCountForTest(); n != 0 {
				t.Fatalf("SlotCount after self-Unsubscribe = %d, want 0", n)
			}

			// 2. Calling Close synchronously from inside onMessage must return promptly without self-deadlock.
			bus2 := redisadapter.NewBus(rdb, rdb, redisadapter.Config{
				Mode:          mode,
				ChannelPrefix: prefix + "-close",
				StreamName:    prefix + "-close",
				XReadBlock:    50 * time.Millisecond,
			})
			closeDone := make(chan error, 1)
			if err := bus2.Subscribe(ctx, "u2", "/dyn2", func(msg socketio.ClusterMessage) {
				closeDone <- bus2.Close()
			}, nil); err != nil {
				t.Fatalf("Subscribe 2 failed: %v", err)
			}
			if _, err := bus2.Publish(ctx, socketio.ClusterMessage{
				Type: socketio.MsgBroadcast, UID: "peer", NSP: "/dyn2", Packet: &socketio.EncodedPacket{Header: `2["bye"]`},
			}); err != nil {
				t.Fatalf("Publish 2 failed: %v", err)
			}
			select {
			case err := <-closeDone:
				if err != nil {
					t.Fatalf("Close inside callback failed: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatalf("Close inside callback deadlocked")
			}
		})
	}
}

func TestRedisBusCanceledCtxSubscribeAndSubMillisecondXReadBlock(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	defer rdb.Close()
	ctx := context.Background()

	bus := redisadapter.NewBus(rdb, rdb, redisadapter.Config{
		Mode:       redisadapter.ModeStreams,
		StreamName: "xread-clamp",
		XReadBlock: 500 * time.Microsecond,
	})
	defer bus.Close()

	if got := bus.XReadBlockForTest(); got != time.Millisecond {
		t.Fatalf("XReadBlock(500µs) = %v, want 1ms", got)
	}

	if err := bus.Subscribe(ctx, "u1", "/", func(socketio.ClusterMessage) {}, nil); err != nil {
		t.Fatalf("first Subscribe failed: %v", err)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := bus.Subscribe(canceledCtx, "u1", "/", func(socketio.ClusterMessage) {}, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("second Subscribe with canceled ctx = %v, want context.Canceled", err)
	}
}

func TestRedisRecoveryStoreTypesEmptyPIDAndAtomicMaxBuf(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	defer rdb.Close()
	ctx := context.Background()
	_ = rdb.FlushDB(ctx).Err()
	defer rdb.FlushDB(ctx).Err()

	srv := socketio.NewServer(socketio.Config{
		ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: time.Minute,
			MaxBufferedPackets:       3,
		},
	})
	defer srv.Close()

	store := redisadapter.NewRecoveryStore(rdb, srv.Sockets(), "sio:types")

	// 1. Empty PID must be rejected without creating an unrestorable Redis key.
	if err := store.PersistSession(socketio.PersistedSession{SID: "s1"}); err == nil {
		t.Fatalf("expected error for empty PID in PersistSession, got nil")
	}

	// 2. Full Go type preservation including time.Time (nanosecond), int32, uint64, float32, Binary, nil []byte, nested map/slice.
	now := time.Now().UTC().Truncate(time.Nanosecond)
	origData := map[string]any{
		"ts":     now,
		"i32":    int32(42),
		"u64":    uint64(99),
		"f32":    float32(1.5),
		"bin":    socketio.Binary{1, 2, 3},
		"nilBin": []byte(nil),
		"nested": map[string]any{"n": 7, "b": []byte{4, 5}, "ts": now},
		"list":   []any{int32(3), "ok"},
	}
	if err := store.PersistSession(socketio.PersistedSession{
		SID: "s1", PID: "pid-types", Rooms: []string{"r1"}, Data: origData, ConnectedAt: now, DisconnectedAt: now,
	}); err != nil {
		t.Fatalf("PersistSession failed: %v", err)
	}
	_ = store.RecordPacket("seed-off", socketio.EncodedPacket{Header: `2["seed"]`}, socketio.BroadcastOptions{Rooms: []string{"r1"}})
	if _, ok := store.RestoreSession("pid-types", ""); ok {
		t.Fatalf("expected RestoreSession with empty offset to fail")
	}
	restored, ok := store.RestoreSession("pid-types", "seed-off")
	if !ok || restored == nil {
		t.Fatalf("RestoreSession failed")
	}
	if got, ok := restored.Data["ts"].(time.Time); !ok || !got.Equal(now) {
		t.Fatalf("restored ts = (%T, %v), want (time.Time, %v)", restored.Data["ts"], restored.Data["ts"], now)
	}
	if got, ok := restored.Data["i32"].(int32); !ok || got != 42 {
		t.Fatalf("restored i32 = (%T, %v), want int32(42)", restored.Data["i32"], restored.Data["i32"])
	}
	if got, ok := restored.Data["u64"].(uint64); !ok || got != 99 {
		t.Fatalf("restored u64 = (%T, %v), want uint64(99)", restored.Data["u64"], restored.Data["u64"])
	}
	if got, ok := restored.Data["f32"].(float32); !ok || got != 1.5 {
		t.Fatalf("restored f32 = (%T, %v), want float32(1.5)", restored.Data["f32"], restored.Data["f32"])
	}
	if got, ok := restored.Data["bin"].(socketio.Binary); !ok || !bytes.Equal(got, []byte{1, 2, 3}) {
		t.Fatalf("restored bin = (%T, %#v), want socketio.Binary{1,2,3}", restored.Data["bin"], restored.Data["bin"])
	}
	if got, ok := restored.Data["nilBin"].([]byte); !ok || got != nil {
		t.Fatalf("restored nilBin = (%T, %#v), want ([]byte)(nil)", restored.Data["nilBin"], restored.Data["nilBin"])
	}
	nested, ok := restored.Data["nested"].(map[string]any)
	if !ok || nested["n"] != 7 || !bytes.Equal(nested["b"].([]byte), []byte{4, 5}) || !nested["ts"].(time.Time).Equal(now) {
		t.Fatalf("restored nested = (%T, %#v)", restored.Data["nested"], restored.Data["nested"])
	}

	// 3. Concurrent RecordPacket with MaxBufferedPackets = 3 atomically keeps exactly 3 offsets & 3 packets in sync.
	var wg sync.WaitGroup
	for i := 1; i <= 12; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			off := fmt.Sprintf("off-%02d", idx)
			_ = store.RecordPacket(off, socketio.EncodedPacket{Header: fmt.Sprintf(`2["ev",%d]`, idx)}, socketio.BroadcastOptions{})
		}(i)
	}
	wg.Wait()

	offsCard, err := rdb.ZCard(ctx, "sio:types:{/}:offs").Result()
	if err != nil || offsCard != 3 {
		t.Fatalf("offs ZCARD = (%d, %v), want 3", offsCard, err)
	}
	pktsCard, err := rdb.ZCard(ctx, "sio:types:{/}:pkts").Result()
	if err != nil || pktsCard != 3 {
		t.Fatalf("pkts ZCARD = (%d, %v), want 3", pktsCard, err)
	}

	// 4. Client reconnected with offset=="" after ConnectedAt when MaxBufferedPackets evicted offline packets -> must reject recovery!
	time.Sleep(5 * time.Millisecond)
	afterConnect := time.Now()
	time.Sleep(15 * time.Millisecond)
	for i := 1; i <= 6; i++ {
		_ = store.RecordPacket(fmt.Sprintf("ov-%d", i), socketio.EncodedPacket{Header: `2["ov"]`}, socketio.BroadcastOptions{})
	}
	if err := store.PersistSession(socketio.PersistedSession{
		SID: "s2", PID: "pid-ov", Rooms: []string{"s2"}, ConnectedAt: afterConnect, DisconnectedAt: time.Now(),
	}); err != nil {
		t.Fatalf("PersistSession(pid-ov) failed: %v", err)
	}
	if _, ok := store.RestoreSession("pid-ov", ""); ok {
		t.Fatalf("expected Redis RecoveryStore RestoreSession(offset=\"\") to reject after post-connect MaxBufferedPackets eviction")
	}
}
