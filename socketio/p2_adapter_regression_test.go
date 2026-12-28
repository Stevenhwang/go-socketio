package socketio

import (
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// wrapMemoryAdapter wraps *MemoryAdapter to verify Adapter.ServerSideEmitWithAck interface decoupling.
type wrapMemoryAdapter struct {
	*MemoryAdapter
	sseWithAckFn func(ctx context.Context, timeout time.Duration, packet []any) ([]any, error)
}

func (w *wrapMemoryAdapter) ServerSideEmitWithAck(ctx context.Context, timeout time.Duration, packet []any) ([]any, error) {
	if w.sseWithAckFn != nil {
		return w.sseWithAckFn(ctx, timeout, packet)
	}
	return w.MemoryAdapter.ServerSideEmitWithAck(ctx, timeout, packet)
}

func TestP2AdapterServerSideEmitWithAckInterfaceDecoupling(t *testing.T) {
	var gotEvent string
	var gotTimeout time.Duration

	srv := NewServer(Config{
		Adapter: func(nsp *Namespace) Adapter {
			ad := &wrapMemoryAdapter{
				MemoryAdapter: NewMemoryAdapter(nsp),
				sseWithAckFn: func(ctx context.Context, timeout time.Duration, packet []any) ([]any, error) {
					gotTimeout = timeout
					if len(packet) > 0 {
						gotEvent, _ = packet[0].(string)
					}
					return []any{"custom-ok"}, nil
				},
			}
			return ad
		},
	})
	defer srv.Close()

	resps, err := srv.ServerSideEmitWithAck(context.Background(), "custom-ev", 250*time.Millisecond, "arg1")
	if err != nil {
		t.Fatalf("expected custom adapter ServerSideEmitWithAck to succeed, got %v", err)
	}
	if len(resps) != 1 || resps[0] != "custom-ok" {
		t.Fatalf("unexpected responses: %#v", resps)
	}
	if gotEvent != "custom-ev" || gotTimeout != 250*time.Millisecond {
		t.Fatalf("expected custom-ev / 250ms, got %q / %v", gotEvent, gotTimeout)
	}

	// MemoryAdapter directly returns ErrUnsupported (and respects cancelled ctx).
	mem := NewMemoryAdapter(nil)
	if _, err := mem.ServerSideEmitWithAck(context.Background(), time.Second, []any{"ev"}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported from MemoryAdapter, got %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := mem.ServerSideEmitWithAck(cctx, time.Second, []any{"ev"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from MemoryAdapter, got %v", err)
	}

	// ParentNamespace adapter returns ErrUnsupported for ServerSideEmitWithAck.
	parent := newParentNamespace(srv)
	if _, err := parent.Namespace.ServerSideEmitWithAck(context.Background(), "ev", time.Second); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported from ParentNamespace adapter, got %v", err)
	}

	// Closed ClusterAdapterWithHeartbeat returns ErrClusterClosed on ServerSideEmitWithAck.
	bus := NewInMemoryClusterBus()
	ca := NewClusterAdapterWithHeartbeat(srv.Sockets(), bus, ClusterAdapterOptions{}, nil)
	if err := ca.Init(); err != nil {
		t.Fatal(err)
	}
	if err := ca.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := ca.ServerSideEmitWithAck(context.Background(), time.Second, []any{"ev"}); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed ClusterAdapterWithHeartbeat, got %v", err)
	}
}

func TestP2MemoryAdapterMultiRoomListeners(t *testing.T) {
	ad := NewMemoryAdapter(nil)

	var events []string
	var mu sync.Mutex
	record := func(s string) {
		mu.Lock()
		events = append(events, s)
		mu.Unlock()
	}

	// Calling ad.Rooms() inside callbacks verifies listeners are invoked outside ad.mu (no deadlock).
	ad.OnCreateRoom = func(room Room) {
		_ = ad.Rooms()
		record("field:create:" + room)
	}

	rm1 := ad.AddRoomListener("create-room", func(args ...any) {
		_ = ad.Rooms()
		r, _ := args[0].(string)
		record("l1:create:" + r)
	})
	_ = ad.AddRoomListener("create-room", func(args ...any) {
		r, _ := args[0].(string)
		record("l2:create:" + r)
	})
	_ = ad.AddRoomListener("join-room", func(args ...any) {
		r, _ := args[0].(string)
		id, _ := args[1].(string)
		record("join:" + r + ":" + id)
	})
	_ = ad.AddRoomListener("leave-room", func(args ...any) {
		r, _ := args[0].(string)
		id, _ := args[1].(string)
		record("leave:" + r + ":" + id)
	})
	_ = ad.AddRoomListener("delete-room", func(args ...any) {
		r, _ := args[0].(string)
		record("delete:" + r)
	})

	// Nil listener returns safe no-op remover.
	noop := ad.AddRoomListener("create-room", nil)
	noop()
	noop()

	if err := ad.AddAll("s1", map[Room]struct{}{"r1": {}}); err != nil {
		t.Fatal(err)
	}
	// Remove l1 (idempotent).
	rm1()
	rm1()

	if err := ad.AddAll("s2", map[Room]struct{}{"r1": {}}); err != nil {
		t.Fatal(err)
	}
	if err := ad.Del("s1", "r1"); err != nil {
		t.Fatal(err)
	}
	if err := ad.Del("s2", "r1"); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	got := strings.Join(events, ",")
	mu.Unlock()
	want := "field:create:r1,l1:create:r1,l2:create:r1,join:r1:s1,join:r1:s2,leave:r1:s1,leave:r1:s2,delete:r1"
	if got != want {
		t.Fatalf("unexpected room event order:\ngot:  %s\nwant: %s", got, want)
	}

	// RemoveRoomListeners removes specific event or all events.
	ad.RemoveRoomListeners("create-room")
	ad.RemoveRoomListeners("join-room")
	ad.RemoveRoomListeners("leave-room")
	ad.RemoveRoomListeners("delete-room")
	mu.Lock()
	events = nil
	mu.Unlock()

	_ = ad.AddAll("s3", map[Room]struct{}{"r2": {}})
	_ = ad.DelAll("s3")
	mu.Lock()
	gotAfterRemove := strings.Join(events, ",")
	mu.Unlock()
	if gotAfterRemove != "field:create:r2" {
		t.Fatalf("expected only field hook after RemoveRoomListeners, got %q", gotAfterRemove)
	}

	// Concurrent stress test under -race.
	ad2 := NewMemoryAdapter(nil)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rm := ad2.AddRoomListener("create-room", func(args ...any) {})
			_ = ad2.AddAll("sid", map[Room]struct{}{"room": {}})
			_ = ad2.Del("sid", "room")
			rm()
		}(i)
	}
	wg.Wait()
}

func TestP2InMemoryClusterBusZeroValueAsyncFIFOAndReentrant(t *testing.T) {
	// 1. Zero-value &InMemoryClusterBus{} is directly usable.
	var zeroBus InMemoryClusterBus
	var mu sync.Mutex
	var gotTypes []MessageType
	unsub, err := zeroBus.Subscribe(
		func(msg ClusterMessage, offset string) {
			mu.Lock()
			gotTypes = append(gotTypes, msg.Type)
			mu.Unlock()
		},
		func(resp ClusterResponse) {},
	)
	if err != nil {
		t.Fatalf("zero-value Subscribe failed: %v", err)
	}

	// 2. Async delivery + strict FIFO ordering + non-recursive re-entrant publish.
	var delivered []int
	var reentrantDone atomic.Bool
	unsubFIFO, err := zeroBus.SubscribeNode("node-a",
		func(msg ClusterMessage, offset string) {
			n, _ := msg.Data.(int)
			mu.Lock()
			delivered = append(delivered, n)
			mu.Unlock()
			if n == 1000 && !reentrantDone.Swap(true) {
				// Re-entrant publish from inside handler must not deadlock or recurse synchronously.
				_, _ = zeroBus.Publish(context.Background(), ClusterMessage{
					UID:  "node-a",
					Type: MessageTypeHeartbeat,
					Data: 9999,
				})
			}
		},
		func(resp ClusterResponse) {},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer unsubFIFO()

	const total = 50
	for i := 0; i < total; i++ {
		if _, err := zeroBus.Publish(context.Background(), ClusterMessage{
			UID:  "sender",
			NSP:  "/",
			Type: MessageTypeBroadcast,
			Data: i,
		}); err != nil {
			t.Fatalf("Publish(%d) failed: %v", i, err)
		}
	}
	// Publish trigger for re-entrant publish after 0..49.
	if _, err := zeroBus.Publish(context.Background(), ClusterMessage{
		UID:  "sender",
		NSP:  "/",
		Type: MessageTypeHeartbeat,
		Data: 1000,
	}); err != nil {
		t.Fatal(err)
	}

	// FIFO subscriber must receive 0..49, then 1000, then re-entrant 9999 in exact order.
	waitForCondition(t, time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(delivered) == total+2 && len(gotTypes) >= total+2
	}, "expected all FIFO and re-entrant messages delivered")

	mu.Lock()
	for i := 0; i < total; i++ {
		if delivered[i] != i {
			mu.Unlock()
			t.Fatalf("FIFO violation at index %d: got %d", i, delivered[i])
		}
	}
	if delivered[total] != 1000 || delivered[total+1] != 9999 {
		mu.Unlock()
		t.Fatalf("expected 1000 then re-entrant 9999 last, got %d, %d", delivered[total], delivered[total+1])
	}
	mu.Unlock()

	// 3. Unsubscribe from inside handler is deadlock-free and idempotent.
	var inHandlerUnsub func()
	var afterUnsubCount atomic.Int32
	inHandlerUnsub, _ = zeroBus.Subscribe(
		func(msg ClusterMessage, offset string) {
			if msg.Type == MessageTypeAdapterClose {
				inHandlerUnsub()
				inHandlerUnsub()
				return
			}
			afterUnsubCount.Add(1)
		},
		nil,
	)
	_, _ = zeroBus.Publish(context.Background(), ClusterMessage{Type: MessageTypeAdapterClose})
	_, _ = zeroBus.Publish(context.Background(), ClusterMessage{Type: MessageTypeHeartbeat})

	// 4. Directed PublishResponse routes only to target RequesterUID.
	var respA, respB atomic.Int32
	unsubA, _ := zeroBus.SubscribeNode("uid-a", nil, func(resp ClusterResponse) { respA.Add(1) })
	unsubB, _ := zeroBus.SubscribeNode("uid-b", nil, func(resp ClusterResponse) { respB.Add(1) })
	defer unsubA()
	defer unsubB()

	if err := zeroBus.PublishResponse(context.Background(), "uid-a", ClusterResponse{
		UID:          "peer",
		RequesterUID: "uid-a",
		Type:         MessageTypeFetchSocketsResponse,
	}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool { return respA.Load() == 1 }, "expected directed response for uid-a")
	time.Sleep(15 * time.Millisecond)
	if respB.Load() != 0 {
		t.Fatalf("expected uid-b not to receive uid-a's response, got %d", respB.Load())
	}

	unsub()
	unsub()
}

func TestP2SessionAwareAdapterLazyPruneAndNegativeDuration(t *testing.T) {
	// 1. Direct construction without Init() still lazily prunes expired sessions and packets.
	ad := NewSessionAwareAdapter(nil, 40*time.Millisecond)
	if err := ad.PersistSession(SessionToPersist{SID: "s1", PID: "p1", Rooms: []string{"r1"}}); err != nil {
		t.Fatal(err)
	}
	ad.RecordPacketWithOffset("off1", []any{"ev", "data", "off1"}, BroadcastOptions{})

	time.Sleep(60 * time.Millisecond)

	// Persisting another session triggers lazy pruning because elapsed >= maxDisconnectionDuration.
	if err := ad.PersistSession(SessionToPersist{SID: "s2", PID: "p2"}); err != nil {
		t.Fatal(err)
	}
	ad.recMu.Lock()
	_, hasOldSession := ad.sessions["p1"]
	_, hasNewSession := ad.sessions["p2"]
	pktCount := len(ad.packets)
	ad.recMu.Unlock()
	if hasOldSession || !hasNewSession || pktCount != 0 {
		t.Fatalf("expected lazy prune without Init(): old=%v new=%v packets=%d", hasOldSession, hasNewSession, pktCount)
	}

	// 2. Negative MaxDisconnectionDuration clamps to 0 (immediate expiry) on Server & ClusterAdapter.
	srv := NewServer(Config{
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: -1,
		},
	})
	defer srv.Close()
	if srv.cfg.ConnectionStateRecovery.MaxDisconnectionDuration != 0 {
		t.Fatalf("expected negative MaxDisconnectionDuration to clamp to 0, got %v", srv.cfg.ConnectionStateRecovery.MaxDisconnectionDuration)
	}

	// Negative duration on SessionAwareAdapter itself also clamps to 0 (immediate expiry).
	zeroAd := NewSessionAwareAdapter(nil, -5*time.Second)
	_ = zeroAd.PersistSession(SessionToPersist{SID: "s1", PID: "p1"})
	zeroAd.RecordPacketWithOffset("off0", []any{"ev", "x", "off0"}, BroadcastOptions{})
	sess, err := zeroAd.RestoreSession(context.Background(), "p1", "off0")
	if err != nil || sess != nil {
		t.Fatalf("expected immediate expiry with negative maxDisconnectionDuration, got sess=%+v err=%v", sess, err)
	}

	// Nil cluster bus fails Init cleanly and Close does not panic.
	nilBusAdapter := NewClusterAdapterWithHeartbeat(srv.Sockets(), nil, ClusterAdapterOptions{}, nil)
	if err := nilBusAdapter.Init(); err == nil {
		t.Fatal("expected error initializing cluster adapter with nil bus")
	}
	if err := nilBusAdapter.Close(); err != nil {
		t.Fatalf("Close on nil-bus adapter should not panic or error, got %v", err)
	}
}

type p2LogCaptureHandler struct {
	mu      sync.Mutex
	records []string
}

func (h *p2LogCaptureHandler) Enabled(_ context.Context, level slog.Level) bool {
	return true
}

func (h *p2LogCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, r.Level.String()+":"+r.Message)
	h.mu.Unlock()
	return nil
}

func (h *p2LogCaptureHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *p2LogCaptureHandler) WithGroup(_ string) slog.Handler      { return h }

func (h *p2LogCaptureHandler) contains(substr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, s := range h.records {
		if strings.Contains(s, substr) {
			return true
		}
	}
	return false
}

func TestP2ClusterAdapterLocalEmitNoCSROffsetAndDebugLogging(t *testing.T) {
	bus := NewInMemoryClusterBus()
	handler := &p2LogCaptureHandler{}
	logger := slog.New(handler)

	srvA := NewServer(Config{
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
		},
		Adapter: NewClusterAdapterFactory(bus, ClusterAdapterOptions{
			HeartbeatInterval: 50 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
		}),
		Logger: logger,
	})
	tsA := httptest.NewServer(srvA)
	defer tsA.Close()
	defer srvA.Close()

	srvB := NewServer(Config{
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
		},
		Adapter: NewClusterAdapterFactory(bus, ClusterAdapterOptions{
			HeartbeatInterval: 50 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
		}),
	})
	tsB := httptest.NewServer(srvB)
	defer tsB.Close()
	defer srvB.Close()

	caA := srvA.Sockets().Adapter().(*ClusterAdapterWithHeartbeat)
	caB := srvB.Sockets().Adapter().(*ClusterAdapterWithHeartbeat)

	waitForCondition(t, time.Second, func() bool {
		c1, _ := caA.ServerCount(context.Background())
		c2, _ := caB.ServerCount(context.Background())
		return c1 == 2 && c2 == 2
	}, "expected cluster discovery between A and B")

	// Connect one client to A and one client to B.
	cA, _ := dialSocketIO(t, tsA.URL, "/", "")
	defer cA.conn.CloseNow()
	cB, _ := dialSocketIO(t, tsB.URL, "/", "")
	defer cB.conn.CloseNow()

	waitForCondition(t, time.Second, func() bool {
		return len(srvA.Sockets().allSockets()) == 1 && len(srvB.Sockets().allSockets()) == 1
	}, "expected 1 client connected on each node")

	// 1. Local().Emit() must NOT append a CSR offset and must NOT reach node B.
	if err := srvA.Local().Emit("local-ev", "only-on-a"); err != nil {
		t.Fatal(err)
	}
	// 2. Non-local Emit() MUST append a CSR offset on both A and B.
	if err := srvA.Emit("cluster-ev", "both-nodes"); err != nil {
		t.Fatal(err)
	}

	_, rawA1 := cA.readNonPing()
	_, rawA2 := cA.readNonPing()
	_, rawB1 := cB.readNonPing()

	wireA1 := string(rawA1)
	wireA2 := string(rawA2)
	wireB1 := string(rawB1)

	// First event on A is local-ev: must have ONLY 1 arg ("only-on-a"), no appended CSR offset!
	if wireA1 != `42["local-ev","only-on-a"]` {
		t.Fatalf("Local().Emit() should not append CSR offset, got %q", wireA1)
	}
	// First event on B must be cluster-ev (proving local-ev never reached B) WITH appended CSR offset!
	offA := extractTrailingOffset(wireA2)
	offB := extractTrailingOffset(wireB1)
	if offA == "" || offB == "" || offA != offB {
		t.Fatalf("expected identical non-empty CSR offset on A and B: A=%q B=%q", wireA2, wireB1)
	}
	if wireA2 != `42["cluster-ev","both-nodes","`+offA+`"]` || wireB1 != `42["cluster-ev","both-nodes","`+offB+`"]` {
		t.Fatalf("unexpected cluster-ev wire frames: A=%q B=%q", wireA2, wireB1)
	}

	// 3. Verify debugLog records unmarshal errors instead of silently discarding them.
	_, err := bus.Publish(context.Background(), ClusterMessage{
		UID:  "bad-peer",
		NSP:  "/",
		Type: MessageTypeBroadcast,
		Data: []byte("{invalid-json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		return handler.contains("unmarshal broadcast failed")
	}, "expected debug log for malformed cluster broadcast message")
}
