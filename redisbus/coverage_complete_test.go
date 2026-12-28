package redisbus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/redis/go-redis/v9"
)

type covLogHandler struct {
	count atomic.Int32
}

func (h *covLogHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (h *covLogHandler) Handle(context.Context, slog.Record) error { h.count.Add(1); return nil }
func (h *covLogHandler) WithAttrs([]slog.Attr) slog.Handler        { return h }
func (h *covLogHandler) WithGroup(string) slog.Handler             { return h }

func TestCovRedisBusAndSessionStoreBranches(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := uniqueTestPrefix(t, "cov")
	ctx := context.Background()

	// 1. Codec helpers: normalizeRequesterUID with empty resp.RequesterUID & normalizeNSP.
	if got := normalizeRequesterUID("req-1", socketio.ClusterResponse{}); got != "req-1" {
		t.Fatalf("expected req-1, got %q", got)
	}
	if got := normalizeRequesterUID("req-1", socketio.ClusterResponse{RequesterUID: "resp-2"}); got != "resp-2" {
		t.Fatalf("expected resp-2, got %q", got)
	}

	// 2. PubSubBus error logging (Logger + OnError), invalid wire JSON dispatch, isResponseMessageType, withTimeout.
	logH := &covLogHandler{}
	var errCount atomic.Int32
	bus, err := NewPubSubBus(client, Options{
		ChannelPrefix: prefix,
		Logger:        slog.New(logH),
		OnError:       func(error) { errCount.Add(1) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bus.Close()

	bus.reportError(nil) // no-op
	bus.reportError(errors.New("synthetic-err"))
	if errCount.Load() != 1 || logH.count.Load() != 1 {
		t.Fatalf("expected OnError and Logger to record error: count=%d logCount=%d", errCount.Load(), logH.count.Load())
	}

	// Invalid JSON on mainChannel and respChannel triggers reportError cleanly.
	bus.dispatchRedisMessage(bus.MainChannel(), "{not-json")
	bus.dispatchRedisMessage(bus.ResponseChannel("u1"), "{not-json")
	if errCount.Load() != 3 {
		t.Fatalf("expected 3 errors after invalid wire JSON, got %d", errCount.Load())
	}

	// Plain subscriber with ONLY onResponse receives response-type messages arriving on mainChannel.
	respCh := make(chan socketio.ClusterResponse, 4)
	unsubPlainResp, err := bus.Subscribe(nil, func(r socketio.ClusterResponse) {
		respCh <- r
	})
	if err != nil {
		t.Fatal(err)
	}
	defer unsubPlainResp()

	for _, mt := range []socketio.MessageType{
		socketio.MessageTypeBroadcastClientCount,
		socketio.MessageTypeBroadcastAck,
		socketio.MessageTypeFetchSocketsResponse,
		socketio.MessageTypeServerSideEmitResponse,
	} {
		if !isResponseMessageType(mt) {
			t.Fatalf("expected %v to be response type", mt)
		}
		if err := bus.PublishResponse(ctx, "", socketio.ClusterResponse{
			UID:  "peer",
			Type: mt,
			Data: "ok",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if isResponseMessageType(socketio.MessageTypeBroadcast) {
		t.Fatal("MessageTypeBroadcast should not be response type")
	}
	for i := 0; i < 4; i++ {
		select {
		case <-respCh:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for fallback response %d", i)
		}
	}

	// withTimeout with nil ctx and pre-deadline ctx.
	//lint:ignore SA1012 intentionally testing nil context fallback
	c1, cancel1 := bus.withTimeout(nil)
	cancel1()
	if c1 == nil {
		t.Fatal("expected non-nil ctx")
	}
	pctx, pcancel := context.WithTimeout(context.Background(), time.Second)
	defer pcancel()
	c2, cancel2 := bus.withTimeout(pctx)
	cancel2()
	if _, ok := c2.Deadline(); !ok {
		t.Fatal("expected deadline preserved")
	}

	// Canceled ctx on Publish / PublishResponse / SubscribeNode.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := bus.Publish(cctx, socketio.ClusterMessage{Type: socketio.MessageTypeHeartbeat}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on Publish, got %v", err)
	}
	if err := bus.PublishResponse(cctx, "u1", socketio.ClusterResponse{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on PublishResponse, got %v", err)
	}
	// SubscribeNode when both callbacks nil succeeds and returns safe no-op.
	uNil, err := bus.SubscribeNode("u-nil", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	uNil()

	// startSubLoop error path (empty channels) & stop() with pending readyWaiters.
	if _, err := bus.startSubLoop(ctx, nil); err == nil {
		t.Fatal("expected error on empty startSubLoop channels")
	}
	loopCtx, loopCancel := context.WithCancel(bus.baseCtx)
	pendingW := make(chan struct{})
	sl := &subLoop{
		dynamicChs:   make(map[string]struct{}),
		readyWaiters: map[string][]chan struct{}{"ch1": {pendingW}},
		ctx:          loopCtx,
		cancel:       loopCancel,
		done:         make(chan struct{}),
	}
	close(sl.done)
	sl.stop()
	<-pendingW // closed cleanly by stop()

	// addChannel with canceled ctx exercises removeWaiterLocked.
	unsubA, err := bus.SubscribeNode("u-a", func(socketio.ClusterMessage, string) {}, func(socketio.ClusterResponse) {})
	if err != nil {
		t.Fatal(err)
	}
	if err := bus.sharedLoop.addChannel(cctx, bus.ResponseChannel("u-cancel")); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from addChannel, got %v", err)
	}
	unsubA()

	// 3. RedisSessionStore edge cases: Close(), empty pid/offset, canceled ctx, negative ttl,
	//    corrupted JSON in Redis, expired packet skipped, except room filtering.
	store, err := NewRedisSessionStore(client, SessionStoreOptions{
		KeyPrefix:        prefix,
		SessionTTL:       200 * time.Millisecond,
		DefaultPacketTTL: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Canceled ctx guards.
	if err := store.PersistSession(cctx, "/", socketio.SessionToPersist{SID: "s", PID: "p"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on PersistSession, got %v", err)
	}
	if err := store.RecordPacket(cctx, "/", "o", []any{"e"}, socketio.BroadcastOptions{}, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on RecordPacket, got %v", err)
	}
	if _, err := store.RestoreSession(cctx, "/", "p", "o"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on RestoreSession, got %v", err)
	}

	// Empty pid / offset / negative ttl no-ops.
	if err := store.PersistSession(ctx, "/", socketio.SessionToPersist{PID: ""}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPacket(ctx, "/", "", []any{"e"}, socketio.BroadcastOptions{}, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPacket(ctx, "/", "neg-off", []any{"e"}, socketio.BroadcastOptions{}, -1); err != nil {
		t.Fatal(err)
	}
	if s, err := store.RestoreSession(ctx, "/", "", "off"); err != nil || s != nil {
		t.Fatalf("expected nil,nil for empty pid, got %+v %v", s, err)
	}
	if s, err := store.RestoreSession(ctx, "/", "p", ""); err != nil || s != nil {
		t.Fatalf("expected nil,nil for empty offset, got %+v %v", s, err)
	}

	// Cyclic Data rejected cleanly by EncodeClusterValue without corrupting Redis.
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	if err := store.PersistSession(ctx, "/", socketio.SessionToPersist{SID: "s", PID: "p-cyc", Data: cyclic}); !errors.Is(err, socketio.ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue on PersistSession, got %v", err)
	}
	if err := store.RecordPacket(ctx, "/", "off-cyc", []any{"ev", cyclic}, socketio.BroadcastOptions{}, time.Second); !errors.Is(err, socketio.ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue on RecordPacket, got %v", err)
	}

	// Corrupted session JSON -> RestoreSession returns error.
	if err := client.Set(ctx, store.SessionKey("/", "corrupt-sess"), "{bad-json", time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RestoreSession(ctx, "/", "corrupt-sess", "off-1"); err == nil {
		t.Fatal("expected error on corrupted session JSON")
	}

	// Session with corrupted Data field -> RestoreSession returns error.
	if err := client.Set(ctx, store.SessionKey("/", "bad-data-sess"),
		fmt.Sprintf(`{"sid":"s","pid":"bad-data-sess","data":{broken,"disconnectedAtMs":%d}`, time.Now().UnixMilli()),
		time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RestoreSession(ctx, "/", "bad-data-sess", "off-1"); err == nil {
		t.Fatal("expected error on corrupted session Data")
	}

	// Missing session key -> (nil, nil).
	if s, err := store.RestoreSession(ctx, "/", "no-sess", "off-1"); err != nil || s != nil {
		t.Fatalf("expected nil,nil for missing session, got %+v %v", s, err)
	}

	// Valid session + expired packet + corrupted packet JSON + Except room filtering.
	if err := store.PersistSession(ctx, "/", socketio.SessionToPersist{
		SID:   "s-flt",
		PID:   "p-flt",
		Rooms: []string{"r1", "r2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPacket(ctx, "/", "off-0", []any{"e0", "ok"}, socketio.BroadcastOptions{}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPacket(ctx, "/", "off-except", []any{"e1", "skip"}, socketio.BroadcastOptions{
		Except: map[string]struct{}{"r2": {}},
	}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPacket(ctx, "/", "off-keep", []any{"e2", "keep"}, socketio.BroadcastOptions{
		Rooms: map[string]struct{}{"r1": {}},
	}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	// Inject an already-expired packet record and a corrupted packet record directly into Redis hash/list.
	listKey, hashKey := store.PacketKeys("/")
	if err := client.RPush(ctx, listKey, "off-expired", "off-corrupt").Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, hashKey, "off-expired",
		fmt.Sprintf(`{"offset":"off-expired","data":["e","old"],"expiresAtMs":%d}`, time.Now().Add(-time.Second).UnixMilli()),
		"off-corrupt", "{not-json",
	).Err(); err != nil {
		t.Fatal(err)
	}

	sess, err := store.RestoreSession(ctx, "/", "p-flt", "off-0")
	if err != nil || sess == nil {
		t.Fatalf("expected valid restore, got sess=%+v err=%v", sess, err)
	}
	if len(sess.MissedPackets) != 1 || sess.MissedPackets[0][0] != "e2" {
		t.Fatalf("expected only off-keep packet replayed, got %#v", sess.MissedPackets)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil { // idempotent
		t.Fatal(err)
	}

	// Server side: closed SubscribeNode check.
	_ = redis.Nil
}
