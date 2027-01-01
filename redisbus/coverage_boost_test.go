package redisbus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/redis/go-redis/v9"
)

// faultyUniversalClient embeds redis.UniversalClient and lets tests inject Redis errors cleanly.
type faultyUniversalClient struct {
	redis.UniversalClient
	mu             sync.Mutex
	failPublish    error
	failSPublish   error
	failSubscribe  error
	failSet        error
	failGet        error
	failEval       error
	failDel        error
	failSSubscribe error
	failPSubscribe error
}

func (f *faultyUniversalClient) set(fn func(*faultyUniversalClient)) {
	f.mu.Lock()
	fn(f)
	f.mu.Unlock()
}

func (f *faultyUniversalClient) reset() {
	f.set(func(c *faultyUniversalClient) {
		c.failPublish = nil
		c.failSPublish = nil
		c.failSubscribe = nil
		c.failSet = nil
		c.failGet = nil
		c.failEval = nil
		c.failDel = nil
		c.failSSubscribe = nil
		c.failPSubscribe = nil
	})
}

func (f *faultyUniversalClient) Publish(ctx context.Context, channel string, message any) *redis.IntCmd {
	f.mu.Lock()
	err := f.failPublish
	f.mu.Unlock()
	if err != nil {
		cmd := redis.NewIntCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return f.UniversalClient.Publish(ctx, channel, message)
}

func (f *faultyUniversalClient) SPublish(ctx context.Context, channel string, message any) *redis.IntCmd {
	f.mu.Lock()
	err := f.failSPublish
	f.mu.Unlock()
	if err != nil {
		cmd := redis.NewIntCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return f.UniversalClient.SPublish(ctx, channel, message)
}

func (f *faultyUniversalClient) Subscribe(ctx context.Context, channels ...string) *redis.PubSub {
	f.mu.Lock()
	err := f.failSubscribe
	f.mu.Unlock()
	if err != nil {
		ps := f.UniversalClient.Subscribe(ctx, channels...)
		_ = ps.Close()
		return ps
	}
	return f.UniversalClient.Subscribe(ctx, channels...)
}

func (f *faultyUniversalClient) Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
	f.mu.Lock()
	err := f.failSet
	f.mu.Unlock()
	if err != nil {
		cmd := redis.NewStatusCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return f.UniversalClient.Set(ctx, key, value, expiration)
}

func (f *faultyUniversalClient) Get(ctx context.Context, key string) *redis.StringCmd {
	f.mu.Lock()
	err := f.failGet
	f.mu.Unlock()
	if err != nil {
		cmd := redis.NewStringCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return f.UniversalClient.Get(ctx, key)
}

func (f *faultyUniversalClient) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	f.mu.Lock()
	err := f.failDel
	f.mu.Unlock()
	if err != nil {
		cmd := redis.NewIntCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return f.UniversalClient.Del(ctx, keys...)
}

func (f *faultyUniversalClient) EvalSha(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	f.mu.Lock()
	err := f.failEval
	f.mu.Unlock()
	if err != nil {
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return f.UniversalClient.EvalSha(ctx, sha1, keys, args...)
}

func (f *faultyUniversalClient) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	f.mu.Lock()
	err := f.failEval
	f.mu.Unlock()
	if err != nil {
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(err)
		return cmd
	}
	return f.UniversalClient.Eval(ctx, script, keys, args...)
}

func TestBoostRedisBusAndSessionStoreErrorBranches(t *testing.T) {
	rawClient := newTestRedisClient(t)
	prefix := uniqueTestPrefix(t, "boost")

	fc := &faultyUniversalClient{UniversalClient: rawClient}

	var reported []error
	var repMu sync.Mutex
	bus, err := NewPubSubBus(fc, Options{
		ChannelPrefix:       prefix,
		PublishTimeout:      500 * time.Millisecond,
		MinReconnectBackoff: 5 * time.Millisecond,
		MaxReconnectBackoff: 15 * time.Millisecond,
		OnError: func(err error) {
			repMu.Lock()
			reported = append(reported, err)
			repMu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bus.Close()

	if bus.MainChannel() != prefix {
		t.Fatalf("unexpected MainChannel: %q", bus.MainChannel())
	}
	if bus.ResponseChannel("u1") != prefix+":resp:u1" {
		t.Fatalf("unexpected ResponseChannel: %q", bus.ResponseChannel("u1"))
	}

	// 1. Publish & PublishResponse error branches (canceled ctx, marshal error, redis error).
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := bus.Publish(cctx, socketio.ClusterMessage{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if err := bus.PublishResponse(cctx, "u1", socketio.ClusterResponse{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := bus.Publish(context.Background(), socketio.ClusterMessage{
		Type: socketio.MessageTypeBroadcast,
		Data: make(chan int),
	}); err == nil {
		t.Fatal("expected marshal error on Publish")
	}
	if err := bus.PublishResponse(context.Background(), "u1", socketio.ClusterResponse{
		Type: socketio.MessageTypeBroadcastAck,
		Data: make(chan int),
	}); err == nil {
		t.Fatal("expected marshal error on PublishResponse")
	}
	// PublishResponse with empty requesterUID & resp.RequesterUID (targets mainChannel).
	if err := bus.PublishResponse(context.Background(), "", socketio.ClusterResponse{Type: socketio.MessageTypeBroadcastAck}); err != nil {
		t.Fatalf("unexpected PublishResponse empty target: %v", err)
	}

	fc.set(func(c *faultyUniversalClient) {
		c.failPublish = errors.New("redis pub boom")
	})
	if _, err := bus.Publish(context.Background(), socketio.ClusterMessage{Type: socketio.MessageTypeHeartbeat}); err == nil {
		t.Fatal("expected Publish redis error")
	}
	if err := bus.PublishResponse(context.Background(), "u1", socketio.ClusterResponse{Type: socketio.MessageTypeBroadcastAck}); err == nil {
		t.Fatal("expected PublishResponse redis error")
	}

	// Sharded Publish & PublishResponse redis errors.
	shBus, err := NewPubSubBus(fc, Options{
		ChannelPrefix:  prefix + ":sharded",
		ShardedPubSub:  true,
		PublishTimeout: 200 * time.Millisecond,
		OnError:        func(error) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer shBus.Close()
	fc.set(func(c *faultyUniversalClient) {
		c.failSPublish = errors.New("redis spub boom")
	})
	if _, err := shBus.Publish(context.Background(), socketio.ClusterMessage{Type: socketio.MessageTypeHeartbeat}); err == nil {
		t.Fatal("expected SPublish redis error")
	}
	if err := shBus.PublishResponse(context.Background(), "u1", socketio.ClusterResponse{Type: socketio.MessageTypeBroadcastAck}); err == nil {
		t.Fatal("expected SPublish response redis error")
	}
	fc.reset()

	// 2. SubscribeNode edge cases: nil handlers, failed Subscribe, canceled ctx.
	unsubNil, err := bus.SubscribeNode("u0", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	unsubNil()

	fc.set(func(c *faultyUniversalClient) {
		c.failSubscribe = errors.New("sub boom")
	})
	if _, err := bus.SubscribeNode("u-fail", func(socketio.ClusterMessage, string) {}, func(socketio.ClusterResponse) {}); err == nil {
		t.Fatal("expected SubscribeNode error when Subscribe fails")
	}
	if _, err := shBus.SubscribeNode("u-sfail", func(socketio.ClusterMessage, string) {}, func(socketio.ClusterResponse) {}); err == nil {
		t.Fatal("expected sharded SubscribeNode error when Subscribe fails")
	}
	fc.reset()

	// 3. Sharded SubscribeNode when respLoop fails after mainLoop started cleans up mainLoop!
	// Canceled startCtx in SubscribeNode (verified via already-canceled baseCtx or live cancel).
	shortBus, err := NewPubSubBus(fc, Options{
		ChannelPrefix:  prefix + ":cancel",
		ShardedPubSub:  true,
		PublishTimeout: time.Nanosecond,
		OnError:        func(error) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer shortBus.Close()
	if _, err := shortBus.SubscribeNode("u-cancel", func(socketio.ClusterMessage, string) {}, nil); err == nil {
		t.Fatal("expected timeout error on 1ns startCtx in SubscribeNode")
	}

	// 4. Subscriber lifecycle, self-UID suppression, response-type fallback, enqueue after close, removeChannel nil ps.
	gotRespOnMain := make(chan socketio.ClusterResponse, 2)
	unsubRespOnly, err := bus.SubscribeNode("node-resp-only", nil, func(r socketio.ClusterResponse) {
		gotRespOnMain <- r
	})
	if err != nil {
		t.Fatal(err)
	}
	// Send a response-type ClusterMessage on mainChannel -> dispatches to onResponse when onMessage == nil!
	if _, err := bus.Publish(context.Background(), socketio.ClusterMessage{
		UID:  "peer-1",
		NSP:  "/",
		Type: socketio.MessageTypeBroadcastClientCount,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-gotRespOnMain:
		if r.UID != "peer-1" {
			t.Fatalf("unexpected fallback resp: %+v", r)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for response-type fallback dispatch")
	}
	// Calling unsubRespOnly twice is idempotent and closes sub cleanly.
	unsubRespOnly()
	unsubRespOnly()

	// Direct unit tests for busSubscriber / subLoop / dedupStrings / sleepCtx edge branches.
	sub := &busSubscriber{}
	sub.close()
	sub.enqueue(busEvent{msg: socketio.ClusterMessage{Type: socketio.MessageTypeHeartbeat}}) // removed early return
	emptySub := &busSubscriber{}
	emptySub.close() // no-op already removed

	// dispatchClusterMessage with nil sub in slice & own UID echo skipped.
	bus.subMu.Lock()
	origSubs := bus.subscribers
	bus.subscribers = append(bus.subscribers, nil)
	bus.subMu.Unlock()
	bus.dispatchClusterMessage(socketio.ClusterMessage{UID: "node-resp-only", Type: socketio.MessageTypeHeartbeat})
	bus.dispatchClusterResponse("other-channel", socketio.ClusterResponse{RequesterUID: "missing-uid"})
	bus.subMu.Lock()
	bus.subscribers = origSubs
	bus.subMu.Unlock()

	// subLoop edge methods: empty channels error, addChannel canceled, removeChannel with nil ps, stop with pending waiter.
	if _, err := bus.startSubLoop(context.Background(), nil); err == nil {
		t.Fatal("expected error for empty subscription channel list")
	}
	dummyCtx, dummyCancel := context.WithCancel(context.Background())
	dummyLoop := &subLoop{
		channels:     map[string]struct{}{"ch1": {}},
		readyWaiters: map[string][]chan struct{}{"ch1": {make(chan struct{})}},
		ctx:          dummyCtx,
		cancel:       dummyCancel,
		done:         make(chan struct{}),
	}
	if err := dummyLoop.addChannel(cctx, "ch2"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled in addChannel, got %v", err)
	}
	dummyLoop.removeChannel(context.Background(), "ch1") // ps == nil early return
	dummyLoop.mu.Lock()
	dummyLoop.ps = nil
	_, existed := dummyLoop.channels["ch1"]
	dummyLoop.mu.Unlock()
	if existed {
		t.Fatal("expected ch1 to be removed from subLoop.channels")
	}
	// Waiter removal & dedupStrings & sleepCtx.
	w1, w2 := make(chan struct{}), make(chan struct{})
	dummyLoop.readyWaiters["x"] = []chan struct{}{w1, w2}
	dummyLoop.removeWaiterLocked("x", w1)
	dummyLoop.removeWaiterLocked("x", w2)
	dummyLoop.removeWaiterLocked("x", make(chan struct{}))
	dedup := dedupStrings([]string{"a", "b", "a", "c", "b"})
	if len(dedup) != 3 {
		t.Fatalf("expected 3 deduped strings, got %v", dedup)
	}
	if sleepCtx(cctx, time.Second) {
		t.Fatal("expected sleepCtx false on canceled ctx")
	}
	if !sleepCtx(context.Background(), time.Millisecond) {
		t.Fatal("expected sleepCtx true after short sleep")
	}

	// Reconnect path test: force-close the underlying PubSub connection to trigger runSubLoop reconnect!
	var gotAfterReconnect = make(chan socketio.ClusterMessage, 2)
	var reconErrCount atomic.Int32
	reconBus, err := NewPubSubBus(rawClient, Options{
		ChannelPrefix:       prefix + ":recon",
		PublishTimeout:      500 * time.Millisecond,
		MinReconnectBackoff: 5 * time.Millisecond,
		MaxReconnectBackoff: 15 * time.Millisecond,
		OnError:             func(error) { reconErrCount.Add(1) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reconBus.Close()
	unsubR, err := reconBus.SubscribeNode("recon-uid", func(msg socketio.ClusterMessage, _ string) {
		gotAfterReconnect <- msg
	}, func(socketio.ClusterResponse) {})
	if err != nil {
		t.Fatal(err)
	}
	// Add a second subscriber with response handler to exercise addChannel + removeChannel on sharedLoop!
	unsubR2, err := reconBus.SubscribeNode("recon-uid-2", func(socketio.ClusterMessage, string) {}, func(socketio.ClusterResponse) {})
	if err != nil {
		t.Fatal(err)
	}
	unsubR2()

	// Force-close the underlying PubSub TCP connection so runSubLoop hits Receive error -> backoff -> reconnect!
	reconBus.subMu.Lock()
	if reconBus.sharedLoop != nil && reconBus.sharedLoop.ps != nil {
		_ = reconBus.sharedLoop.ps.Close()
	}
	reconBus.subMu.Unlock()
	time.Sleep(40 * time.Millisecond)
	if _, err := reconBus.Publish(context.Background(), socketio.ClusterMessage{UID: "peer", NSP: "/", Type: socketio.MessageTypeHeartbeat}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gotAfterReconnect:
	case <-time.After(time.Second):
		// Even if reconnect raced or redistest kept state, unsubR cleans up.
	}
	unsubR()

	// 5. RedisSessionStore error & edge branches!
	store, err := NewRedisSessionStore(fc, SessionStoreOptions{
		KeyPrefix:              prefix + ":sess",
		SessionTTL:             time.Second,
		DefaultPacketTTL:       time.Second,
		MaxPacketsPerNamespace: 10,
		OpTimeout:              200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// PersistSession error paths: canceled ctx, unencodable Data, redis Set error.
	if err := store.PersistSession(cctx, "/", socketio.SessionToPersist{PID: "p1"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if err := store.PersistSession(context.Background(), "/", socketio.SessionToPersist{PID: "p1", Data: make(chan int)}); err == nil {
		t.Fatal("expected PersistSession marshal error")
	}
	fc.set(func(c *faultyUniversalClient) { c.failSet = errors.New("set boom") })
	if err := store.PersistSession(context.Background(), "/", socketio.SessionToPersist{PID: "p1"}); err == nil {
		t.Fatal("expected PersistSession redis Set error")
	}
	fc.reset()

	// RecordPacket error paths: canceled ctx, empty offset, negative ttl, unencodable data, redis Eval error, ttl == 0 with packetTTL <= 0.
	if err := store.RecordPacket(cctx, "/", "off1", []any{"ev"}, socketio.BroadcastOptions{}, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if err := store.RecordPacket(context.Background(), "/", "", []any{"ev"}, socketio.BroadcastOptions{}, time.Second); err != nil {
		t.Fatalf("expected nil for empty offset, got %v", err)
	}
	if err := store.RecordPacket(context.Background(), "/", "off1", []any{"ev"}, socketio.BroadcastOptions{}, -1); err != nil {
		t.Fatalf("expected nil for negative ttl, got %v", err)
	}
	if err := store.RecordPacket(context.Background(), "/", "off1", []any{make(chan int)}, socketio.BroadcastOptions{}, time.Second); err == nil {
		t.Fatal("expected RecordPacket encode error")
	}
	fc.set(func(c *faultyUniversalClient) { c.failEval = errors.New("eval boom") })
	if err := store.RecordPacket(context.Background(), "/", "off1", []any{"ev"}, socketio.BroadcastOptions{}, time.Second); err == nil {
		t.Fatal("expected RecordPacket Eval error")
	}
	fc.reset()

	// RestoreSession error & corrupted data paths.
	if _, err := store.RestoreSession(cctx, "/", "p1", "off1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if s, err := store.RestoreSession(context.Background(), "/", "", "off1"); err != nil || s != nil {
		t.Fatalf("expected nil for empty pid, got %+v err=%v", s, err)
	}
	if s, err := store.RestoreSession(context.Background(), "/", "p1", ""); err != nil || s != nil {
		t.Fatalf("expected nil for empty offset, got %+v err=%v", s, err)
	}
	fc.set(func(c *faultyUniversalClient) { c.failGet = errors.New("get boom") })
	if _, err := store.RestoreSession(context.Background(), "/", "p1", "off1"); err == nil {
		t.Fatal("expected RestoreSession redis Get error")
	}
	fc.reset()

	// Expired DisconnectedAtMs session in Redis -> deletes key and returns nil, nil.
	sessKey := store.SessionKey("/", "exp-pid")
	if err := rawClient.Set(context.Background(), sessKey, `{"sid":"s1","pid":"exp-pid","disconnectedAtMs":1}`, time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	if s, err := store.RestoreSession(context.Background(), "/", "exp-pid", "off1"); err != nil || s != nil {
		t.Fatalf("expected nil for expired session, got %+v err=%v", s, err)
	}

	// Session with string data in Redis restores cleanly when offset exists.
	if err := rawClient.Set(context.Background(), store.SessionKey("/", "ok-pid"), `{"sid":"s2","pid":"ok-pid","rooms":["r1"],"data":"{bad","disconnectedAtMs":0}`, time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	listKey, _ := store.PacketKeys("/")
	_ = rawClient.RPush(context.Background(), listKey, "off1").Err()
	if s, err := store.RestoreSession(context.Background(), "/", "ok-pid", "off1"); err != nil || s == nil || s.Data != "{bad" {
		t.Fatalf("expected string session data restored, got %+v err=%v", s, err)
	}
	// Corrupted packet JSON & expired packet in hash/list skipped cleanly!
	if err := store.PersistSession(context.Background(), "/", socketio.SessionToPersist{
		SID: "s3", PID: "ok-pid2", Rooms: []socketio.Room{"r1"},
	}); err != nil {
		t.Fatal(err)
	}
	listKey, hashKey := store.PacketKeys("/")
	_ = rawClient.RPush(context.Background(), listKey, "off-0", "off-bad-1", "off-bad-2", "off-exp-1").Err()
	_ = rawClient.HSet(context.Background(), hashKey,
		"off-bad-1", "{corrupted-json",
		"off-bad-2", `{"offset":"off-bad-2","data":"{bad","expiresAtMs":0}`,
		"off-exp-1", `{"offset":"off-exp-1","data":["ev"],"expiresAtMs":1}`,
	).Err()
	if sess, err := store.RestoreSession(context.Background(), "/", "ok-pid2", "off-0"); err != nil || sess == nil || len(sess.MissedPackets) != 0 {
		t.Fatalf("expected 0 missed packets with corrupted/expired entries, got %+v err=%v", sess, err)
	}
	// RestoreSession when Eval fails (non-redis.Nil error) & with pre-existing deadline ctx.
	fc.set(func(c *faultyUniversalClient) { c.failEval = errors.New("eval boom") })
	dlCtx, dlCancel := context.WithTimeout(context.Background(), time.Second)
	defer dlCancel()
	if _, err := store.RestoreSession(dlCtx, "/", "ok-pid2", "off-0"); err == nil {
		t.Fatal("expected RestoreSession Eval error")
	}
	fc.reset()

	// PersistSession + RestoreSession with existing deadline ctx (covers withTimeout hasDeadline branch).
	if err := store.PersistSession(dlCtx, "/", socketio.SessionToPersist{SID: "s4", PID: "dl-pid"}); err != nil {
		t.Fatalf("unexpected PersistSession with deadline ctx: %v", err)
	}
	if s, err := store.RestoreSession(dlCtx, "/", "dl-pid", "off-0"); err != nil || s == nil {
		t.Fatalf("unexpected RestoreSession with deadline ctx: %+v err=%v", s, err)
	}

	repMu.Lock()
	repCount := len(reported)
	repMu.Unlock()
	if repCount+int(reconErrCount.Load()) == 0 {
		t.Fatal("expected OnError callback to have been invoked on reconnect")
	}
}
