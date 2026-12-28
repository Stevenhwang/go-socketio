package redisbus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/redis/go-redis/v9"
)

type pingFaultClient struct {
	redis.UniversalClient
	failPing error
}

func (p *pingFaultClient) Ping(ctx context.Context) *redis.StatusCmd {
	if p.failPing != nil {
		cmd := redis.NewStatusCmd(ctx)
		cmd.SetErr(p.failPing)
		return cmd
	}
	return p.UniversalClient.Ping(ctx)
}

func TestRedisBusAndSessionStorePingAndStats(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := uniqueTestPrefix(t, "ops")
	ctx := context.Background()

	// 1. PubSubBus Ping & Stats (open, error, subscribe, reconnect counter, close).
	bus, err := NewPubSubBus(client, Options{
		ChannelPrefix:       prefix,
		ShardedPubSub:       false,
		MinReconnectBackoff: 5 * time.Millisecond,
		MaxReconnectBackoff: 15 * time.Millisecond,
		OnError:             func(error) {},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := bus.Ping(ctx); err != nil {
		t.Fatalf("unexpected PubSubBus.Ping error: %v", err)
	}
	//lint:ignore SA1012 testing nil ctx fallback
	if err := bus.Ping(nil); err != nil {
		t.Fatalf("unexpected PubSubBus.Ping(nil) error: %v", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := bus.Ping(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on Ping, got %v", err)
	}

	st0 := bus.Stats()
	if st0.Closed || st0.ShardedPubSub || st0.Subscribers != 0 || st0.TrackedUIDs != 0 {
		t.Fatalf("unexpected initial BusStats: %+v", st0)
	}

	unsub, err := bus.SubscribeNode("node-ops-1", func(socketio.ClusterMessage, string) {}, func(socketio.ClusterResponse) {})
	if err != nil {
		t.Fatal(err)
	}
	st1 := bus.Stats()
	if st1.Subscribers != 1 || st1.TrackedUIDs != 1 {
		t.Fatalf("expected Subscribers=1 TrackedUIDs=1, got %+v", st1)
	}
	// Trigger reconnect so Reconnects and Errors counters are exercised!
	bus.subMu.Lock()
	if bus.sharedLoop != nil && bus.sharedLoop.ps != nil {
		_ = bus.sharedLoop.ps.Close()
	}
	bus.subMu.Unlock()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if bus.Stats().Reconnects >= 1 && bus.Stats().Errors >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	stRec := bus.Stats()
	if stRec.Reconnects < 1 || stRec.Errors < 1 {
		t.Fatalf("expected Reconnects>=1 and Errors>=1, got %+v", stRec)
	}

	unsub()
	bus.Close()
	if err := bus.Ping(ctx); !errors.Is(err, ErrBusClosed) {
		t.Fatalf("expected ErrBusClosed on Ping after Close, got %v", err)
	}
	stClosed := bus.Stats()
	if !stClosed.Closed || stClosed.Subscribers != 0 || stClosed.TrackedUIDs != 0 {
		t.Fatalf("unexpected closed BusStats: %+v", stClosed)
	}

	// Ping Redis error paths on PubSubBus & RedisSessionStore.
	faulty := &pingFaultClient{UniversalClient: client, failPing: errors.New("redis ping down")}
	errBus, err := NewPubSubBus(faulty, Options{ChannelPrefix: prefix + ":err"})
	if err != nil {
		t.Fatal(err)
	}
	if err := errBus.Ping(ctx); err == nil {
		t.Fatal("expected PubSubBus.Ping error from faulty client")
	}
	errStore, err := NewRedisSessionStore(faulty, SessionStoreOptions{KeyPrefix: prefix + ":err"})
	if err != nil {
		t.Fatal(err)
	}
	if err := errStore.Ping(ctx); err == nil {
		t.Fatal("expected RedisSessionStore.Ping error from faulty client")
	}

	// 2. RedisSessionStore Ping, Stats, and closed guards!
	store, err := NewRedisSessionStore(client, SessionStoreOptions{
		KeyPrefix: prefix + ":sess",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Ping(ctx); err != nil {
		t.Fatalf("unexpected RedisSessionStore.Ping error: %v", err)
	}
	//lint:ignore SA1012 testing nil ctx fallback
	if err := store.Ping(nil); err != nil {
		t.Fatalf("unexpected RedisSessionStore.Ping(nil) error: %v", err)
	}
	if err := store.Ping(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on store.Ping, got %v", err)
	}

	if err := store.PersistSession(ctx, "/", socketio.SessionToPersist{
		SID: "sid-ops", PID: "pid-ops", Rooms: []socketio.Room{"r1"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPacket(ctx, "/", "off-1", []any{"ev", 1}, socketio.BroadcastOptions{}, time.Second); err != nil {
		t.Fatal(err)
	}
	_ = store.RecordPacket(ctx, "/", "off-1", []any{"ev", 1}, socketio.BroadcastOptions{}, time.Second) // idempotent
	if sess, err := store.RestoreSession(ctx, "/", "pid-ops", "off-1"); err != nil || sess == nil {
		t.Fatalf("unexpected RestoreSession: %+v err=%v", sess, err)
	}
	sst := store.Stats()
	if sst.Closed || sst.PersistedSessions != 1 || sst.RecordedPackets != 2 || sst.RestoredSessions != 1 {
		t.Fatalf("unexpected SessionStoreStats: %+v", sst)
	}

	_ = store.Close()
	if err := store.Ping(ctx); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("expected ErrStoreClosed on Ping after Close, got %v", err)
	}
	if err := store.PersistSession(ctx, "/", socketio.SessionToPersist{PID: "p"}); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("expected ErrStoreClosed on PersistSession, got %v", err)
	}
	if err := store.RecordPacket(ctx, "/", "off-1", []any{"ev"}, socketio.BroadcastOptions{}, time.Second); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("expected ErrStoreClosed on RecordPacket, got %v", err)
	}
	if _, err := store.RestoreSession(ctx, "/", "pid-ops", "off-1"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("expected ErrStoreClosed on RestoreSession, got %v", err)
	}
	if !store.Stats().Closed {
		t.Fatal("expected SessionStoreStats.Closed == true after Close")
	}
}
