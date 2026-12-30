package redisbus

import (
	"context"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
)

func TestAuditP2RedisSessionStoreMaxDisconnectionDurationSync(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := "audit:csrttl:" + time.Now().Format("150405.000000")

	// 1. Explicit SessionTTL (5s) capped by shorter RecoveryConfig.MaxDisconnectionDuration (120ms).
	storeCapped, err := NewRedisSessionStore(client, SessionStoreOptions{
		KeyPrefix:              prefix + ":cap",
		SessionTTL:             5 * time.Second,
		DefaultPacketTTL:       5 * time.Second,
		MaxPacketsPerNamespace: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer storeCapped.Close()

	ctx := context.Background()
	if err := storeCapped.PersistSessionWithTTL(ctx, "/", socketio.SessionToPersist{
		SID: "sid-1", PID: "pid-cap", Rooms: []socketio.Room{"r1"},
	}, 120*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := storeCapped.RecordPacket(ctx, "/", "off-1", []any{"ev", 1, "off-1"}, socketio.BroadcastOptions{}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	// Must restore immediately within 120ms.
	if sess, err := storeCapped.RestoreSessionWithTTL(ctx, "/", "pid-cap", "off-1", 120*time.Millisecond); err != nil || sess == nil {
		t.Fatalf("expected session restored within maxDur, got sess=%+v err=%v", sess, err)
	}
	// After 150ms (> 120ms maxDur, even though Redis SessionTTL was 5s!), RestoreSessionWithTTL must reject and expire it.
	time.Sleep(150 * time.Millisecond)
	if sess, err := storeCapped.RestoreSessionWithTTL(ctx, "/", "pid-cap", "off-1", 120*time.Millisecond); err != nil || sess != nil {
		t.Fatalf("expected session expired after maxDur (120ms), got sess=%+v err=%v", sess, err)
	}

	// 2. Default SessionTTL (omitted -> 0) follows larger RecoveryConfig.MaxDisconnectionDuration (e.g. 5m > default 2m).
	storeDefault, err := NewRedisSessionStore(client, SessionStoreOptions{
		KeyPrefix: prefix + ":def",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer storeDefault.Close()

	if err := storeDefault.PersistSessionWithTTL(ctx, "/", socketio.SessionToPersist{
		SID: "sid-2", PID: "pid-long",
	}, 5*time.Minute); err != nil {
		t.Fatal(err)
	}
	pttl, err := client.PTTL(ctx, storeDefault.SessionKey("/", "pid-long")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if pttl < 4*time.Minute {
		t.Fatalf("expected default store SessionTTL to follow RecoveryConfig.MaxDisconnectionDuration (5m), got PTTL=%v", pttl)
	}

	// 3. Verify ClusterAdapterWithHeartbeat delegates PersistSession / RestoreSession to ttlAwareSessionStore.
	bus := socketio.NewInMemoryClusterBus()
	srv, err := socketio.NewServerWithError(socketio.Config{
		ConnectionStateRecovery: socketio.RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 200 * time.Millisecond,
		},
		Adapter: socketio.NewClusterAdapterFactoryWithSessionStore(bus, socketio.ClusterAdapterOptions{}, storeCapped),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ad := srv.Sockets().Adapter()
	if err := ad.PersistSession(socketio.SessionToPersist{SID: "s3", PID: "p3"}); err != nil {
		t.Fatal(err)
	}
	if err := storeCapped.RecordPacket(ctx, "/", "off-3", []any{"ev", 3, "off-3"}, socketio.BroadcastOptions{}, time.Second); err != nil {
		t.Fatal(err)
	}
	if sess, err := ad.RestoreSession(ctx, "p3", "off-3"); err != nil || sess == nil {
		t.Fatalf("expected ClusterAdapterWithHeartbeat.RestoreSession to succeed, got sess=%+v err=%v", sess, err)
	}
	time.Sleep(230 * time.Millisecond)
	if sess, err := ad.RestoreSession(ctx, "p3", "off-3"); err != nil || sess != nil {
		t.Fatalf("expected ClusterAdapterWithHeartbeat.RestoreSession to expire after 200ms MaxDisconnectionDuration, got sess=%+v err=%v", sess, err)
	}
}
