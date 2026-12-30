package redisbus

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
)

func TestBatch2RedisSessionStoreDeleteClearAndStats(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := fmt.Sprintf("batch2:store:%d", time.Now().UnixNano())

	store, err := NewRedisSessionStore(client, SessionStoreOptions{
		KeyPrefix:              prefix,
		SessionTTL:             5 * time.Second,
		DefaultPacketTTL:       5 * time.Second,
		MaxPacketsPerNamespace: 2, // small cap to verify EvictedPackets counter!
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// 1. Persist session and verify DeleteSession revokes it cleanly.
	if err := store.PersistSession(ctx, "/chat", socketio.SessionToPersist{
		SID: "s1", PID: "pid-del", Rooms: []socketio.Room{"r1"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPacket(ctx, "/chat", "off-1", []any{"ev", 1, "off-1"}, socketio.BroadcastOptions{}, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteSession(ctx, "/chat", "pid-del"); err != nil {
		t.Fatalf("DeleteSession failed: %v", err)
	}
	// Empty pid is a clean no-op.
	if err := store.DeleteSession(ctx, "/chat", ""); err != nil {
		t.Fatalf("DeleteSession empty pid failed: %v", err)
	}
	// Restoring deleted session must return (nil, nil).
	if sess, err := store.RestoreSession(ctx, "/chat", "pid-del", "off-1"); err != nil || sess != nil {
		t.Fatalf("expected nil session after DeleteSession, got sess=%+v err=%v", sess, err)
	}

	// 2. Exceed MaxPacketsPerNamespace=2 -> EvictedPackets counter increments.
	for i := range 4 {
		off := fmt.Sprintf("off-ev-%d", i)
		if err := store.RecordPacket(ctx, "/chat", off, []any{"ev", i, off}, socketio.BroadcastOptions{}, time.Second); err != nil {
			t.Fatal(err)
		}
	}

	// 3. ClearNamespace removes all retained packets for "/chat".
	if err := store.ClearNamespace(ctx, "/chat"); err != nil {
		t.Fatalf("ClearNamespace failed: %v", err)
	}
	if sess, err := store.RestoreSession(ctx, "/chat", "pid-del", "off-ev-3"); err != nil || sess != nil {
		t.Fatalf("expected nil session after ClearNamespace, got sess=%+v err=%v", sess, err)
	}

	st := store.Stats()
	if st.DeletedSessions != 1 || st.EvictedPackets != 3 || st.Errors != 0 {
		t.Fatalf("unexpected SessionStoreStats: %+v", st)
	}

	// 4. Closed store returns ErrStoreClosed on DeleteSession and ClearNamespace, cancelled ctx returns ctx.Err().
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.DeleteSession(cctx, "/chat", "pid"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on DeleteSession, got %v", err)
	}
	if err := store.ClearNamespace(cctx, "/chat"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on ClearNamespace, got %v", err)
	}
	_ = store.Close()
	if err := store.DeleteSession(ctx, "/chat", "pid"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("expected ErrStoreClosed on DeleteSession, got %v", err)
	}
	if err := store.ClearNamespace(ctx, "/chat"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("expected ErrStoreClosed on ClearNamespace, got %v", err)
	}
}
