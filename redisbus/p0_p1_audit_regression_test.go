package redisbus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
)

func TestAuditPubSubBusAddChannelStopRaceAndPingCanceledByClose(t *testing.T) {
	client := newTestRedisClient(t)

	// 1. addChannel must return ErrBusClosed (not nil!) when subLoop.stop() closes waitCh.
	bus, err := NewPubSubBus(client, Options{
		ChannelPrefix: "audit:addch:" + time.Now().Format("150405.000000"),
	})
	if err != nil {
		t.Fatal(err)
	}
	unsub, err := bus.SubscribeNode("node-a",
		func(socketio.ClusterMessage, string) {},
		func(socketio.ClusterResponse) {},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer unsub()

	bus.subMu.Lock()
	loop := bus.sharedLoop
	bus.subMu.Unlock()
	if loop == nil {
		t.Fatal("expected active sharedLoop")
	}

	// Cancel loop so l.ctx.Err() != nil, then close via bus.Close() and verify addChannel returns ErrBusClosed.
	loop.cancel()
	err = loop.addChannel(context.Background(), "audit:addch:resp:node-b")
	if !errors.Is(err, ErrBusClosed) {
		t.Fatalf("expected ErrBusClosed from addChannel on stopped loop, got %v", err)
	}
	_ = bus.Close()

	// 2. Ping(context.Background()) must unblock immediately when PubSubBus.Close() is called.
	bus2, err := NewPubSubBus(client, Options{
		ChannelPrefix:  "audit:ping:" + time.Now().Format("150405.000000"),
		PublishTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(30 * time.Millisecond)
		_ = bus2.Close()
	}()
	start := time.Now()
	_ = bus2.Ping(context.Background())
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("expected Ping to unblock promptly on PubSubBus.Close(), took %v", elapsed)
	}
}

func TestAuditRedisSessionStoreSubMillisecondTTLNotLeaked(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := "audit:subms:" + time.Now().Format("150405.000000")
	store, err := NewRedisSessionStore(client, SessionStoreOptions{
		KeyPrefix:              prefix,
		SessionTTL:             time.Second,
		DefaultPacketTTL:       time.Second,
		MaxPacketsPerNamespace: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()
	listKey, hashKey := store.PacketKeys("/")

	// Sub-millisecond positive TTL (500µs) must clamp PEXPIRE to >=1ms, NEVER 0 (which would leak forever in Redis).
	if err := store.RecordPacket(ctx, "/", "off-subms", []any{"ev", 1}, socketio.BroadcastOptions{}, 500*time.Microsecond); err != nil {
		t.Fatal(err)
	}

	// Either key already expired (expected!) OR if still alive momentarily, must have a positive PTTL > 0 (never -1 = no expiry).
	for _, k := range []string{listKey, hashKey} {
		pttl, err := client.PTTL(ctx, k).Result()
		if err != nil {
			t.Fatal(err)
		}
		if pttl == -1 {
			t.Fatalf("redis key %q leaked with no expiration (PTTL == -1) after sub-ms TTL RecordPacket", k)
		}
	}

	// Verify a normal packet recorded after still works and cleans up.
	if err := store.RecordPacket(ctx, "/", "off-ok", []any{"ev", 2}, socketio.BroadcastOptions{}, time.Second); err != nil {
		t.Fatal(err)
	}
	_ = client.Del(ctx, listKey, hashKey).Err()
}
