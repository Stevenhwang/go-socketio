package redisbus

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
)

func TestAuditRound2ClusterEmitterNoRedisSubLeakStandardAndSharded(t *testing.T) {
	client := newTestRedisClient(t)

	for _, sharded := range []bool{false, true} {
		mode := "standard"
		if sharded {
			mode = "sharded"
		}
		t.Run(mode, func(t *testing.T) {
			prefix := fmt.Sprintf("audit:r2:%s:%d", mode, time.Now().UnixNano())
			bus, err := NewPubSubBus(client, Options{
				ChannelPrefix: prefix,
				ShardedPubSub: sharded,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer bus.Close()

			em := socketio.NewClusterEmitter(bus, "/")
			// Repeatedly invoke operator RPCs WITHOUT calling em.Close() -> must leave 0 leaked subscribers/UIDs!
			for range 5 {
				ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
				_, _ = em.To("vip").EmitWithAck(ctx, "ask")
				cancel()

				ctx2, cancel2 := context.WithTimeout(context.Background(), 25*time.Millisecond)
				_, _ = em.To("vip").FetchSocketsContext(ctx2)
				cancel2()
			}

			st := bus.Stats()
			if st.Subscribers != 0 || st.TrackedUIDs != 0 {
				t.Fatalf("%s PubSubBus leaked subscriptions after ClusterEmitter operator RPCs: %+v", mode, st)
			}
		})
	}
}

func TestAuditRound3PubSubBusUnsubscribeClearsInitialRespChannel(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := fmt.Sprintf("audit:r3:unsub:%d", time.Now().UnixNano())
	bus, err := NewPubSubBus(client, Options{ChannelPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer bus.Close()

	uid1 := socketio.ServerID("node-initial-1")
	uid2 := socketio.ServerID("node-second-2")

	unsub1, err := bus.SubscribeNode(uid1, func(socketio.ClusterMessage, string) {}, func(socketio.ClusterResponse) {})
	if err != nil {
		t.Fatal(err)
	}
	unsub2, err := bus.SubscribeNode(uid2, func(socketio.ClusterMessage, string) {}, func(socketio.ClusterResponse) {})
	if err != nil {
		unsub1()
		t.Fatal(err)
	}
	defer unsub2()

	// Unsubscribe the first node whose resp channel was part of the initial subscription set.
	unsub1()

	// While node2 remains active, sharedLoop must NO LONGER include node1's response channel
	// in its active channel set (otherwise a Redis reconnect would re-subscribe to node1's dead channel).
	bus.subMu.Lock()
	loop := bus.sharedLoop
	bus.subMu.Unlock()
	if loop == nil {
		t.Fatal("expected sharedLoop to remain active for node2")
	}

	chs := loop.snapshotChannels()
	ch1 := bus.ResponseChannel(uid1)
	ch2 := bus.ResponseChannel(uid2)
	has1, has2, hasMain := false, false, false
	for _, c := range chs {
		switch c {
		case ch1:
			has1 = true
		case ch2:
			has2 = true
		case bus.MainChannel():
			hasMain = true
		}
	}
	if has1 || !has2 || !hasMain {
		t.Fatalf("expected sharedLoop channels to contain mainChannel and node2 resp without node1 resp, got %v (has1=%v has2=%v hasMain=%v)", chs, has1, has2, hasMain)
	}
}
