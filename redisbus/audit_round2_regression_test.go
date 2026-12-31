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
