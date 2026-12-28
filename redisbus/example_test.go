package redisbus_test

import (
	"fmt"

	"github.com/Stevenhwang/go-socketio/redisbus"
	"github.com/redis/go-redis/v9"
)

func ExampleNewPubSubBus() {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
	defer rdb.Close()

	bus, err := redisbus.NewPubSubBus(rdb, redisbus.Options{
		ChannelPrefix: "myapp:socket.io",
		// Enable ShardedPubSub: true on Redis 7.0+ Cluster deployments (SPUBLISH / SSUBSCRIBE).
		ShardedPubSub: false,
	})
	if err != nil {
		panic(err)
	}
	defer bus.Close()

	fmt.Printf("main=%s resp=%s\n",
		bus.MainChannel(),
		bus.ResponseChannel("node-1"),
	)
	// Output: main=myapp:socket.io resp=myapp:socket.io:resp:node-1
}

func ExampleNewRedisSessionStore() {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
	defer rdb.Close()

	store, err := redisbus.NewRedisSessionStore(rdb, redisbus.SessionStoreOptions{
		KeyPrefix:  "myapp:socketio",
		SessionTTL: 0, // 0 defaults to 2m; negative clamps to 0 (immediate expiry).
	})
	if err != nil {
		panic(err)
	}

	listKey, hashKey := store.PacketKeys("/chat")
	fmt.Printf("sess=%s list=%s hash=%s\n",
		store.SessionKey("/chat", "pid-42"),
		listKey,
		hashKey,
	)
	// Output: sess={myapp:socketio:nsp:L2NoYXQ}:sess:cGlkLTQy list={myapp:socketio:nsp:L2NoYXQ}:pkts:list hash={myapp:socketio:nsp:L2NoYXQ}:pkts:data
}
