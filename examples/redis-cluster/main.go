// Command redis-cluster runs either a multi-node Socket.IO v5 server backed by Redis
// (redisbus.PubSubBus + redisbus.RedisSessionStore) or a standalone ClusterEmitter process.
//
// Run two cluster nodes:
//
//	go run ./examples/redis-cluster -addr :3001
//	go run ./examples/redis-cluster -addr :3002 -sharded
//
// Run a standalone emitter process (no HTTP server) targeting the cluster:
//
//	go run ./examples/redis-cluster -emitter -room lobby -msg "hello cluster"
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Stevenhwang/go-socketio/redisbus"
	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/redis/go-redis/v9"
)

func main() {
	addr := flag.String("addr", ":3001", "HTTP listen address for Socket.IO server mode")
	redisAddr := flag.String("redis", "127.0.0.1:6379", "Redis server address (ignored when REDIS_URL is set)")
	prefix := flag.String("prefix", "example:socket.io", "Redis Pub/Sub channel and key prefix")
	sharded := flag.Bool("sharded", false, "enable Redis 7.0+ Sharded Pub/Sub (SPUBLISH/SSUBSCRIBE)")
	emitterMode := flag.Bool("emitter", false, "run as standalone ClusterEmitter (publishes once and exits)")
	room := flag.String("room", "lobby", "target room in -emitter mode")
	msg := flag.String("msg", "hello from ClusterEmitter", "message payload in -emitter mode")
	flag.Parse()

	var rdb redis.UniversalClient
	if rawURL := os.Getenv("REDIS_URL"); rawURL != "" {
		opts, err := redis.ParseURL(rawURL)
		if err != nil {
			log.Fatalf("parse REDIS_URL: %v", err)
		}
		rdb = redis.NewClient(opts)
	} else {
		rdb = redis.NewClient(&redis.Options{Addr: *redisAddr})
	}
	defer rdb.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("ping redis failed: %v", err)
	}

	busOpts := redisbus.Options{
		ChannelPrefix: *prefix,
		ShardedPubSub: *sharded,
	}

	// Standalone emitter mode: publish a broadcast and serverSideEmit without running an HTTP server.
	if *emitterMode {
		bus, err := redisbus.NewPubSubBus(rdb, busOpts)
		if err != nil {
			log.Fatalf("create emitter bus: %v", err)
		}
		defer bus.Close()

		emitter := socketio.NewClusterEmitter(bus, "/")
		if err := emitter.To(*room).Emit("announcement", *msg); err != nil {
			log.Fatalf("emitter.Emit failed: %v", err)
		}
		if err := emitter.ServerSideEmit("cluster-ping", "from-emitter"); err != nil {
			log.Fatalf("emitter.ServerSideEmit failed: %v", err)
		}
		log.Printf("[emitter] broadcast %q to room %q and emitted cluster-ping on prefix %q", *msg, *room, *prefix)
		return
	}

	bus, err := redisbus.NewPubSubBus(rdb, busOpts)
	if err != nil {
		log.Fatalf("create cluster bus: %v", err)
	}
	defer bus.Close()

	store, err := redisbus.NewRedisSessionStore(rdb, redisbus.SessionStoreOptions{
		KeyPrefix:  *prefix,
		SessionTTL: 2 * time.Minute,
	})
	if err != nil {
		log.Fatalf("create session store: %v", err)
	}

	hostname, _ := os.Hostname()
	nodeID := fmt.Sprintf("%s@%s", hostname, *addr)

	srv, err := socketio.NewServerWithError(socketio.Config{
		Path:              "/socket.io",
		PingInterval:      25 * time.Second,
		PingTimeout:       20 * time.Second,
		MaxHTTPBufferSize: 1_000_000,
		CORS: &socketio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
		ConnectionStateRecovery: socketio.RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 2 * time.Minute,
		},
		Adapter: socketio.NewClusterAdapterFactoryWithSessionStore(
			bus,
			socketio.ClusterAdapterOptions{
				HeartbeatInterval: 3 * time.Second,
				HeartbeatTimeout:  10 * time.Second,
			},
			store,
		),
	})
	if err != nil {
		log.Fatalf("create server: %v", err)
	}
	defer srv.Close()

	srv.OnServerSideEvent("cluster-ping", func(args []any, ack socketio.AckFunc) {
		log.Printf("[node %s] received serverSideEmit cluster-ping: %v", nodeID, args)
		if ack != nil {
			ack("pong:" + nodeID)
		}
	})

	srv.OnConnection(func(s *socketio.Socket) {
		log.Printf("[node %s] connected id=%s recovered=%v", nodeID, s.ID(), s.Recovered())
		if s.Recovered() {
			s.SetData(s.Data())
		} else {
			s.SetData(map[string]any{"node": nodeID, "connectedAt": time.Now().UTC().Format(time.RFC3339)})
		}

		s.On("join", func(args []any, ack socketio.AckFunc) {
			for _, a := range args {
				if r, ok := a.(string); ok && r != "" {
					_ = s.Join(r)
				}
			}
			if ack != nil {
				ack(map[string]any{
					"node":      nodeID,
					"rooms":     s.Rooms(),
					"recovered": s.Recovered(),
				})
			}
		})

		s.On("broadcast", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 2 {
				targetRoom, _ := args[0].(string)
				payload := args[1]
				_ = srv.To(targetRoom).Emit("message", map[string]any{
					"from":    s.ID(),
					"node":    nodeID,
					"payload": payload,
				})
			}
			if ack != nil {
				ack("ok")
			}
		})

		s.On("cluster-status", func(_ []any, ack socketio.AckFunc) {
			count, _ := srv.Sockets().Adapter().ServerCount(context.Background())
			remotes, _ := srv.FetchSockets()
			if ack != nil {
				ack(map[string]any{
					"node":        nodeID,
					"serverCount": count,
					"totalPeers":  len(remotes),
				})
			}
		})

		s.On("ping-nodes", func(args []any, ack socketio.AckFunc) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			resps, err := srv.ServerSideEmitWithAck(ctx, "cluster-ping", 2*time.Second, args...)
			if err != nil && !errors.Is(err, socketio.ErrClusterTimeout) {
				if ack != nil {
					ack("ERR:" + err.Error())
				}
				return
			}
			if ack != nil {
				ack(resps)
			}
		})
	})

	errCh := make(chan error, 1)
	go func() {
		log.Printf("[node %s] listening on %s (sharded=%v prefix=%q)", nodeID, *addr, *sharded, *prefix)
		errCh <- srv.ListenAndServe(*addr)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Fatal(err)
		}
	case sig := <-sigCh:
		log.Printf("[node %s] shutting down on %s", nodeID, sig)
		_ = srv.Shutdown(context.Background())
	}
}
