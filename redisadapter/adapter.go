package redisadapter

import (
	"github.com/redis/go-redis/v9"

	"github.com/Stevenhwang/go-socketio/socketio"
)

// Adapter is a Redis-backed multi-node Socket.IO v5 cluster adapter built on
// socketio.ClusterAdapterWithHeartbeat. It supports both Redis Pub/Sub and Redis Streams,
// serverSideEmit/serverSideEmitWithAck, and optional distributed Redis Connection State Recovery.
type Adapter struct {
	*socketio.ClusterAdapterWithHeartbeat

	bus       *Bus
	cfg       Config
	pubClient redis.UniversalClient
	subClient redis.UniversalClient
	nsp       *socketio.Namespace
}

// NewAdapter constructs a Redis-backed cluster Adapter bound to nsp.
// In ModeStreams, subClient may be nil. In ModePubSub, if subClient is nil and pubClient is a
// *redis.Client, a dedicated Pub/Sub connection is cloned automatically.
func NewAdapter(nsp *socketio.Namespace, pubClient, subClient redis.UniversalClient, cfg Config) *Adapter {
	cfg = cfg.withDefaults()
	bus := NewBus(pubClient, subClient, cfg)
	base := socketio.NewClusterAdapterWithHeartbeat(nsp, bus, cfg.Cluster)

	if cfg.EnableRecoveryStore && pubClient != nil && nsp != nil {
		store := NewRecoveryStore(pubClient, nsp, cfg.RecoveryKeyPrefix)
		base.SetSessionStore(store)
	}

	return &Adapter{
		ClusterAdapterWithHeartbeat: base,
		bus:                         bus,
		cfg:                         cfg,
		pubClient:                   pubClient,
		subClient:                   subClient,
		nsp:                         nsp,
	}
}

// NewAdapterFactory returns a socketio.AdapterFactory creating a Redis Adapter for each namespace.
func NewAdapterFactory(pubClient, subClient redis.UniversalClient, cfg Config) socketio.AdapterFactory {
	cfg = cfg.withDefaults()
	return func(nsp *socketio.Namespace) socketio.Adapter {
		return NewAdapter(nsp, pubClient, subClient, cfg)
	}
}

// Bus returns the underlying Redis message bus.
func (a *Adapter) RedisBus() *Bus { return a.bus }

// Close closes both the ClusterAdapterWithHeartbeat lifecycle and any internally cloned Redis connection.
func (a *Adapter) Close() error {
	err := a.ClusterAdapterWithHeartbeat.Close()
	busErr := a.bus.Close()
	if err != nil {
		return err
	}
	return busErr
}
