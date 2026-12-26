package redisadapter

import (
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
)

// TransportMode selects the Redis messaging mechanism used for cluster synchronization.
type TransportMode string

const (
	// ModePubSub uses Redis PUBLISH / SUBSCRIBE channels (classic, lowest overhead).
	ModePubSub TransportMode = "pubsub"
	// ModeStreams uses Redis Streams XADD / XREAD (single client, built-in stream IDs).
	ModeStreams TransportMode = "streams"
)

const (
	DefaultXReadBlock        = 2 * time.Second
	DefaultXReadCount        = int64(100)
	DefaultRecoveryKeyPrefix = "sio:rec"
)

// Config configures a Redis-backed Socket.IO cluster Adapter and Bus.
type Config struct {
	// Mode selects ModePubSub (default) or ModeStreams.
	Mode TransportMode

	// ChannelPrefix is the prefix for Redis Pub/Sub channels (default "socket.io").
	ChannelPrefix string

	// StreamName is the base Redis Stream key in ModeStreams (default "socket.io").
	StreamName string

	// StreamMaxLen caps Redis Stream length via XADD MAXLEN ~ N (default 10000).
	StreamMaxLen int64

	// XReadBlock sets the BLOCK duration for XREAD in ModeStreams (default 2s).
	XReadBlock time.Duration

	// XReadCount sets the COUNT limit per XREAD call in ModeStreams (default 100).
	XReadCount int64

	// EnableRecoveryStore enables Redis-backed distributed Connection State Recovery (SessionStore)
	// so clients can recover sessions even when reconnecting to a different cluster node.
	EnableRecoveryStore bool

	// RecoveryKeyPrefix is the Redis key prefix used by RecoveryStore (default "sio:rec").
	RecoveryKeyPrefix string

	// Cluster configures heartbeat and cluster request timeouts.
	Cluster socketio.ClusterAdapterOptions
}

func (c Config) withDefaults() Config {
	if c.Mode == "" {
		c.Mode = ModePubSub
	}
	if c.ChannelPrefix == "" {
		c.ChannelPrefix = socketio.DefaultRedisChannelPrefix
	}
	if c.StreamName == "" {
		c.StreamName = socketio.DefaultRedisStreamName
	}
	if c.StreamMaxLen <= 0 {
		c.StreamMaxLen = socketio.DefaultRedisStreamMaxLen
	}
	if c.XReadBlock <= 0 {
		c.XReadBlock = DefaultXReadBlock
	} else if c.XReadBlock < time.Millisecond {
		// go-redis truncates sub-millisecond Block to BLOCK 0 (infinite block); clamp to 1ms.
		c.XReadBlock = time.Millisecond
	}
	if c.XReadCount <= 0 {
		c.XReadCount = DefaultXReadCount
	}
	if c.RecoveryKeyPrefix == "" {
		c.RecoveryKeyPrefix = DefaultRecoveryKeyPrefix
	}
	return c
}
