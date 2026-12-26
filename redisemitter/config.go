package redisemitter

import (
	"github.com/Stevenhwang/go-socketio/socketio"
)

// TransportMode selects the Redis messaging mechanism used to publish events.
type TransportMode string

const (
	// ModePubSub publishes via Redis PUBLISH (matches redisadapter.ModePubSub).
	ModePubSub TransportMode = "pubsub"
	// ModeStreams publishes via Redis Streams XADD (matches redisadapter.ModeStreams).
	ModeStreams TransportMode = "streams"
)

// Config configures a standalone Redis Emitter.
type Config struct {
	// Mode selects ModePubSub (default) or ModeStreams.
	Mode TransportMode

	// ChannelPrefix is the prefix for Redis Pub/Sub channels (default "socket.io").
	ChannelPrefix string

	// StreamName is the base Redis Stream key in ModeStreams (default "socket.io").
	StreamName string

	// StreamMaxLen caps Redis Stream length via XADD MAXLEN ~ N in ModeStreams (default 10000).
	StreamMaxLen int64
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
	return c
}
