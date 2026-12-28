// Package redisbus provides Redis-backed ClusterBus and SessionStore implementations
// for go-socketio multi-node clusters using github.com/redis/go-redis/v9.
//
// It supports standalone Redis, Sentinel (FailoverClient), and Redis Cluster (ClusterClient)
// through redis.UniversalClient, with both standard Redis Pub/Sub and Redis 7.0+ Sharded Pub/Sub.
package redisbus

import (
	"encoding/base64"
	"strings"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
)

const (
	// DefaultChannelPrefix is used when Options.ChannelPrefix is empty.
	DefaultChannelPrefix = "socket.io"
	// DefaultMinReconnectBackoff is the initial delay before retrying a broken Redis subscription.
	DefaultMinReconnectBackoff = 100 * time.Millisecond
	// DefaultMaxReconnectBackoff is the maximum delay between Redis subscription reconnect attempts.
	DefaultMaxReconnectBackoff = 5 * time.Second
	// DefaultOpTimeout bounds Redis operations when the caller's context has no deadline.
	DefaultOpTimeout = 5 * time.Second
	// DefaultKeyPrefix is used when SessionStoreOptions.KeyPrefix is empty.
	DefaultKeyPrefix = "socketio"
	// DefaultSessionTTL is used when SessionStoreOptions.SessionTTL is zero.
	DefaultSessionTTL = 2 * time.Minute
	// DefaultMaxPacketsPerNamespace bounds retained CSR packets per namespace.
	DefaultMaxPacketsPerNamespace = 1000
)

func normalizeChannelPrefix(prefix string) string {
	p := strings.TrimSpace(prefix)
	if p == "" {
		return DefaultChannelPrefix
	}
	return p
}

func normalizeNSP(nsp string) string {
	if nsp == "" {
		return "/"
	}
	if !strings.HasPrefix(nsp, "/") {
		return "/" + nsp
	}
	return nsp
}

// encodeKeyPart encodes arbitrary strings (including namespaces containing '/', ':', or '{}')
// into a collision-free, Redis Cluster hash-tag-safe [A-Za-z0-9_-] token.
func encodeKeyPart(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

func normalizeRequesterUID(requesterUID socketio.ServerID, resp socketio.ClusterResponse) socketio.ServerID {
	if resp.RequesterUID != "" {
		return resp.RequesterUID
	}
	return requesterUID
}
