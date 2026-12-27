package socketio

import (
	"context"
	"sync"
)

// ClusterBus is the transport abstraction between ClusterAdapter nodes and ClusterEmitters.
// Redis adapters (ModePubSub & ModeStreams) implement this exact interface in package redisadapter.
type ClusterBus interface {
	// Publish sends a ClusterMessage to all cluster peers and returns an optional recovery offset.
	Publish(ctx context.Context, msg ClusterMessage) (offset string, err error)
	// PublishResponse sends a unicast/directed ClusterResponse back to requesterUID.
	PublishResponse(ctx context.Context, requesterUID ServerID, resp ClusterResponse) error
	// Subscribe registers handlers for incoming ClusterMessages and ClusterResponses.
	// The returned unsubscribe function removes the subscription and must be safe to call multiple times.
	Subscribe(onMessage func(msg ClusterMessage, offset string), onResponse func(resp ClusterResponse)) (unsubscribe func(), err error)
}

type busSubscriber struct {
	id         uint64
	uid        ServerID
	onMessage  func(msg ClusterMessage, offset string)
	onResponse func(resp ClusterResponse)
}

// InMemoryClusterBus is a zero-dependency, thread-safe in-process ClusterBus for multi-server
// cluster tests and single-process multi-instance deployments.
type InMemoryClusterBus struct {
	mu          sync.RWMutex
	nextID      uint64
	subscribers []busSubscriber
	offsetGen   *OffsetGenerator
}

// NewInMemoryClusterBus creates an empty in-process ClusterBus.
func NewInMemoryClusterBus() *InMemoryClusterBus {
	return &InMemoryClusterBus{
		offsetGen: NewOffsetGenerator(),
	}
}

func (b *InMemoryClusterBus) nextOffset() string {
	b.mu.RLock()
	gen := b.offsetGen
	b.mu.RUnlock()
	if gen != nil {
		return gen.Next()
	}
	b.mu.Lock()
	if b.offsetGen == nil {
		b.offsetGen = NewOffsetGenerator()
	}
	gen = b.offsetGen
	b.mu.Unlock()
	return gen.Next()
}

// Publish implements ClusterBus.
func (b *InMemoryClusterBus) Publish(ctx context.Context, msg ClusterMessage) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	var offset string
	if msg.Type == MessageTypeBroadcast {
		offset = b.nextOffset()
	}

	b.mu.RLock()
	subs := make([]busSubscriber, len(b.subscribers))
	copy(subs, b.subscribers)
	b.mu.RUnlock()

	for _, sub := range subs {
		if sub.onMessage != nil {
			// Deliver a shallow copy of message to avoid cross-listener mutation.
			sub.onMessage(msg, offset)
		}
	}
	return offset, nil
}

// PublishResponse implements ClusterBus.
// When resp.RequesterUID is set and subscribers were registered with SubscribeNode, delivery is routed directly
// to the requesting node rather than broadcast to all subscribers.
func (b *InMemoryClusterBus) PublishResponse(ctx context.Context, requesterUID ServerID, resp ClusterResponse) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	target := resp.RequesterUID
	if target == "" {
		target = requesterUID
	}
	b.mu.RLock()
	subs := make([]busSubscriber, len(b.subscribers))
	copy(subs, b.subscribers)
	b.mu.RUnlock()

	for _, sub := range subs {
		if sub.onResponse == nil {
			continue
		}
		if target != "" && sub.uid != "" && sub.uid != target {
			continue
		}
		sub.onResponse(resp)
	}
	return nil
}

// Subscribe implements ClusterBus.
func (b *InMemoryClusterBus) Subscribe(
	onMessage func(msg ClusterMessage, offset string),
	onResponse func(resp ClusterResponse),
) (func(), error) {
	return b.SubscribeNode("", onMessage, onResponse)
}

// SubscribeNode registers handlers bound to a specific cluster node UID so PublishResponse routes directly.
func (b *InMemoryClusterBus) SubscribeNode(
	uid ServerID,
	onMessage func(msg ClusterMessage, offset string),
	onResponse func(resp ClusterResponse),
) (func(), error) {
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	b.subscribers = append(b.subscribers, busSubscriber{
		id:         id,
		uid:        uid,
		onMessage:  onMessage,
		onResponse: onResponse,
	})
	b.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			for i, sub := range b.subscribers {
				if sub.id == id {
					b.subscribers = append(b.subscribers[:i], b.subscribers[i+1:]...)
					break
				}
			}
			b.mu.Unlock()
		})
	}, nil
}
