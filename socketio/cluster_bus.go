package socketio

import (
	"context"
	"sync"
	"sync/atomic"
)

// ClusterBus is the transport abstraction between ClusterAdapter nodes and ClusterEmitters.
// Deployments can provide an external distributed implementation (e.g. Redis PubSub/Streams, NATS)
// or use InMemoryClusterBus for tests and single-process multi-instance setups.
type ClusterBus interface {
	// Publish sends a ClusterMessage to all cluster peers and returns an optional recovery offset.
	Publish(ctx context.Context, msg ClusterMessage) (offset string, err error)
	// PublishResponse sends a unicast/directed ClusterResponse back to requesterUID.
	PublishResponse(ctx context.Context, requesterUID ServerID, resp ClusterResponse) error
	// Subscribe registers handlers for incoming ClusterMessages and ClusterResponses.
	// The returned unsubscribe function removes the subscription and must be safe to call multiple times.
	Subscribe(onMessage func(msg ClusterMessage, offset string), onResponse func(resp ClusterResponse)) (unsubscribe func(), err error)
}

type busEvent struct {
	isResponse bool
	msg        ClusterMessage
	offset     string
	resp       ClusterResponse
}

type busSubscriber struct {
	id         uint64
	uid        ServerID
	removed    atomic.Bool
	onMessage  func(msg ClusterMessage, offset string)
	onResponse func(resp ClusterResponse)

	qMu     sync.Mutex
	queue   []busEvent
	running bool
}

func (s *busSubscriber) enqueue(ev busEvent) {
	if s.removed.Load() {
		return
	}
	s.qMu.Lock()
	if s.removed.Load() {
		s.qMu.Unlock()
		return
	}
	s.queue = append(s.queue, ev)
	startWorker := !s.running
	if startWorker {
		s.running = true
	}
	s.qMu.Unlock()
	if startWorker {
		go s.drain()
	}
}

func (s *busSubscriber) drain() {
	for {
		s.qMu.Lock()
		if s.removed.Load() || len(s.queue) == 0 {
			s.queue = nil
			s.running = false
			s.qMu.Unlock()
			return
		}
		ev := s.queue[0]
		s.queue[0] = busEvent{}
		s.queue = s.queue[1:]
		if len(s.queue) == 0 {
			s.queue = nil
		}
		s.qMu.Unlock()

		if s.removed.Load() {
			continue
		}
		if ev.isResponse {
			if s.onResponse != nil {
				s.onResponse(ev.resp)
			}
		} else {
			if s.onMessage != nil {
				s.onMessage(ev.msg, ev.offset)
			}
		}
	}
}

func (s *busSubscriber) close() {
	s.removed.Store(true)
	s.qMu.Lock()
	s.queue = nil
	s.qMu.Unlock()
}

// InMemoryClusterBus is a zero-dependency, thread-safe in-process ClusterBus for multi-server
// cluster tests and single-process multi-instance deployments.
// Zero-value &InMemoryClusterBus{} is safe to use directly.
// Deliveries are dispatched asynchronously in FIFO order per subscriber to avoid event ordering
// inversions, recursive stack overflows, and out-of-order room mutations.
type InMemoryClusterBus struct {
	mu          sync.RWMutex
	nextID      uint64
	subscribers []*busSubscriber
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
// Messages are delivered asynchronously in FIFO order to each subscriber so remote handlers
// cannot invert local/remote broadcast ordering or trigger unbounded synchronous recursion.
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
	subs := make([]*busSubscriber, len(b.subscribers))
	copy(subs, b.subscribers)
	b.mu.RUnlock()

	for _, sub := range subs {
		if sub == nil || sub.onMessage == nil {
			continue
		}
		sub.enqueue(busEvent{
			msg:    msg,
			offset: offset,
		})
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
	subs := make([]*busSubscriber, len(b.subscribers))
	copy(subs, b.subscribers)
	b.mu.RUnlock()

	for _, sub := range subs {
		if sub == nil || sub.onResponse == nil {
			continue
		}
		if target != "" && sub.uid != "" && sub.uid != target {
			continue
		}
		sub.enqueue(busEvent{
			isResponse: true,
			resp:       resp,
		})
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
	sub := &busSubscriber{
		uid:        uid,
		onMessage:  onMessage,
		onResponse: onResponse,
	}
	b.mu.Lock()
	b.nextID++
	sub.id = b.nextID
	b.subscribers = append(b.subscribers, sub)
	b.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			sub.close()
			b.mu.Lock()
			for i, s := range b.subscribers {
				if s.id == sub.id {
					copy(b.subscribers[i:], b.subscribers[i+1:])
					b.subscribers[len(b.subscribers)-1] = nil
					b.subscribers = b.subscribers[:len(b.subscribers)-1]
					break
				}
			}
			b.mu.Unlock()
		})
	}, nil
}
