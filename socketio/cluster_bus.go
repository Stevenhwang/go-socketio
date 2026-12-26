package socketio

import (
	"context"
	"encoding/json"
	"sync"
)

// ClusterSubscriber receives incoming cluster messages and responses from other nodes
// or standalone emitters.
type ClusterSubscriber interface {
	Subscribe(
		ctx context.Context,
		uid string,
		nsp string,
		onMessage func(msg ClusterMessage),
		onResponse func(resp ClusterResponse),
	) error
	Unsubscribe(ctx context.Context, uid string, nsp string) error
}

// ClusterPublisher publishes cluster messages and responses to the cluster.
type ClusterPublisher interface {
	Publish(ctx context.Context, msg ClusterMessage) (offset string, err error)
	PublishResponse(ctx context.Context, requesterUID string, resp ClusterResponse) error
}

// ClusterMessageBus combines publishing and subscribing for a ClusterAdapter.
type ClusterMessageBus interface {
	ClusterPublisher
	ClusterSubscriber
}

// EmitterPublisher publishes cluster messages from a standalone Emitter (no subscription required).
type EmitterPublisher interface {
	Publish(ctx context.Context, msg ClusterMessage) (offset string, err error)
}

type busEnvelope struct {
	isResponse bool
	targetUID  string
	nsp        string
	msg        ClusterMessage
	resp       ClusterResponse
}

type busSubscription struct {
	uid        string
	nsp        string
	onMessage  func(msg ClusterMessage)
	onResponse func(resp ClusterResponse)

	ch     chan busEnvelope
	stopCh chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

func (s *busSubscription) close() {
	s.once.Do(func() {
		close(s.stopCh)
	})
}

func (s *busSubscription) run() {
	for {
		select {
		case <-s.stopCh:
			return
		case env := <-s.ch:
			if env.isResponse {
				if env.targetUID == "" || env.targetUID == s.uid {
					if s.onResponse != nil {
						s.onResponse(env.resp)
					}
				}
			} else {
				if s.onMessage != nil {
					s.onMessage(env.msg)
				}
			}
		}
	}
}

// PeerCounter is optionally implemented by ClusterMessageBuses (such as InMemoryClusterBus)
// that know the exact number of subscribed peer nodes on a namespace.
type PeerCounter interface {
	PeerCount(nsp string, excludeUID string) int
}

// InMemoryClusterBus is a thread-safe, FIFO, in-process ClusterMessageBus and EmitterPublisher.
// It is useful for multi-node tests, examples, and single-process multi-server deployments.
type InMemoryClusterBus struct {
	mu           sync.RWMutex
	subs         map[string]map[string]*busSubscription // nsp -> uid -> sub
	closed       bool
	publishErr   error
	offsetMu     sync.Mutex
	offsetYeast  Yeast
	subWaitGroup sync.WaitGroup
}

// NewInMemoryClusterBus creates an empty in-memory cluster message bus.
func NewInMemoryClusterBus() *InMemoryClusterBus {
	return &InMemoryClusterBus{
		subs: make(map[string]map[string]*busSubscription),
	}
}

// PeerCount returns the number of currently subscribed peers on nsp excluding excludeUID.
func (b *InMemoryClusterBus) PeerCount(nsp string, excludeUID string) int {
	norm := NormalizeNamespace(nsp)
	b.mu.RLock()
	defer b.mu.RUnlock()
	byUID := b.subs[norm]
	if len(byUID) == 0 {
		return 0
	}
	n := 0
	for uid := range byUID {
		if uid != excludeUID {
			n++
		}
	}
	return n
}

func (b *InMemoryClusterBus) nextOffset() string {
	b.offsetMu.Lock()
	off := b.offsetYeast.Next()
	b.offsetMu.Unlock()
	return off
}

// SetPublishError injects a publish error for testing fault tolerance (pass nil to clear).
func (b *InMemoryClusterBus) SetPublishError(err error) {
	b.mu.Lock()
	b.publishErr = err
	b.mu.Unlock()
}

// Subscribe registers a node subscriber on the given namespace.
func (b *InMemoryClusterBus) Subscribe(
	ctx context.Context,
	uid string,
	nsp string,
	onMessage func(msg ClusterMessage),
	onResponse func(resp ClusterResponse),
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	norm := NormalizeNamespace(nsp)

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrSocketClosed
	}
	var old *busSubscription
	if b.subs[norm] == nil {
		b.subs[norm] = make(map[string]*busSubscription)
	}
	if existing, exists := b.subs[norm][uid]; exists {
		old = existing
		delete(b.subs[norm], uid)
	}
	b.mu.Unlock()

	if old != nil {
		old.close()
		old.wg.Wait()
	}

	sub := &busSubscription{
		uid:        uid,
		nsp:        norm,
		onMessage:  onMessage,
		onResponse: onResponse,
		ch:         make(chan busEnvelope, 4096),
		stopCh:     make(chan struct{}),
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrSocketClosed
	}
	if b.subs[norm] == nil {
		b.subs[norm] = make(map[string]*busSubscription)
	}
	if existing, exists := b.subs[norm][uid]; exists {
		existing.close()
		old = existing
	}
	b.subs[norm][uid] = sub
	sub.wg.Add(1)
	b.subWaitGroup.Add(1)
	b.mu.Unlock()

	if old != nil {
		old.wg.Wait()
	}

	go func() {
		defer b.subWaitGroup.Done()
		defer sub.wg.Done()
		sub.run()
	}()
	return nil
}

// Unsubscribe removes a node subscriber from the given namespace and waits for its delivery goroutine to stop.
func (b *InMemoryClusterBus) Unsubscribe(ctx context.Context, uid string, nsp string) error {
	norm := NormalizeNamespace(nsp)
	b.mu.Lock()
	var target *busSubscription
	if byUID, ok := b.subs[norm]; ok {
		if sub, exists := byUID[uid]; exists {
			target = sub
			delete(byUID, uid)
			if len(byUID) == 0 {
				delete(b.subs, norm)
			}
		}
	}
	b.mu.Unlock()

	if target != nil {
		target.close()
		done := make(chan struct{})
		go func() {
			target.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
		}
	}
	return nil
}

// Publish broadcasts msg to all subscribers in msg.NSP whose UID differs from msg.UID.
func (b *InMemoryClusterBus) Publish(ctx context.Context, msg ClusterMessage) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	norm := NormalizeNamespace(msg.NSP)
	msg.NSP = norm
	retOffset := msg.Offset
	if retOffset == "" {
		retOffset = b.nextOffset()
		msg.Offset = retOffset
	}

	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return "", ErrSocketClosed
	}
	pubErr := b.publishErr
	byUID := b.subs[norm]
	targets := make([]*busSubscription, 0, len(byUID))
	for uid, sub := range byUID {
		if uid == msg.UID {
			continue
		}
		targets = append(targets, sub)
	}
	b.mu.RUnlock()

	if pubErr != nil {
		return "", pubErr
	}

	env := busEnvelope{
		isResponse: false,
		nsp:        norm,
		msg:        cloneClusterMessage(msg),
	}
	for _, sub := range targets {
		select {
		case <-sub.stopCh:
		case <-ctx.Done():
			return retOffset, ctx.Err()
		case sub.ch <- env:
		}
	}
	return retOffset, nil
}

// PublishResponse delivers resp to the subscriber matching requesterUID on resp.NSP.
func (b *InMemoryClusterBus) PublishResponse(ctx context.Context, requesterUID string, resp ClusterResponse) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	norm := NormalizeNamespace(resp.NSP)
	resp.NSP = norm
	resp.TargetUID = requesterUID

	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrSocketClosed
	}
	pubErr := b.publishErr
	var target *busSubscription
	if byUID, ok := b.subs[norm]; ok {
		target = byUID[requesterUID]
	}
	b.mu.RUnlock()

	if pubErr != nil {
		return pubErr
	}
	if target == nil {
		return nil
	}

	env := busEnvelope{
		isResponse: true,
		targetUID:  requesterUID,
		nsp:        norm,
		resp:       cloneClusterResponse(resp),
	}
	select {
	case <-target.stopCh:
	case <-ctx.Done():
		return ctx.Err()
	case target.ch <- env:
	}
	return nil
}

// Close shuts down all active subscriber goroutines on this bus.
func (b *InMemoryClusterBus) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	all := make([]*busSubscription, 0)
	for _, byUID := range b.subs {
		for _, sub := range byUID {
			all = append(all, sub)
		}
	}
	b.subs = make(map[string]map[string]*busSubscription)
	b.mu.Unlock()

	for _, sub := range all {
		sub.close()
	}
	b.subWaitGroup.Wait()
	return nil
}

func cloneClusterMessage(msg ClusterMessage) ClusterMessage {
	cp := msg
	if msg.Packet != nil {
		p := cloneEncodedPacket(*msg.Packet)
		cp.Packet = &p
	}
	if msg.Opts != nil {
		o := *msg.Opts
		o.Rooms = append([]string(nil), msg.Opts.Rooms...)
		o.Except = append([]string(nil), msg.Opts.Except...)
		if msg.Opts.Flags.Compress != nil {
			v := *msg.Opts.Flags.Compress
			o.Flags.Compress = &v
		}
		cp.Opts = &o
	}
	cp.Rooms = append([]string(nil), msg.Rooms...)
	if len(msg.ServerArgs) > 0 {
		cp.ServerArgs = make([]json.RawMessage, len(msg.ServerArgs))
		copy(cp.ServerArgs, msg.ServerArgs)
	}
	if len(msg.ServerBins) > 0 {
		cp.ServerBins = make([][]byte, len(msg.ServerBins))
		for i, bin := range msg.ServerBins {
			b := make([]byte, len(bin))
			copy(b, bin)
			cp.ServerBins[i] = b
		}
	}
	return cp
}

func cloneHandshake(hs Handshake) Handshake {
	cp := hs
	if hs.Headers != nil {
		cp.Headers = hs.Headers.Clone()
	}
	if hs.Query != nil {
		q := make(map[string][]string, len(hs.Query))
		for k, vs := range hs.Query {
			q[k] = append([]string(nil), vs...)
		}
		cp.Query = q
	}
	if len(hs.Auth) > 0 {
		cp.Auth = append(json.RawMessage(nil), hs.Auth...)
	}
	return cp
}

func cloneClusterResponse(resp ClusterResponse) ClusterResponse {
	cp := resp
	if resp.Ack != nil {
		a := AckResult{
			Args:     append([]json.RawMessage(nil), resp.Ack.Args...),
			maxDepth: resp.Ack.maxDepth,
		}
		if len(resp.Ack.Binaries) > 0 {
			a.Binaries = make([][]byte, len(resp.Ack.Binaries))
			for i, bin := range resp.Ack.Binaries {
				b := make([]byte, len(bin))
				copy(b, bin)
				a.Binaries[i] = b
			}
		}
		cp.Ack = &a
	}
	if len(resp.Sockets) > 0 {
		cp.Sockets = make([]RemoteSocketSnapshot, len(resp.Sockets))
		for i, s := range resp.Sockets {
			cp.Sockets[i] = RemoteSocketSnapshot{
				ID:        s.ID,
				Handshake: cloneHandshake(s.Handshake),
				Rooms:     append([]string(nil), s.Rooms...),
				Data:      cloneAnyMap(s.Data),
			}
		}
	}
	return cp
}
