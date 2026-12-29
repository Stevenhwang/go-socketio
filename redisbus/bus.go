package redisbus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/redis/go-redis/v9"
)

// ErrBusClosed is returned when an operation is invoked on a closed PubSubBus.
var ErrBusClosed = errors.New("redisbus: bus closed")

// ErrStoreClosed is returned when an operation is invoked on a closed RedisSessionStore.
var ErrStoreClosed = errors.New("redisbus: session store closed")

// ErrNilClient is returned when constructing a bus or store with a nil Redis client.
var ErrNilClient = errors.New("redisbus: nil redis client")

// Options configures a Redis-backed PubSubBus implementing socketio.ClusterBus.
type Options struct {
	// ChannelPrefix is the Redis channel prefix (default: "socket.io").
	// Broadcasts are published to "<ChannelPrefix>" and directed RPC responses to
	// "<ChannelPrefix>:resp:<uid>".
	ChannelPrefix string

	// ShardedPubSub enables Redis 7.0+ Sharded Pub/Sub (SPUBLISH / SSUBSCRIBE)
	// for Redis Cluster deployments. Defaults to false (standard PUBLISH / SUBSCRIBE).
	ShardedPubSub bool

	// MinReconnectBackoff is the initial backoff delay when re-establishing a broken
	// Redis subscription (default: 100ms).
	MinReconnectBackoff time.Duration

	// MaxReconnectBackoff is the maximum backoff delay between reconnect attempts
	// (default: 5s).
	MaxReconnectBackoff time.Duration

	// PublishTimeout bounds Redis PUBLISH / SUBSCRIBE calls when the caller's context
	// has no deadline (default: 5s).
	PublishTimeout time.Duration

	// Logger receives debug and reconnect diagnostic logs (optional).
	Logger *slog.Logger

	// OnError is an optional callback notified on asynchronous Redis subscription or codec errors.
	OnError func(err error)
}

func (o Options) withDefaults() Options {
	o.ChannelPrefix = normalizeChannelPrefix(o.ChannelPrefix)
	if o.MinReconnectBackoff <= 0 {
		o.MinReconnectBackoff = DefaultMinReconnectBackoff
	}
	if o.MaxReconnectBackoff <= 0 {
		o.MaxReconnectBackoff = DefaultMaxReconnectBackoff
	}
	if o.MaxReconnectBackoff < o.MinReconnectBackoff {
		o.MaxReconnectBackoff = o.MinReconnectBackoff
	}
	if o.PublishTimeout <= 0 {
		o.PublishTimeout = DefaultOpTimeout
	}
	return o
}

type busEvent struct {
	isResponse bool
	msg        socketio.ClusterMessage
	offset     string
	resp       socketio.ClusterResponse
}

type busSubscriber struct {
	id         uint64
	uid        socketio.ServerID
	removed    atomic.Bool
	onMessage  func(msg socketio.ClusterMessage, offset string)
	onResponse func(resp socketio.ClusterResponse)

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

// PubSubBus implements socketio.ClusterBus using Redis Pub/Sub (PUBLISH / SUBSCRIBE)
// or Redis 7.0+ Sharded Pub/Sub (SPUBLISH / SSUBSCRIBE).
//
// A single redis.UniversalClient works across standalone Redis, Sentinel, and Redis Cluster.
// Close() stops all internal subscriptions and goroutines without closing the caller's Redis client.
type PubSubBus struct {
	client      redis.UniversalClient
	opts        Options
	mainChannel string
	respPrefix  string

	baseCtx    context.Context
	baseCancel context.CancelFunc
	closed     atomic.Bool

	// subOpMu serializes subscription topology changes (SubscribeNode / unsubscribe / Close).
	// It is NEVER acquired on the message dispatch path.
	subOpMu sync.Mutex

	subMu       sync.Mutex
	nextSubID   uint64
	subscribers []*busSubscriber
	uidCounts   map[socketio.ServerID]int
	sharedLoop  *subLoop                       // non-sharded mode: single PubSub for main + all resp channels
	mainLoop    *subLoop                       // sharded mode: PubSub for mainChannel only
	respLoops   map[socketio.ServerID]*subLoop // sharded mode: dedicated PubSub per node UID's resp channel

	reconnectCount atomic.Int64
	errorCount     atomic.Int64
}

// BusStats is a point-in-time operational snapshot of PubSubBus state.
type BusStats struct {
	Closed        bool
	ShardedPubSub bool
	Subscribers   int
	TrackedUIDs   int
	Reconnects    int64
	Errors        int64
}

var _ socketio.ClusterBus = (*PubSubBus)(nil)

// NewPubSubBus constructs a Redis Pub/Sub ClusterBus backed by client.
func NewPubSubBus(client redis.UniversalClient, opts Options) (*PubSubBus, error) {
	if client == nil {
		return nil, ErrNilClient
	}
	cfg := opts.withDefaults()
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &PubSubBus{
		client:      client,
		opts:        cfg,
		mainChannel: cfg.ChannelPrefix,
		respPrefix:  cfg.ChannelPrefix + ":resp:",
		baseCtx:     baseCtx,
		baseCancel:  baseCancel,
		uidCounts:   make(map[socketio.ServerID]int),
		respLoops:   make(map[socketio.ServerID]*subLoop),
	}, nil
}

// MainChannel returns the Redis Pub/Sub channel used for cluster broadcast messages.
func (b *PubSubBus) MainChannel() string {
	return b.mainChannel
}

// ResponseChannel returns the Redis Pub/Sub channel used for directed RPC responses to uid.
func (b *PubSubBus) ResponseChannel(uid socketio.ServerID) string {
	return b.responseChannel(uid)
}

func (b *PubSubBus) responseChannel(uid socketio.ServerID) string {
	return b.respPrefix + string(uid)
}

// Publish encodes and publishes a ClusterMessage to the Redis main channel.
// Pub/Sub transport does not generate a recovery offset, so offset is "" (when Connection State
// Recovery is enabled, ClusterAdapterWithHeartbeat and ClusterEmitter generate a shared fallback offset).
func (b *PubSubBus) Publish(ctx context.Context, msg socketio.ClusterMessage) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	if b.closed.Load() {
		return "", ErrBusClosed
	}

	raw, err := socketio.MarshalClusterMessage(msg)
	if err != nil {
		return "", err
	}

	pubCtx, cancel := b.withTimeout(ctx)
	defer cancel()

	if b.opts.ShardedPubSub {
		err = b.client.SPublish(pubCtx, b.mainChannel, raw).Err()
	} else {
		err = b.client.Publish(pubCtx, b.mainChannel, raw).Err()
	}
	if err != nil {
		return "", err
	}
	return "", nil
}

// PublishResponse encodes and publishes a directed ClusterResponse to requesterUID's dedicated channel.
func (b *PubSubBus) PublishResponse(ctx context.Context, requesterUID socketio.ServerID, resp socketio.ClusterResponse) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if b.closed.Load() {
		return ErrBusClosed
	}

	raw, err := socketio.MarshalClusterResponse(resp)
	if err != nil {
		return err
	}

	target := normalizeRequesterUID(requesterUID, resp)
	channel := b.mainChannel
	if target != "" {
		channel = b.responseChannel(target)
	}

	pubCtx, cancel := b.withTimeout(ctx)
	defer cancel()

	if b.opts.ShardedPubSub {
		err = b.client.SPublish(pubCtx, channel, raw).Err()
	} else {
		err = b.client.Publish(pubCtx, channel, raw).Err()
	}
	return err
}

// Subscribe registers handlers for incoming ClusterMessages and ClusterResponses.
// The Redis subscription is confirmed before Subscribe returns.
func (b *PubSubBus) Subscribe(
	onMessage func(msg socketio.ClusterMessage, offset string),
	onResponse func(resp socketio.ClusterResponse),
) (func(), error) {
	return b.SubscribeNode("", onMessage, onResponse)
}

// SubscribeNode registers handlers bound to a specific cluster node UID so PublishResponse routes
// directly to uid's dedicated Redis channel. The Redis subscription is confirmed before returning.
func (b *PubSubBus) SubscribeNode(
	uid socketio.ServerID,
	onMessage func(msg socketio.ClusterMessage, offset string),
	onResponse func(resp socketio.ClusterResponse),
) (func(), error) {
	if b.closed.Load() {
		return nil, ErrBusClosed
	}
	if onMessage == nil && onResponse == nil {
		return func() {}, nil
	}

	b.subOpMu.Lock()
	defer b.subOpMu.Unlock()

	if b.closed.Load() {
		return nil, ErrBusClosed
	}

	wantResp := uid != "" && onResponse != nil
	startCtx, startCancel := b.withTimeout(b.baseCtx)
	defer startCancel()

	b.subMu.Lock()
	needNewRespCh := wantResp && b.uidCounts[uid] == 0
	b.subMu.Unlock()

	if !b.opts.ShardedPubSub {
		if b.sharedLoop == nil {
			initChs := []string{b.mainChannel}
			if needNewRespCh {
				initChs = append(initChs, b.responseChannel(uid))
			}
			loop, err := b.startSubLoop(startCtx, initChs)
			if err != nil {
				return nil, err
			}
			b.subMu.Lock()
			b.sharedLoop = loop
			b.subMu.Unlock()
		} else if needNewRespCh {
			if err := b.sharedLoop.addChannel(startCtx, b.responseChannel(uid)); err != nil {
				return nil, err
			}
		}
	} else {
		startedMain := false
		if b.mainLoop == nil {
			loop, err := b.startSubLoop(startCtx, []string{b.mainChannel})
			if err != nil {
				return nil, err
			}
			b.subMu.Lock()
			b.mainLoop = loop
			b.subMu.Unlock()
			startedMain = true
		}
		if needNewRespCh {
			respLoop, err := b.startSubLoop(startCtx, []string{b.responseChannel(uid)})
			if err != nil {
				if startedMain {
					b.subMu.Lock()
					ml := b.mainLoop
					b.mainLoop = nil
					b.subMu.Unlock()
					if ml != nil {
						ml.stop()
					}
				}
				return nil, err
			}
			b.subMu.Lock()
			b.respLoops[uid] = respLoop
			b.subMu.Unlock()
		}
	}

	sub := &busSubscriber{
		uid:        uid,
		onMessage:  onMessage,
		onResponse: onResponse,
	}
	b.subMu.Lock()
	b.nextSubID++
	sub.id = b.nextSubID
	b.subscribers = append(b.subscribers, sub)
	if wantResp {
		b.uidCounts[uid]++
	}
	b.subMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			sub.close()
			b.unsubscribeSubscriber(sub.id, uid, wantResp)
		})
	}, nil
}

func (b *PubSubBus) unsubscribeSubscriber(subID uint64, uid socketio.ServerID, hadResp bool) {
	b.subOpMu.Lock()
	defer b.subOpMu.Unlock()

	var stopShared, stopMain, stopResp *subLoop
	var unsubCh string
	var shared *subLoop

	b.subMu.Lock()
	removeSubscriberLocked(&b.subscribers, subID)
	needRespUnsub := false
	if hadResp {
		if c := b.uidCounts[uid]; c <= 1 {
			delete(b.uidCounts, uid)
			needRespUnsub = true
		} else {
			b.uidCounts[uid] = c - 1
		}
	}
	noSubs := len(b.subscribers) == 0
	if !b.opts.ShardedPubSub {
		if needRespUnsub {
			unsubCh = b.responseChannel(uid)
		}
		if noSubs && b.sharedLoop != nil {
			stopShared = b.sharedLoop
			b.sharedLoop = nil
		}
		shared = b.sharedLoop
	} else {
		if needRespUnsub {
			if rl := b.respLoops[uid]; rl != nil {
				stopResp = rl
				delete(b.respLoops, uid)
			}
		}
		if noSubs && b.mainLoop != nil {
			stopMain = b.mainLoop
			b.mainLoop = nil
		}
	}
	b.subMu.Unlock()

	if stopShared != nil {
		stopShared.stop()
	} else if unsubCh != "" && shared != nil && !b.closed.Load() {
		rmCtx, cancel := b.withTimeout(b.baseCtx)
		shared.removeChannel(rmCtx, unsubCh)
		cancel()
	}
	if stopResp != nil {
		stopResp.stop()
	}
	if stopMain != nil {
		stopMain.stop()
	}
}

// Close shuts down all active Redis subscriptions and background goroutines.
// It does NOT close the redis.UniversalClient passed to NewPubSubBus.
// Close is safe to call multiple times and from inside message/response handlers.
func (b *PubSubBus) Close() error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	b.baseCancel()

	b.subOpMu.Lock()
	b.subMu.Lock()
	subs := b.subscribers
	b.subscribers = nil
	b.uidCounts = make(map[socketio.ServerID]int)
	shared := b.sharedLoop
	b.sharedLoop = nil
	main := b.mainLoop
	b.mainLoop = nil
	resps := b.respLoops
	b.respLoops = make(map[socketio.ServerID]*subLoop)
	b.subMu.Unlock()
	b.subOpMu.Unlock()

	for _, s := range subs {
		s.close()
	}
	if shared != nil {
		shared.stop()
	}
	if main != nil {
		main.stop()
	}
	for _, rl := range resps {
		rl.stop()
	}
	return nil
}

func (b *PubSubBus) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = b.baseCtx
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, b.opts.PublishTimeout)
}

// Ping verifies connectivity to the underlying Redis server (ideal for /readyz health checks).
func (b *PubSubBus) Ping(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if b.closed.Load() {
		return ErrBusClosed
	}
	pingCtx, cancel := b.withTimeout(ctx)
	defer cancel()
	if ctx != b.baseCtx {
		stop := context.AfterFunc(b.baseCtx, cancel)
		defer stop()
	}
	return b.client.Ping(pingCtx).Err()
}

// Stats returns a thread-safe point-in-time operational snapshot of this PubSubBus.
func (b *PubSubBus) Stats() BusStats {
	b.subMu.Lock()
	subs := len(b.subscribers)
	uids := len(b.uidCounts)
	b.subMu.Unlock()
	return BusStats{
		Closed:        b.closed.Load(),
		ShardedPubSub: b.opts.ShardedPubSub,
		Subscribers:   subs,
		TrackedUIDs:   uids,
		Reconnects:    b.reconnectCount.Load(),
		Errors:        b.errorCount.Load(),
	}
}

func (b *PubSubBus) reportError(err error) {
	if err == nil {
		return
	}
	b.errorCount.Add(1)
	if b.opts.Logger != nil {
		b.opts.Logger.Debug("socketio redisbus error", "err", err)
	}
	if b.opts.OnError != nil {
		b.opts.OnError(err)
	}
}

func (b *PubSubBus) dispatchRedisMessage(channel string, payload string) {
	if channel == b.mainChannel {
		msg, err := socketio.UnmarshalClusterMessage([]byte(payload))
		if err != nil {
			b.reportError(fmt.Errorf("redisbus: unmarshal ClusterMessage failed: %w", err))
			return
		}
		b.dispatchClusterMessage(msg)
		return
	}

	resp, err := socketio.UnmarshalClusterResponse([]byte(payload))
	if err != nil {
		b.reportError(fmt.Errorf("redisbus: unmarshal ClusterResponse failed: %w", err))
		return
	}
	b.dispatchClusterResponse(channel, resp)
}

func (b *PubSubBus) dispatchClusterMessage(msg socketio.ClusterMessage) {
	b.subMu.Lock()
	subs := make([]*busSubscriber, len(b.subscribers))
	copy(subs, b.subscribers)
	b.subMu.Unlock()

	isRespType := isResponseMessageType(msg.Type)
	for _, sub := range subs {
		if sub == nil {
			continue
		}
		// Avoid echoing a node's own ClusterMessage back to the same node adapter.
		if sub.uid != "" && msg.UID != "" && sub.uid == msg.UID {
			continue
		}
		if sub.onMessage != nil {
			sub.enqueue(busEvent{msg: msg})
		} else if isRespType && sub.onResponse != nil {
			sub.enqueue(busEvent{
				isResponse: true,
				resp: socketio.ClusterResponse{
					UID:  msg.UID,
					NSP:  msg.NSP,
					Type: msg.Type,
					Data: msg.Data,
				},
			})
		}
	}
}

func (b *PubSubBus) dispatchClusterResponse(channel string, resp socketio.ClusterResponse) {
	var targetUID socketio.ServerID
	if len(channel) > len(b.respPrefix) && channel[:len(b.respPrefix)] == b.respPrefix {
		targetUID = socketio.ServerID(channel[len(b.respPrefix):])
	}
	if targetUID == "" {
		targetUID = resp.RequesterUID
	}

	b.subMu.Lock()
	subs := make([]*busSubscriber, len(b.subscribers))
	copy(subs, b.subscribers)
	b.subMu.Unlock()

	for _, sub := range subs {
		if sub == nil || sub.onResponse == nil {
			continue
		}
		if targetUID != "" && sub.uid != "" && sub.uid != targetUID {
			continue
		}
		sub.enqueue(busEvent{
			isResponse: true,
			resp:       resp,
		})
	}
}

func isResponseMessageType(t socketio.MessageType) bool {
	switch t {
	case socketio.MessageTypeBroadcastClientCount,
		socketio.MessageTypeBroadcastAck,
		socketio.MessageTypeFetchSocketsResponse,
		socketio.MessageTypeServerSideEmitResponse:
		return true
	default:
		return false
	}
}

func removeSubscriberLocked(list *[]*busSubscriber, id uint64) {
	subs := *list
	for i, s := range subs {
		if s.id == id {
			copy(subs[i:], subs[i+1:])
			subs[len(subs)-1] = nil
			*list = subs[:len(subs)-1]
			return
		}
	}
}

// -----------------------------------------------------------------------------
// Internal Redis Pub/Sub subscription loop with confirmation & auto-reconnect.
// -----------------------------------------------------------------------------

type subLoop struct {
	mu           sync.Mutex
	ps           *redis.PubSub
	fixedChs     []string
	dynamicChs   map[string]struct{}
	readyWaiters map[string][]chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

func (b *PubSubBus) startSubLoop(startCtx context.Context, initialChannels []string) (*subLoop, error) {
	chs := dedupStrings(initialChannels)
	if len(chs) == 0 {
		return nil, errors.New("redisbus: empty subscription channel list")
	}

	ps, err := b.openPubSub(startCtx, chs...)
	if err != nil {
		return nil, err
	}

	loopCtx, loopCancel := context.WithCancel(b.baseCtx)
	loop := &subLoop{
		ps:           ps,
		fixedChs:     chs,
		dynamicChs:   make(map[string]struct{}),
		readyWaiters: make(map[string][]chan struct{}),
		ctx:          loopCtx,
		cancel:       loopCancel,
		done:         make(chan struct{}),
	}

	waitChs := make([]chan struct{}, len(chs))
	loop.mu.Lock()
	for i, ch := range chs {
		w := make(chan struct{})
		loop.readyWaiters[ch] = append(loop.readyWaiters[ch], w)
		waitChs[i] = w
	}
	loop.mu.Unlock()

	go b.runSubLoop(loop)

	// Wait synchronously for Redis to confirm all initial channel subscriptions (or fail on ctx cancel).
	for _, w := range waitChs {
		select {
		case <-w:
		case <-startCtx.Done():
			loop.stop()
			return nil, startCtx.Err()
		case <-loop.done:
			loop.stop()
			if b.closed.Load() {
				return nil, ErrBusClosed
			}
			return nil, errors.New("redisbus: subscription loop exited before confirmation")
		}
	}
	return loop, nil
}

func (b *PubSubBus) openPubSub(ctx context.Context, channels ...string) (*redis.PubSub, error) {
	ps := b.client.Subscribe(ctx)
	subCtx, cancel := b.withTimeout(ctx)
	defer cancel()

	var err error
	if b.opts.ShardedPubSub {
		err = ps.SSubscribe(subCtx, channels...)
	} else {
		err = ps.Subscribe(subCtx, channels...)
	}
	if err != nil {
		_ = ps.Close()
		return nil, err
	}
	return ps, nil
}

func (b *PubSubBus) runSubLoop(loop *subLoop) {
	defer close(loop.done)

	backoff := b.opts.MinReconnectBackoff
	for {
		loop.mu.Lock()
		ps := loop.ps
		loop.mu.Unlock()

		if ps == nil {
			return
		}

		msg, err := ps.Receive(loop.ctx)
		if err != nil {
			if loop.ctx.Err() != nil || b.closed.Load() {
				_ = ps.Close()
				return
			}
			b.reportError(fmt.Errorf("redisbus: pubsub receive failed: %w", err))
			_ = ps.Close()
			loop.mu.Lock()
			if loop.ps == ps {
				loop.ps = nil
			}
			loop.mu.Unlock()

			// Reconnect with exponential backoff until restored or stopped.
			reconnected := false
			for !reconnected {
				if !sleepCtx(loop.ctx, backoff) {
					return
				}
				backoff *= 2
				if backoff > b.opts.MaxReconnectBackoff {
					backoff = b.opts.MaxReconnectBackoff
				}

				chs := loop.snapshotChannels()
				if len(chs) == 0 {
					return
				}
				newPS, connErr := b.openPubSub(loop.ctx, chs...)
				if connErr != nil {
					if loop.ctx.Err() != nil || b.closed.Load() {
						return
					}
					b.reportError(fmt.Errorf("redisbus: pubsub reconnect failed: %w", connErr))
					continue
				}
				loop.mu.Lock()
				loop.ps = newPS
				confirmedSet := make(map[string]struct{}, len(chs))
				for _, ch := range chs {
					confirmedSet[ch] = struct{}{}
				}
				var toNotify []chan struct{}
				for _, ch := range chs {
					if ws := loop.readyWaiters[ch]; len(ws) > 0 {
						toNotify = append(toNotify, ws...)
						delete(loop.readyWaiters, ch)
					}
				}
				var extra []string
				for ch := range loop.dynamicChs {
					if _, ok := confirmedSet[ch]; !ok {
						extra = append(extra, ch)
					}
				}
				for ch := range loop.readyWaiters {
					if _, ok := confirmedSet[ch]; !ok && !slices.Contains(extra, ch) {
						extra = append(extra, ch)
					}
				}
				loop.mu.Unlock()

				for _, w := range toNotify {
					close(w)
				}
				if len(extra) > 0 {
					if err := newPS.Subscribe(loop.ctx, extra...); err != nil {
						b.reportError(fmt.Errorf("redisbus: pubsub subscribe extra channels failed: %w", err))
					}
				}
				backoff = b.opts.MinReconnectBackoff
				b.reconnectCount.Add(1)
				reconnected = true
			}
			continue
		}

		backoff = b.opts.MinReconnectBackoff

		switch v := msg.(type) {
		case *redis.Subscription:
			if v.Kind == "subscribe" || v.Kind == "ssubscribe" {
				loop.notifyReady(v.Channel)
			}
		case *redis.Message:
			b.dispatchRedisMessage(v.Channel, v.Payload)
		}
	}
}

func (l *subLoop) addChannel(ctx context.Context, ch string) error {
	waitCh := make(chan struct{})
	l.mu.Lock()
	l.dynamicChs[ch] = struct{}{}
	l.readyWaiters[ch] = append(l.readyWaiters[ch], waitCh)
	ps := l.ps
	l.mu.Unlock()

	if ps != nil {
		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		var err error
		if l.isSharded() {
			err = ps.SSubscribe(subCtx, ch)
		} else {
			err = ps.Subscribe(subCtx, ch)
		}
		if err != nil {
			l.mu.Lock()
			delete(l.dynamicChs, ch)
			l.removeWaiterLocked(ch, waitCh)
			l.mu.Unlock()
			return err
		}
	}

	select {
	case <-waitCh:
		if l.ctx.Err() != nil {
			return ErrBusClosed
		}
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		delete(l.dynamicChs, ch)
		l.removeWaiterLocked(ch, waitCh)
		l.mu.Unlock()
		return ctx.Err()
	case <-l.done:
		return ErrBusClosed
	}
}

func (l *subLoop) isSharded() bool {
	// Sharded mode never calls addChannel (each channel gets its own subLoop).
	return false
}

func (l *subLoop) removeChannel(ctx context.Context, ch string) {
	l.mu.Lock()
	delete(l.dynamicChs, ch)
	ps := l.ps
	l.mu.Unlock()
	if ps == nil {
		return
	}
	_ = ps.Unsubscribe(ctx, ch)
}

func (l *subLoop) stop() {
	l.cancel()
	l.mu.Lock()
	ps := l.ps
	l.ps = nil
	for ch, ws := range l.readyWaiters {
		for _, w := range ws {
			select {
			case <-w:
			default:
				close(w)
			}
		}
		delete(l.readyWaiters, ch)
	}
	l.mu.Unlock()
	if ps != nil {
		_ = ps.Close()
	}
	<-l.done
}

func (l *subLoop) notifyReady(ch string) {
	l.mu.Lock()
	ws := l.readyWaiters[ch]
	if len(ws) > 0 {
		delete(l.readyWaiters, ch)
	}
	l.mu.Unlock()
	for _, w := range ws {
		close(w)
	}
}

func (l *subLoop) removeWaiterLocked(ch string, target chan struct{}) {
	ws := l.readyWaiters[ch]
	for i, w := range ws {
		if w == target {
			l.readyWaiters[ch] = append(ws[:i], ws[i+1:]...)
			if len(l.readyWaiters[ch]) == 0 {
				delete(l.readyWaiters, ch)
			}
			return
		}
	}
}

func (l *subLoop) snapshotChannels() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	seen := make(map[string]struct{}, len(l.fixedChs)+len(l.dynamicChs))
	out := make([]string, 0, len(l.fixedChs)+len(l.dynamicChs))
	for _, ch := range l.fixedChs {
		if _, ok := seen[ch]; !ok {
			seen[ch] = struct{}{}
			out = append(out, ch)
		}
	}
	for ch := range l.dynamicChs {
		if _, ok := seen[ch]; !ok {
			seen[ch] = struct{}{}
			out = append(out, ch)
		}
	}
	return out
}

func dedupStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
