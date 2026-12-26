package redisadapter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	"github.com/Stevenhwang/go-socketio/internal/idgen"
	"github.com/Stevenhwang/go-socketio/socketio"
)

var (
	ErrNilRedisClient        = errors.New("redisadapter: redis client is nil")
	ErrSubClientNeeded       = errors.New("redisadapter: ModePubSub requires a dedicated subClient when pubClient is not *redis.Client")
	ErrInvalidMode           = errors.New("redisadapter: invalid transport mode")
	ErrBusClosed             = errors.New("redisadapter: bus is closed")
	ErrUnsubscribeInProgress = errors.New("redisadapter: previous subscription for this key is still closing")
)

type activeSubscription struct {
	uid           string
	mu            sync.Mutex
	cancel        context.CancelFunc
	pubSub        *redis.PubSub
	respStreamKey string
	gen           uint64
	wg            sync.WaitGroup

	cbMu   sync.Mutex
	cbGIDs []uint64
}

func (s *activeSubscription) invokeCallback(fn func()) {
	gid := currentGoroutineID()
	s.cbMu.Lock()
	s.cbGIDs = append(s.cbGIDs, gid)
	s.cbMu.Unlock()
	defer func() {
		s.cbMu.Lock()
		for i, id := range s.cbGIDs {
			if id == gid {
				s.cbGIDs = append(s.cbGIDs[:i], s.cbGIDs[i+1:]...)
				break
			}
		}
		s.cbMu.Unlock()
	}()
	fn()
}

func (s *activeSubscription) isCurrentGoroutineInCallback() bool {
	s.cbMu.Lock()
	if len(s.cbGIDs) == 0 {
		s.cbMu.Unlock()
		return false
	}
	s.cbMu.Unlock()

	cur := currentGoroutineID()
	s.cbMu.Lock()
	defer s.cbMu.Unlock()
	for _, id := range s.cbGIDs {
		if id == cur {
			return true
		}
	}
	return false
}

func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	s := string(buf[:n])
	const prefix = "goroutine "
	if !strings.HasPrefix(s, prefix) {
		return 0
	}
	s = s[len(prefix):]
	var id uint64
	for i := 0; i < len(s) && s[i] >= '0' && s[i] <= '9'; i++ {
		id = id*10 + uint64(s[i]-'0')
	}
	return id
}

func (s *activeSubscription) closePubSub() {
	s.mu.Lock()
	ps := s.pubSub
	s.pubSub = nil
	s.mu.Unlock()
	if ps != nil {
		_ = ps.Close()
	}
}

type subSlot struct {
	mu         sync.Mutex
	sub        *activeSubscription
	closing    chan struct{}       // non-nil while a previous sub is still stopping in background
	closingSub *activeSubscription // draining subscription pointer so Close() can ensure cancellation
	refs       int                 // active Subscribe/Unsubscribe calls holding this slot; guarded by Bus.mu
}

// Bus implements socketio.ClusterMessageBus and socketio.EmitterPublisher backed by Redis
// (supporting both Redis Pub/Sub and Redis Streams).
type Bus struct {
	cfg       Config
	pubClient redis.UniversalClient
	subClient redis.UniversalClient
	ownedSub  *redis.Client // non-nil if cloned from a *redis.Client

	lifeCtx    context.Context
	lifeCancel context.CancelFunc
	offsetSeq  atomic.Uint64
	offsetMu   sync.Mutex
	yeast      socketio.Yeast

	mu      sync.Mutex
	subs    map[string]*activeSubscription // key: nsp + "\x00" + uid
	slots   map[string]*subSlot            // per-key serialization for Subscribe/Unsubscribe
	subGens map[string]uint64              // key -> latest subscription generation for response stream cleanup isolation
	closed  bool
}

// NewBus constructs a Redis-backed ClusterMessageBus.
// In ModeStreams, subClient may be nil (pubClient is used for both XADD and XREAD).
// In ModePubSub, if subClient is nil and pubClient is a *redis.Client, a dedicated connection
// is cloned automatically and closed when the Bus is closed.
func NewBus(pubClient, subClient redis.UniversalClient, cfg Config) *Bus {
	cfg = cfg.withDefaults()
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	b := &Bus{
		cfg:        cfg,
		pubClient:  pubClient,
		subClient:  subClient,
		lifeCtx:    lifeCtx,
		lifeCancel: lifeCancel,
		subs:       make(map[string]*activeSubscription),
		slots:      make(map[string]*subSlot),
		subGens:    make(map[string]uint64),
	}
	if cfg.Mode == ModePubSub && b.subClient == nil {
		if rc, ok := pubClient.(*redis.Client); ok && rc != nil {
			optCopy := *rc.Options()
			optCopy.IdentitySuffix = "-sio-sub-" + idgen.NewID()
			optCopy.MaintNotificationsConfig = &maintnotifications.Config{
				Mode: maintnotifications.ModeDisabled,
			}
			cloned := redis.NewClient(&optCopy)
			b.subClient = cloned
			b.ownedSub = cloned
		}
	} else if cfg.Mode == ModeStreams && b.subClient == nil {
		b.subClient = pubClient
	}
	return b
}

func (b *Bus) isClosed() bool {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	return closed
}

func (b *Bus) nextOffset() string {
	b.offsetMu.Lock()
	off := b.yeast.Next()
	b.offsetMu.Unlock()
	return off
}

// Mode returns the configured TransportMode.
func (b *Bus) Mode() TransportMode { return b.cfg.Mode }

func subKey(nsp, uid string) string {
	return socketio.NormalizeNamespace(nsp) + "\x00" + uid
}

func (b *Bus) acquireSlot(key string) (*subSlot, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, false
	}
	slot := b.slots[key]
	if slot == nil {
		slot = &subSlot{}
		b.slots[key] = slot
	}
	slot.refs++
	return slot, true
}

func (b *Bus) acquireExistingSlot(key string) *subSlot {
	b.mu.Lock()
	defer b.mu.Unlock()
	slot := b.slots[key]
	if slot == nil {
		return nil
	}
	slot.refs++
	return slot
}

func (b *Bus) releaseSlot(key string, slot *subSlot) {
	b.mu.Lock()
	slot.refs--
	if slot.refs == 0 && slot.sub == nil && slot.closing == nil && b.slots[key] == slot {
		delete(b.slots, key)
	}
	b.mu.Unlock()
}

func (b *Bus) shouldCleanupRespStream(key string, gen uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	curGen, exists := b.subGens[key]
	return !exists || curGen <= gen
}

func (b *Bus) clearSubGenIfMatch(key string, gen uint64) {
	b.mu.Lock()
	if b.subGens[key] == gen && b.subs[key] == nil {
		delete(b.subGens, key)
	}
	b.mu.Unlock()
}

// Subscribe starts listening for cluster messages and responses on nsp for node uid.
// It blocks until Redis confirms the subscription (Pub/Sub) or stream tip is pinned (Streams),
// ensuring no messages published after Subscribe returns are missed.
func (b *Bus) Subscribe(
	ctx context.Context,
	uid string,
	nsp string,
	onMessage func(msg socketio.ClusterMessage),
	onResponse func(resp socketio.ClusterResponse),
) error {
	if b.pubClient == nil {
		return ErrNilRedisClient
	}
	if b.cfg.Mode != ModePubSub && b.cfg.Mode != ModeStreams {
		return ErrInvalidMode
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	norm := socketio.NormalizeNamespace(nsp)
	key := subKey(norm, uid)

	slot, ok := b.acquireSlot(key)
	if !ok {
		return ErrBusClosed
	}

	slot.mu.Lock()
	defer func() {
		slot.mu.Unlock()
		b.releaseSlot(key, slot)
	}()

	if err := ctx.Err(); err != nil {
		return err
	}
	if b.isClosed() {
		return ErrBusClosed
	}
	if slot.closing != nil {
		return ErrUnsubscribeInProgress
	}
	if slot.sub != nil {
		return nil
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrBusClosed
	}
	b.subGens[key]++
	gen := b.subGens[key]
	b.mu.Unlock()

	var sub *activeSubscription
	var err error
	switch b.cfg.Mode {
	case ModePubSub:
		sub, err = b.subscribePubSub(ctx, uid, norm, onMessage, onResponse)
	case ModeStreams:
		sub, err = b.subscribeStreams(ctx, uid, norm, onMessage, onResponse)
	}
	if err != nil {
		b.clearSubGenIfMatch(key, gen)
		return err
	}
	sub.gen = gen

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		sub.cancel()
		sub.closePubSub()
		sub.wg.Wait()
		b.clearSubGenIfMatch(key, gen)
		return ErrBusClosed
	}
	slot.sub = sub
	b.subs[key] = sub
	b.mu.Unlock()
	return nil
}

func (b *Bus) subscribePubSub(
	ctx context.Context,
	uid string,
	norm string,
	onMessage func(msg socketio.ClusterMessage),
	onResponse func(resp socketio.ClusterResponse),
) (*activeSubscription, error) {
	if b.subClient == nil {
		return nil, ErrSubClientNeeded
	}

	bcastCh := socketio.PubSubBroadcastChannel(b.cfg.ChannelPrefix, norm)
	respCh := socketio.PubSubResponseChannel(b.cfg.ChannelPrefix, uid, norm)

	subCtx, subCancel := context.WithCancel(b.lifeCtx)
	stopAfter := context.AfterFunc(ctx, subCancel)
	defer stopAfter()

	ps := b.subClient.Subscribe(subCtx, bcastCh, respCh)

	// Wait for Redis SUBSCRIBE confirmation on both channels before returning.
	for i := 0; i < 2; i++ {
		if _, err := ps.Receive(subCtx); err != nil {
			subCancel()
			_ = ps.Close()
			return nil, fmt.Errorf("redisadapter: subscribe failed: %w", err)
		}
	}

	sub := &activeSubscription{
		uid:    uid,
		cancel: subCancel,
		pubSub: ps,
	}

	sub.wg.Add(1)
	go func() {
		defer sub.wg.Done()
		curPS := ps
		msgCh := curPS.Channel()
		backoff := 50 * time.Millisecond
		for {
			select {
			case <-subCtx.Done():
				return
			case incoming, ok := <-msgCh:
				if !ok {
					_ = curPS.Close()
					if subCtx.Err() != nil {
						return
					}
					// Unexpected Pub/Sub channel close: reconnect with backoff while subCtx is active.
					for {
						select {
						case <-subCtx.Done():
							return
						case <-time.After(backoff):
						}
						if backoff < time.Second {
							backoff *= 2
						}
						nextPS := b.subClient.Subscribe(subCtx, bcastCh, respCh)
						okConfirm := true
						for i := 0; i < 2; i++ {
							confirmCtx, confirmCancel := context.WithTimeout(subCtx, 2*time.Second)
							_, err := nextPS.Receive(confirmCtx)
							confirmCancel()
							if err != nil {
								okConfirm = false
								_ = nextPS.Close()
								break
							}
						}
						if okConfirm {
							sub.mu.Lock()
							if subCtx.Err() != nil {
								sub.mu.Unlock()
								_ = nextPS.Close()
								return
							}
							sub.pubSub = nextPS
							sub.mu.Unlock()
							curPS = nextPS
							msgCh = curPS.Channel()
							backoff = 50 * time.Millisecond
							break
						}
					}
					continue
				}
				if incoming == nil {
					continue
				}
				payload := []byte(incoming.Payload)
				if incoming.Channel == respCh {
					resp, err := socketio.DecodeClusterResponse(payload)
					if err != nil {
						slog.Default().Debug("redisadapter: failed to decode pubsub cluster response", "channel", incoming.Channel, "err", err)
						continue
					}
					if onResponse != nil {
						sub.invokeCallback(func() { onResponse(resp) })
					}
				} else {
					msg, err := socketio.DecodeClusterMessage(payload)
					if err != nil {
						slog.Default().Debug("redisadapter: failed to decode pubsub cluster message", "channel", incoming.Channel, "err", err)
						continue
					}
					if onMessage != nil {
						sub.invokeCallback(func() { onMessage(msg) })
					}
				}
			}
		}
	}()

	return sub, nil
}

func (b *Bus) subscribeStreams(
	ctx context.Context,
	uid string,
	norm string,
	onMessage func(msg socketio.ClusterMessage),
	onResponse func(resp socketio.ClusterResponse),
) (*activeSubscription, error) {
	streamKey := socketio.RedisStreamKey(b.cfg.StreamName, norm)
	respStreamKey := ""
	if uid != "" && onResponse != nil {
		respStreamKey = socketio.RedisStreamResponseKey(b.cfg.StreamName, uid, norm)
	}

	readerClient := b.subClient
	if readerClient == nil {
		readerClient = b.pubClient
	}

	// Pin the current tip of both broadcast and node-specific response streams synchronously
	// so no messages or targeted responses published after Subscribe returns are ever missed,
	// while skipping stale historical entries.
	bcastCursor := "0-0"
	entries, err := readerClient.XRevRangeN(ctx, streamKey, "+", "-", 1).Result()
	if err == nil && len(entries) > 0 {
		bcastCursor = entries[0].ID
	} else if err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redisadapter: stream tip lookup failed: %w", err)
	}

	respCursor := "0-0"
	if respStreamKey != "" {
		rEntries, err := readerClient.XRevRangeN(ctx, respStreamKey, "+", "-", 1).Result()
		if err == nil && len(rEntries) > 0 {
			respCursor = rEntries[0].ID
		} else if err != nil && !errors.Is(err, redis.Nil) {
			return nil, fmt.Errorf("redisadapter: response stream tip lookup failed: %w", err)
		}
	}

	subCtx, subCancel := context.WithCancel(b.lifeCtx)
	sub := &activeSubscription{
		uid:           uid,
		cancel:        subCancel,
		respStreamKey: respStreamKey,
	}

	// On Redis Cluster, streamKey and respStreamKey may hash to different slots (CROSSSLOT).
	// Read them independently with single-key XREAD calls when using *redis.ClusterClient.
	_, isCluster := readerClient.(*redis.ClusterClient)
	if respStreamKey != "" && isCluster {
		sub.wg.Add(2)
		go func() {
			defer sub.wg.Done()
			b.readSingleStreamLoop(subCtx, sub, readerClient, streamKey, false, bcastCursor, onMessage, onResponse)
		}()
		go func() {
			defer sub.wg.Done()
			b.readSingleStreamLoop(subCtx, sub, readerClient, respStreamKey, true, respCursor, onMessage, onResponse)
		}()
		return sub, nil
	}

	sub.wg.Add(1)
	go func() {
		defer sub.wg.Done()
		curBcast := bcastCursor
		curResp := respCursor
		for {
			select {
			case <-subCtx.Done():
				return
			default:
			}
			var xreadStreams []string
			if respStreamKey != "" {
				xreadStreams = []string{streamKey, respStreamKey, curBcast, curResp}
			} else {
				xreadStreams = []string{streamKey, curBcast}
			}
			streams, err := readerClient.XRead(subCtx, &redis.XReadArgs{
				Streams: xreadStreams,
				Block:   b.cfg.XReadBlock,
				Count:   b.cfg.XReadCount,
			}).Result()
			if err != nil {
				if subCtx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return
				}
				if errors.Is(err, redis.Nil) {
					continue
				}
				if respStreamKey != "" && strings.Contains(err.Error(), "CROSSSLOT") {
					slog.Default().Warn("redisadapter: combined XREAD hit CROSSSLOT; switching to separate stream readers",
						"stream", streamKey, "respStream", respStreamKey, "err", err)
					sub.wg.Add(1)
					go func() {
						defer sub.wg.Done()
						b.readSingleStreamLoop(subCtx, sub, readerClient, respStreamKey, true, curResp, onMessage, onResponse)
					}()
					b.readSingleStreamLoop(subCtx, sub, readerClient, streamKey, false, curBcast, onMessage, onResponse)
					return
				}
				slog.Default().Warn("redisadapter: XREAD error", "stream", streamKey, "err", err)
				select {
				case <-subCtx.Done():
					return
				case <-time.After(100 * time.Millisecond):
					continue
				}
			}
			for _, s := range streams {
				isRespStream := respStreamKey != "" && s.Stream == respStreamKey
				for _, entry := range s.Messages {
					if isRespStream {
						curResp = entry.ID
					} else {
						curBcast = entry.ID
					}
					b.dispatchStreamEntry(sub, uid, s.Stream, entry, isRespStream, onMessage, onResponse)
				}
			}
		}
	}()

	return sub, nil
}

func (b *Bus) readSingleStreamLoop(
	subCtx context.Context,
	sub *activeSubscription,
	readerClient redis.UniversalClient,
	streamKey string,
	isRespStream bool,
	cursor string,
	onMessage func(msg socketio.ClusterMessage),
	onResponse func(resp socketio.ClusterResponse),
) {
	for {
		select {
		case <-subCtx.Done():
			return
		default:
		}
		streams, err := readerClient.XRead(subCtx, &redis.XReadArgs{
			Streams: []string{streamKey, cursor},
			Block:   b.cfg.XReadBlock,
			Count:   b.cfg.XReadCount,
		}).Result()
		if err != nil {
			if subCtx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}
			if errors.Is(err, redis.Nil) {
				continue
			}
			slog.Default().Warn("redisadapter: XREAD error", "stream", streamKey, "err", err)
			select {
			case <-subCtx.Done():
				return
			case <-time.After(100 * time.Millisecond):
				continue
			}
		}
		for _, s := range streams {
			for _, entry := range s.Messages {
				cursor = entry.ID
				b.dispatchStreamEntry(sub, sub.uid, s.Stream, entry, isRespStream, onMessage, onResponse)
			}
		}
	}
}

func (b *Bus) dispatchStreamEntry(
	sub *activeSubscription,
	uid string,
	streamName string,
	entry redis.XMessage,
	isRespStream bool,
	onMessage func(msg socketio.ClusterMessage),
	onResponse func(resp socketio.ClusterResponse),
) {
	kind, _ := entry.Values["kind"].(string)
	dataStr, _ := entry.Values["data"].(string)
	if dataStr == "" {
		return
	}
	dataBytes := []byte(dataStr)
	if isRespStream || kind == "resp" {
		resp, err := socketio.DecodeClusterResponse(dataBytes)
		if err != nil {
			slog.Default().Debug("redisadapter: failed to decode stream cluster response", "stream", streamName, "err", err)
			return
		}
		if (resp.TargetUID == "" || resp.TargetUID == uid) && onResponse != nil {
			sub.invokeCallback(func() { onResponse(resp) })
		}
		return
	}
	msg, err := socketio.DecodeClusterMessage(dataBytes)
	if err != nil {
		slog.Default().Debug("redisadapter: failed to decode stream cluster message", "stream", streamName, "err", err)
		return
	}
	if msg.Offset == "" {
		msg.Offset = entry.ID
	}
	if onMessage != nil {
		sub.invokeCallback(func() { onMessage(msg) })
	}
}

// Unsubscribe stops listening for node uid on nsp and waits for the reader goroutine to exit,
// respecting ctx cancellation or deadline.
func (b *Bus) Unsubscribe(ctx context.Context, uid string, nsp string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	norm := socketio.NormalizeNamespace(nsp)
	key := subKey(norm, uid)

	slot := b.acquireExistingSlot(key)
	if slot == nil {
		return nil
	}

	slot.mu.Lock()
	sub := slot.sub
	if sub == nil && slot.closing == nil {
		slot.mu.Unlock()
		b.releaseSlot(key, slot)
		return nil
	}
	if sub == nil && slot.closing != nil {
		ch := slot.closing
		slot.mu.Unlock()
		b.releaseSlot(key, slot)
		select {
		case <-ch:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// Transition slot to closing state BEFORE releasing slot.mu and keep the slot reference
	// owned by the cleanup goroutine so same-key Subscribe cannot overlap until sub fully exits.
	slot.sub = nil
	closingCh := make(chan struct{})
	slot.closing = closingCh
	slot.closingSub = sub
	b.mu.Lock()
	delete(b.subs, key)
	b.mu.Unlock()
	slot.mu.Unlock()

	sub.cancel()
	sub.closePubSub()

	// If Unsubscribe is called synchronously from inside this subscription's own
	// onMessage/onResponse callback, waiting on closingCh would self-deadlock on sub.wg.Wait().
	if sub.isCurrentGoroutineInCallback() {
		go func() {
			defer close(closingCh)
			sub.wg.Wait()
			if sub.respStreamKey != "" && b.pubClient != nil && b.shouldCleanupRespStream(key, sub.gen) {
				delCtx, delCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				_ = b.pubClient.Del(delCtx, sub.respStreamKey).Err()
				delCancel()
			}
			b.clearSubGenIfMatch(key, sub.gen)
			slot.mu.Lock()
			if slot.closing == closingCh {
				slot.closing = nil
				slot.closingSub = nil
			}
			slot.mu.Unlock()
			b.releaseSlot(key, slot)
		}()
		return nil
	}

	go func() {
		defer close(closingCh)
		sub.wg.Wait()
		if sub.respStreamKey != "" && b.pubClient != nil && b.shouldCleanupRespStream(key, sub.gen) {
			delCtx, delCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			_ = b.pubClient.Del(delCtx, sub.respStreamKey).Err()
			delCancel()
		}
		b.clearSubGenIfMatch(key, sub.gen)
		slot.mu.Lock()
		if slot.closing == closingCh {
			slot.closing = nil
			slot.closingSub = nil
		}
		slot.mu.Unlock()
		b.releaseSlot(key, slot)
	}()

	select {
	case <-closingCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops all active subscriptions and closes any internally cloned Redis connection.
func (b *Bus) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	if b.lifeCancel != nil {
		b.lifeCancel()
	}
	slots := make([]*subSlot, 0, len(b.slots))
	for _, slot := range b.slots {
		slots = append(slots, slot)
	}
	b.subs = make(map[string]*activeSubscription)
	b.slots = make(map[string]*subSlot)
	b.subGens = make(map[string]uint64)
	owned := b.ownedSub
	b.ownedSub = nil
	b.mu.Unlock()

	var active []*activeSubscription
	var closings []chan struct{}
	var closingSubs []*activeSubscription
	selfInCallback := false
	for _, slot := range slots {
		slot.mu.Lock()
		if slot.sub != nil {
			if slot.sub.isCurrentGoroutineInCallback() {
				selfInCallback = true
			}
			active = append(active, slot.sub)
			slot.sub = nil
		}
		if slot.closingSub != nil {
			if slot.closingSub.isCurrentGoroutineInCallback() {
				selfInCallback = true
			}
			slot.closingSub.cancel()
			slot.closingSub.closePubSub()
			closingSubs = append(closingSubs, slot.closingSub)
		}
		if slot.closing != nil {
			closings = append(closings, slot.closing)
		}
		slot.mu.Unlock()
	}

	drainAndDelete := func() {
		for _, sub := range active {
			sub.cancel()
			sub.closePubSub()
			sub.wg.Wait()
			if sub.respStreamKey != "" && b.pubClient != nil {
				delCtx, delCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				_ = b.pubClient.Del(delCtx, sub.respStreamKey).Err()
				delCancel()
			}
		}
		for _, ch := range closings {
			<-ch
		}
		for _, cs := range closingSubs {
			if cs.respStreamKey != "" && b.pubClient != nil {
				delCtx, delCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				_ = b.pubClient.Del(delCtx, cs.respStreamKey).Err()
				delCancel()
			}
		}
	}

	if selfInCallback {
		go drainAndDelete()
		return nil
	}

	drainAndDelete()
	if owned != nil {
		return owned.Close()
	}
	return nil
}

// Publish sends a ClusterMessage to all other cluster nodes listening on msg.NSP.
// In ModeStreams, it returns the Redis Stream entry ID as the transport offset.
func (b *Bus) Publish(ctx context.Context, msg socketio.ClusterMessage) (string, error) {
	if b.pubClient == nil {
		return "", ErrNilRedisClient
	}
	if b.isClosed() {
		return "", ErrBusClosed
	}

	switch b.cfg.Mode {
	case ModePubSub:
		if msg.Type == socketio.MsgBroadcast && msg.Offset == "" {
			msg.Offset = b.nextOffset()
		}
		data, err := socketio.EncodeClusterMessage(msg)
		if err != nil {
			return "", err
		}
		ch := socketio.PubSubBroadcastChannel(b.cfg.ChannelPrefix, msg.NSP)
		if err := b.pubClient.Publish(ctx, ch, data).Err(); err != nil {
			return "", err
		}
		return msg.Offset, nil

	case ModeStreams:
		data, err := socketio.EncodeClusterMessage(msg)
		if err != nil {
			return "", err
		}
		key := socketio.RedisStreamKey(b.cfg.StreamName, msg.NSP)
		id, err := b.pubClient.XAdd(ctx, &redis.XAddArgs{
			Stream: key,
			MaxLen: b.cfg.StreamMaxLen,
			Approx: true,
			Values: map[string]any{
				"kind": "msg",
				"data": string(data),
			},
		}).Result()
		if err != nil {
			return "", err
		}
		return id, nil

	default:
		return "", ErrInvalidMode
	}
}

// PublishResponse sends a targeted ClusterResponse to requesterUID on resp.NSP.
func (b *Bus) PublishResponse(ctx context.Context, requesterUID string, resp socketio.ClusterResponse) error {
	if b.pubClient == nil {
		return ErrNilRedisClient
	}
	if b.isClosed() {
		return ErrBusClosed
	}
	resp.TargetUID = requesterUID
	data, err := socketio.EncodeClusterResponse(resp)
	if err != nil {
		return err
	}

	switch b.cfg.Mode {
	case ModePubSub:
		ch := socketio.PubSubResponseChannel(b.cfg.ChannelPrefix, requesterUID, resp.NSP)
		return b.pubClient.Publish(ctx, ch, data).Err()

	case ModeStreams:
		key := socketio.RedisStreamResponseKey(b.cfg.StreamName, requesterUID, resp.NSP)
		streamTTL := 10 * time.Minute
		if b.cfg.XReadBlock > 0 && b.cfg.XReadBlock*30 > streamTTL {
			streamTTL = b.cfg.XReadBlock * 30
		}
		pipe := b.pubClient.Pipeline()
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: key,
			MaxLen: b.cfg.StreamMaxLen,
			Approx: true,
			Values: map[string]any{
				"kind": "resp",
				"data": string(data),
			},
		})
		pipe.PExpire(ctx, key, streamTTL)
		_, err := pipe.Exec(ctx)
		return err

	default:
		return ErrInvalidMode
	}
}
