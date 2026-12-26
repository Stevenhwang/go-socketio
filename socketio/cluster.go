package socketio

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Stevenhwang/go-socketio/internal/idgen"
)

// ClusterAdapterOptions configures ClusterAdapter and ClusterAdapterWithHeartbeat behavior.
type ClusterAdapterOptions struct {
	ServerID          string
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
	RequestTimeout    time.Duration
}

func (o ClusterAdapterOptions) withDefaults() ClusterAdapterOptions {
	if o.ServerID == "" || o.ServerID == EmitterUID {
		o.ServerID = idgen.NewID()
	}
	if o.HeartbeatInterval <= 0 {
		o.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if o.HeartbeatTimeout <= 0 {
		o.HeartbeatTimeout = DefaultHeartbeatTimeout
	}
	if o.RequestTimeout <= 0 {
		o.RequestTimeout = DefaultClusterTimeout
	}
	return o
}

type pendingAckBroadcast struct {
	pendingPeers  map[string]struct{}
	onServerGone  func(goneUID string, evicted bool)
	onTargetsGone func(count int)
	onDone        func()
	completed     bool
}

type remoteFetchRequest struct {
	kind         MessageType
	missingUIDs  map[string]struct{}
	receivedUIDs map[string]struct{}
	totalPeers   int
	origTotal    int
	responses    []*RemoteSocket
	ackResults   []AckResult
	flags        BroadcastFlags
	doneCh       chan struct{}
	done         bool
}

// ClusterAdapter is a transport-agnostic cluster-capable Adapter built on top of MemoryAdapter.
// It implements Adapter, ClusterAckAdapter, ServerSideEmitter, and SessionStore.
type ClusterAdapter struct {
	*MemoryAdapter

	uid  string
	bus  ClusterMessageBus
	opts ClusterAdapterOptions

	ctx    context.Context
	cancel context.CancelFunc

	initMu      sync.Mutex
	initialized bool
	closed      bool

	sessionMu   sync.RWMutex
	customStore SessionStore

	ackMu        sync.Mutex
	ackRequests  map[string]*pendingAckBroadcast
	reqMu        sync.RWMutex
	customReqs   map[string]*remoteFetchRequest
	ackCallbacks map[string]*ackBroadcastCallbacks

	hookMu          sync.RWMutex
	onMsgHook       func(ClusterMessage)
	onRespHook      func(ClusterResponse)
	publishHook     func(ctx context.Context, msg ClusterMessage) (string, error)
	publishRespHook func(ctx context.Context, requesterUID string, resp ClusterResponse) error
	serverCountHook func() int
}

// NewClusterAdapter constructs a ClusterAdapter bound to nsp and bus.
func NewClusterAdapter(nsp *Namespace, bus ClusterMessageBus, opts ClusterAdapterOptions) *ClusterAdapter {
	opts = opts.withDefaults()
	return &ClusterAdapter{
		MemoryAdapter: NewMemoryAdapter(nsp),
		uid:           opts.ServerID,
		bus:           bus,
		opts:          opts,
		ackRequests:   make(map[string]*pendingAckBroadcast),
		customReqs:    make(map[string]*remoteFetchRequest),
		ackCallbacks:  make(map[string]*ackBroadcastCallbacks),
	}
}

// UID returns the unique server identifier of this adapter instance.
func (c *ClusterAdapter) UID() string { return c.uid }

// SetSessionStore configures an optional external SessionStore (such as a Redis-backed store)
// used for Connection State Recovery instead of the embedded in-memory store.
func (c *ClusterAdapter) SetSessionStore(store SessionStore) {
	c.sessionMu.Lock()
	c.customStore = store
	c.sessionMu.Unlock()
}

func (c *ClusterAdapter) getSessionStore() SessionStore {
	c.sessionMu.RLock()
	s := c.customStore
	c.sessionMu.RUnlock()
	return s
}

// PersistSession saves a disconnected session via the configured SessionStore or embedded MemoryAdapter.
func (c *ClusterAdapter) PersistSession(session PersistedSession) error {
	if store := c.getSessionStore(); store != nil {
		return store.PersistSession(session)
	}
	return c.MemoryAdapter.PersistSession(session)
}

// RestoreSession restores a disconnected session via the configured SessionStore or embedded MemoryAdapter.
func (c *ClusterAdapter) RestoreSession(pid string, offset string) (*RestoredSession, bool) {
	if store := c.getSessionStore(); store != nil {
		return store.RestoreSession(pid, offset)
	}
	return c.MemoryAdapter.RestoreSession(pid, offset)
}

// DeleteSession removes a persisted session via the configured SessionStore or embedded MemoryAdapter.
func (c *ClusterAdapter) DeleteSession(pid string) error {
	if store := c.getSessionStore(); store != nil {
		if consumer, ok := store.(SessionConsumer); ok {
			return consumer.DeleteSession(pid)
		}
		return nil
	}
	return c.MemoryAdapter.DeleteSession(pid)
}

// RecordPacket records an outgoing event packet for Connection State Recovery.
// Matching official SessionAwareAdapter (in-memory-adapter.ts:461-498), Local().Emit() offsets
// are also recorded in the shared SessionStore so reconnects to any node can recover seamlessly.
func (c *ClusterAdapter) RecordPacket(offset string, pkt EncodedPacket, opts BroadcastOptions) error {
	if store := c.getSessionStore(); store != nil {
		return store.RecordPacket(offset, pkt, opts)
	}
	return c.MemoryAdapter.RecordPacket(offset, pkt, opts)
}

func (c *ClusterAdapter) namespace() *Namespace {
	if c.MemoryAdapter != nil && c.MemoryAdapter.nsp != nil {
		return c.MemoryAdapter.nsp
	}
	return nil
}

func (c *ClusterAdapter) nspName() string {
	if nsp := c.namespace(); nsp != nil {
		return nsp.Name()
	}
	return ""
}

func (c *ClusterAdapter) isInitialized() bool {
	c.initMu.Lock()
	init := c.initialized
	c.initMu.Unlock()
	return init
}

func (c *ClusterAdapter) isClosed() bool {
	c.initMu.Lock()
	closed := c.closed
	c.initMu.Unlock()
	return closed
}

func (c *ClusterAdapter) baseContext() context.Context {
	c.initMu.Lock()
	base := c.ctx
	c.initMu.Unlock()
	if base != nil {
		return base
	}
	return context.Background()
}

// Init initializes the local adapter and subscribes to the cluster message bus.
func (c *ClusterAdapter) Init() error {
	c.initMu.Lock()
	if c.closed {
		c.initMu.Unlock()
		return ErrSocketClosed
	}
	if c.initialized || c.ctx != nil {
		c.initMu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.ctx = ctx
	c.cancel = cancel
	bus := c.bus
	uid := c.uid
	nspName := c.nspName()
	c.initMu.Unlock()

	// Always initialize MemoryAdapter when Connection State Recovery is enabled so
	// node-local Local().Emit() buffers enforce MaxBufferedPackets, TTL, and periodic cleanup
	// even when a shared external SessionStore (e.g. Redis) is configured.
	initMem := false
	if c.getSessionStore() == nil || c.isRecoveryEnabled() {
		initMem = true
		if err := c.MemoryAdapter.Init(); err != nil {
			cancel()
			c.initMu.Lock()
			c.ctx = nil
			c.cancel = nil
			c.initMu.Unlock()
			return err
		}
	}

	if bus != nil {
		c.hookMu.RLock()
		onMsg := c.onMsgHook
		onResp := c.onRespHook
		c.hookMu.RUnlock()
		if onMsg == nil {
			onMsg = c.OnMessage
		}
		if onResp == nil {
			onResp = c.OnResponse
		}
		if err := bus.Subscribe(ctx, uid, nspName, onMsg, onResp); err != nil {
			cancel()
			if initMem {
				_ = c.MemoryAdapter.Close()
			}
			c.initMu.Lock()
			c.ctx = nil
			c.cancel = nil
			c.initMu.Unlock()
			return err
		}
	}

	c.initMu.Lock()
	if c.closed {
		c.initMu.Unlock()
		cancel()
		if bus != nil {
			unsubCtx, unsubCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = bus.Unsubscribe(unsubCtx, uid, nspName)
			unsubCancel()
		}
		if initMem {
			_ = c.MemoryAdapter.Close()
		}
		c.initMu.Lock()
		c.ctx = nil
		c.cancel = nil
		c.initMu.Unlock()
		return ErrSocketClosed
	}
	c.initialized = true
	c.initMu.Unlock()
	return nil
}

// Close unsubscribes from the cluster message bus, aborts pending cluster ack broadcasts,
// and closes the embedded MemoryAdapter.
func (c *ClusterAdapter) Close() error {
	c.initMu.Lock()
	if c.closed {
		c.initMu.Unlock()
		return nil
	}
	c.closed = true
	bus := c.bus
	cancel := c.cancel
	uid := c.uid
	nspName := c.nspName()
	c.initMu.Unlock()

	c.ackMu.Lock()
	for reqID, ar := range c.ackRequests {
		if !ar.completed {
			ar.completed = true
			if ar.onDone != nil {
				ar.onDone()
			}
		}
		delete(c.ackRequests, reqID)
	}
	c.ackMu.Unlock()

	c.reqMu.Lock()
	for id, req := range c.customReqs {
		if !req.done {
			req.done = true
			close(req.doneCh)
		}
		delete(c.customReqs, id)
	}
	c.ackCallbacks = make(map[string]*ackBroadcastCallbacks)
	c.reqMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if bus != nil {
		unsubCtx, unsubCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = bus.Unsubscribe(unsubCtx, uid, nspName)
		unsubCancel()
	}
	return c.MemoryAdapter.Close()
}

func (c *ClusterAdapter) opContext() (context.Context, context.CancelFunc) {
	return context.WithCancel(c.baseContext())
}

func (c *ClusterAdapter) parserConfig() ParserConfig {
	if nsp := c.namespace(); nsp != nil && nsp.server != nil {
		return nsp.server.rc.parserCfg
	}
	return ParserConfig{}
}

func (c *ClusterAdapter) nextOffset() string {
	if nsp := c.namespace(); nsp != nil && nsp.server != nil {
		return nsp.server.nextOffset()
	}
	var y Yeast
	return y.Next()
}

func (c *ClusterAdapter) isRecoveryEnabled() bool {
	nsp := c.namespace()
	return nsp != nil && nsp.server != nil && nsp.server.rc.recoveryEnabled
}

// ServerCount returns the number of known Socket.IO servers in the cluster.
func (c *ClusterAdapter) ServerCount() int {
	c.hookMu.RLock()
	hook := c.serverCountHook
	c.hookMu.RUnlock()
	if hook != nil {
		return hook()
	}
	if pc, ok := c.bus.(PeerCounter); ok && c.bus != nil {
		return 1 + pc.PeerCount(c.nspName(), c.uid)
	}
	return 1
}

// DoPublish publishes a ClusterMessage to other nodes in the cluster and returns any transport offset.
func (c *ClusterAdapter) DoPublish(ctx context.Context, msg ClusterMessage) (string, error) {
	c.hookMu.RLock()
	hook := c.publishHook
	c.hookMu.RUnlock()
	if hook != nil {
		msg.UID = c.uid
		if nsp := c.namespace(); nsp != nil {
			msg.NSP = nsp.Name()
		}
		return hook(ctx, msg)
	}
	return c.doPublishRaw(ctx, msg)
}

func (c *ClusterAdapter) doPublishRaw(ctx context.Context, msg ClusterMessage) (string, error) {
	if c.bus == nil {
		return "", nil
	}
	msg.UID = c.uid
	if nsp := c.namespace(); nsp != nil {
		msg.NSP = nsp.Name()
	}
	return c.bus.Publish(ctx, msg)
}

// DoPublishResponse sends a targeted ClusterResponse back to requesterUID.
func (c *ClusterAdapter) DoPublishResponse(ctx context.Context, requesterUID string, resp ClusterResponse) error {
	c.hookMu.RLock()
	hook := c.publishRespHook
	c.hookMu.RUnlock()
	if hook != nil {
		resp.UID = c.uid
		resp.TargetUID = requesterUID
		if nsp := c.namespace(); nsp != nil {
			resp.NSP = nsp.Name()
		}
		return hook(ctx, requesterUID, resp)
	}
	if c.bus == nil {
		return nil
	}
	resp.UID = c.uid
	resp.TargetUID = requesterUID
	if nsp := c.namespace(); nsp != nil {
		resp.NSP = nsp.Name()
	}
	return c.bus.PublishResponse(ctx, requesterUID, resp)
}

type remoteOnlyBroadcaster interface {
	broadcastRemoteOnly(pkt EncodedPacket, opts BroadcastOptions)
}

func (c *ClusterAdapter) broadcastRemoteOnly(pkt EncodedPacket, opts BroadcastOptions) {
	if c.bus == nil || opts.Flags.Local {
		return
	}
	pktCopy := cloneEncodedPacket(pkt)
	wireOpts := ToWireBroadcastOptions(opts)
	pubCtx, cancel := c.opContext()
	_, err := c.DoPublish(pubCtx, ClusterMessage{
		Type:           MsgBroadcast,
		UID:            c.uid,
		NSP:            c.nspName(),
		Packet:         &pktCopy,
		Opts:           wireOpts,
		Offset:         opts.SessionOffset,
		OffsetAppended: opts.SessionOffsetAppended,
		SenderRecorded: opts.SessionOffset != "",
	})
	cancel()
	if err != nil {
		if nsp := c.namespace(); nsp != nil && nsp.server != nil {
			nsp.server.rc.logger.Debug("socketio: cluster remote broadcast publish failed", "uid", c.uid, "err", err)
		}
	}
}

func (c *ClusterAdapterWithHeartbeat) broadcastRemoteOnly(pkt EncodedPacket, opts BroadcastOptions) {
	c.ClusterAdapter.broadcastRemoteOnly(pkt, opts)
}

// Broadcast sends a packet to matching sockets across all cluster nodes (unless Local is set)
// as well as locally. If publishing to the bus fails, local delivery still proceeds.
func (c *ClusterAdapter) Broadcast(pkt EncodedPacket, opts BroadcastOptions) error {
	recoveryActive := c.isRecoveryEnabled() && !opts.Flags.Volatile
	if !opts.Flags.Local && c.bus != nil {
		pktCopy := cloneEncodedPacket(pkt)
		wireOpts := ToWireBroadcastOptions(opts)
		pubCtx, cancel := c.opContext()
		offset := opts.SessionOffset
		offsetAppended := opts.SessionOffsetAppended
		pubOffset, err := c.DoPublish(pubCtx, ClusterMessage{
			Type:           MsgBroadcast,
			UID:            c.uid,
			NSP:            c.nspName(),
			Packet:         &pktCopy,
			Opts:           wireOpts,
			Offset:         offset,
			OffsetAppended: offsetAppended,
			SenderRecorded: offset != "",
		})
		cancel()
		if err != nil {
			if nsp := c.namespace(); nsp != nil && nsp.server != nil {
				nsp.server.rc.logger.Debug("socketio: cluster broadcast publish failed", "uid", c.uid, "err", err)
			}
		} else if offset == "" && pubOffset != "" {
			opts.SessionOffset = pubOffset
		}
	}

	if recoveryActive && opts.SessionOffset == "" {
		opts.SessionOffset = c.nextOffset()
	}
	if recoveryActive && opts.SessionOffset != "" && !opts.SessionOffsetAppended {
		if appendedPkt, err := AppendOffsetToEncodedEvent(pkt, opts.SessionOffset, c.parserConfig()); err == nil && appendedPkt.Header != pkt.Header {
			pkt = appendedPkt
			opts.SessionOffsetAppended = true
		}
		if !opts.Flags.Local || opts.SessionOffsetAppended {
			_ = c.RecordPacket(opts.SessionOffset, pkt, opts)
		}
	}

	localOpts := opts
	localOpts.Flags.Local = true
	return c.MemoryAdapter.Broadcast(pkt, localOpts)
}

// BroadcastWithAck broadcasts expecting acknowledgements across all cluster nodes.
func (c *ClusterAdapter) BroadcastWithAck(
	ctx context.Context,
	pkt EncodedPacket,
	ackID int,
	opts BroadcastOptions,
	onClientCount func(count int),
	onAck func(res AckResult),
	onTargetGone func(),
) error {
	return c.BroadcastWithAckEx(ctx, pkt, ackID, opts, onClientCount, onAck, onTargetGone, nil, nil)
}

// BroadcastWithAckEx coordinates multi-node BroadcastWithAck including peer departure notifications
// and exact server-count snapshots.
func (c *ClusterAdapter) BroadcastWithAckEx(
	ctx context.Context,
	pkt EncodedPacket,
	ackID int,
	opts BroadcastOptions,
	onClientCount func(count int),
	onAck func(res AckResult),
	onTargetGone func(),
	onServerGone func(),
	onExpectedServers func(total int),
) error {
	if opts.Flags.Local || c.bus == nil {
		if onExpectedServers != nil {
			onExpectedServers(1)
		}
		return c.MemoryAdapter.BroadcastWithAck(ctx, pkt, ackID, opts, onClientCount, onAck, onTargetGone)
	}
	if c.isClosed() {
		if onExpectedServers != nil {
			onExpectedServers(1)
		}
		return c.MemoryAdapter.BroadcastWithAck(ctx, pkt, ackID, opts, onClientCount, onAck, onTargetGone)
	}

	requestID := idgen.NewID()
	ackCtx, cancelAck := context.WithCancel(ctx)

	// Determine cleanup duration for ackRequests map entry so it never leaks.
	ttl := opts.Flags.Timeout
	if opts.Flags.TimeoutSet {
		ttl = opts.Flags.Timeout
	} else if ttl <= 0 {
		if dl, ok := ctx.Deadline(); ok {
			ttl = time.Until(dl)
		} else {
			ttl = c.opts.RequestTimeout
		}
		if ttl <= 0 {
			ttl = c.opts.RequestTimeout
		}
	}
	if ttl <= 0 {
		cancelAck()
		if onExpectedServers != nil {
			onExpectedServers(1)
		}
		localOpts := opts
		localOpts.Flags.Local = true
		return c.MemoryAdapter.BroadcastWithAck(ctx, pkt, ackID, localOpts, onClientCount, onAck, onTargetGone)
	}

	ar := &pendingAckBroadcast{
		pendingPeers: make(map[string]struct{}),
		onTargetsGone: func(count int) {
			if onTargetGone != nil {
				for i := 0; i < count; i++ {
					onTargetGone()
				}
			}
		},
		onDone: cancelAck,
	}
	var (
		reportMu        sync.Mutex
		reportingUIDs   = make(map[string]struct{})
		countReportedBy = make(map[string]struct{})
	)
	ar.onServerGone = func(goneUID string, evicted bool) {
		reportMu.Lock()
		_, reported := countReportedBy[goneUID]
		delete(reportingUIDs, goneUID)
		delete(countReportedBy, goneUID)
		reportMu.Unlock()
		if !reported && onServerGone != nil {
			onServerGone()
		}
	}

	cb := &ackBroadcastCallbacks{
		onClientCount: func(count int) {
			if onClientCount != nil {
				onClientCount(count)
			}
		},
		onAck: onAck,
		onPeerReported: func(uid string, clientCount int) {
			reportMu.Lock()
			_, alreadyReported := countReportedBy[uid]
			if clientCount >= 0 {
				countReportedBy[uid] = struct{}{}
			}
			reportMu.Unlock()
			if !alreadyReported && clientCount >= 0 {
				if onExpectedServers != nil {
					// Plain ClusterAdapter receives unsolicited clientCount from peer servers.
				}
			}
		},
	}

	// Capture expected peer count before publish if the bus knows peers (e.g. InMemoryClusterBus),
	// and track any peer that responds so timeout cleans up unreported servers instead of hanging.
	var expectedPeerUIDs []string
	if pcb, ok := c.bus.(interface {
		PeerUIDs(nsp, excludeUID string) []string
	}); ok {
		expectedPeerUIDs = pcb.PeerUIDs(c.nspName(), c.uid)
	} else if cbus, ok := c.bus.(*InMemoryClusterBus); ok && cbus != nil {
		norm := NormalizeNamespace(c.nspName())
		cbus.mu.RLock()
		for uid := range cbus.subs[norm] {
			if uid != c.uid {
				expectedPeerUIDs = append(expectedPeerUIDs, uid)
			}
		}
		cbus.mu.RUnlock()
		sort.Strings(expectedPeerUIDs)
	}
	for _, p := range expectedPeerUIDs {
		ar.pendingPeers[p] = struct{}{}
		reportingUIDs[p] = struct{}{}
	}

	c.ackMu.Lock()
	c.ackRequests[requestID] = ar
	c.ackMu.Unlock()
	c.reqMu.Lock()
	c.ackCallbacks[requestID] = cb
	c.reqMu.Unlock()

	var cleanOnce sync.Once
	cleanupOnce := func() {
		cleanOnce.Do(func() {
			c.ackMu.Lock()
			delete(c.ackRequests, requestID)
			c.ackMu.Unlock()
			c.reqMu.Lock()
			delete(c.ackCallbacks, requestID)
			c.reqMu.Unlock()
		})
	}

	pktCopy := cloneEncodedPacket(pkt)
	wireOpts := ToWireBroadcastOptions(opts)
	pubCtx, pubCancel := c.opContext()
	_, pubErr := c.DoPublish(pubCtx, ClusterMessage{
		Type:      MsgBroadcast,
		UID:       c.uid,
		NSP:       c.nspName(),
		Packet:    &pktCopy,
		Opts:      wireOpts,
		RequestID: requestID,
		AckID:     ackID,
	})
	pubCancel()
	if pubErr != nil {
		if nsp := c.namespace(); nsp != nil && nsp.server != nil {
			nsp.server.rc.logger.Debug("socketio: cluster broadcastWithAck publish failed", "uid", c.uid, "err", pubErr)
		}
		cleanupOnce()
		cancelAck()
		if onExpectedServers != nil {
			onExpectedServers(1)
		}
		for range expectedPeerUIDs {
			if onServerGone != nil {
				onServerGone()
			}
		}
		localOpts := opts
		localOpts.Flags.Local = true
		return c.MemoryAdapter.BroadcastWithAck(ctx, pkt, ackID, localOpts, onClientCount, onAck, onTargetGone)
	}

	if onExpectedServers != nil {
		onExpectedServers(1 + len(expectedPeerUIDs))
	}

	var timer *time.Timer
	timer = time.AfterFunc(ttl, func() {
		reportMu.Lock()
		missing := len(reportingUIDs)
		reportingUIDs = make(map[string]struct{})
		reportMu.Unlock()
		if missing > 0 && onServerGone != nil {
			for i := 0; i < missing; i++ {
				onServerGone()
			}
		}
		cleanupOnce()
		cancelAck()
	})
	go func() {
		select {
		case <-ackCtx.Done():
			if timer != nil {
				timer.Stop()
			}
			cleanupOnce()
		case <-c.baseContext().Done():
			if timer != nil {
				timer.Stop()
			}
			cancelAck()
			cleanupOnce()
		}
	}()

	localOpts := opts
	localOpts.Flags.Local = true
	return c.MemoryAdapter.BroadcastWithAck(ackCtx, pkt, ackID, localOpts, onClientCount, onAck, onTargetGone)
}

// AddSockets makes matching sockets across all cluster nodes (unless Local) and locally join rooms.
func (c *ClusterAdapter) AddSockets(opts BroadcastOptions, rooms ...string) error {
	if !opts.Flags.Local && c.bus != nil && len(rooms) > 0 {
		pubCtx, cancel := c.opContext()
		_, err := c.DoPublish(pubCtx, ClusterMessage{
			Type:  MsgSocketsJoin,
			UID:   c.uid,
			NSP:   c.nspName(),
			Opts:  ToWireBroadcastOptions(opts),
			Rooms: append([]string(nil), rooms...),
		})
		cancel()
		if err != nil {
			if nsp := c.namespace(); nsp != nil && nsp.server != nil {
				nsp.server.rc.logger.Debug("socketio: cluster addSockets publish failed", "uid", c.uid, "err", err)
			}
		}
	}
	localOpts := opts
	localOpts.Flags.Local = true
	return c.MemoryAdapter.AddSockets(localOpts, rooms...)
}

// DelSockets makes matching sockets across all cluster nodes (unless Local) and locally leave rooms.
func (c *ClusterAdapter) DelSockets(opts BroadcastOptions, rooms ...string) error {
	if !opts.Flags.Local && c.bus != nil && len(rooms) > 0 {
		pubCtx, cancel := c.opContext()
		_, err := c.DoPublish(pubCtx, ClusterMessage{
			Type:  MsgSocketsLeave,
			UID:   c.uid,
			NSP:   c.nspName(),
			Opts:  ToWireBroadcastOptions(opts),
			Rooms: append([]string(nil), rooms...),
		})
		cancel()
		if err != nil {
			if nsp := c.namespace(); nsp != nil && nsp.server != nil {
				nsp.server.rc.logger.Debug("socketio: cluster delSockets publish failed", "uid", c.uid, "err", err)
			}
		}
	}
	localOpts := opts
	localOpts.Flags.Local = true
	return c.MemoryAdapter.DelSockets(localOpts, rooms...)
}

// DisconnectSockets disconnects matching sockets across all cluster nodes (unless Local) and locally.
func (c *ClusterAdapter) DisconnectSockets(opts BroadcastOptions, closeTransport bool) error {
	if !opts.Flags.Local && c.bus != nil {
		pubCtx, cancel := c.opContext()
		_, err := c.DoPublish(pubCtx, ClusterMessage{
			Type:           MsgDisconnectSockets,
			UID:            c.uid,
			NSP:            c.nspName(),
			Opts:           ToWireBroadcastOptions(opts),
			CloseTransport: closeTransport,
		})
		cancel()
		if err != nil {
			if nsp := c.namespace(); nsp != nil && nsp.server != nil {
				nsp.server.rc.logger.Debug("socketio: cluster disconnectSockets publish failed", "uid", c.uid, "err", err)
			}
		}
	}
	localOpts := opts
	localOpts.Flags.Local = true
	return c.MemoryAdapter.DisconnectSockets(localOpts, closeTransport)
}

// FetchSockets collects matching RemoteSocket snapshots from this node and all peer nodes in the cluster.
func (c *ClusterAdapter) FetchSockets(ctx context.Context, opts BroadcastOptions) ([]*RemoteSocket, error) {
	localOpts := opts
	localOpts.Flags.Local = true
	localSockets, err := c.MemoryAdapter.FetchSockets(ctx, localOpts)
	if err != nil {
		return nil, err
	}
	if opts.Flags.Local || c.bus == nil {
		return localSockets, nil
	}

	expectedRemote := c.ServerCount() - 1
	if expectedRemote < 0 {
		expectedRemote = 0
	}
	if expectedRemote == 0 {
		return localSockets, nil
	}

	requestID := idgen.NewID()
	var missingUIDs map[string]struct{}
	if cbus, ok := c.bus.(*InMemoryClusterBus); ok && cbus != nil {
		norm := NormalizeNamespace(c.nspName())
		cbus.mu.RLock()
		for uid := range cbus.subs[norm] {
			if uid != c.uid {
				if missingUIDs == nil {
					missingUIDs = make(map[string]struct{})
				}
				missingUIDs[uid] = struct{}{}
			}
		}
		cbus.mu.RUnlock()
	}
	req := &remoteFetchRequest{
		kind:         MsgFetchSockets,
		missingUIDs:  missingUIDs,
		receivedUIDs: make(map[string]struct{}, expectedRemote),
		totalPeers:   expectedRemote,
		responses:    append([]*RemoteSocket(nil), localSockets...),
		flags:        opts.Flags,
		doneCh:       make(chan struct{}),
	}
	c.reqMu.Lock()
	c.customReqs[requestID] = req
	c.reqMu.Unlock()

	publishFn := func() error {
		pubCtx, cancel := c.opContext()
		defer cancel()
		_, err := c.DoPublish(pubCtx, ClusterMessage{
			Type:      MsgFetchSockets,
			UID:       c.uid,
			NSP:       c.nspName(),
			Opts:      ToWireBroadcastOptions(opts),
			RequestID: requestID,
		})
		return err
	}

	return c.waitRemoteFetch(ctx, req, requestID, opts.Flags, publishFn)
}

func (c *ClusterAdapter) waitRemoteFetch(
	ctx context.Context,
	req *remoteFetchRequest,
	requestID string,
	flags BroadcastFlags,
	publishFn func() error,
) ([]*RemoteSocket, error) {
	if err := ctx.Err(); err != nil {
		c.removeFetchRequest(requestID)
		return req.responses, err
	}
	if flags.TimeoutSet && flags.Timeout <= 0 {
		c.removeFetchRequest(requestID)
		return nil, fmt.Errorf("%w: %w", ErrClusterTimeout, context.DeadlineExceeded)
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= 0 {
		c.removeFetchRequest(requestID)
		return nil, fmt.Errorf("%w: %w", ErrClusterTimeout, context.DeadlineExceeded)
	}
	if err := publishFn(); err != nil {
		c.removeFetchRequest(requestID)
		return req.responses, err
	}

	var timeout time.Duration
	if flags.TimeoutSet {
		timeout = flags.Timeout
	} else {
		timeout = flags.Timeout
		if timeout <= 0 {
			timeout = c.opts.RequestTimeout
		}
	}
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if timeout <= 0 || rem < timeout {
			timeout = rem
		}
	}
	if timeout <= 0 {
		c.removeFetchRequest(requestID)
		return nil, fmt.Errorf("%w: %w", ErrClusterTimeout, context.DeadlineExceeded)
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-req.doneCh:
		return req.responses, nil
	case <-ctx.Done():
		c.removeFetchRequest(requestID)
		return req.responses, ctx.Err()
	case <-c.baseContext().Done():
		c.removeFetchRequest(requestID)
		return req.responses, ErrSocketClosed
	case <-timer.C:
		remaining := c.removeFetchRequest(requestID)
		return nil, fmt.Errorf("%w: missing %d of %d responses", ErrClusterTimeout, remaining, req.totalPeers)
	}
}

func (c *ClusterAdapter) removeFetchRequest(requestID string) int {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()
	req, ok := c.customReqs[requestID]
	if !ok {
		return 0
	}
	rem := req.totalPeers
	if len(req.missingUIDs) > 0 {
		rem = len(req.missingUIDs)
	}
	delete(c.customReqs, requestID)
	return rem
}

// ServerSideEmit broadcasts a server-to-server event to all OTHER nodes in the cluster.
func (c *ClusterAdapter) ServerSideEmit(event string, args []any) error {
	if IsReservedServerSideEvent(event) {
		return ErrReservedEvent
	}
	if c.bus == nil {
		return ErrUnsupported
	}
	rawArgs, bins, err := encodeServerSideArgs(event, args, c.parserConfig())
	if err != nil {
		return err
	}
	pubCtx, cancel := c.opContext()
	defer cancel()
	_, err = c.DoPublish(pubCtx, ClusterMessage{
		Type:        MsgServerSideEmit,
		UID:         c.uid,
		NSP:         c.nspName(),
		ServerEvent: event,
		ServerArgs:  rawArgs,
		ServerBins:  bins,
	})
	return err
}

// ServerSideEmitWithAck sends a server-to-server event to all OTHER nodes in the cluster
// and waits for one acknowledgement from each peer node (or until ctx/default timeout expires).
func (c *ClusterAdapter) ServerSideEmitWithAck(ctx context.Context, event string, args []any) ([]AckResult, error) {
	if IsReservedServerSideEvent(event) {
		return nil, ErrReservedEvent
	}
	if c.bus == nil {
		return nil, ErrUnsupported
	}
	if err := ctx.Err(); err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return []AckResult{}, fmt.Errorf("%w: %w", ErrAckTimeout, context.DeadlineExceeded)
		}
		return []AckResult{}, err
	}

	expectedRemote := c.ServerCount() - 1
	if expectedRemote < 0 {
		expectedRemote = 0
	}
	if expectedRemote == 0 {
		return []AckResult{}, nil
	}

	rawArgs, bins, err := encodeServerSideArgs(event, args, c.parserConfig())
	if err != nil {
		return nil, err
	}

	requestID := idgen.NewID()
	var missingUIDs map[string]struct{}
	if cbus, ok := c.bus.(*InMemoryClusterBus); ok && cbus != nil {
		norm := NormalizeNamespace(c.nspName())
		cbus.mu.RLock()
		for uid := range cbus.subs[norm] {
			if uid != c.uid {
				if missingUIDs == nil {
					missingUIDs = make(map[string]struct{})
				}
				missingUIDs[uid] = struct{}{}
			}
		}
		cbus.mu.RUnlock()
	}
	req := &remoteFetchRequest{
		kind:         MsgServerSideEmit,
		missingUIDs:  missingUIDs,
		receivedUIDs: make(map[string]struct{}, expectedRemote),
		totalPeers:   expectedRemote,
		origTotal:    expectedRemote,
		ackResults:   make([]AckResult, 0, expectedRemote),
		doneCh:       make(chan struct{}),
	}
	c.reqMu.Lock()
	c.customReqs[requestID] = req
	c.reqMu.Unlock()

	publishFn := func() error {
		pubCtx, cancel := c.opContext()
		defer cancel()
		_, err := c.DoPublish(pubCtx, ClusterMessage{
			Type:        MsgServerSideEmit,
			UID:         c.uid,
			NSP:         c.nspName(),
			ServerEvent: event,
			ServerArgs:  rawArgs,
			ServerBins:  bins,
			RequestID:   requestID,
		})
		return err
	}

	return c.waitServerSideAck(ctx, req, requestID, publishFn)
}

func (c *ClusterAdapter) waitServerSideAck(
	ctx context.Context,
	req *remoteFetchRequest,
	requestID string,
	publishFn func() error,
) ([]AckResult, error) {
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= 0 {
		c.removeFetchRequest(requestID)
		return []AckResult{}, fmt.Errorf("%w: %w", ErrAckTimeout, context.DeadlineExceeded)
	}
	if err := publishFn(); err != nil {
		c.removeFetchRequest(requestID)
		return nil, err
	}

	timeout := c.opts.RequestTimeout
	if dl, ok := ctx.Deadline(); ok {
		timeout = time.Until(dl)
		if timeout <= 0 {
			c.removeFetchRequest(requestID)
			return nil, fmt.Errorf("%w: %w", ErrAckTimeout, context.DeadlineExceeded)
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-req.doneCh:
		return req.ackResults, nil
	case <-ctx.Done():
		c.removeFetchRequest(requestID)
		if ctx.Err() == context.DeadlineExceeded {
			return req.ackResults, fmt.Errorf("%w: %w", ErrAckTimeout, context.DeadlineExceeded)
		}
		return req.ackResults, ctx.Err()
	case <-c.baseContext().Done():
		c.removeFetchRequest(requestID)
		return req.ackResults, ErrSocketClosed
	case <-timer.C:
		remaining := c.removeFetchRequest(requestID)
		total := req.origTotal
		if total <= 0 {
			total = req.totalPeers
		}
		return req.ackResults, fmt.Errorf("%w: missing %d of %d responses", ErrAckTimeout, remaining, total)
	}
}

// OnMessage processes an incoming ClusterMessage received from another node or standalone emitter.
func (c *ClusterAdapter) OnMessage(msg ClusterMessage) {
	if msg.UID == c.uid {
		return
	}
	nsp := c.namespace()
	if nsp == nil || NormalizeNamespace(msg.NSP) != nsp.Name() {
		return
	}

	switch msg.Type {
	case MsgBroadcast:
		if msg.Packet == nil {
			return
		}
		opts := FromWireBroadcastOptions(msg.Opts)
		opts.Flags.Local = true
		pkt := cloneEncodedPacket(*msg.Packet)

		// Validate packet header and binary attachment bounds before local delivery.
		pCfg := c.parserConfig()
		decodedHdr, decErr := DecodePacket(pkt.Header, pCfg)
		if decErr != nil {
			return
		}
		if pCfg.MaxAttachments > 0 && len(pkt.Binaries) > pCfg.MaxAttachments {
			return
		}

		if msg.RequestID != "" {
			// Reject empty or standalone-emitter UID on response-producing requests
			// (prevents wildcard response broadcasts across the namespace).
			if msg.UID == "" || msg.UID == EmitterUID {
				return
			}
			reqID := msg.RequestID
			requesterUID := msg.UID
			// Allocate a fresh local ackID to avoid colliding with concurrent local EmitWithAck
			// calls on this node (matching official in-memory-adapter.ts:212).
			localAckID := nsp.nextAckID()
			if decodedHdr.HasAckID {
				decodedHdr.AckID = localAckID
				if newHeader, encErr := EncodePacket(decodedHdr); encErr == nil {
					pkt.Header = newHeader
				}
			}

			baseCtx := c.baseContext()
			var localAckCtx context.Context
			var cancel2 context.CancelFunc
			if opts.Flags.TimeoutSet || opts.Flags.Timeout > 0 {
				localAckCtx, cancel2 = context.WithTimeout(baseCtx, opts.Flags.Timeout+5*time.Second)
			} else {
				fallbackTTL := c.opts.RequestTimeout * 2
				if fallbackTTL < 2*time.Second {
					fallbackTTL = 2 * time.Second
				}
				localAckCtx, cancel2 = context.WithTimeout(baseCtx, fallbackTTL)
			}

			var (
				remMu               sync.Mutex
				clientCountReported bool
				remainingClients    int
			)
			maybeCancelLocalAck := func() {
				remMu.Lock()
				shouldCancel := clientCountReported && remainingClients <= 0
				remMu.Unlock()
				if shouldCancel {
					cancel2()
				}
			}

			_ = c.MemoryAdapter.BroadcastWithAck(
				localAckCtx,
				pkt,
				localAckID,
				opts,
				func(count int) {
					remMu.Lock()
					clientCountReported = true
					if count >= 0 {
						remainingClients += count
					} else if remainingClients > 0 {
						remainingClients--
					}
					remMu.Unlock()
					respCtx, respCancel := c.opContext()
					defer respCancel()
					_ = c.DoPublishResponse(respCtx, requesterUID, ClusterResponse{
						Type:        MsgBroadcastClientCount,
						UID:         c.uid,
						TargetUID:   requesterUID,
						NSP:         nsp.Name(),
						RequestID:   reqID,
						ClientCount: count,
					})
					maybeCancelLocalAck()
				},
				func(res AckResult) {
					remMu.Lock()
					if remainingClients > 0 {
						remainingClients--
					}
					remMu.Unlock()
					respCtx, respCancel := c.opContext()
					defer respCancel()
					resCopy := res
					_ = c.DoPublishResponse(respCtx, requesterUID, ClusterResponse{
						Type:      MsgBroadcastAck,
						UID:       c.uid,
						TargetUID: requesterUID,
						NSP:       nsp.Name(),
						RequestID: reqID,
						Ack:       &resCopy,
					})
					maybeCancelLocalAck()
				},
				func() {
					remMu.Lock()
					if remainingClients > 0 {
						remainingClients--
					}
					remMu.Unlock()
					respCtx, respCancel := c.opContext()
					defer respCancel()
					_ = c.DoPublishResponse(respCtx, requesterUID, ClusterResponse{
						Type:        MsgBroadcastClientCount,
						UID:         c.uid,
						TargetUID:   requesterUID,
						NSP:         nsp.Name(),
						RequestID:   reqID,
						ClientCount: -1,
					})
					maybeCancelLocalAck()
				},
			)
			if localAckCtx.Err() != nil {
				cancel2()
			} else {
				go func() {
					<-localAckCtx.Done()
					cancel2()
				}()
			}
			return
		}

		if c.isRecoveryEnabled() && !opts.Flags.Volatile {
			origLocal := msg.Opts != nil && msg.Opts.Flags.Local
			recOpts := opts
			recOpts.Flags.Local = origLocal
			offset := msg.Offset
			if msg.OffsetAppended && offset != "" {
				// Sender already appended offset at end of packet data array.
				opts.SessionOffset = offset
				opts.SessionOffsetAppended = true
				recOpts.SessionOffset = offset
				recOpts.SessionOffsetAppended = true
				if c.getSessionStore() == nil {
					// Per-node MemoryAdapter: every peer must record into its own local buffer so a
					// client reconnecting to any node receives the missed packet.
					_ = c.MemoryAdapter.RecordPacket(offset, pkt, opts)
				} else if !origLocal && (msg.UID == EmitterUID || !msg.SenderRecorded) {
					// Shared external store (e.g. Redis): sender already recorded normal node broadcasts;
					// only standalone emitters or unrecorded broadcasts write here (Lua deduplicates by offset).
					_ = c.RecordPacket(offset, pkt, recOpts)
				}
			} else {
				if offset == "" {
					if msg.UID == EmitterUID && c.getSessionStore() != nil {
						// Deterministic fallback across all nodes when an emitter message lacks Offset.
						offset = "E" + packetOffsetDigest(pkt)
					} else {
						offset = c.nextOffset()
						if msg.UID == EmitterUID && c.uid != "" {
							suffix := c.uid
							if len(suffix) > 6 {
								suffix = suffix[len(suffix)-6:]
							}
							offset = offset + "-" + suffix
						}
					}
				}
				withOff, err := AppendOffsetToEncodedEvent(pkt, offset, c.parserConfig())
				if err == nil && withOff.Header != pkt.Header {
					pkt = withOff
					opts.SessionOffset = offset
					opts.SessionOffsetAppended = true
					recOpts.SessionOffset = offset
					recOpts.SessionOffsetAppended = true
					if c.getSessionStore() == nil {
						_ = c.MemoryAdapter.RecordPacket(offset, pkt, opts)
					} else if !origLocal && (msg.UID == EmitterUID || !msg.SenderRecorded) {
						_ = c.RecordPacket(offset, pkt, recOpts)
					}
				}
			}
		}
		_ = c.MemoryAdapter.Broadcast(pkt, opts)

	case MsgSocketsJoin:
		opts := FromWireBroadcastOptions(msg.Opts)
		opts.Flags.Local = true
		_ = c.MemoryAdapter.AddSockets(opts, msg.Rooms...)

	case MsgSocketsLeave:
		opts := FromWireBroadcastOptions(msg.Opts)
		opts.Flags.Local = true
		_ = c.MemoryAdapter.DelSockets(opts, msg.Rooms...)

	case MsgDisconnectSockets:
		opts := FromWireBroadcastOptions(msg.Opts)
		opts.Flags.Local = true
		_ = c.MemoryAdapter.DisconnectSockets(opts, msg.CloseTransport)

	case MsgFetchSockets:
		if msg.UID == "" || msg.UID == EmitterUID {
			return
		}
		opts := FromWireBroadcastOptions(msg.Opts)
		opts.Flags.Local = true
		opCtx, cancel := c.opContext()
		localSockets, _ := c.MemoryAdapter.FetchSockets(opCtx, opts)
		cancel()

		snaps := make([]RemoteSocketSnapshot, 0, len(localSockets))
		for _, rs := range localSockets {
			hs := rs.Handshake()
			hs.Request = nil
			snaps = append(snaps, RemoteSocketSnapshot{
				ID:        rs.ID(),
				Handshake: hs,
				Rooms:     rs.Rooms(),
				Data:      rs.Data(),
			})
		}
		respCtx, respCancel := c.opContext()
		defer respCancel()
		_ = c.DoPublishResponse(respCtx, msg.UID, ClusterResponse{
			Type:      MsgFetchSocketsResponse,
			UID:       c.uid,
			TargetUID: msg.UID,
			NSP:       nsp.Name(),
			RequestID: msg.RequestID,
			Sockets:   snaps,
		})

	case MsgServerSideEmit:
		maxDepth := c.parserConfig().MaxBinaryDepth
		if maxDepth <= 0 {
			maxDepth = DefaultMaxBinaryDepth
		}
		ev := ServerSideEvent{
			Name:      msg.ServerEvent,
			Args:      msg.ServerArgs,
			Binaries:  msg.ServerBins,
			SourceUID: msg.UID,
			maxDepth:  maxDepth,
		}
		if msg.RequestID != "" {
			if msg.UID == "" || msg.UID == EmitterUID {
				return
			}
			reqID := msg.RequestID
			requesterUID := msg.UID
			ev.HasAck = true
			ev.ackCalled = &atomic.Bool{}
			ev.ackFn = func(ackArgs ...any) error {
				ack, err := encodeServerSideAck(ackArgs, c.parserConfig())
				if err != nil {
					return err
				}
				respCtx, respCancel := c.opContext()
				defer respCancel()
				return c.DoPublishResponse(respCtx, requesterUID, ClusterResponse{
					Type:      MsgServerSideEmitReply,
					UID:       c.uid,
					TargetUID: requesterUID,
					NSP:       nsp.Name(),
					RequestID: reqID,
					Ack:       &ack,
				})
			}
		}
		nsp.dispatchServerSideEvent(ev)

	case MsgFetchSocketsResponse, MsgServerSideEmitReply, MsgBroadcastClientCount, MsgBroadcastAck:
		c.OnResponse(ClusterResponse{
			Type:      msg.Type,
			UID:       msg.UID,
			TargetUID: c.uid,
			NSP:       msg.NSP,
			RequestID: msg.RequestID,
		})
	}
}

// OnResponse processes a targeted ClusterResponse received from another cluster node.
func (c *ClusterAdapter) OnResponse(resp ClusterResponse) {
	if c.isClosed() {
		return
	}
	if resp.TargetUID != "" && resp.TargetUID != c.uid {
		return
	}
	nsp := c.namespace()
	if nsp == nil || NormalizeNamespace(resp.NSP) != nsp.Name() {
		return
	}
	maxDepth := c.parserConfig().MaxBinaryDepth
	if maxDepth <= 0 {
		maxDepth = DefaultMaxBinaryDepth
	}

	switch resp.Type {
	case MsgFetchSocketsResponse:
		c.reqMu.Lock()
		req, ok := c.customReqs[resp.RequestID]
		if !ok || req.done {
			c.reqMu.Unlock()
			return
		}
		if resp.UID != "" {
			if req.receivedUIDs == nil {
				req.receivedUIDs = make(map[string]struct{})
			}
			if _, dup := req.receivedUIDs[resp.UID]; dup {
				c.reqMu.Unlock()
				return
			}
			req.receivedUIDs[resp.UID] = struct{}{}
		}
		hasT := req.flags.TimeoutSet || req.flags.Timeout > 0
		for _, snap := range resp.Sockets {
			hs := snap.Handshake
			if hs.Headers == nil {
				hs.Headers = make(map[string][]string)
			}
			if hs.Query == nil {
				hs.Query = make(map[string][]string)
			}
			if len(hs.Auth) == 0 {
				hs.Auth = []byte("{}")
			}
			rooms := append([]string(nil), snap.Rooms...)
			targetOp := newBroadcastOperator(nsp, BroadcastOptions{Rooms: []string{snap.ID}})
			if req.flags.Volatile {
				targetOp = targetOp.Volatile()
			}
			if req.flags.Compress != nil {
				targetOp = targetOp.Compress(*req.flags.Compress)
			}
			if req.flags.Local {
				targetOp = targetOp.Local()
			}
			if hasT {
				targetOp = targetOp.Timeout(req.flags.Timeout)
			}
			req.responses = append(req.responses, &RemoteSocket{
				id:         snap.ID,
				handshake:  hs,
				rooms:      rooms,
				data:       cloneAnyMap(snap.Data),
				target:     targetOp,
				timeout:    req.flags.Timeout,
				hasTimeout: hasT,
			})
		}
		if resp.UID != "" && req.missingUIDs != nil {
			delete(req.missingUIDs, resp.UID)
		}
		req.totalPeers--
		if (req.missingUIDs != nil && len(req.missingUIDs) == 0) || req.totalPeers <= 0 {
			req.done = true
			close(req.doneCh)
			delete(c.customReqs, resp.RequestID)
		}
		c.reqMu.Unlock()

	case MsgServerSideEmitReply:
		c.reqMu.Lock()
		req, ok := c.customReqs[resp.RequestID]
		if !ok || req.done {
			c.reqMu.Unlock()
			return
		}
		if resp.UID != "" {
			if req.receivedUIDs == nil {
				req.receivedUIDs = make(map[string]struct{})
			}
			if _, dup := req.receivedUIDs[resp.UID]; dup {
				c.reqMu.Unlock()
				return
			}
			req.receivedUIDs[resp.UID] = struct{}{}
		}
		if resp.Ack != nil {
			ackRes := cloneClusterResponse(resp).Ack
			ackRes.maxDepth = maxDepth
			req.ackResults = append(req.ackResults, *ackRes)
		} else {
			req.ackResults = append(req.ackResults, AckResult{maxDepth: maxDepth})
		}
		if resp.UID != "" && req.missingUIDs != nil {
			delete(req.missingUIDs, resp.UID)
		}
		req.totalPeers--
		if (req.missingUIDs != nil && len(req.missingUIDs) == 0) || req.totalPeers <= 0 {
			req.done = true
			close(req.doneCh)
			delete(c.customReqs, resp.RequestID)
		}
		c.reqMu.Unlock()

	case MsgBroadcastClientCount, MsgBroadcastAck:
		c.reqMu.RLock()
		cb := c.ackCallbacks[resp.RequestID]
		c.reqMu.RUnlock()
		if cb == nil {
			return
		}
		switch resp.Type {
		case MsgBroadcastClientCount:
			if cb.onPeerReported != nil && resp.UID != "" && resp.ClientCount >= 0 {
				cb.onPeerReported(resp.UID, resp.ClientCount)
			}
			if cb.onClientCount != nil {
				cb.onClientCount(resp.ClientCount)
			}
		case MsgBroadcastAck:
			if cb.onAck != nil && resp.Ack != nil {
				ackRes := *cloneClusterResponse(resp).Ack
				ackRes.maxDepth = maxDepth
				cb.onAck(ackRes)
			}
		}
	}
}

func encodeServerSideAck(args []any, cfg ParserConfig) (AckResult, error) {
	enc, err := EncodeAckPacket("/", 0, args, cfg)
	if err != nil {
		return AckResult{}, err
	}
	pkt, err := DecodePacket(enc.Header, cfg)
	if err != nil {
		return AckResult{}, err
	}
	rawArgs, ok := extractAckArgs(pkt.Data)
	if !ok {
		return AckResult{}, ErrInvalidPayload
	}
	maxDepth := cfg.MaxBinaryDepth
	if maxDepth <= 0 {
		maxDepth = DefaultMaxBinaryDepth
	}
	bins := make([][]byte, len(enc.Binaries))
	for i, b := range enc.Binaries {
		cp := make([]byte, len(b))
		copy(cp, b)
		bins[i] = cp
	}
	return AckResult{
		Args:     rawArgs,
		Binaries: bins,
		maxDepth: maxDepth,
	}, nil
}

// ClusterAdapterWithHeartbeat extends ClusterAdapter with peer discovery, periodic heartbeats,
// liveness eviction, and exact peer-tracked request coordination.
type ClusterAdapterWithHeartbeat struct {
	*ClusterAdapter

	hbOpts ClusterAdapterOptions

	nodeMu        sync.RWMutex
	nodes         map[string]time.Time
	customReqs    map[string]*remoteFetchRequest
	ackBroadcasts map[string]*pendingAckBroadcast
	ackCallbacks  map[string]*ackBroadcastCallbacks

	hbResetCh chan struct{}

	lifeMu     sync.Mutex
	lifeCancel context.CancelFunc
	hbWG       sync.WaitGroup
}

// NewClusterAdapterWithHeartbeat constructs a heartbeat-enabled ClusterAdapter bound to nsp and bus.
func NewClusterAdapterWithHeartbeat(nsp *Namespace, bus ClusterMessageBus, opts ClusterAdapterOptions) *ClusterAdapterWithHeartbeat {
	opts = opts.withDefaults()
	base := NewClusterAdapter(nsp, bus, opts)
	return &ClusterAdapterWithHeartbeat{
		ClusterAdapter: base,
		hbOpts:         opts,
		nodes:          make(map[string]time.Time),
		customReqs:     make(map[string]*remoteFetchRequest),
		ackBroadcasts:  make(map[string]*pendingAckBroadcast),
		ackCallbacks:   make(map[string]*ackBroadcastCallbacks),
		hbResetCh:      make(chan struct{}, 1),
	}
}

// DoPublish overrides ClusterAdapter.DoPublish to refresh the idle heartbeat timer on every
// cluster publish (matching official socket.io-adapter/lib/cluster-adapter.ts:832-836).
func (c *ClusterAdapterWithHeartbeat) DoPublish(ctx context.Context, msg ClusterMessage) (string, error) {
	if c.ClusterAdapter.isClosed() && msg.Type != MsgAdapterClose {
		return "", ErrSocketClosed
	}
	if msg.Type != MsgAdapterClose {
		c.scheduleHeartbeat()
	}
	return c.ClusterAdapter.doPublishRaw(ctx, msg)
}

func (c *ClusterAdapterWithHeartbeat) scheduleHeartbeat() {
	select {
	case c.hbResetCh <- struct{}{}:
	default:
	}
}

func (c *ClusterAdapterWithHeartbeat) spawnHBTask(fn func()) bool {
	c.lifeMu.Lock()
	if c.lifeCancel == nil || c.ClusterAdapter.isClosed() {
		c.lifeMu.Unlock()
		return false
	}
	c.hbWG.Add(1)
	c.lifeMu.Unlock()
	go func() {
		defer c.hbWG.Done()
		fn()
	}()
	return true
}

// Nodes returns a sorted slice of currently discovered peer node UIDs on this namespace.
func (c *ClusterAdapterWithHeartbeat) Nodes() []string {
	c.nodeMu.RLock()
	out := make([]string, 0, len(c.nodes))
	for uid := range c.nodes {
		out = append(out, uid)
	}
	c.nodeMu.RUnlock()
	sort.Strings(out)
	return out
}

// ServerCount returns 1 plus the number of currently live peer nodes in this namespace.
func (c *ClusterAdapterWithHeartbeat) ServerCount() int {
	c.nodeMu.RLock()
	n := 1 + len(c.nodes)
	c.nodeMu.RUnlock()
	return n
}

func (c *ClusterAdapterWithHeartbeat) peerUIDs() []string {
	c.nodeMu.RLock()
	out := make([]string, 0, len(c.nodes))
	for uid := range c.nodes {
		out = append(out, uid)
	}
	c.nodeMu.RUnlock()
	sort.Strings(out)
	return out
}

// Init subscribes to the cluster bus, starts heartbeat and eviction loops, and announces presence.
func (c *ClusterAdapterWithHeartbeat) Init() error {
	// Wire polymorphic dispatch hooks so embedded ClusterAdapter invokes our overridden methods.
	c.ClusterAdapter.hookMu.Lock()
	c.ClusterAdapter.onMsgHook = c.OnMessage
	c.ClusterAdapter.onRespHook = c.OnResponse
	c.ClusterAdapter.serverCountHook = c.ServerCount
	c.ClusterAdapter.publishHook = c.DoPublish
	c.ClusterAdapter.hookMu.Unlock()

	if err := c.ClusterAdapter.Init(); err != nil {
		return err
	}

	c.lifeMu.Lock()
	if c.lifeCancel != nil || c.ClusterAdapter.isClosed() {
		c.lifeMu.Unlock()
		return nil
	}
	lifeCtx, lifeCancel := context.WithCancel(c.baseContext())
	c.lifeCancel = lifeCancel
	// Increment hbWG under lifeMu so concurrent Close() cannot enter hbWG.Wait() first.
	c.hbWG.Add(2)
	c.lifeMu.Unlock()

	go c.heartbeatLoop(lifeCtx)
	go c.evictionLoop(lifeCtx)

	// Announce presence immediately so existing peers reply with HEARTBEAT.
	pubCtx, cancel := c.opContext()
	_, _ = c.DoPublish(pubCtx, ClusterMessage{
		Type: MsgInitialHeartbeat,
		UID:  c.uid,
		NSP:  c.nspName(),
	})
	cancel()
	return nil
}

func (c *ClusterAdapterWithHeartbeat) heartbeatLoop(ctx context.Context) {
	defer c.hbWG.Done()
	interval := c.hbOpts.HeartbeatInterval
	if interval <= 0 {
		interval = DefaultHeartbeatInterval
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	nspName := c.nspName()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.hbResetCh:
			// Official cluster-adapter.ts:779-781: refresh idle timer whenever a cluster publish occurs.
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(interval)
		case <-timer.C:
			pubCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, err := c.ClusterAdapter.doPublishRaw(pubCtx, ClusterMessage{
				Type: MsgHeartbeat,
				UID:  c.uid,
				NSP:  nspName,
			})
			cancel()
			if err != nil && ctx.Err() != nil {
				return
			}
			timer.Reset(interval)
		}
	}
}

func (c *ClusterAdapterWithHeartbeat) evictionLoop(ctx context.Context) {
	defer c.hbWG.Done()
	timeout := c.hbOpts.HeartbeatTimeout
	if timeout <= 0 {
		timeout = DefaultHeartbeatTimeout
	}
	interval := time.Second
	if timeout/2 < interval {
		interval = timeout / 2
	}
	if interval < 20*time.Millisecond {
		interval = 20 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			var expired []string
			c.nodeMu.RLock()
			for uid, lastSeen := range c.nodes {
				if now.Sub(lastSeen) > timeout {
					expired = append(expired, uid)
				}
			}
			c.nodeMu.RUnlock()
			for _, uid := range expired {
				c.evictNodeIfStillExpired(uid, now, timeout)
			}
		}
	}
}

// Close stops heartbeat/eviction loops BEFORE announcing ADAPTER_CLOSE (preventing stray
// heartbeats from resurrecting a departed peer), unsubscribes from the bus, and closes local state.
func (c *ClusterAdapterWithHeartbeat) Close() error {
	c.lifeMu.Lock()
	cancel := c.lifeCancel
	c.lifeCancel = nil
	c.lifeMu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.hbWG.Wait()

	// Announce ADAPTER_CLOSE only if this adapter was actually initialized and open.
	if c.ClusterAdapter.isInitialized() && !c.ClusterAdapter.isClosed() && c.bus != nil && c.namespace() != nil {
		pubCtx, pubCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_, _ = c.ClusterAdapter.doPublishRaw(pubCtx, ClusterMessage{
			Type: MsgAdapterClose,
			UID:  c.uid,
			NSP:  c.nspName(),
		})
		pubCancel()
	}

	// Complete any pending custom requests and ackBroadcasts cleanly on shutdown.
	var doneCallbacks []func()
	c.nodeMu.Lock()
	for id, req := range c.customReqs {
		if !req.done {
			req.done = true
			close(req.doneCh)
		}
		delete(c.customReqs, id)
	}
	for id, ar := range c.ackBroadcasts {
		if !ar.completed {
			ar.completed = true
			if ar.onDone != nil {
				doneCallbacks = append(doneCallbacks, ar.onDone)
			}
		}
		delete(c.ackBroadcasts, id)
	}
	c.ackCallbacks = make(map[string]*ackBroadcastCallbacks)
	c.nodes = make(map[string]time.Time)
	c.nodeMu.Unlock()
	for _, fn := range doneCallbacks {
		fn()
	}

	return c.ClusterAdapter.Close()
}

// BroadcastWithAckEx coordinates multi-node BroadcastWithAck using the exact live peer snapshot.
func (c *ClusterAdapterWithHeartbeat) BroadcastWithAckEx(
	ctx context.Context,
	pkt EncodedPacket,
	ackID int,
	opts BroadcastOptions,
	onClientCount func(count int),
	onAck func(res AckResult),
	onTargetGone func(),
	onServerGone func(),
	onExpectedServers func(total int),
) error {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && (opts.Flags.TimeoutSet || opts.Flags.Timeout > 0) {
			return ErrAckTimeout
		}
		return err
	}
	if opts.Flags.Local || c.bus == nil || c.ClusterAdapter.isClosed() {
		if onExpectedServers != nil {
			onExpectedServers(1)
		}
		return c.MemoryAdapter.BroadcastWithAck(ctx, pkt, ackID, opts, onClientCount, onAck, onTargetGone)
	}

	requestID := idgen.NewID()
	ackCtx, cancelAck := context.WithCancel(ctx)

	cleanup := func() {
		c.nodeMu.Lock()
		delete(c.ackBroadcasts, requestID)
		delete(c.ackCallbacks, requestID)
		c.nodeMu.Unlock()
	}

	// Capture live peers and register ackBroadcasts/ackCallbacks atomically under c.nodeMu.Lock()
	// so a peer departing in this window cannot miss ar.onServerGone.
	peerUIDs, ar, _, reportState := c.registerHeartbeatAckBroadcast(requestID, onClientCount, onAck, onTargetGone, onServerGone)
	peers := len(peerUIDs)
	if onExpectedServers != nil {
		onExpectedServers(1 + peers)
	}
	if peers == 0 {
		cleanup()
		cancelAck()
		return c.MemoryAdapter.BroadcastWithAck(ctx, pkt, ackID, opts, onClientCount, onAck, onTargetGone)
	}

	var ttl time.Duration
	if opts.Flags.TimeoutSet {
		ttl = opts.Flags.Timeout
	} else if opts.Flags.Timeout > 0 {
		ttl = opts.Flags.Timeout
	} else if dl, ok := ctx.Deadline(); ok {
		ttl = time.Until(dl)
		if ttl <= 0 {
			ttl = c.hbOpts.RequestTimeout
		}
	} else {
		ttl = c.hbOpts.RequestTimeout
	}
	if ttl <= 0 {
		cleanup()
		cancelAck()
		localOpts := opts
		localOpts.Flags.Local = true
		return c.MemoryAdapter.BroadcastWithAck(ctx, pkt, ackID, localOpts, onClientCount, onAck, onTargetGone)
	}

	timer := time.AfterFunc(ttl, func() {
		reportState.timeoutUnreported(onServerGone)
		cancelAck()
	})

	onDoneFn := func() {
		timer.Stop()
		cancelAck()
	}
	c.nodeMu.Lock()
	if cur, exists := c.ackBroadcasts[requestID]; exists && cur == ar {
		ar.onDone = onDoneFn
	}
	c.nodeMu.Unlock()

	pktCopy := cloneEncodedPacket(pkt)
	wireOpts := ToWireBroadcastOptions(opts)
	pubCtx, pubCancel := c.opContext()
	_, pubErr := c.DoPublish(pubCtx, ClusterMessage{
		Type:      MsgBroadcast,
		UID:       c.uid,
		NSP:       c.nspName(),
		Packet:    &pktCopy,
		Opts:      wireOpts,
		RequestID: requestID,
		AckID:     ackID,
	})
	pubCancel()
	if pubErr != nil {
		if nsp := c.namespace(); nsp != nil && nsp.server != nil {
			nsp.server.rc.logger.Debug("socketio: cluster broadcastWithAck publish failed", "uid", c.uid, "err", pubErr)
		}
		timer.Stop()
		cleanup()
		cancelAck()
		reportState.failAllUnreported(onServerGone)
		localOpts := opts
		localOpts.Flags.Local = true
		return c.MemoryAdapter.BroadcastWithAck(ctx, pkt, ackID, localOpts, onClientCount, onAck, onTargetGone)
	}

	go func() {
		select {
		case <-ackCtx.Done():
			timer.Stop()
			cleanup()
		case <-c.baseContext().Done():
			timer.Stop()
			cancelAck()
			cleanup()
		}
	}()

	localOpts := opts
	localOpts.Flags.Local = true
	return c.MemoryAdapter.BroadcastWithAck(ackCtx, pkt, ackID, localOpts, onClientCount, onAck, onTargetGone)
}

type peerAckReportState struct {
	mu         sync.Mutex
	peers      map[string]*peerAckCounts
	unreported map[string]struct{}
}

type peerAckCounts struct {
	reported     bool
	baseCount    int // initial positive ClientCount reported by peer
	acksReceived int // number of MsgBroadcastAck received from this peer (supports arrival before ClientCount)
	goneCount    int // number of ClientCount:-1 received from this peer
}

func (ps *peerAckReportState) onPeerClientCount(uid string, clientCount int) {
	ps.mu.Lock()
	st, ok := ps.peers[uid]
	if !ok {
		ps.mu.Unlock()
		return
	}
	delete(ps.unreported, uid)
	if clientCount >= 0 {
		st.reported = true
		st.baseCount = clientCount
	} else {
		st.goneCount += -clientCount
	}
	ps.mu.Unlock()
}

func (ps *peerAckReportState) onPeerAck(uid string) {
	ps.mu.Lock()
	if st, ok := ps.peers[uid]; ok {
		st.acksReceived++
	}
	ps.mu.Unlock()
}

func (ps *peerAckReportState) remainingUnacked(uid string) (wasUnreported bool, unacked int) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	_, wasUnreported = ps.unreported[uid]
	delete(ps.unreported, uid)
	st, ok := ps.peers[uid]
	if !ok {
		return wasUnreported, 0
	}
	delete(ps.peers, uid)
	if !st.reported {
		return true, 0
	}
	rem := st.baseCount - st.acksReceived - st.goneCount
	if rem < 0 {
		rem = 0
	}
	return false, rem
}

func (ps *peerAckReportState) timeoutUnreported(onServerGone func()) {
	ps.mu.Lock()
	missing := len(ps.unreported)
	ps.unreported = make(map[string]struct{})
	ps.mu.Unlock()
	if missing > 0 && onServerGone != nil {
		for i := 0; i < missing; i++ {
			onServerGone()
		}
	}
}

func (ps *peerAckReportState) failAllUnreported(onServerGone func()) {
	ps.timeoutUnreported(onServerGone)
}

func (c *ClusterAdapterWithHeartbeat) registerHeartbeatAckBroadcast(
	requestID string,
	onClientCount func(count int),
	onAck func(res AckResult),
	onTargetGone func(),
	onServerGone func(),
) ([]string, *pendingAckBroadcast, *ackBroadcastCallbacks, *peerAckReportState) {
	c.nodeMu.Lock()
	peerUIDs := make([]string, 0, len(c.nodes))
	for uid := range c.nodes {
		peerUIDs = append(peerUIDs, uid)
	}
	sort.Strings(peerUIDs)

	pendingPeers := make(map[string]struct{}, len(peerUIDs))
	reportState := &peerAckReportState{
		peers:      make(map[string]*peerAckCounts, len(peerUIDs)),
		unreported: make(map[string]struct{}, len(peerUIDs)),
	}
	for _, p := range peerUIDs {
		pendingPeers[p] = struct{}{}
		reportState.peers[p] = &peerAckCounts{}
		reportState.unreported[p] = struct{}{}
	}

	ar := &pendingAckBroadcast{
		pendingPeers: pendingPeers,
		onTargetsGone: func(count int) {
			if onTargetGone != nil {
				for i := 0; i < count; i++ {
					onTargetGone()
				}
			}
		},
	}
	ar.onServerGone = func(goneUID string, evicted bool) {
		wasUnreported, unacked := reportState.remainingUnacked(goneUID)
		if wasUnreported {
			if onServerGone != nil {
				onServerGone()
			}
			return
		}
		if unacked > 0 && ar.onTargetsGone != nil {
			ar.onTargetsGone(unacked)
		}
	}

	cb := &ackBroadcastCallbacks{
		onClientCount: onClientCount,
		onAck:         onAck,
		onPeerReported: func(uid string, clientCount int) {
			reportState.onPeerClientCount(uid, clientCount)
		},
		onPeerAck: func(uid string) {
			reportState.onPeerAck(uid)
		},
	}

	c.ackBroadcasts[requestID] = ar
	c.ackCallbacks[requestID] = cb
	c.nodeMu.Unlock()

	return peerUIDs, ar, cb, reportState
}

// FetchSockets collects matching RemoteSocket snapshots from this node and all live peer nodes.
func (c *ClusterAdapterWithHeartbeat) FetchSockets(ctx context.Context, opts BroadcastOptions) ([]*RemoteSocket, error) {
	localOpts := opts
	localOpts.Flags.Local = true
	localSockets, err := c.MemoryAdapter.FetchSockets(ctx, localOpts)
	if err != nil {
		return nil, err
	}
	if opts.Flags.Local || c.bus == nil {
		return localSockets, nil
	}
	if err := ctx.Err(); err != nil {
		return localSockets, err
	}

	var timeout time.Duration
	if opts.Flags.TimeoutSet {
		timeout = opts.Flags.Timeout
	} else {
		timeout = opts.Flags.Timeout
		if timeout <= 0 {
			timeout = c.hbOpts.RequestTimeout
		}
	}
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if rem < timeout || (!opts.Flags.TimeoutSet && opts.Flags.Timeout <= 0) {
			timeout = rem
		}
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("%w: %w", ErrClusterTimeout, context.DeadlineExceeded)
	}

	requestID := idgen.NewID()
	c.nodeMu.Lock()
	missing := make(map[string]struct{}, len(c.nodes))
	for uid := range c.nodes {
		missing[uid] = struct{}{}
	}
	peers := len(missing)
	if peers == 0 {
		c.nodeMu.Unlock()
		return localSockets, nil
	}
	req := &remoteFetchRequest{
		kind:        MsgFetchSockets,
		missingUIDs: missing,
		totalPeers:  peers,
		responses:   append([]*RemoteSocket(nil), localSockets...),
		flags:       opts.Flags,
		doneCh:      make(chan struct{}),
	}
	c.customReqs[requestID] = req
	c.nodeMu.Unlock()

	pubCtx, pubCancel := c.opContext()
	_, pubErr := c.DoPublish(pubCtx, ClusterMessage{
		Type:      MsgFetchSockets,
		UID:       c.uid,
		NSP:       c.nspName(),
		Opts:      ToWireBroadcastOptions(opts),
		RequestID: requestID,
	})
	pubCancel()
	if pubErr != nil {
		c.snapshotFetchSockets(req, requestID)
		return localSockets, pubErr
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-req.doneCh:
		res, _ := c.snapshotFetchSockets(req, requestID)
		return res, nil
	case <-ctx.Done():
		res, _ := c.snapshotFetchSockets(req, requestID)
		return res, ctx.Err()
	case <-c.baseContext().Done():
		res, _ := c.snapshotFetchSockets(req, requestID)
		return res, ErrSocketClosed
	case <-timer.C:
		res, remaining := c.snapshotFetchSockets(req, requestID)
		if remaining == 0 {
			return res, nil
		}
		return nil, fmt.Errorf("%w: missing %d of %d responses", ErrClusterTimeout, remaining, peers)
	}
}

// ServerSideEmitWithAck sends a server-to-server event to all OTHER live peer nodes
// and collects one acknowledgement per peer node.
func (c *ClusterAdapterWithHeartbeat) ServerSideEmitWithAck(ctx context.Context, event string, args []any) ([]AckResult, error) {
	if IsReservedServerSideEvent(event) {
		return nil, ErrReservedEvent
	}
	if c.bus == nil {
		return nil, ErrUnsupported
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return []AckResult{}, fmt.Errorf("%w: %w", ErrAckTimeout, context.DeadlineExceeded)
		}
		return []AckResult{}, err
	}

	timeout := c.hbOpts.RequestTimeout
	if dl, ok := ctx.Deadline(); ok {
		timeout = time.Until(dl)
		if timeout <= 0 {
			return []AckResult{}, fmt.Errorf("%w: %w", ErrAckTimeout, context.DeadlineExceeded)
		}
	}

	rawArgs, bins, err := encodeServerSideArgs(event, args, c.parserConfig())
	if err != nil {
		return nil, err
	}

	requestID := idgen.NewID()
	c.nodeMu.Lock()
	missing := make(map[string]struct{}, len(c.nodes))
	for uid := range c.nodes {
		missing[uid] = struct{}{}
	}
	peers := len(missing)
	if peers == 0 {
		c.nodeMu.Unlock()
		return []AckResult{}, nil
	}
	req := &remoteFetchRequest{
		kind:        MsgServerSideEmit,
		missingUIDs: missing,
		totalPeers:  peers,
		ackResults:  make([]AckResult, 0, peers),
		doneCh:      make(chan struct{}),
	}
	c.customReqs[requestID] = req
	c.nodeMu.Unlock()

	pubCtx, pubCancel := c.opContext()
	_, pubErr := c.DoPublish(pubCtx, ClusterMessage{
		Type:        MsgServerSideEmit,
		UID:         c.uid,
		NSP:         c.nspName(),
		ServerEvent: event,
		ServerArgs:  rawArgs,
		ServerBins:  bins,
		RequestID:   requestID,
	})
	pubCancel()
	if pubErr != nil {
		c.snapshotServerSideAcks(req, requestID)
		return nil, pubErr
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-req.doneCh:
		acks, _ := c.snapshotServerSideAcks(req, requestID)
		return acks, nil
	case <-ctx.Done():
		acks, _ := c.snapshotServerSideAcks(req, requestID)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return acks, fmt.Errorf("%w: %w", ErrAckTimeout, context.DeadlineExceeded)
		}
		return acks, ctx.Err()
	case <-c.baseContext().Done():
		acks, _ := c.snapshotServerSideAcks(req, requestID)
		return acks, ErrSocketClosed
	case <-timer.C:
		acks, remaining := c.snapshotServerSideAcks(req, requestID)
		if remaining == 0 {
			return acks, nil
		}
		return acks, fmt.Errorf("%w: missing %d responses", ErrAckTimeout, remaining)
	}
}

// OnMessage handles heartbeats, node departure, and all cluster messages.
func (c *ClusterAdapterWithHeartbeat) OnMessage(msg ClusterMessage) {
	if msg.UID == c.uid {
		return
	}
	nsp := c.namespace()
	if nsp == nil || NormalizeNamespace(msg.NSP) != nsp.Name() {
		return
	}
	if c.ClusterAdapter.isClosed() {
		return
	}

	if msg.UID != "" && msg.UID != EmitterUID {
		if msg.Type == MsgAdapterClose {
			c.removeNode(msg.UID, false)
			return
		}
		c.nodeMu.Lock()
		c.nodes[msg.UID] = time.Now()
		c.nodeMu.Unlock()
	}

	switch msg.Type {
	case MsgInitialHeartbeat:
		// Reply with HEARTBEAT asynchronously (tracked by hbWG) to prevent re-entrancy on custom synchronous buses.
		nspName := nsp.Name()
		c.spawnHBTask(func() {
			pubCtx, cancel := c.opContext()
			defer cancel()
			_, _ = c.DoPublish(pubCtx, ClusterMessage{
				Type: MsgHeartbeat,
				UID:  c.uid,
				NSP:  nspName,
			})
		})
	case MsgHeartbeat:
		// Peer liveness already updated above.
	default:
		c.ClusterAdapter.OnMessage(msg)
	}
}

// OnResponse routes targeted cluster responses to pending requests and broadcast-ack listeners.
func (c *ClusterAdapterWithHeartbeat) OnResponse(resp ClusterResponse) {
	if c.ClusterAdapter.isClosed() {
		return
	}
	if resp.TargetUID != "" && resp.TargetUID != c.uid {
		return
	}
	nsp := c.namespace()
	if nsp == nil || NormalizeNamespace(resp.NSP) != nsp.Name() {
		return
	}
	maxDepth := c.parserConfig().MaxBinaryDepth
	if maxDepth <= 0 {
		maxDepth = DefaultMaxBinaryDepth
	}

	switch resp.Type {
	case MsgBroadcastClientCount, MsgBroadcastAck:
		c.nodeMu.RLock()
		ar, ok := c.ackBroadcasts[resp.RequestID]
		c.nodeMu.RUnlock()

		// Forward response to the registered callbacks for BroadcastWithAckEx.
		if ok {
			c.dispatchAckResponse(resp, maxDepth, ar)
		}
		return

	case MsgFetchSocketsResponse:
		if resp.UID == "" || resp.UID == c.uid {
			return
		}
		c.nodeMu.Lock()
		req, ok := c.customReqs[resp.RequestID]
		if !ok || req.done {
			c.nodeMu.Unlock()
			return
		}
		if _, expected := req.missingUIDs[resp.UID]; !expected {
			c.nodeMu.Unlock()
			return
		}
		hasT := req.flags.TimeoutSet || req.flags.Timeout > 0
		for _, snap := range resp.Sockets {
			hs := snap.Handshake
			if hs.Headers == nil {
				hs.Headers = make(map[string][]string)
			}
			if hs.Query == nil {
				hs.Query = make(map[string][]string)
			}
			if len(hs.Auth) == 0 {
				hs.Auth = []byte("{}")
			}
			rooms := append([]string(nil), snap.Rooms...)
			targetOp := newBroadcastOperator(nsp, BroadcastOptions{Rooms: []string{snap.ID}})
			if req.flags.Volatile {
				targetOp = targetOp.Volatile()
			}
			if req.flags.Compress != nil {
				targetOp = targetOp.Compress(*req.flags.Compress)
			}
			if req.flags.Local {
				targetOp = targetOp.Local()
			}
			if hasT {
				targetOp = targetOp.Timeout(req.flags.Timeout)
			}
			req.responses = append(req.responses, &RemoteSocket{
				id:         snap.ID,
				handshake:  hs,
				rooms:      rooms,
				data:       cloneAnyMap(snap.Data),
				target:     targetOp,
				timeout:    req.flags.Timeout,
				hasTimeout: hasT,
			})
		}
		delete(req.missingUIDs, resp.UID)
		if len(req.missingUIDs) == 0 {
			req.done = true
			close(req.doneCh)
			delete(c.customReqs, resp.RequestID)
		}
		c.nodeMu.Unlock()

	case MsgServerSideEmitReply:
		if resp.UID == "" || resp.UID == c.uid {
			return
		}
		c.nodeMu.Lock()
		req, ok := c.customReqs[resp.RequestID]
		if !ok || req.done {
			c.nodeMu.Unlock()
			return
		}
		if _, expected := req.missingUIDs[resp.UID]; !expected {
			c.nodeMu.Unlock()
			return
		}
		if resp.Ack != nil {
			ackRes := cloneClusterResponse(resp).Ack
			ackRes.maxDepth = maxDepth
			req.ackResults = append(req.ackResults, *ackRes)
		} else {
			req.ackResults = append(req.ackResults, AckResult{maxDepth: maxDepth})
		}
		delete(req.missingUIDs, resp.UID)
		if len(req.missingUIDs) == 0 {
			req.done = true
			close(req.doneCh)
			delete(c.customReqs, resp.RequestID)
		}
		c.nodeMu.Unlock()
	}
}

func (c *ClusterAdapterWithHeartbeat) dispatchAckResponse(
	resp ClusterResponse,
	maxDepth int,
	ar *pendingAckBroadcast,
) {
	if ar == nil {
		return
	}
	if resp.UID == "" || resp.UID == c.uid {
		return
	}
	c.nodeMu.RLock()
	cb, exists := c.ackCallbacks[resp.RequestID]
	_, isMember := ar.pendingPeers[resp.UID]
	c.nodeMu.RUnlock()
	if !exists || cb == nil || !isMember {
		return
	}
	switch resp.Type {
	case MsgBroadcastClientCount:
		if cb.onPeerReported != nil {
			cb.onPeerReported(resp.UID, resp.ClientCount)
		}
		if cb.onClientCount != nil {
			cb.onClientCount(resp.ClientCount)
		}
	case MsgBroadcastAck:
		if cb.onPeerAck != nil {
			cb.onPeerAck(resp.UID)
		}
		if cb.onAck != nil && resp.Ack != nil {
			ackRes := *cloneClusterResponse(resp).Ack
			ackRes.maxDepth = maxDepth
			cb.onAck(ackRes)
		}
	}
}

type ackBroadcastCallbacks struct {
	onClientCount  func(count int)
	onAck          func(res AckResult)
	onPeerReported func(uid string, clientCount int)
	onPeerAck      func(uid string)
}

func (c *ClusterAdapterWithHeartbeat) snapshotFetchSockets(req *remoteFetchRequest, requestID string) ([]*RemoteSocket, int) {
	c.nodeMu.Lock()
	defer c.nodeMu.Unlock()
	delete(c.customReqs, requestID)
	out := append([]*RemoteSocket(nil), req.responses...)
	rem := len(req.missingUIDs)
	return out, rem
}

func (c *ClusterAdapterWithHeartbeat) snapshotServerSideAcks(req *remoteFetchRequest, requestID string) ([]AckResult, int) {
	c.nodeMu.Lock()
	defer c.nodeMu.Unlock()
	delete(c.customReqs, requestID)
	out := append([]AckResult(nil), req.ackResults...)
	rem := len(req.missingUIDs)
	return out, rem
}

func (c *ClusterAdapterWithHeartbeat) deleteCustomReq(requestID string) int {
	c.nodeMu.Lock()
	defer c.nodeMu.Unlock()
	req, ok := c.customReqs[requestID]
	if !ok {
		return 0
	}
	rem := len(req.missingUIDs)
	delete(c.customReqs, requestID)
	return rem
}

func (c *ClusterAdapterWithHeartbeat) evictNodeIfStillExpired(uid string, now time.Time, timeout time.Duration) {
	if uid == "" || uid == c.uid {
		return
	}
	var triggerServerGone []func(goneUID string, evicted bool)

	c.nodeMu.Lock()
	lastSeen, exists := c.nodes[uid]
	if !exists || now.Sub(lastSeen) <= timeout {
		c.nodeMu.Unlock()
		return
	}
	delete(c.nodes, uid)

	for reqID, req := range c.customReqs {
		if req.done {
			continue
		}
		if _, exists := req.missingUIDs[uid]; exists {
			delete(req.missingUIDs, uid)
			if len(req.missingUIDs) == 0 {
				req.done = true
				close(req.doneCh)
				delete(c.customReqs, reqID)
			}
		}
	}

	for _, ar := range c.ackBroadcasts {
		if ar.completed {
			continue
		}
		if _, wasPending := ar.pendingPeers[uid]; wasPending {
			delete(ar.pendingPeers, uid)
			if ar.onServerGone != nil {
				triggerServerGone = append(triggerServerGone, ar.onServerGone)
			}
			if len(ar.pendingPeers) == 0 {
				ar.completed = true
			}
		}
	}
	c.nodeMu.Unlock()

	for _, fn := range triggerServerGone {
		fn(uid, true)
	}
}

func (c *ClusterAdapterWithHeartbeat) removeNode(uid string, evicted bool) {
	if uid == "" || uid == c.uid {
		return
	}

	var triggerServerGone []func(goneUID string, evicted bool)

	c.nodeMu.Lock()
	delete(c.nodes, uid)

	for reqID, req := range c.customReqs {
		if req.done {
			continue
		}
		if _, exists := req.missingUIDs[uid]; exists {
			delete(req.missingUIDs, uid)
			if len(req.missingUIDs) == 0 {
				req.done = true
				close(req.doneCh)
				delete(c.customReqs, reqID)
			}
		}
	}

	for _, ar := range c.ackBroadcasts {
		if ar.completed {
			continue
		}
		if _, wasPending := ar.pendingPeers[uid]; wasPending {
			delete(ar.pendingPeers, uid)
			if ar.onServerGone != nil {
				triggerServerGone = append(triggerServerGone, ar.onServerGone)
			}
			if len(ar.pendingPeers) == 0 {
				ar.completed = true
			}
		}
	}
	c.nodeMu.Unlock()

	for _, fn := range triggerServerGone {
		fn(uid, evicted)
	}
}

func packetOffsetDigest(pkt EncodedPacket) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(pkt.Header))
	for _, b := range pkt.Binaries {
		_, _ = h.Write(b)
	}
	v := h.Sum64()
	var buf [8]byte
	for i := len(buf) - 1; i >= 0; i-- {
		buf[i] = yeastAlphabet[v&63]
		v >>= 6
	}
	return string(buf[:])
}
