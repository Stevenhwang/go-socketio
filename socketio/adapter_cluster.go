package socketio

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Direct translation of socket.io/packages/socket.io-adapter/lib/cluster-adapter.ts
// (ClusterAdapter + ClusterAdapterWithHeartbeat).

// ErrClusterClosed is returned when an operation is invoked on a closed cluster adapter.
var ErrClusterClosed = errors.New("socketio: cluster adapter closed")

// ErrClusterTimeout is returned when a cluster RPC (FetchSockets / ServerSideEmit) times out.
var ErrClusterTimeout = errors.New("socketio: cluster request timed out")

// SessionStore persists Connection State Recovery sessions and packets across cluster nodes (e.g. Redis).
type SessionStore interface {
	PersistSession(ctx context.Context, nsp string, session SessionToPersist) error
	RecordPacket(ctx context.Context, nsp string, offset Offset, data []any, opts BroadcastOptions, ttl time.Duration) error
	RestoreSession(ctx context.Context, nsp string, pid PrivateSessionID, offset Offset) (*Session, error)
}

type clusterAckRequest struct {
	clientCountCallback func(int)
	ack                 func([]any)
	timer               *time.Timer
	abortCh             chan struct{}
}

type customClusterRequest struct {
	typ         MessageType
	resolveSock func(sockets []SocketDetails, err error)
	resolveSSE  func(responses []any, err error)
	timer       *time.Timer
	missingUIDs map[ServerID]struct{}
	responses   []any
}

// ClusterAdapterWithHeartbeat translates official ClusterAdapter & ClusterAdapterWithHeartbeat
// (socket.io-adapter/lib/cluster-adapter.ts:179-1017).
type ClusterAdapterWithHeartbeat struct {
	*SessionAwareAdapter

	uid             ServerID
	bus             ClusterBus
	opts            ClusterAdapterOptions
	recoveryEnabled bool
	recoveryMaxDur  time.Duration
	sessionStore    SessionStore

	busMu       sync.RWMutex
	unsubscribe func()
	closed      atomic.Bool

	reqMu          sync.Mutex
	ackRequests    map[string]*clusterAckRequest
	customRequests map[string]*customClusterRequest

	lifeMu sync.Mutex

	hbMu           sync.Mutex
	nodesMap       map[ServerID]time.Time
	heartbeatTimer *time.Timer
	cleanupTicker  *time.Ticker
	stopCleanupCh  chan struct{}
}

// NewClusterAdapterWithHeartbeat creates a cluster adapter bound to nsp and bus
// (matching official ClusterAdapterWithHeartbeat constructor, cluster-adapter.ts:752-771).
func NewClusterAdapterWithHeartbeat(
	nsp *Namespace,
	bus ClusterBus,
	opts ClusterAdapterOptions,
	sessionStore SessionStore,
) *ClusterAdapterWithHeartbeat {
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = defaultHeartbeatInterval
	}
	if opts.HeartbeatTimeout <= 0 {
		opts.HeartbeatTimeout = defaultHeartbeatTimeout
	}
	if opts.Timeout <= 0 {
		opts.Timeout = defaultClusterTimeout
	}

	var recEnabled bool
	var recMaxDur = defaultRecoveryMaxDuration
	if nsp != nil && nsp.server != nil && nsp.server.cfg.ConnectionStateRecovery.Enabled {
		recEnabled = true
		d := nsp.server.cfg.ConnectionStateRecovery.MaxDisconnectionDuration
		if d > 0 {
			recMaxDur = d
		} else if d < 0 {
			recMaxDur = 0
		}
	}

	return &ClusterAdapterWithHeartbeat{
		SessionAwareAdapter: NewSessionAwareAdapter(nsp, recMaxDur),
		uid:                 randomClusterID(),
		bus:                 bus,
		opts:                opts,
		recoveryEnabled:     recEnabled,
		recoveryMaxDur:      recMaxDur,
		sessionStore:        sessionStore,
		ackRequests:         make(map[string]*clusterAckRequest),
		customRequests:      make(map[string]*customClusterRequest),
		nodesMap:            make(map[ServerID]time.Time),
		stopCleanupCh:       make(chan struct{}),
	}
}

// NewClusterAdapterFactory returns an AdapterFactory creating ClusterAdapterWithHeartbeat instances.
func NewClusterAdapterFactory(bus ClusterBus, opts ClusterAdapterOptions) AdapterFactory {
	return func(nsp *Namespace) Adapter {
		return NewClusterAdapterWithHeartbeat(nsp, bus, opts, nil)
	}
}

// NewClusterAdapterFactoryWithSessionStore returns an AdapterFactory creating ClusterAdapterWithHeartbeat
// instances backed by an external SessionStore for cross-node Connection State Recovery.
func NewClusterAdapterFactoryWithSessionStore(bus ClusterBus, opts ClusterAdapterOptions, store SessionStore) AdapterFactory {
	return func(nsp *Namespace) Adapter {
		return NewClusterAdapterWithHeartbeat(nsp, bus, opts, store)
	}
}

// UID returns this node's unique cluster server ID.
func (a *ClusterAdapterWithHeartbeat) UID() ServerID { return a.uid }

// ServerID returns this node's unique cluster server ID (alias for UID).
func (a *ClusterAdapterWithHeartbeat) ServerID() ServerID { return a.uid }

// Init subscribes to the ClusterBus, starts heartbeat/eviction loops, and broadcasts INITIAL_HEARTBEAT
// (matching cluster-adapter.ts:773-777).
func (a *ClusterAdapterWithHeartbeat) Init() error {
	a.lifeMu.Lock()
	defer a.lifeMu.Unlock()

	if a.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}

	if a.unsubscribe != nil {
		return nil
	}

	onMsg := func(msg ClusterMessage, offset string) {
		a.onMessage(msg, offset)
	}
	onResp := func(resp ClusterResponse) {
		a.onResponse(resp)
	}

	var unsub func()
	var err error
	if nodeBus, ok := a.bus.(interface {
		SubscribeNode(uid ServerID, onMessage func(msg ClusterMessage, offset string), onResponse func(resp ClusterResponse)) (func(), error)
	}); ok {
		unsub, err = nodeBus.SubscribeNode(a.uid, onMsg, onResp)
	} else {
		unsub, err = a.bus.Subscribe(onMsg, onResp)
	}
	if err != nil {
		return err
	}

	if a.recoveryEnabled && a.sessionStore == nil {
		_ = a.SessionAwareAdapter.Init()
	}

	a.busMu.Lock()
	a.unsubscribe = unsub
	a.closed.Store(false)
	a.busMu.Unlock()

	a.hbMu.Lock()
	if a.cleanupTicker != nil {
		a.cleanupTicker.Stop()
	}
	if a.stopCleanupCh != nil {
		close(a.stopCleanupCh)
	}
	stopCh := make(chan struct{})
	a.stopCleanupCh = stopCh
	tk := time.NewTicker(time.Second)
	a.cleanupTicker = tk
	a.hbMu.Unlock()

	go a.evictionLoop(tk, stopCh)

	// Official cluster-adapter.ts:774-776: announce presence with INITIAL_HEARTBEAT.
	_, _ = a.publishAndReturnOffset(context.Background(), ClusterMessage{
		Type: MessageTypeInitialHeartbeat,
	})
	return nil
}

// Close publishes ADAPTER_CLOSE, stops all timers, unsubscribes from bus, and fails pending RPCs
// (matching cluster-adapter.ts:791-799).
func (a *ClusterAdapterWithHeartbeat) Close() error {
	a.lifeMu.Lock()
	defer a.lifeMu.Unlock()

	if !a.closed.CompareAndSwap(false, true) {
		return nil
	}

	a.busMu.Lock()
	unsub := a.unsubscribe
	a.unsubscribe = nil
	a.busMu.Unlock()

	if unsub != nil {
		// Publish ADAPTER_CLOSE directly before unsubscribing so peers immediately remove this node.
		if a.bus != nil {
			msg := ClusterMessage{
				UID:  a.uid,
				NSP:  a.nspName(),
				Type: MessageTypeAdapterClose,
			}
			_, _ = a.bus.Publish(context.Background(), msg)
		}
		unsub()
	}

	a.hbMu.Lock()
	if a.heartbeatTimer != nil {
		a.heartbeatTimer.Stop()
		a.heartbeatTimer = nil
	}
	if a.cleanupTicker != nil {
		a.cleanupTicker.Stop()
		a.cleanupTicker = nil
	}
	if a.stopCleanupCh != nil {
		close(a.stopCleanupCh)
		a.stopCleanupCh = nil
	}
	a.hbMu.Unlock()

	a.cancelAllPending(ErrClusterClosed)

	return a.SessionAwareAdapter.Close()
}

func (a *ClusterAdapterWithHeartbeat) evictionLoop(tk *time.Ticker, stopCh <-chan struct{}) {
	defer tk.Stop()
	for {
		select {
		case <-tk.C:
			now := time.Now()
			var expired []ServerID
			a.hbMu.Lock()
			for uid, lastSeen := range a.nodesMap {
				if now.Sub(lastSeen) > a.opts.HeartbeatTimeout {
					expired = append(expired, uid)
				}
			}
			a.hbMu.Unlock()
			for _, uid := range expired {
				a.removeNode(uid)
			}
		case <-stopCh:
			return
		}
	}
}

func (a *ClusterAdapterWithHeartbeat) scheduleHeartbeat() {
	a.hbMu.Lock()
	defer a.hbMu.Unlock()
	if a.closed.Load() {
		return
	}
	if a.heartbeatTimer != nil {
		a.heartbeatTimer.Reset(a.opts.HeartbeatInterval)
	} else {
		a.heartbeatTimer = time.AfterFunc(a.opts.HeartbeatInterval, func() {
			_, _ = a.publishAndReturnOffset(context.Background(), ClusterMessage{
				Type: MessageTypeHeartbeat,
			})
		})
	}
}

func (a *ClusterAdapterWithHeartbeat) nspName() string {
	if a.SessionAwareAdapter != nil && a.nsp != nil {
		if nsp, ok := a.nsp.(*Namespace); ok {
			if nsp != nil {
				return nsp.name
			}
			return "/"
		}
		if name := a.nsp.nspName(); name != "" {
			return name
		}
	}
	return "/"
}

// ServerCount translates official ClusterAdapterWithHeartbeat.serverCount (cluster-adapter.ts:828-830).
func (a *ClusterAdapterWithHeartbeat) ServerCount(ctx context.Context) (int, error) {
	a.hbMu.Lock()
	count := 1 + len(a.nodesMap)
	a.hbMu.Unlock()
	return count, nil
}

func (a *ClusterAdapterWithHeartbeat) rpcTimeout() time.Duration {
	if a.opts.Timeout > 0 {
		return a.opts.Timeout
	}
	return defaultClusterTimeout
}

func (a *ClusterAdapterWithHeartbeat) debugLog(msg string, args ...any) {
	if nsp := a.Namespace(); nsp != nil && nsp.server != nil && nsp.server.logger != nil {
		nsp.server.logger.Debug(msg, args...)
	}
}

// Broadcast translates official ClusterAdapter.broadcast (cluster-adapter.ts:427-474).
func (a *ClusterAdapterWithHeartbeat) Broadcast(packet *Packet, opts BroadcastOptions) error {
	if packet == nil {
		return nil
	}
	if a.closed.Load() {
		return ErrClusterClosed
	}
	pktCopy := *packet
	onlyLocal := opts.Flags.Local
	var offset string

	if !onlyLocal {
		// When CSR is enabled, pre-generate a shared fallback offset BEFORE publishing so PubSub buses
		// (whose Publish returns "") still deliver the exact same offset to every node in the cluster.
		var localOffset string
		if a.recoveryEnabled && pktCopy.Type == PacketEvent && pktCopy.ID == nil && !opts.Flags.Volatile {
			if _, ok := toEventArgsSlice(pktCopy.Data); ok {
				localOffset = nextOffsetFallback()
			}
		}
		wireData, err := MarshalValue(BroadcastMessageData{
			Opts:   encodeOptions(opts),
			Packet: new(toWirePacket(pktCopy)),
			Offset: localOffset,
		})
		if err != nil {
			return err
		}
		pubOffset, pubErr := a.publishAndReturnOffset(context.Background(), ClusterMessage{
			Type: MessageTypeBroadcast,
			Data: wireData,
		})
		if pubErr != nil {
			return pubErr
		}
		if pubOffset != "" {
			offset = pubOffset
		} else if localOffset != "" {
			offset = localOffset
		}
	}

	// Official cluster-adapter.ts:427-446: when flags.Local is set, skip addOffsetIfNecessary.
	if a.recoveryEnabled && !onlyLocal {
		return a.applyOffsetAndBroadcast(&pktCopy, opts, offset)
	}
	return a.broadcastDirect(&pktCopy, opts)
}

func (a *ClusterAdapterWithHeartbeat) applyOffsetAndBroadcast(packet *Packet, opts BroadcastOptions, offset Offset) error {
	if packet == nil {
		return nil
	}
	isEventPacket := packet.Type == PacketEvent
	withoutAck := packet.ID == nil
	notVolatile := !opts.Flags.Volatile
	if isEventPacket && withoutAck && notVolatile {
		dataSlice, ok := toEventArgsSlice(packet.Data)
		if ok {
			if offset == "" {
				offset = nextOffsetFallback()
			}
			dataWithOffset := append(append([]any(nil), dataSlice...), offset)
			pktCopy := *packet
			pktCopy.Data = dataWithOffset
			a.recordPacket(offset, dataWithOffset, opts)
			return a.broadcastDirect(&pktCopy, opts)
		}
	}
	return a.broadcastDirect(packet, opts)
}

func (a *ClusterAdapterWithHeartbeat) recordPacket(offset Offset, data []any, opts BroadcastOptions) {
	if a.sessionStore != nil {
		if err := a.sessionStore.RecordPacket(context.Background(), a.nspName(), offset, data, opts, a.recoveryMaxDur); err != nil {
			a.debugLog("socketio cluster sessionStore RecordPacket failed", "uid", a.uid, "nsp", a.nspName(), "offset", offset, "err", err)
		}
		return
	}
	a.RecordPacketWithOffset(offset, data, opts)
}

// ttlAwareSessionStore is an optional extension implemented by external SessionStore backends
// (such as redisbus.RedisSessionStore) so Connection State Recovery enforces the server's
// RecoveryConfig.MaxDisconnectionDuration in addition to any explicitly configured store TTL.
type ttlAwareSessionStore interface {
	PersistSessionWithTTL(ctx context.Context, nsp string, session SessionToPersist, ttl time.Duration) error
	RestoreSessionWithTTL(ctx context.Context, nsp string, pid PrivateSessionID, offset Offset, maxDur time.Duration) (*Session, error)
}

// PersistSession stores session in external SessionStore when configured, else local SessionAwareAdapter.
func (a *ClusterAdapterWithHeartbeat) PersistSession(session SessionToPersist) error {
	if !a.recoveryEnabled {
		return nil
	}
	if a.sessionStore != nil {
		if store, ok := a.sessionStore.(ttlAwareSessionStore); ok {
			return store.PersistSessionWithTTL(context.Background(), a.nspName(), session, a.recoveryMaxDur)
		}
		return a.sessionStore.PersistSession(context.Background(), a.nspName(), session)
	}
	return a.SessionAwareAdapter.PersistSession(session)
}

// RestoreSession restores session from external SessionStore when configured, else local SessionAwareAdapter.
func (a *ClusterAdapterWithHeartbeat) RestoreSession(ctx context.Context, pid PrivateSessionID, offset string) (*Session, error) {
	if !a.recoveryEnabled {
		return nil, nil
	}
	if a.sessionStore != nil {
		if store, ok := a.sessionStore.(ttlAwareSessionStore); ok {
			return store.RestoreSessionWithTTL(ctx, a.nspName(), pid, offset, a.recoveryMaxDur)
		}
		return a.sessionStore.RestoreSession(ctx, a.nspName(), pid, offset)
	}
	return a.SessionAwareAdapter.RestoreSession(ctx, pid, offset)
}

// recordLocalBroadcast delivers a single-socket emit locally and records it for CSR
// (local SessionAwareAdapter or external SessionStore) without publishing a unicast ClusterMessage
// across the cluster bus.
func (a *ClusterAdapterWithHeartbeat) recordLocalBroadcast(packet *Packet, opts BroadcastOptions) error {
	if packet == nil {
		return nil
	}
	if a.closed.Load() {
		return ErrClusterClosed
	}
	if a.recoveryEnabled {
		return a.applyOffsetAndBroadcast(packet, opts, "")
	}
	return a.broadcastDirect(packet, opts)
}

// BroadcastWithAck translates official ClusterAdapter.broadcastWithAck (cluster-adapter.ts:476-508).
func (a *ClusterAdapterWithHeartbeat) BroadcastWithAck(
	packet *Packet,
	opts BroadcastOptions,
	clientCountCallback func(int),
	ack func([]any),
) error {
	_, _, err := a.broadcastWithAckCancelable(packet, opts, clientCountCallback, ack)
	return err
}

// broadcastWithAckCancelable implements broadcastWithAckCancelable so BroadcastOperator.EmitWithAck
// cleans up pending ackRequests immediately upon completion/cancellation, unblocks promptly if the
// adapter closes, and never prematurely drops ack requests after 5s when no explicit timeout was set.
func (a *ClusterAdapterWithHeartbeat) broadcastWithAckCancelable(
	packet *Packet,
	opts BroadcastOptions,
	clientCountCallback func(int),
	ack func([]any),
) (func(), <-chan struct{}, error) {
	if packet == nil {
		if clientCountCallback != nil {
			clientCountCallback(0)
		}
		return nil, nil, nil
	}
	if a.closed.Load() {
		return nil, nil, ErrClusterClosed
	}
	onlyLocal := opts.Flags.Local
	var cancel func()
	var abortCh chan struct{}
	if !onlyLocal {
		requestID := randomClusterID()
		abortCh = make(chan struct{})
		entry := &clusterAckRequest{
			clientCountCallback: clientCountCallback,
			ack:                 ack,
			abortCh:             abortCh,
		}
		if opts.Flags.Timeout != nil && *opts.Flags.Timeout > 0 {
			timeout := *opts.Flags.Timeout
			entry.timer = time.AfterFunc(timeout, func() {
				a.reqMu.Lock()
				delete(a.ackRequests, requestID)
				a.reqMu.Unlock()
			})
		}
		a.reqMu.Lock()
		a.ackRequests[requestID] = entry
		a.reqMu.Unlock()

		cancel = func() {
			a.reqMu.Lock()
			if e, ok := a.ackRequests[requestID]; ok {
				if e.timer != nil {
					e.timer.Stop()
				}
				delete(a.ackRequests, requestID)
			}
			a.reqMu.Unlock()
		}

		wireData, err := MarshalValue(BroadcastMessageData{
			Opts:      encodeOptions(opts),
			Packet:    new(toWirePacket(*packet)),
			RequestID: requestID,
		})
		if err != nil {
			cancel()
			return nil, nil, err
		}
		if _, err := a.publishAndReturnOffset(context.Background(), ClusterMessage{
			Type: MessageTypeBroadcast,
			Data: wireData,
		}); err != nil {
			cancel()
			return nil, nil, err
		}
	}

	err := a.SessionAwareAdapter.BroadcastWithAck(packet, opts, clientCountCallback, ack)
	if err != nil && cancel != nil {
		cancel()
		return nil, nil, err
	}
	return cancel, abortCh, err
}

// AddSockets translates official ClusterAdapter.addSockets (cluster-adapter.ts:510-528).
func (a *ClusterAdapterWithHeartbeat) AddSockets(opts BroadcastOptions, rooms []Room) error {
	if a.closed.Load() {
		return ErrClusterClosed
	}
	if !opts.Flags.Local {
		wireData, err := MarshalValue(RoomMutationMessageData{
			Opts:  encodeOptions(opts),
			Rooms: rooms,
		})
		if err != nil {
			return err
		}
		if _, err := a.publishAndReturnOffset(context.Background(), ClusterMessage{
			Type: MessageTypeSocketsJoin,
			Data: wireData,
		}); err != nil {
			return err
		}
	}
	return a.SessionAwareAdapter.AddSockets(opts, rooms)
}

// DelSockets translates official ClusterAdapter.delSockets (cluster-adapter.ts:530-548).
func (a *ClusterAdapterWithHeartbeat) DelSockets(opts BroadcastOptions, rooms []Room) error {
	if a.closed.Load() {
		return ErrClusterClosed
	}
	if !opts.Flags.Local {
		wireData, err := MarshalValue(RoomMutationMessageData{
			Opts:  encodeOptions(opts),
			Rooms: rooms,
		})
		if err != nil {
			return err
		}
		if _, err := a.publishAndReturnOffset(context.Background(), ClusterMessage{
			Type: MessageTypeSocketsLeave,
			Data: wireData,
		}); err != nil {
			return err
		}
	}
	return a.SessionAwareAdapter.DelSockets(opts, rooms)
}

// DisconnectSockets translates official ClusterAdapter.disconnectSockets (cluster-adapter.ts:550-568).
func (a *ClusterAdapterWithHeartbeat) DisconnectSockets(opts BroadcastOptions, closeConn bool) error {
	if a.closed.Load() {
		return ErrClusterClosed
	}
	if !opts.Flags.Local {
		wireData, err := MarshalValue(RoomMutationMessageData{
			Opts:  encodeOptions(opts),
			Close: closeConn,
		})
		if err != nil {
			return err
		}
		if _, err := a.publishAndReturnOffset(context.Background(), ClusterMessage{
			Type: MessageTypeDisconnectSockets,
			Data: wireData,
		}); err != nil {
			return err
		}
	}
	return a.SessionAwareAdapter.DisconnectSockets(opts, closeConn)
}

// FetchSockets translates official ClusterAdapterWithHeartbeat.fetchSockets (cluster-adapter.ts:896-945).
func (a *ClusterAdapterWithHeartbeat) FetchSockets(opts BroadcastOptions) ([]SocketDetails, error) {
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	localOpts := BroadcastOptions{
		Rooms:  opts.Rooms,
		Except: opts.Except,
		Flags:  BroadcastFlags{Local: true},
	}
	localSockets, err := a.SessionAwareAdapter.FetchSockets(localOpts)
	if err != nil {
		return nil, err
	}
	if opts.Flags.Local {
		return localSockets, nil
	}
	if a.closed.Load() {
		return nil, ErrClusterClosed
	}

	a.hbMu.Lock()
	missing := make(map[ServerID]struct{}, len(a.nodesMap))
	for uid := range a.nodesMap {
		missing[uid] = struct{}{}
	}
	a.hbMu.Unlock()

	if len(missing) == 0 {
		return localSockets, nil
	}

	timeout := a.rpcTimeout()
	if opts.Flags.Timeout != nil {
		timeout = max(0, *opts.Flags.Timeout)
	}

	requestID := randomClusterID()
	resCh := make(chan struct {
		sockets []SocketDetails
		err     error
	}, 1)

	req := &customClusterRequest{
		typ: MessageTypeFetchSockets,
		resolveSock: func(s []SocketDetails, e error) {
			resCh <- struct {
				sockets []SocketDetails
				err     error
			}{s, e}
		},
		missingUIDs: missing,
		responses:   make([]any, 0, len(localSockets)),
	}
	for _, d := range localSockets {
		req.responses = append(req.responses, d)
	}

	req.timer = time.AfterFunc(timeout, func() {
		a.reqMu.Lock()
		stored, ok := a.customRequests[requestID]
		if ok {
			delete(a.customRequests, requestID)
		}
		a.reqMu.Unlock()
		if ok && stored.resolveSock != nil {
			out := detailsFromAnySlice(stored.responses)
			stored.resolveSock(out, ErrClusterTimeout)
		}
	})

	a.reqMu.Lock()
	a.customRequests[requestID] = req
	a.reqMu.Unlock()

	wireData, err := MarshalValue(FetchSocketsMessageData{
		Opts:      encodeOptions(opts),
		RequestID: requestID,
	})
	if err != nil {
		a.reqMu.Lock()
		if r, ok := a.customRequests[requestID]; ok {
			if r.timer != nil {
				r.timer.Stop()
			}
			delete(a.customRequests, requestID)
		}
		a.reqMu.Unlock()
		return nil, err
	}
	_, pubErr := a.publishAndReturnOffset(context.Background(), ClusterMessage{
		Type: MessageTypeFetchSockets,
		Data: wireData,
	})
	if pubErr != nil {
		a.reqMu.Lock()
		if r, ok := a.customRequests[requestID]; ok {
			if r.timer != nil {
				r.timer.Stop()
			}
			delete(a.customRequests, requestID)
		}
		a.reqMu.Unlock()
		return nil, pubErr
	}

	select {
	case res := <-resCh:
		return res.sockets, res.err
	case <-ctx.Done():
		a.reqMu.Lock()
		stored, ok := a.customRequests[requestID]
		if ok {
			if stored.timer != nil {
				stored.timer.Stop()
			}
			delete(a.customRequests, requestID)
		}
		var partial []SocketDetails
		if ok {
			partial = detailsFromAnySlice(stored.responses)
		}
		a.reqMu.Unlock()
		return partial, ctx.Err()
	}
}

// ServerSideEmit translates official ClusterAdapterWithHeartbeat.serverSideEmit (cluster-adapter.ts:838-894).
func (a *ClusterAdapterWithHeartbeat) ServerSideEmit(packet []any) error {
	if len(packet) == 0 {
		return nil
	}
	if a.closed.Load() {
		return ErrClusterClosed
	}
	var ackFn AckFunc
	payload := packet
	if isAckFuncArg(packet[len(packet)-1]) {
		ackFn = packet[len(packet)-1].(AckFunc)
		payload = packet[:len(packet)-1]
	} else if _, ok := packet[len(packet)-1].(AckFunc); ok {
		// Strip typed-nil AckFunc(nil) so MarshalValue does not fail.
		payload = packet[:len(packet)-1]
	}
	if ackFn != nil {
		go func() {
			resps, err := a.ServerSideEmitWithAck(context.Background(), a.rpcTimeout(), payload)
			if err != nil {
				ackFn(append(resps, err)...)
				return
			}
			if len(resps) > 0 {
				ackFn(resps...)
			} else {
				ackFn()
			}
		}()
		return nil
	}

	wireData, err := MarshalValue(ServerSideEmitMessageData{
		Packet: payload,
	})
	if err != nil {
		return err
	}
	_, err = a.publishAndReturnOffset(context.Background(), ClusterMessage{
		Type: MessageTypeServerSideEmit,
		Data: wireData,
	})
	return err
}

// ServerSideEmitWithAck sends a server-side event to all other nodes in the cluster and collects their ACK responses
// (matching cluster-adapter.ts:850-894).
func (a *ClusterAdapterWithHeartbeat) ServerSideEmitWithAck(ctx context.Context, timeout time.Duration, packet []any) ([]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.closed.Load() {
		return nil, ErrClusterClosed
	}
	a.hbMu.Lock()
	missing := make(map[ServerID]struct{}, len(a.nodesMap))
	for uid := range a.nodesMap {
		missing[uid] = struct{}{}
	}
	a.hbMu.Unlock()

	if len(missing) == 0 {
		return []any{}, nil
	}

	if timeout <= 0 {
		timeout = a.rpcTimeout()
	}
	requestID := randomClusterID()
	resCh := make(chan struct {
		responses []any
		err       error
	}, 1)

	req := &customClusterRequest{
		typ: MessageTypeServerSideEmit,
		resolveSSE: func(r []any, e error) {
			resCh <- struct {
				responses []any
				err       error
			}{r, e}
		},
		missingUIDs: missing,
		responses:   make([]any, 0, len(missing)),
	}
	req.timer = time.AfterFunc(timeout, func() {
		a.reqMu.Lock()
		stored, ok := a.customRequests[requestID]
		if ok {
			delete(a.customRequests, requestID)
		}
		a.reqMu.Unlock()
		if ok && stored.resolveSSE != nil {
			out := append([]any(nil), stored.responses...)
			stored.resolveSSE(out, ErrClusterTimeout)
		}
	})

	a.reqMu.Lock()
	a.customRequests[requestID] = req
	a.reqMu.Unlock()

	wireData, err := MarshalValue(ServerSideEmitMessageData{
		RequestID: requestID,
		Packet:    packet,
	})
	if err != nil {
		a.reqMu.Lock()
		if r, ok := a.customRequests[requestID]; ok {
			if r.timer != nil {
				r.timer.Stop()
			}
			delete(a.customRequests, requestID)
		}
		a.reqMu.Unlock()
		return nil, err
	}
	if _, err := a.publishAndReturnOffset(ctx, ClusterMessage{
		Type: MessageTypeServerSideEmit,
		Data: wireData,
	}); err != nil {
		a.reqMu.Lock()
		if r, ok := a.customRequests[requestID]; ok {
			if r.timer != nil {
				r.timer.Stop()
			}
			delete(a.customRequests, requestID)
		}
		a.reqMu.Unlock()
		return nil, err
	}

	select {
	case res := <-resCh:
		return res.responses, res.err
	case <-ctx.Done():
		a.reqMu.Lock()
		stored, ok := a.customRequests[requestID]
		if ok {
			if stored.timer != nil {
				stored.timer.Stop()
			}
			delete(a.customRequests, requestID)
		}
		var partial []any
		if ok {
			partial = append([]any(nil), stored.responses...)
		}
		a.reqMu.Unlock()
		return partial, ctx.Err()
	}
}

// onMessage translates official ClusterAdapterWithHeartbeat.onMessage & ClusterAdapter.onMessage
// (cluster-adapter.ts:197-352, 801-826).
func (a *ClusterAdapterWithHeartbeat) onMessage(message ClusterMessage, offset string) {
	if message.UID == a.uid {
		return
	}
	// Filter by namespace BEFORE tracking nodesMap / heartbeats / ADAPTER_CLOSE so a node's "/" adapter
	// never pollutes another node's "/chat" adapter nodesMap (which would inflate ServerCount and hang RPCs).
	if message.NSP != "" && message.NSP != a.nspName() {
		return
	}

	if message.UID != "" && !isEmitterUID(message.UID) {
		a.hbMu.Lock()
		a.nodesMap[message.UID] = time.Now()
		a.hbMu.Unlock()
	}

	switch message.Type {
	case MessageTypeInitialHeartbeat:
		_, _ = a.publishAndReturnOffset(context.Background(), ClusterMessage{
			Type: MessageTypeHeartbeat,
		})
		return
	case MessageTypeHeartbeat:
		return
	case MessageTypeAdapterClose:
		a.removeNode(message.UID)
		return
	case MessageTypeEmitterPing:
		var req EmitterPingData
		_ = UnmarshalValue(message.Data, &req)
		count := 1
		var peers []ServerID
		a.hbMu.Lock()
		count = 1 + len(a.nodesMap)
		if len(a.nodesMap) > 0 {
			peers = make([]ServerID, 0, len(a.nodesMap))
			for uid := range a.nodesMap {
				peers = append(peers, uid)
			}
		}
		a.hbMu.Unlock()
		respData, _ := MarshalValue(EmitterPongData{
			RequestID:   req.RequestID,
			UID:         a.uid,
			ServerCount: count,
			Peers:       peers,
		})
		_ = a.publishResponse(context.Background(), message.UID, ClusterResponse{
			Type: MessageTypeEmitterPong,
			Data: respData,
		})
		return
	}

	switch message.Type {
	case MessageTypeBroadcastClientCount,
		MessageTypeBroadcastAck,
		MessageTypeFetchSocketsResponse,
		MessageTypeServerSideEmitResponse:
		// Official cluster-adapter.ts:337-347: forward response types directly to onResponse.
		a.onResponse(ClusterResponse{
			UID:  message.UID,
			NSP:  message.NSP,
			Type: message.Type,
			Data: message.Data,
		})
		return

	case MessageTypeBroadcast:
		var data BroadcastMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil || data.Packet == nil {
			if err != nil {
				a.debugLog("socketio cluster unmarshal broadcast failed", "uid", a.uid, "err", err)
			}
			return
		}
		opts := decodeOptions(data.Opts)
		pkt := fromWirePacket(*data.Packet)
		if data.RequestID != "" {
			reqID := data.RequestID
			targetUID := message.UID
			calledCount := false
			err := a.SessionAwareAdapter.BroadcastWithAck(
				&pkt,
				opts,
				func(clientCount int) {
					calledCount = true
					respData, _ := MarshalValue(BroadcastClientCountData{
						RequestID:   reqID,
						ClientCount: clientCount,
					})
					_ = a.publishResponse(context.Background(), targetUID, ClusterResponse{
						Type: MessageTypeBroadcastClientCount,
						Data: respData,
					})
				},
				func(args []any) {
					respData, _ := MarshalValue(BroadcastAckData{
						RequestID: reqID,
						Packet:    args,
					})
					_ = a.publishResponse(context.Background(), targetUID, ClusterResponse{
						Type: MessageTypeBroadcastAck,
						Data: respData,
					})
				},
			)
			if err != nil && !calledCount {
				respData, _ := MarshalValue(BroadcastClientCountData{
					RequestID:   reqID,
					ClientCount: 0,
				})
				_ = a.publishResponse(context.Background(), targetUID, ClusterResponse{
					Type: MessageTypeBroadcastClientCount,
					Data: respData,
				})
			}
		} else {
			effOffset := offset
			if effOffset == "" {
				effOffset = data.Offset
			}
			if a.recoveryEnabled {
				// Only record locally when using a per-node in-memory session store.
				// When a shared external SessionStore is configured, the publishing node already recorded it.
				if a.sessionStore != nil {
					pktWithOffset := pkt
					isEventPacket := pktWithOffset.Type == PacketEvent
					withoutAck := pktWithOffset.ID == nil
					notVolatile := !opts.Flags.Volatile
					if isEventPacket && withoutAck && notVolatile && effOffset != "" {
						if dataSlice, ok := toEventArgsSlice(pktWithOffset.Data); ok {
							dataWithOffset := append(append([]any(nil), dataSlice...), effOffset)
							pktWithOffset.Data = dataWithOffset
							// Standalone ClusterEmitter broadcasts have no publishing server node,
							// so record idempotently in the shared SessionStore (e.g. RedisSessionStore).
							if isEmitterUID(message.UID) {
								a.recordPacket(effOffset, dataWithOffset, opts)
							}
						}
					}
					_ = a.broadcastDirect(&pktWithOffset, opts)
				} else {
					_ = a.applyOffsetAndBroadcast(&pkt, opts, effOffset)
				}
			} else {
				_ = a.broadcastDirect(&pkt, opts)
			}
		}

	case MessageTypeSocketsJoin:
		var data RoomMutationMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil {
			a.debugLog("socketio cluster unmarshal SocketsJoin failed", "uid", a.uid, "err", err)
			return
		}
		_ = a.SessionAwareAdapter.AddSockets(decodeOptions(data.Opts), data.Rooms)

	case MessageTypeSocketsLeave:
		var data RoomMutationMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil {
			a.debugLog("socketio cluster unmarshal SocketsLeave failed", "uid", a.uid, "err", err)
			return
		}
		_ = a.SessionAwareAdapter.DelSockets(decodeOptions(data.Opts), data.Rooms)

	case MessageTypeDisconnectSockets:
		var data RoomMutationMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil {
			a.debugLog("socketio cluster unmarshal DisconnectSockets failed", "uid", a.uid, "err", err)
			return
		}
		_ = a.SessionAwareAdapter.DisconnectSockets(decodeOptions(data.Opts), data.Close)

	case MessageTypeFetchSockets:
		var data FetchSocketsMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil {
			a.debugLog("socketio cluster unmarshal FetchSockets failed", "uid", a.uid, "err", err)
			return
		}
		localSockets, err := a.SessionAwareAdapter.FetchSockets(decodeOptions(data.Opts))
		if err != nil {
			return
		}
		remotes := make([]RemoteSocketDetails, 0, len(localSockets))
		for _, d := range localSockets {
			remotes = append(remotes, RemoteSocketDetails(d))
		}
		respData, _ := MarshalValue(FetchSocketsResponseData{
			RequestID: data.RequestID,
			Sockets:   remotes,
		})
		_ = a.publishResponse(context.Background(), message.UID, ClusterResponse{
			Type: MessageTypeFetchSocketsResponse,
			Data: respData,
		})

	case MessageTypeServerSideEmit:
		var data ServerSideEmitMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil {
			a.debugLog("socketio cluster unmarshal ServerSideEmit failed", "uid", a.uid, "err", err)
			return
		}
		pktArgs, _ := toEventArgsSlice(decodeBinarySafe(data.Packet))
		var nsp *Namespace
		if a.SessionAwareAdapter != nil && a.nsp != nil {
			nsp, _ = a.nsp.(*Namespace)
		}
		if nsp == nil {
			return
		}
		if data.RequestID == "" {
			nsp.onServerSideEmit(pktArgs)
			return
		}
		var once sync.Once
		reqID := data.RequestID
		targetUID := message.UID
		cb := AckFunc(func(args ...any) {
			once.Do(func() {
				var first any
				if len(args) > 0 {
					first = args[0]
				}
				respData, _ := MarshalValue(ServerSideEmitResponseData{
					RequestID: reqID,
					Packet:    first,
				})
				_ = a.publishResponse(context.Background(), targetUID, ClusterResponse{
					Type: MessageTypeServerSideEmitResponse,
					Data: respData,
				})
			})
		})
		var eventName string
		if len(pktArgs) > 0 {
			eventName = formatEventName(pktArgs[0])
		}
		if len(pktArgs) == 0 || isServerReservedEvent(eventName) || !nsp.HasServerSideListeners(eventName) {
			// No listener registered on this node: reply immediately with nil so cluster peers
			// do not hang until ErrClusterTimeout waiting for a node that does not handle this event.
			cb()
			return
		}
		full := make([]any, 0, len(pktArgs)+1)
		full = append(full, pktArgs...)
		full = append(full, cb)
		nsp.onServerSideEmit(full)
	}
}

// onResponse translates official ClusterAdapterWithHeartbeat.onResponse (cluster-adapter.ts:947-999).
func (a *ClusterAdapterWithHeartbeat) onResponse(response ClusterResponse) {
	if response.UID == a.uid {
		return
	}
	if response.RequesterUID != "" && response.RequesterUID != a.uid {
		return
	}
	if response.NSP != "" && response.NSP != a.nspName() {
		return
	}

	switch response.Type {
	case MessageTypeBroadcastClientCount:
		var data BroadcastClientCountData
		if err := UnmarshalValue(response.Data, &data); err != nil {
			a.debugLog("socketio cluster unmarshal BroadcastClientCount failed", "uid", a.uid, "err", err)
			return
		}
		a.reqMu.Lock()
		entry := a.ackRequests[data.RequestID]
		a.reqMu.Unlock()
		if entry != nil && entry.clientCountCallback != nil {
			entry.clientCountCallback(data.ClientCount)
		}

	case MessageTypeBroadcastAck:
		var data BroadcastAckData
		if err := UnmarshalValue(response.Data, &data); err != nil {
			a.debugLog("socketio cluster unmarshal BroadcastAck failed", "uid", a.uid, "err", err)
			return
		}
		ackArgs, _ := toEventArgsSlice(decodeBinarySafe(data.Packet))
		a.reqMu.Lock()
		entry := a.ackRequests[data.RequestID]
		a.reqMu.Unlock()
		if entry != nil && entry.ack != nil {
			entry.ack(ackArgs)
		}

	case MessageTypeFetchSocketsResponse:
		var data FetchSocketsResponseData
		if err := UnmarshalValue(response.Data, &data); err != nil {
			a.debugLog("socketio cluster unmarshal FetchSocketsResponse failed", "uid", a.uid, "err", err)
			return
		}
		a.reqMu.Lock()
		req := a.customRequests[data.RequestID]
		if req == nil {
			a.reqMu.Unlock()
			return
		}
		if _, expected := req.missingUIDs[response.UID]; !expected {
			a.reqMu.Unlock()
			return
		}
		for _, s := range data.Sockets {
			roomsCopy := make([]Room, len(s.Rooms))
			copy(roomsCopy, s.Rooms)
			if s.Handshake.Auth != nil {
				if authMap, ok := decodeBinarySafe(s.Handshake.Auth).(map[string]any); ok {
					s.Handshake.Auth = authMap
				}
			}
			req.responses = append(req.responses, SocketDetails{
				ID:        s.ID,
				Handshake: s.Handshake,
				Rooms:     roomsCopy,
				Data:      decodeBinarySafe(s.Data),
			})
		}
		delete(req.missingUIDs, response.UID)
		done := len(req.missingUIDs) == 0
		if done {
			if req.timer != nil {
				req.timer.Stop()
			}
			delete(a.customRequests, data.RequestID)
		}
		responses := append([]any(nil), req.responses...)
		resolveFn := req.resolveSock
		a.reqMu.Unlock()
		if done && resolveFn != nil {
			resolveFn(detailsFromAnySlice(responses), nil)
		}

	case MessageTypeServerSideEmitResponse:
		var data ServerSideEmitResponseData
		if err := UnmarshalValue(response.Data, &data); err != nil {
			a.debugLog("socketio cluster unmarshal ServerSideEmitResponse failed", "uid", a.uid, "err", err)
			return
		}
		decodedPkt := decodeBinarySafe(data.Packet)
		a.reqMu.Lock()
		req := a.customRequests[data.RequestID]
		if req == nil {
			a.reqMu.Unlock()
			return
		}
		if _, expected := req.missingUIDs[response.UID]; !expected {
			a.reqMu.Unlock()
			return
		}
		req.responses = append(req.responses, decodedPkt)
		delete(req.missingUIDs, response.UID)
		done := len(req.missingUIDs) == 0
		if done {
			if req.timer != nil {
				req.timer.Stop()
			}
			delete(a.customRequests, data.RequestID)
		}
		responses := append([]any(nil), req.responses...)
		resolveFn := req.resolveSSE
		a.reqMu.Unlock()
		if done && resolveFn != nil {
			resolveFn(responses, nil)
		}
	}
}

// removeNode translates official ClusterAdapterWithHeartbeat.removeNode (cluster-adapter.ts:1001-1016).
func (a *ClusterAdapterWithHeartbeat) removeNode(uid ServerID) {
	a.reqMu.Lock()
	type resolvedCall struct {
		req *customClusterRequest
	}
	var completed []resolvedCall
	for reqID, req := range a.customRequests {
		delete(req.missingUIDs, uid)
		if len(req.missingUIDs) == 0 {
			if req.timer != nil {
				req.timer.Stop()
			}
			completed = append(completed, resolvedCall{req: req})
			delete(a.customRequests, reqID)
		}
	}
	a.reqMu.Unlock()

	for _, c := range completed {
		if c.req.typ == MessageTypeFetchSockets && c.req.resolveSock != nil {
			c.req.resolveSock(detailsFromAnySlice(c.req.responses), nil)
		} else if c.req.typ == MessageTypeServerSideEmit && c.req.resolveSSE != nil {
			c.req.resolveSSE(append([]any(nil), c.req.responses...), nil)
		}
	}

	a.hbMu.Lock()
	delete(a.nodesMap, uid)
	a.hbMu.Unlock()
}

func (a *ClusterAdapterWithHeartbeat) cancelAllPending(err error) {
	a.reqMu.Lock()
	for id, entry := range a.ackRequests {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		if entry.abortCh != nil {
			close(entry.abortCh)
			entry.abortCh = nil
		}
		delete(a.ackRequests, id)
	}
	reqs := make([]*customClusterRequest, 0, len(a.customRequests))
	for id, r := range a.customRequests {
		if r.timer != nil {
			r.timer.Stop()
		}
		reqs = append(reqs, r)
		delete(a.customRequests, id)
	}
	a.reqMu.Unlock()

	for _, r := range reqs {
		if r.resolveSock != nil {
			r.resolveSock(detailsFromAnySlice(r.responses), err)
		}
		if r.resolveSSE != nil {
			r.resolveSSE(append([]any(nil), r.responses...), err)
		}
	}
}

func (a *ClusterAdapterWithHeartbeat) publishAndReturnOffset(ctx context.Context, msg ClusterMessage) (string, error) {
	if a.closed.Load() {
		return "", ErrClusterClosed
	}
	a.scheduleHeartbeat()
	msg.UID = a.uid
	msg.NSP = a.nspName()
	return a.bus.Publish(ctx, msg)
}

func (a *ClusterAdapterWithHeartbeat) publishResponse(ctx context.Context, requesterUID ServerID, resp ClusterResponse) error {
	if a.closed.Load() {
		return ErrClusterClosed
	}
	resp.UID = a.uid
	resp.RequesterUID = requesterUID
	resp.NSP = a.nspName()
	if err := a.bus.PublishResponse(ctx, requesterUID, resp); err != nil {
		a.debugLog("socketio cluster publishResponse failed", "uid", a.uid, "requesterUID", requesterUID, "type", resp.Type, "err", err)
		return err
	}
	return nil
}

func detailsFromAnySlice(in []any) []SocketDetails {
	out := make([]SocketDetails, 0, len(in))
	for _, item := range in {
		if d, ok := item.(SocketDetails); ok {
			out = append(out, d)
		}
	}
	return out
}
