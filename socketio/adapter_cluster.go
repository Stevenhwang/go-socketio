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

	hbMu           sync.Mutex
	nodesMap       map[ServerID]time.Time
	heartbeatTimer *time.Timer
	cleanupTicker  *time.Ticker
	stopCleanupCh  chan struct{}
	cleanupStop    sync.Once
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

	var recEnabled bool
	var recMaxDur = defaultRecoveryMaxDuration
	if nsp != nil && nsp.server != nil && nsp.server.cfg.ConnectionStateRecovery.Enabled {
		recEnabled = true
		if nsp.server.cfg.ConnectionStateRecovery.MaxDisconnectionDuration > 0 {
			recMaxDur = nsp.server.cfg.ConnectionStateRecovery.MaxDisconnectionDuration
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

// UID returns this node's unique cluster server ID.
func (a *ClusterAdapterWithHeartbeat) UID() ServerID { return a.uid }

// ServerID returns this node's unique cluster server ID (alias for UID).
func (a *ClusterAdapterWithHeartbeat) ServerID() ServerID { return a.uid }

// Init subscribes to the ClusterBus, starts heartbeat/eviction loops, and broadcasts INITIAL_HEARTBEAT
// (matching cluster-adapter.ts:773-777).
func (a *ClusterAdapterWithHeartbeat) Init() error {
	a.busMu.RLock()
	alreadySubbed := a.unsubscribe != nil
	a.busMu.RUnlock()
	if alreadySubbed {
		return nil
	}

	if a.recoveryEnabled && a.sessionStore == nil {
		_ = a.SessionAwareAdapter.Init()
	}

	unsub, err := a.bus.Subscribe(
		func(msg ClusterMessage, offset string) {
			a.onMessage(msg, offset)
		},
		func(resp ClusterResponse) {
			a.onResponse(resp)
		},
	)
	if err != nil {
		return err
	}

	a.busMu.Lock()
	if a.unsubscribe != nil {
		a.busMu.Unlock()
		unsub()
		return nil
	}
	a.unsubscribe = unsub
	a.closed.Store(false)
	a.busMu.Unlock()

	a.hbMu.Lock()
	if a.cleanupTicker != nil {
		a.cleanupTicker.Stop()
	}
	if a.stopCleanupCh == nil {
		a.stopCleanupCh = make(chan struct{})
		a.cleanupStop = sync.Once{}
	}
	a.cleanupTicker = time.NewTicker(time.Second)
	tk := a.cleanupTicker
	stopCh := a.stopCleanupCh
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
	if !a.closed.CompareAndSwap(false, true) {
		return nil
	}

	// Publish ADAPTER_CLOSE directly before unsubscribing so peers immediately remove this node.
	msg := ClusterMessage{
		UID:  a.uid,
		NSP:  a.nspName(),
		Type: MessageTypeAdapterClose,
	}
	_, _ = a.bus.Publish(context.Background(), msg)

	a.busMu.Lock()
	unsub := a.unsubscribe
	a.unsubscribe = nil
	a.busMu.Unlock()

	if unsub != nil {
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
	stopCh := a.stopCleanupCh
	a.stopCleanupCh = nil
	a.hbMu.Unlock()

	if stopCh != nil {
		a.cleanupStop.Do(func() {
			close(stopCh)
		})
	}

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
	if a.SessionAwareAdapter != nil && a.SessionAwareAdapter.nsp != nil {
		return a.SessionAwareAdapter.nsp.nspName()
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

// Broadcast translates official ClusterAdapter.broadcast (cluster-adapter.ts:427-474).
func (a *ClusterAdapterWithHeartbeat) Broadcast(packet *Packet, opts BroadcastOptions) error {
	pktCopy := *packet
	onlyLocal := opts.Flags.Local
	var offset string

	if !onlyLocal {
		wireData, err := MarshalValue(BroadcastMessageData{
			Opts:   encodeOptions(opts),
			Packet: ptrWirePacket(toWirePacket(pktCopy)),
		})
		if err == nil {
			pubOffset, pubErr := a.publishAndReturnOffset(context.Background(), ClusterMessage{
				Type: MessageTypeBroadcast,
				Data: wireData,
			})
			if pubErr == nil {
				offset = pubOffset
			}
		}
	}

	if a.recoveryEnabled {
		return a.applyOffsetAndBroadcast(&pktCopy, opts, offset)
	}
	return a.broadcastDirect(&pktCopy, opts)
}

func (a *ClusterAdapterWithHeartbeat) applyOffsetAndBroadcast(packet *Packet, opts BroadcastOptions, offset Offset) error {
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
		_ = a.sessionStore.RecordPacket(context.Background(), a.nspName(), offset, data, opts, a.recoveryMaxDur)
		return
	}
	a.RecordPacketWithOffset(offset, data, opts)
}

// PersistSession stores session in external SessionStore when configured, else local SessionAwareAdapter.
func (a *ClusterAdapterWithHeartbeat) PersistSession(session SessionToPersist) error {
	if !a.recoveryEnabled {
		return nil
	}
	if a.sessionStore != nil {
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
		return a.sessionStore.RestoreSession(ctx, a.nspName(), pid, offset)
	}
	return a.SessionAwareAdapter.RestoreSession(ctx, pid, offset)
}

// BroadcastWithAck translates official ClusterAdapter.broadcastWithAck (cluster-adapter.ts:476-508).
func (a *ClusterAdapterWithHeartbeat) BroadcastWithAck(
	packet *Packet,
	opts BroadcastOptions,
	clientCountCallback func(int),
	ack func([]any),
) error {
	onlyLocal := opts.Flags.Local
	if !onlyLocal {
		requestID := randomClusterID()
		timeout := defaultClusterTimeout
		if opts.Flags.Timeout != nil && *opts.Flags.Timeout > 0 {
			timeout = *opts.Flags.Timeout
		}

		entry := &clusterAckRequest{
			clientCountCallback: clientCountCallback,
			ack:                 ack,
		}
		entry.timer = time.AfterFunc(timeout, func() {
			a.reqMu.Lock()
			delete(a.ackRequests, requestID)
			a.reqMu.Unlock()
		})
		a.reqMu.Lock()
		a.ackRequests[requestID] = entry
		a.reqMu.Unlock()

		wireData, err := MarshalValue(BroadcastMessageData{
			Opts:      encodeOptions(opts),
			Packet:    ptrWirePacket(toWirePacket(*packet)),
			RequestID: requestID,
		})
		if err == nil {
			_, _ = a.publishAndReturnOffset(context.Background(), ClusterMessage{
				Type: MessageTypeBroadcast,
				Data: wireData,
			})
		}
	}

	return a.SessionAwareAdapter.BroadcastWithAck(packet, opts, clientCountCallback, ack)
}

// AddSockets translates official ClusterAdapter.addSockets (cluster-adapter.ts:510-528).
func (a *ClusterAdapterWithHeartbeat) AddSockets(opts BroadcastOptions, rooms []Room) error {
	if !opts.Flags.Local {
		wireData, err := MarshalValue(RoomMutationMessageData{
			Opts:  encodeOptions(opts),
			Rooms: rooms,
		})
		if err == nil {
			_, _ = a.publishAndReturnOffset(context.Background(), ClusterMessage{
				Type: MessageTypeSocketsJoin,
				Data: wireData,
			})
		}
	}
	return a.SessionAwareAdapter.AddSockets(opts, rooms)
}

// DelSockets translates official ClusterAdapter.delSockets (cluster-adapter.ts:530-548).
func (a *ClusterAdapterWithHeartbeat) DelSockets(opts BroadcastOptions, rooms []Room) error {
	if !opts.Flags.Local {
		wireData, err := MarshalValue(RoomMutationMessageData{
			Opts:  encodeOptions(opts),
			Rooms: rooms,
		})
		if err == nil {
			_, _ = a.publishAndReturnOffset(context.Background(), ClusterMessage{
				Type: MessageTypeSocketsLeave,
				Data: wireData,
			})
		}
	}
	return a.SessionAwareAdapter.DelSockets(opts, rooms)
}

// DisconnectSockets translates official ClusterAdapter.disconnectSockets (cluster-adapter.ts:550-568).
func (a *ClusterAdapterWithHeartbeat) DisconnectSockets(opts BroadcastOptions, closeConn bool) error {
	if !opts.Flags.Local {
		wireData, err := MarshalValue(RoomMutationMessageData{
			Opts:  encodeOptions(opts),
			Close: closeConn,
		})
		if err == nil {
			_, _ = a.publishAndReturnOffset(context.Background(), ClusterMessage{
				Type: MessageTypeDisconnectSockets,
				Data: wireData,
			})
		}
	}
	return a.SessionAwareAdapter.DisconnectSockets(opts, closeConn)
}

// FetchSockets translates official ClusterAdapterWithHeartbeat.fetchSockets (cluster-adapter.ts:896-945).
func (a *ClusterAdapterWithHeartbeat) FetchSockets(opts BroadcastOptions) ([]SocketDetails, error) {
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

	a.hbMu.Lock()
	missing := make(map[ServerID]struct{}, len(a.nodesMap))
	for uid := range a.nodesMap {
		missing[uid] = struct{}{}
	}
	a.hbMu.Unlock()

	if len(missing) == 0 {
		return localSockets, nil
	}

	timeout := defaultClusterTimeout
	if opts.Flags.Timeout != nil {
		if *opts.Flags.Timeout < 0 {
			timeout = 0
		} else {
			timeout = *opts.Flags.Timeout
		}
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
		return localSockets, nil
	}

	res := <-resCh
	return res.sockets, res.err
}

// ServerSideEmit translates official ClusterAdapterWithHeartbeat.serverSideEmit (cluster-adapter.ts:838-894).
func (a *ClusterAdapterWithHeartbeat) ServerSideEmit(packet []any) error {
	if len(packet) == 0 {
		return nil
	}
	var ackFn AckFunc
	payload := packet
	if fn, ok := packet[len(packet)-1].(AckFunc); ok {
		ackFn = fn
		payload = packet[:len(packet)-1]
	}
	if ackFn != nil {
		go func() {
			resps, err := a.ServerSideEmitWithAck(context.Background(), defaultClusterTimeout, payload)
			if err != nil {
				ackFn()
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
		timeout = defaultClusterTimeout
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

	if message.UID != "" && message.UID != EmitterUID {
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
	}

	if message.NSP != a.nspName() {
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
			return
		}
		opts := decodeOptions(data.Opts)
		pkt := fromWirePacket(*data.Packet)
		if data.RequestID != "" {
			reqID := data.RequestID
			targetUID := message.UID
			_ = a.SessionAwareAdapter.BroadcastWithAck(
				&pkt,
				opts,
				func(clientCount int) {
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
		} else {
			if a.recoveryEnabled {
				_ = a.applyOffsetAndBroadcast(&pkt, opts, offset)
			} else {
				_ = a.broadcastDirect(&pkt, opts)
			}
		}

	case MessageTypeSocketsJoin:
		var data RoomMutationMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil {
			return
		}
		_ = a.SessionAwareAdapter.AddSockets(decodeOptions(data.Opts), data.Rooms)

	case MessageTypeSocketsLeave:
		var data RoomMutationMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil {
			return
		}
		_ = a.SessionAwareAdapter.DelSockets(decodeOptions(data.Opts), data.Rooms)

	case MessageTypeDisconnectSockets:
		var data RoomMutationMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil {
			return
		}
		_ = a.SessionAwareAdapter.DisconnectSockets(decodeOptions(data.Opts), data.Close)

	case MessageTypeFetchSockets:
		var data FetchSocketsMessageData
		if err := UnmarshalValue(message.Data, &data); err != nil {
			return
		}
		localSockets, err := a.SessionAwareAdapter.FetchSockets(decodeOptions(data.Opts))
		if err != nil {
			return
		}
		remotes := make([]RemoteSocketDetails, 0, len(localSockets))
		for _, d := range localSockets {
			remotes = append(remotes, RemoteSocketDetails{
				ID:        d.ID,
				Handshake: d.Handshake,
				Rooms:     d.Rooms,
				Data:      d.Data,
			})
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
			return
		}
		pktArgs, _ := toEventArgsSlice(decodeBinarySafe(data.Packet))
		nsp, _ := a.SessionAwareAdapter.nsp.(*Namespace)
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
		full := make([]any, 0, len(pktArgs)+1)
		full = append(full, pktArgs...)
		full = append(full, cb)
		nsp.onServerSideEmit(full)
	}
}

// onResponse translates official ClusterAdapterWithHeartbeat.onResponse (cluster-adapter.ts:947-999).
func (a *ClusterAdapterWithHeartbeat) onResponse(response ClusterResponse) {
	switch response.Type {
	case MessageTypeBroadcastClientCount:
		var data BroadcastClientCountData
		if err := UnmarshalValue(response.Data, &data); err != nil {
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
			return
		}
		a.reqMu.Lock()
		req := a.customRequests[data.RequestID]
		if req == nil {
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
			return
		}
		decodedPkt := decodeBinarySafe(data.Packet)
		a.reqMu.Lock()
		req := a.customRequests[data.RequestID]
		if req == nil {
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
	resp.NSP = a.nspName()
	return a.bus.PublishResponse(ctx, requesterUID, resp)
}

func ptrWirePacket(wp WirePacket) *WirePacket {
	return &wp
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
