package socketio

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"
)

// Direct translation of socket.io/packages/socket.io-redis-streams-emitter/lib/index.ts
// (BaseEmitter + BroadcastOperator for standalone cluster emitters), extended with
// EmitWithAck, ServerSideEmitWithAck, and FetchSocketsContext over ClusterBus.

type emitterPongWaiter struct {
	mu      sync.Mutex
	seen    map[ServerID]struct{}
	targets map[ServerID]struct{}
	target  int
	done    bool
	doneCh  chan struct{}
}

func (w *emitterPongWaiter) record(pong EmitterPongData) {
	w.mu.Lock()
	if !w.done {
		if pong.UID != "" && !isEmitterUID(pong.UID) {
			w.seen[pong.UID] = struct{}{}
			w.targets[pong.UID] = struct{}{}
		}
		for _, p := range pong.Peers {
			if p != "" && !isEmitterUID(p) {
				w.targets[p] = struct{}{}
			}
		}
		if pong.ServerCount > w.target {
			w.target = pong.ServerCount
		}
		need := max(w.target, len(w.targets))
		if len(w.seen) >= need {
			w.done = true
			close(w.doneCh)
		}
	}
	w.mu.Unlock()
}

func (w *emitterPongWaiter) snapshot() map[ServerID]struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make(map[ServerID]struct{}, len(w.seen))
	for uid := range w.seen {
		out[uid] = struct{}{}
	}
	return out
}

type emitterAckWaiter struct {
	mu              sync.Mutex
	missingUIDs     map[ServerID]struct{}
	expectedClients int
	responses       []any
	done            bool
	doneCh          chan struct{}
}

func (w *emitterAckWaiter) recordClientCount(responderUID ServerID, count int) {
	w.mu.Lock()
	if !w.done {
		if _, ok := w.missingUIDs[responderUID]; ok {
			delete(w.missingUIDs, responderUID)
			w.expectedClients += count
			if len(w.missingUIDs) == 0 && len(w.responses) >= w.expectedClients {
				w.done = true
				close(w.doneCh)
			}
		}
	}
	w.mu.Unlock()
}

func (w *emitterAckWaiter) recordAck(args []any) {
	w.mu.Lock()
	if !w.done {
		var resp any
		if len(args) == 1 {
			resp = args[0]
		} else if len(args) > 1 {
			resp = args
		}
		w.responses = append(w.responses, resp)
		if len(w.missingUIDs) == 0 && len(w.responses) >= w.expectedClients {
			w.done = true
			close(w.doneCh)
		}
	}
	w.mu.Unlock()
}

func (w *emitterAckWaiter) snapshotResponses() []any {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]any(nil), w.responses...)
}

type emitterRPCWaiter struct {
	mu          sync.Mutex
	isFetch     bool
	missingUIDs map[ServerID]struct{}
	sockets     []SocketDetails
	responses   []any
	done        bool
	doneCh      chan struct{}
}

func (w *emitterRPCWaiter) recordSSE(responderUID ServerID, val any) {
	w.mu.Lock()
	if !w.done {
		if _, ok := w.missingUIDs[responderUID]; ok {
			delete(w.missingUIDs, responderUID)
			w.responses = append(w.responses, val)
			if len(w.missingUIDs) == 0 {
				w.done = true
				close(w.doneCh)
			}
		}
	}
	w.mu.Unlock()
}

func (w *emitterRPCWaiter) recordFetch(responderUID ServerID, sockets []RemoteSocketDetails) {
	w.mu.Lock()
	if !w.done {
		if _, ok := w.missingUIDs[responderUID]; ok {
			delete(w.missingUIDs, responderUID)
			for _, s := range sockets {
				roomsCopy := make([]Room, len(s.Rooms))
				copy(roomsCopy, s.Rooms)
				if s.Handshake.Auth != nil {
					if authMap, ok := decodeBinarySafe(s.Handshake.Auth).(map[string]any); ok {
						s.Handshake.Auth = authMap
					}
				}
				w.sockets = append(w.sockets, SocketDetails{
					ID:        s.ID,
					Handshake: s.Handshake,
					Rooms:     roomsCopy,
					Data:      decodeBinarySafe(s.Data),
				})
			}
			if len(w.missingUIDs) == 0 {
				w.done = true
				close(w.doneCh)
			}
		}
	}
	w.mu.Unlock()
}

func (w *emitterRPCWaiter) snapshotSSE() []any {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]any(nil), w.responses...)
}

func (w *emitterRPCWaiter) snapshotSockets() []SocketDetails {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]SocketDetails(nil), w.sockets...)
}

type emitterRPCState struct {
	mu           sync.Mutex
	closed       bool
	nextRPCID    uint64
	activeCancel map[uint64]context.CancelFunc
	pendingPong  map[string]*emitterPongWaiter
	pendingAck   map[string]*emitterAckWaiter
	pendingRPC   map[string]*emitterRPCWaiter
}

func newEmitterRPCState() *emitterRPCState {
	return &emitterRPCState{
		activeCancel: make(map[uint64]context.CancelFunc),
		pendingPong:  make(map[string]*emitterPongWaiter),
		pendingAck:   make(map[string]*emitterAckWaiter),
		pendingRPC:   make(map[string]*emitterRPCWaiter),
	}
}

// ClusterEmitter broadcasts events and room mutations into a Socket.IO cluster via a ClusterBus
// without needing direct access to a Server instance.
// Each RPC opens a scoped subscription and unsubscribes immediately on return, so ClusterEmitter
// never leaks ClusterBus subscriptions even when Close() is not called.
type ClusterEmitter struct {
	bus   ClusterBus
	nsp   string
	state *emitterRPCState
}

func (e *ClusterEmitter) rpcState() *emitterRPCState {
	if e.state == nil {
		e.state = newEmitterRPCState()
	}
	return e.state
}

func (e *ClusterEmitter) isClosed() bool {
	if e == nil || e.state == nil {
		return false
	}
	st := e.state
	st.mu.Lock()
	closed := st.closed
	st.mu.Unlock()
	return closed
}

func normalizeEmitterNsp(name string) string {
	if name == "" {
		return "/"
	}
	if !strings.HasPrefix(name, "/") {
		return "/" + name
	}
	return name
}

// NewClusterEmitter creates a standalone ClusterEmitter targeting nsp (default "/").
func NewClusterEmitter(bus ClusterBus, nsp ...string) *ClusterEmitter {
	name := "/"
	if len(nsp) > 0 && nsp[0] != "" {
		name = normalizeEmitterNsp(nsp[0])
	}
	return &ClusterEmitter{
		bus:   bus,
		nsp:   name,
		state: newEmitterRPCState(),
	}
}

// Close cancels any in-flight RPCs started by this emitter (or its Of/To operators) and marks it closed.
// It does NOT close the underlying ClusterBus.
func (e *ClusterEmitter) Close() error {
	if e == nil {
		return nil
	}
	st := e.rpcState()
	st.mu.Lock()
	st.closed = true
	cancels := make([]context.CancelFunc, 0, len(st.activeCancel))
	for id, fn := range st.activeCancel {
		cancels = append(cancels, fn)
		delete(st.activeCancel, id)
	}
	st.mu.Unlock()
	for _, fn := range cancels {
		fn()
	}
	return nil
}

// Of returns a new ClusterEmitter targeting namespace nsp, sharing lifecycle state with e.
func (e *ClusterEmitter) Of(nsp string) *ClusterEmitter {
	if e == nil {
		return nil
	}
	return &ClusterEmitter{
		bus:   e.bus,
		nsp:   normalizeEmitterNsp(nsp),
		state: e.rpcState(),
	}
}

func (e *ClusterEmitter) onResponseForNsp(expectedNsp string) func(resp ClusterResponse) {
	return func(resp ClusterResponse) {
		if resp.NSP != "" && expectedNsp != "" && resp.NSP != expectedNsp {
			return
		}
		st := e.rpcState()
		switch resp.Type {
		case MessageTypeEmitterPong:
			var pong EmitterPongData
			if err := UnmarshalValue(resp.Data, &pong); err != nil {
				return
			}
			if pong.UID == "" {
				pong.UID = resp.UID
			}
			st.mu.Lock()
			w := st.pendingPong[pong.RequestID]
			st.mu.Unlock()
			if w != nil {
				w.record(pong)
			}

		case MessageTypeBroadcastClientCount:
			var data BroadcastClientCountData
			if err := UnmarshalValue(resp.Data, &data); err != nil {
				return
			}
			st.mu.Lock()
			w := st.pendingAck[data.RequestID]
			st.mu.Unlock()
			if w != nil {
				w.recordClientCount(resp.UID, data.ClientCount)
			}

		case MessageTypeBroadcastAck:
			var data BroadcastAckData
			if err := UnmarshalValue(resp.Data, &data); err != nil {
				return
			}
			ackArgs, _ := toEventArgsSlice(decodeBinarySafe(data.Packet))
			st.mu.Lock()
			w := st.pendingAck[data.RequestID]
			st.mu.Unlock()
			if w != nil {
				w.recordAck(ackArgs)
			}

		case MessageTypeFetchSocketsResponse:
			var data FetchSocketsResponseData
			if err := UnmarshalValue(resp.Data, &data); err != nil {
				return
			}
			st.mu.Lock()
			w := st.pendingRPC[data.RequestID]
			st.mu.Unlock()
			if w != nil && w.isFetch {
				w.recordFetch(resp.UID, data.Sockets)
			}

		case MessageTypeServerSideEmitResponse:
			var data ServerSideEmitResponseData
			if err := UnmarshalValue(resp.Data, &data); err != nil {
				return
			}
			decoded := decodeBinarySafe(data.Packet)
			st.mu.Lock()
			w := st.pendingRPC[data.RequestID]
			st.mu.Unlock()
			if w != nil && !w.isFetch {
				w.recordSSE(resp.UID, decoded)
			}
		}
	}
}

func (e *ClusterEmitter) beginRPCForNsp(ctx context.Context, nsp string) (context.Context, ServerID, func(), error) {
	if e == nil || e.bus == nil {
		return nil, "", nil, errors.New("socketio: nil cluster bus")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", nil, err
	}

	st := e.rpcState()
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return nil, "", nil, ErrClusterClosed
	}
	if st.activeCancel == nil {
		st.activeCancel = make(map[uint64]context.CancelFunc)
	}
	if st.pendingPong == nil {
		st.pendingPong = make(map[string]*emitterPongWaiter)
		st.pendingAck = make(map[string]*emitterAckWaiter)
		st.pendingRPC = make(map[string]*emitterRPCWaiter)
	}
	rpcCtx, rpcCancel := context.WithCancel(ctx)
	st.nextRPCID++
	id := st.nextRPCID
	st.activeCancel[id] = rpcCancel
	st.mu.Unlock()

	uid := ServerID(EmitterUID + ":" + randomClusterID())
	onResp := e.onResponseForNsp(nsp)
	var unsub func()
	var err error
	if nodeBus, ok := e.bus.(interface {
		SubscribeNode(uid ServerID, onMessage func(msg ClusterMessage, offset string), onResponse func(resp ClusterResponse)) (func(), error)
	}); ok {
		unsub, err = nodeBus.SubscribeNode(uid, nil, onResp)
	} else {
		unsub, err = e.bus.Subscribe(nil, onResp)
	}
	if err != nil {
		st.mu.Lock()
		delete(st.activeCancel, id)
		st.mu.Unlock()
		rpcCancel()
		return nil, "", nil, err
	}

	cleanup := func() {
		unsub()
		st.mu.Lock()
		delete(st.activeCancel, id)
		st.mu.Unlock()
		rpcCancel()
	}
	return rpcCtx, uid, cleanup, nil
}

func (e *ClusterEmitter) discoverNodes(ctx context.Context, nsp string, emitterUID ServerID) (map[ServerID]struct{}, error) {
	reqID := randomClusterID()
	w := &emitterPongWaiter{
		seen:    make(map[ServerID]struct{}),
		targets: make(map[ServerID]struct{}),
		target:  1,
		doneCh:  make(chan struct{}),
	}
	st := e.rpcState()
	st.mu.Lock()
	st.pendingPong[reqID] = w
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		delete(st.pendingPong, reqID)
		st.mu.Unlock()
	}()

	wireData, err := MarshalValue(EmitterPingData{RequestID: reqID})
	if err != nil {
		return nil, err
	}
	if _, err := e.bus.Publish(ctx, ClusterMessage{
		UID:  emitterUID,
		NSP:  nsp,
		Type: MessageTypeEmitterPing,
		Data: wireData,
	}); err != nil {
		return nil, err
	}

	select {
	case <-w.doneCh:
		return w.snapshot(), nil
	case <-ctx.Done():
		seen := w.snapshot()
		if len(seen) == 0 {
			return nil, ctx.Err()
		}
		return seen, nil
	}
}

func (e *ClusterEmitter) resolveRPCCtx(ctx context.Context, timeout *time.Duration) (context.Context, context.CancelFunc, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	hasExplicitTimeout := timeout != nil
	waitCtx := ctx
	var cancel context.CancelFunc = func() {}
	if timeout != nil {
		waitCtx, cancel = context.WithTimeout(ctx, *timeout)
	} else if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		waitCtx, cancel = context.WithTimeout(ctx, defaultClusterTimeout)
	}
	return waitCtx, cancel, hasExplicitTimeout
}

func (e *ClusterEmitter) rpcTimeoutErr(parentCtx, waitCtx context.Context, explicitTimeout bool) error {
	if explicitTimeout && parentCtx.Err() == nil && waitCtx.Err() == context.DeadlineExceeded {
		return ErrAckTimeout
	}
	if parentCtx.Err() == nil && waitCtx.Err() == context.DeadlineExceeded {
		return ErrClusterTimeout
	}
	if parentCtx.Err() != nil {
		return parentCtx.Err()
	}
	return waitCtx.Err()
}

func (e *ClusterEmitter) emitWithAckForNsp(ctx context.Context, nsp string, flags BroadcastFlags, rooms, except map[Room]struct{}, event string, args ...any) ([]any, error) {
	if isReservedEvent(event) {
		return nil, ErrReservedEvent
	}
	if e == nil || e.bus == nil {
		return nil, errors.New("socketio: nil cluster bus")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	waitCtx, cancel, explicitTimeout := e.resolveRPCCtx(ctx, flags.Timeout)
	defer cancel()

	rpcCtx, emitterUID, cleanupSub, err := e.beginRPCForNsp(waitCtx, nsp)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		return nil, err
	}
	defer cleanupSub()

	expectedUIDs, err := e.discoverNodes(rpcCtx, nsp, emitterUID)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && rpcCtx.Err() != context.Canceled {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		if errors.Is(err, context.Canceled) && waitCtx.Err() == nil {
			return nil, ErrClusterClosed
		}
		return nil, err
	}
	if len(expectedUIDs) == 0 {
		return []any{}, nil
	}

	reqID := randomClusterID()
	w := &emitterAckWaiter{
		missingUIDs:     make(map[ServerID]struct{}, len(expectedUIDs)),
		expectedClients: 0,
		doneCh:          make(chan struct{}),
	}
	for uid := range expectedUIDs {
		w.missingUIDs[uid] = struct{}{}
	}
	st := e.rpcState()
	st.mu.Lock()
	st.pendingAck[reqID] = w
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		delete(st.pendingAck, reqID)
		st.mu.Unlock()
	}()

	data := make([]any, 0, 1+len(args))
	data = append(data, event)
	data = append(data, args...)
	pkt := Packet{
		Type: PacketEvent,
		NSP:  nsp,
		Data: data,
	}
	bcastOpts := BroadcastOptions{Rooms: rooms, Except: except, Flags: flags}
	wireData, err := MarshalValue(BroadcastMessageData{
		Opts:      encodeOptions(bcastOpts),
		Packet:    new(toWirePacket(pkt)),
		RequestID: reqID,
	})
	if err != nil {
		return nil, err
	}
	if _, err := e.bus.Publish(rpcCtx, ClusterMessage{
		UID:  emitterUID,
		NSP:  nsp,
		Type: MessageTypeBroadcast,
		Data: wireData,
	}); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && rpcCtx.Err() != context.Canceled {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		if errors.Is(err, context.Canceled) && waitCtx.Err() == nil {
			return nil, ErrClusterClosed
		}
		return nil, err
	}

	select {
	case <-w.doneCh:
		return w.snapshotResponses(), nil
	case <-rpcCtx.Done():
		if waitCtx.Err() == nil {
			return w.snapshotResponses(), ErrClusterClosed
		}
		return w.snapshotResponses(), e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
	}
}

func (e *ClusterEmitter) serverSideEmitWithAckForNsp(ctx context.Context, nsp string, timeout time.Duration, event string, args ...any) ([]any, error) {
	if isReservedEvent(event) {
		return nil, ErrReservedEvent
	}
	if e == nil || e.bus == nil {
		return nil, errors.New("socketio: nil cluster bus")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var timeoutPtr *time.Duration
	if timeout > 0 {
		td := timeout
		timeoutPtr = &td
	}
	waitCtx, cancel, explicitTimeout := e.resolveRPCCtx(ctx, timeoutPtr)
	defer cancel()

	rpcCtx, emitterUID, cleanupSub, err := e.beginRPCForNsp(waitCtx, nsp)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		return nil, err
	}
	defer cleanupSub()

	expectedUIDs, err := e.discoverNodes(rpcCtx, nsp, emitterUID)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && rpcCtx.Err() != context.Canceled {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		if errors.Is(err, context.Canceled) && waitCtx.Err() == nil {
			return nil, ErrClusterClosed
		}
		return nil, err
	}
	if len(expectedUIDs) == 0 {
		return []any{}, nil
	}

	reqID := randomClusterID()
	w := &emitterRPCWaiter{
		isFetch:     false,
		missingUIDs: make(map[ServerID]struct{}, len(expectedUIDs)),
		doneCh:      make(chan struct{}),
	}
	for uid := range expectedUIDs {
		w.missingUIDs[uid] = struct{}{}
	}
	st := e.rpcState()
	st.mu.Lock()
	st.pendingRPC[reqID] = w
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		delete(st.pendingRPC, reqID)
		st.mu.Unlock()
	}()

	pkt := make([]any, 0, 1+len(args))
	pkt = append(pkt, event)
	pkt = append(pkt, args...)
	wireData, err := MarshalValue(ServerSideEmitMessageData{
		RequestID: reqID,
		Packet:    pkt,
	})
	if err != nil {
		return nil, err
	}
	if _, err := e.bus.Publish(rpcCtx, ClusterMessage{
		UID:  emitterUID,
		NSP:  nsp,
		Type: MessageTypeServerSideEmit,
		Data: wireData,
	}); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && rpcCtx.Err() != context.Canceled {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		if errors.Is(err, context.Canceled) && waitCtx.Err() == nil {
			return nil, ErrClusterClosed
		}
		return nil, err
	}

	select {
	case <-w.doneCh:
		return w.snapshotSSE(), nil
	case <-rpcCtx.Done():
		if waitCtx.Err() == nil {
			return w.snapshotSSE(), ErrClusterClosed
		}
		return w.snapshotSSE(), e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
	}
}

func (e *ClusterEmitter) fetchSocketsForNsp(ctx context.Context, nsp string, flags BroadcastFlags, rooms, except map[Room]struct{}) ([]*RemoteSocket, error) {
	if e == nil || e.bus == nil {
		return nil, errors.New("socketio: nil cluster bus")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	waitCtx, cancel, explicitTimeout := e.resolveRPCCtx(ctx, flags.Timeout)
	defer cancel()

	rpcCtx, emitterUID, cleanupSub, err := e.beginRPCForNsp(waitCtx, nsp)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		return nil, err
	}
	defer cleanupSub()

	expectedUIDs, err := e.discoverNodes(rpcCtx, nsp, emitterUID)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && rpcCtx.Err() != context.Canceled {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		if errors.Is(err, context.Canceled) && waitCtx.Err() == nil {
			return nil, ErrClusterClosed
		}
		return nil, err
	}
	if len(expectedUIDs) == 0 {
		return []*RemoteSocket{}, nil
	}

	reqID := randomClusterID()
	w := &emitterRPCWaiter{
		isFetch:     true,
		missingUIDs: make(map[ServerID]struct{}, len(expectedUIDs)),
		doneCh:      make(chan struct{}),
	}
	for uid := range expectedUIDs {
		w.missingUIDs[uid] = struct{}{}
	}
	st := e.rpcState()
	st.mu.Lock()
	st.pendingRPC[reqID] = w
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		delete(st.pendingRPC, reqID)
		st.mu.Unlock()
	}()

	bcastOpts := BroadcastOptions{Rooms: rooms, Except: except, Flags: flags}
	wireData, err := MarshalValue(FetchSocketsMessageData{
		Opts:      encodeOptions(bcastOpts),
		RequestID: reqID,
	})
	if err != nil {
		return nil, err
	}
	if _, err := e.bus.Publish(rpcCtx, ClusterMessage{
		UID:  emitterUID,
		NSP:  nsp,
		Type: MessageTypeFetchSockets,
		Data: wireData,
	}); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && rpcCtx.Err() != context.Canceled {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		if errors.Is(err, context.Canceled) && waitCtx.Err() == nil {
			return nil, ErrClusterClosed
		}
		return nil, err
	}

	var details []SocketDetails
	select {
	case <-w.doneCh:
		details = w.snapshotSockets()
	case <-rpcCtx.Done():
		details = w.snapshotSockets()
		out := make([]*RemoteSocket, 0, len(details))
		for _, d := range details {
			out = append(out, newRemoteSocket(nil, d, nil))
		}
		if waitCtx.Err() == nil {
			return out, ErrClusterClosed
		}
		return out, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
	}

	out := make([]*RemoteSocket, 0, len(details))
	for _, d := range details {
		out = append(out, newRemoteSocket(nil, d, nil))
	}
	return out, nil
}

func (e *ClusterEmitter) To(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).To(rooms...)
}

func (e *ClusterEmitter) In(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return e.To(rooms...)
}

func (e *ClusterEmitter) Except(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).Except(rooms...)
}

func (e *ClusterEmitter) Compress(c bool) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).Compress(c)
}

func (e *ClusterEmitter) Volatile() *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).Volatile()
}

func (e *ClusterEmitter) Timeout(d time.Duration) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).Timeout(d)
}

func (e *ClusterEmitter) Emit(event string, args ...any) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).Emit(event, args...)
}

// EmitWithAck broadcasts an event to all connected clients across the cluster and collects their ACK responses.
func (e *ClusterEmitter) EmitWithAck(ctx context.Context, event string, args ...any) ([]any, error) {
	if e == nil {
		return nil, errors.New("socketio: nil cluster emitter")
	}
	return e.emitWithAckForNsp(ctx, e.nsp, BroadcastFlags{}, nil, nil, event, args...)
}

func (e *ClusterEmitter) SocketsJoin(rooms ...Room) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).SocketsJoin(rooms...)
}

func (e *ClusterEmitter) SocketsLeave(rooms ...Room) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).SocketsLeave(rooms...)
}

func (e *ClusterEmitter) DisconnectSockets(closeConn ...bool) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).DisconnectSockets(closeConn...)
}

func (e *ClusterEmitter) ServerSideEmit(event string, args ...any) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).withParent(e).ServerSideEmit(event, args...)
}

// ServerSideEmitWithAck sends a server-side event to all Socket.IO servers in the cluster and collects their responses.
func (e *ClusterEmitter) ServerSideEmitWithAck(ctx context.Context, event string, timeout time.Duration, args ...any) ([]any, error) {
	if e == nil {
		return nil, errors.New("socketio: nil cluster emitter")
	}
	return e.serverSideEmitWithAckForNsp(ctx, e.nsp, timeout, event, args...)
}

// ClusterEmitterBroadcastOperator translates official redis-streams-emitter BroadcastOperator (index.ts:165-398).
type ClusterEmitterBroadcastOperator struct {
	parent      *ClusterEmitter
	bus         ClusterBus
	nsp         string
	rooms       map[Room]struct{}
	exceptRooms map[Room]struct{}
	flags       BroadcastFlags
}

func newClusterEmitterOperator(
	bus ClusterBus,
	nsp string,
	rooms map[Room]struct{},
	exceptRooms map[Room]struct{},
	flags BroadcastFlags,
) *ClusterEmitterBroadcastOperator {
	return &ClusterEmitterBroadcastOperator{
		bus:         bus,
		nsp:         nsp,
		rooms:       cloneStringSet(rooms),
		exceptRooms: cloneStringSet(exceptRooms),
		flags:       flags,
	}
}

func (op *ClusterEmitterBroadcastOperator) withParent(p *ClusterEmitter) *ClusterEmitterBroadcastOperator {
	if op != nil {
		op.parent = p
	}
	return op
}

func (op *ClusterEmitterBroadcastOperator) isClosed() bool {
	return op != nil && op.parent != nil && op.parent.isClosed()
}

func (op *ClusterEmitterBroadcastOperator) cloneWith(rooms, except map[Room]struct{}, flags BroadcastFlags) *ClusterEmitterBroadcastOperator {
	next := newClusterEmitterOperator(op.bus, op.nsp, rooms, except, flags)
	next.parent = op.parent
	return next
}

func (op *ClusterEmitterBroadcastOperator) To(rooms ...Room) *ClusterEmitterBroadcastOperator {
	next := cloneStringSet(op.rooms)
	for _, r := range rooms {
		next[r] = struct{}{}
	}
	return op.cloneWith(next, op.exceptRooms, op.flags)
}

func (op *ClusterEmitterBroadcastOperator) In(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return op.To(rooms...)
}

func (op *ClusterEmitterBroadcastOperator) Except(rooms ...Room) *ClusterEmitterBroadcastOperator {
	next := cloneStringSet(op.exceptRooms)
	for _, r := range rooms {
		next[r] = struct{}{}
	}
	return op.cloneWith(op.rooms, next, op.flags)
}

func (op *ClusterEmitterBroadcastOperator) Compress(c bool) *ClusterEmitterBroadcastOperator {
	nextFlags := op.flags
	b := c
	nextFlags.Compress = &b
	return op.cloneWith(op.rooms, op.exceptRooms, nextFlags)
}

func (op *ClusterEmitterBroadcastOperator) Volatile() *ClusterEmitterBroadcastOperator {
	nextFlags := op.flags
	nextFlags.Volatile = true
	return op.cloneWith(op.rooms, op.exceptRooms, nextFlags)
}

func (op *ClusterEmitterBroadcastOperator) Timeout(d time.Duration) *ClusterEmitterBroadcastOperator {
	if d < 0 {
		d = 0
	}
	nextFlags := op.flags
	td := d
	nextFlags.Timeout = &td
	return op.cloneWith(op.rooms, op.exceptRooms, nextFlags)
}

func (op *ClusterEmitterBroadcastOperator) resolveEmitter() (*ClusterEmitter, bool) {
	if op.parent != nil {
		return op.parent, false
	}
	return NewClusterEmitter(op.bus, op.nsp), true
}

// EmitWithAck broadcasts an event to matching clients across the cluster and collects their ACK responses.
func (op *ClusterEmitterBroadcastOperator) EmitWithAck(ctx context.Context, event string, args ...any) ([]any, error) {
	em, owned := op.resolveEmitter()
	if owned {
		defer em.Close()
	}
	return em.emitWithAckForNsp(ctx, op.nsp, op.flags, op.rooms, op.exceptRooms, event, args...)
}

// FetchSocketsContext fetches matching sockets across all nodes in the cluster via ctx.
func (op *ClusterEmitterBroadcastOperator) FetchSocketsContext(ctx context.Context) ([]*RemoteSocket, error) {
	em, owned := op.resolveEmitter()
	if owned {
		defer em.Close()
	}
	return em.fetchSocketsForNsp(ctx, op.nsp, op.flags, op.rooms, op.exceptRooms)
}

// ServerSideEmitWithAck sends a server-side event to all cluster nodes and collects their responses.
func (op *ClusterEmitterBroadcastOperator) ServerSideEmitWithAck(ctx context.Context, event string, timeout time.Duration, args ...any) ([]any, error) {
	em, owned := op.resolveEmitter()
	if owned {
		defer em.Close()
	}
	return em.serverSideEmitWithAckForNsp(ctx, op.nsp, timeout, event, args...)
}

func (op *ClusterEmitterBroadcastOperator) Emit(event string, args ...any) error {
	if isReservedEvent(event) {
		return ErrReservedEvent
	}
	if op.isClosed() {
		return ErrClusterClosed
	}
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	data := make([]any, 0, 1+len(args))
	data = append(data, event)
	data = append(data, args...)
	pkt := Packet{
		Type: PacketEvent,
		NSP:  op.nsp,
		Data: data,
	}
	var offset string
	if !op.flags.Volatile {
		// Pre-generate a shared fallback CSR offset so Pub/Sub buses (whose Publish returns "")
		// deliver the exact same offset to every node in the cluster.
		offset = nextOffsetFallback()
	}
	wireData, err := MarshalValue(BroadcastMessageData{
		Opts:   encodeOptions(BroadcastOptions{Rooms: op.rooms, Except: op.exceptRooms, Flags: op.flags}),
		Packet: new(toWirePacket(pkt)),
		Offset: offset,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeBroadcast,
		Data: wireData,
	})
	return err
}

func (op *ClusterEmitterBroadcastOperator) SocketsJoin(rooms ...Room) error {
	if op.isClosed() {
		return ErrClusterClosed
	}
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	wireData, err := MarshalValue(RoomMutationMessageData{
		Opts:  encodeOptions(BroadcastOptions{Rooms: op.rooms, Except: op.exceptRooms, Flags: BroadcastFlags{}}),
		Rooms: rooms,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeSocketsJoin,
		Data: wireData,
	})
	return err
}

func (op *ClusterEmitterBroadcastOperator) SocketsLeave(rooms ...Room) error {
	if op.isClosed() {
		return ErrClusterClosed
	}
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	wireData, err := MarshalValue(RoomMutationMessageData{
		Opts:  encodeOptions(BroadcastOptions{Rooms: op.rooms, Except: op.exceptRooms, Flags: BroadcastFlags{}}),
		Rooms: rooms,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeSocketsLeave,
		Data: wireData,
	})
	return err
}

func (op *ClusterEmitterBroadcastOperator) DisconnectSockets(closeConn ...bool) error {
	if op.isClosed() {
		return ErrClusterClosed
	}
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	cls := false
	if len(closeConn) > 0 {
		cls = closeConn[0]
	}
	wireData, err := MarshalValue(RoomMutationMessageData{
		Opts:  encodeOptions(BroadcastOptions{Rooms: op.rooms, Except: op.exceptRooms, Flags: BroadcastFlags{}}),
		Close: cls,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeDisconnectSockets,
		Data: wireData,
	})
	return err
}

func (op *ClusterEmitterBroadcastOperator) ServerSideEmit(event string, args ...any) error {
	if isReservedEvent(event) {
		return ErrReservedEvent
	}
	if op.isClosed() {
		return ErrClusterClosed
	}
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	if len(args) > 0 && isAckFuncArg(args[len(args)-1]) {
		return errors.New("socketio: acknowledgements are not supported in serverSideEmit")
	}
	if len(args) > 0 {
		if _, ok := args[len(args)-1].(AckFunc); ok {
			args = args[:len(args)-1]
		}
	}
	pkt := make([]any, 0, 1+len(args))
	pkt = append(pkt, event)
	pkt = append(pkt, args...)
	wireData, err := MarshalValue(ServerSideEmitMessageData{
		Packet: pkt,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeServerSideEmit,
		Data: wireData,
	})
	return err
}
