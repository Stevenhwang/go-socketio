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

// ClusterEmitter broadcasts events and room mutations into a Socket.IO cluster via a ClusterBus
// without needing direct access to a Server instance.
// Zero-value-safe only via NewClusterEmitter; call Close() to release any lazily created RPC subscription.
type ClusterEmitter struct {
	bus ClusterBus
	nsp string

	rpcMu       sync.Mutex
	emitterUID  ServerID
	unsub       func()
	pendingPong map[string]*emitterPongWaiter
	pendingAck  map[string]*emitterAckWaiter
	pendingRPC  map[string]*emitterRPCWaiter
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
		bus:         bus,
		nsp:         name,
		pendingPong: make(map[string]*emitterPongWaiter),
		pendingAck:  make(map[string]*emitterAckWaiter),
		pendingRPC:  make(map[string]*emitterRPCWaiter),
	}
}

// Close releases any internal ClusterBus subscription opened for RPC methods (EmitWithAck,
// ServerSideEmitWithAck, FetchSocketsContext). It does NOT close the underlying ClusterBus.
func (e *ClusterEmitter) Close() error {
	if e == nil {
		return nil
	}
	e.rpcMu.Lock()
	unsub := e.unsub
	e.unsub = nil
	e.pendingPong = make(map[string]*emitterPongWaiter)
	e.pendingAck = make(map[string]*emitterAckWaiter)
	e.pendingRPC = make(map[string]*emitterRPCWaiter)
	e.rpcMu.Unlock()
	if unsub != nil {
		unsub()
	}
	return nil
}

// Of returns a new ClusterEmitter targeting namespace nsp.
func (e *ClusterEmitter) Of(nsp string) *ClusterEmitter {
	return &ClusterEmitter{
		bus:         e.bus,
		nsp:         normalizeEmitterNsp(nsp),
		pendingPong: make(map[string]*emitterPongWaiter),
		pendingAck:  make(map[string]*emitterAckWaiter),
		pendingRPC:  make(map[string]*emitterRPCWaiter),
	}
}

func (e *ClusterEmitter) ensureSubscribed() (ServerID, error) {
	if e == nil || e.bus == nil {
		return "", errors.New("socketio: nil cluster bus")
	}
	e.rpcMu.Lock()
	if e.pendingPong == nil {
		e.pendingPong = make(map[string]*emitterPongWaiter)
		e.pendingAck = make(map[string]*emitterAckWaiter)
		e.pendingRPC = make(map[string]*emitterRPCWaiter)
	}
	if e.unsub != nil && e.emitterUID != "" {
		uid := e.emitterUID
		e.rpcMu.Unlock()
		return uid, nil
	}
	if e.emitterUID == "" {
		e.emitterUID = ServerID(EmitterUID + ":" + randomClusterID())
	}
	uid := e.emitterUID
	e.rpcMu.Unlock()

	var unsub func()
	var err error
	if nodeBus, ok := e.bus.(interface {
		SubscribeNode(uid ServerID, onMessage func(msg ClusterMessage, offset string), onResponse func(resp ClusterResponse)) (func(), error)
	}); ok {
		unsub, err = nodeBus.SubscribeNode(uid, nil, e.onResponse)
	} else {
		unsub, err = e.bus.Subscribe(nil, e.onResponse)
	}
	if err != nil {
		return "", err
	}

	e.rpcMu.Lock()
	if e.unsub != nil {
		// Another goroutine subscribed concurrently; discard duplicate subscription.
		e.rpcMu.Unlock()
		unsub()
		return e.emitterUID, nil
	}
	e.unsub = unsub
	e.rpcMu.Unlock()
	return uid, nil
}

func (e *ClusterEmitter) onResponse(resp ClusterResponse) {
	if resp.NSP != "" && resp.NSP != e.nsp {
		return
	}
	switch resp.Type {
	case MessageTypeEmitterPong:
		var pong EmitterPongData
		if err := UnmarshalValue(resp.Data, &pong); err != nil {
			return
		}
		if pong.UID == "" {
			pong.UID = resp.UID
		}
		e.rpcMu.Lock()
		w := e.pendingPong[pong.RequestID]
		e.rpcMu.Unlock()
		if w != nil {
			w.record(pong)
		}

	case MessageTypeBroadcastClientCount:
		var data BroadcastClientCountData
		if err := UnmarshalValue(resp.Data, &data); err != nil {
			return
		}
		e.rpcMu.Lock()
		w := e.pendingAck[data.RequestID]
		e.rpcMu.Unlock()
		if w != nil {
			w.recordClientCount(resp.UID, data.ClientCount)
		}

	case MessageTypeBroadcastAck:
		var data BroadcastAckData
		if err := UnmarshalValue(resp.Data, &data); err != nil {
			return
		}
		ackArgs, _ := toEventArgsSlice(decodeBinarySafe(data.Packet))
		e.rpcMu.Lock()
		w := e.pendingAck[data.RequestID]
		e.rpcMu.Unlock()
		if w != nil {
			w.recordAck(ackArgs)
		}

	case MessageTypeFetchSocketsResponse:
		var data FetchSocketsResponseData
		if err := UnmarshalValue(resp.Data, &data); err != nil {
			return
		}
		e.rpcMu.Lock()
		w := e.pendingRPC[data.RequestID]
		e.rpcMu.Unlock()
		if w != nil && w.isFetch {
			w.recordFetch(resp.UID, data.Sockets)
		}

	case MessageTypeServerSideEmitResponse:
		var data ServerSideEmitResponseData
		if err := UnmarshalValue(resp.Data, &data); err != nil {
			return
		}
		decoded := decodeBinarySafe(data.Packet)
		e.rpcMu.Lock()
		w := e.pendingRPC[data.RequestID]
		e.rpcMu.Unlock()
		if w != nil && !w.isFetch {
			w.recordSSE(resp.UID, decoded)
		}
	}
}

func (e *ClusterEmitter) discoverNodes(ctx context.Context, emitterUID ServerID) (map[ServerID]struct{}, error) {
	reqID := randomClusterID()
	w := &emitterPongWaiter{
		seen:    make(map[ServerID]struct{}),
		targets: make(map[ServerID]struct{}),
		target:  1,
		doneCh:  make(chan struct{}),
	}
	e.rpcMu.Lock()
	e.pendingPong[reqID] = w
	e.rpcMu.Unlock()
	defer func() {
		e.rpcMu.Lock()
		delete(e.pendingPong, reqID)
		e.rpcMu.Unlock()
	}()

	wireData, err := MarshalValue(EmitterPingData{RequestID: reqID})
	if err != nil {
		return nil, err
	}
	if _, err := e.bus.Publish(ctx, ClusterMessage{
		UID:  emitterUID,
		NSP:  e.nsp,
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

func (e *ClusterEmitter) emitWithAckInternal(ctx context.Context, flags BroadcastFlags, rooms, except map[Room]struct{}, event string, args ...any) ([]any, error) {
	if isReservedEvent(event) {
		return nil, ErrReservedEvent
	}
	if e == nil || e.bus == nil {
		return nil, errors.New("socketio: nil cluster bus")
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	waitCtx, cancel, explicitTimeout := e.resolveRPCCtx(ctx, flags.Timeout)
	defer cancel()

	emitterUID, err := e.ensureSubscribed()
	if err != nil {
		return nil, err
	}
	expectedUIDs, err := e.discoverNodes(waitCtx, emitterUID)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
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
	e.rpcMu.Lock()
	e.pendingAck[reqID] = w
	e.rpcMu.Unlock()
	defer func() {
		e.rpcMu.Lock()
		delete(e.pendingAck, reqID)
		e.rpcMu.Unlock()
	}()

	data := make([]any, 0, 1+len(args))
	data = append(data, event)
	data = append(data, args...)
	pkt := Packet{
		Type: PacketEvent,
		NSP:  e.nsp,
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
	if _, err := e.bus.Publish(waitCtx, ClusterMessage{
		UID:  emitterUID,
		NSP:  e.nsp,
		Type: MessageTypeBroadcast,
		Data: wireData,
	}); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		return nil, err
	}

	select {
	case <-w.doneCh:
		return w.snapshotResponses(), nil
	case <-waitCtx.Done():
		return w.snapshotResponses(), e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
	}
}

func (e *ClusterEmitter) serverSideEmitWithAckInternal(ctx context.Context, timeout time.Duration, event string, args ...any) ([]any, error) {
	if isReservedEvent(event) {
		return nil, ErrReservedEvent
	}
	if e == nil || e.bus == nil {
		return nil, errors.New("socketio: nil cluster bus")
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	var timeoutPtr *time.Duration
	if timeout > 0 {
		td := timeout
		timeoutPtr = &td
	}
	waitCtx, cancel, explicitTimeout := e.resolveRPCCtx(ctx, timeoutPtr)
	defer cancel()

	emitterUID, err := e.ensureSubscribed()
	if err != nil {
		return nil, err
	}
	expectedUIDs, err := e.discoverNodes(waitCtx, emitterUID)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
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
	e.rpcMu.Lock()
	e.pendingRPC[reqID] = w
	e.rpcMu.Unlock()
	defer func() {
		e.rpcMu.Lock()
		delete(e.pendingRPC, reqID)
		e.rpcMu.Unlock()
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
	if _, err := e.bus.Publish(waitCtx, ClusterMessage{
		UID:  emitterUID,
		NSP:  e.nsp,
		Type: MessageTypeServerSideEmit,
		Data: wireData,
	}); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
		}
		return nil, err
	}

	select {
	case <-w.doneCh:
		return w.snapshotSSE(), nil
	case <-waitCtx.Done():
		return w.snapshotSSE(), e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
	}
}

func (e *ClusterEmitter) FetchSocketsContext(ctx context.Context, flags BroadcastFlags, rooms, except map[Room]struct{}) ([]*RemoteSocket, error) {
	if e == nil || e.bus == nil {
		return nil, errors.New("socketio: nil cluster bus")
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	waitCtx, cancel, explicitTimeout := e.resolveRPCCtx(ctx, flags.Timeout)
	defer cancel()

	emitterUID, err := e.ensureSubscribed()
	if err != nil {
		return nil, err
	}
	expectedUIDs, err := e.discoverNodes(waitCtx, emitterUID)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, e.rpcTimeoutErr(ctx, waitCtx, explicitTimeout)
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
	e.rpcMu.Lock()
	e.pendingRPC[reqID] = w
	e.rpcMu.Unlock()
	defer func() {
		e.rpcMu.Lock()
		delete(e.pendingRPC, reqID)
		e.rpcMu.Unlock()
	}()

	bcastOpts := BroadcastOptions{Rooms: rooms, Except: except, Flags: flags}
	wireData, err := MarshalValue(FetchSocketsMessageData{
		Opts:      encodeOptions(bcastOpts),
		RequestID: reqID,
	})
	if err != nil {
		return nil, err
	}
	if _, err := e.bus.Publish(waitCtx, ClusterMessage{
		UID:  emitterUID,
		NSP:  e.nsp,
		Type: MessageTypeFetchSockets,
		Data: wireData,
	}); err != nil {
		return nil, err
	}

	var details []SocketDetails
	select {
	case <-w.doneCh:
		details = w.snapshotSockets()
	case <-waitCtx.Done():
		details = w.snapshotSockets()
		out := make([]*RemoteSocket, 0, len(details))
		for _, d := range details {
			out = append(out, newRemoteSocket(nil, d, nil))
		}
		return out, e.rpcTimeoutErr(ctx, waitCtx, flags.Timeout != nil)
	}

	out := make([]*RemoteSocket, 0, len(details))
	for _, d := range details {
		out = append(out, newRemoteSocket(nil, d, nil))
	}
	return out, nil
}

func (e *ClusterEmitter) To(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).To(rooms...)
}

func (e *ClusterEmitter) In(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return e.To(rooms...)
}

func (e *ClusterEmitter) Except(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).Except(rooms...)
}

func (e *ClusterEmitter) Compress(c bool) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).Compress(c)
}

func (e *ClusterEmitter) Volatile() *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).Volatile()
}

func (e *ClusterEmitter) Timeout(d time.Duration) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).Timeout(d)
}

func (e *ClusterEmitter) Emit(event string, args ...any) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).Emit(event, args...)
}

// EmitWithAck broadcasts an event to all connected clients across the cluster and collects their ACK responses.
func (e *ClusterEmitter) EmitWithAck(ctx context.Context, event string, args ...any) ([]any, error) {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).EmitWithAck(ctx, event, args...)
}

func (e *ClusterEmitter) SocketsJoin(rooms ...Room) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).SocketsJoin(rooms...)
}

func (e *ClusterEmitter) SocketsLeave(rooms ...Room) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).SocketsLeave(rooms...)
}

func (e *ClusterEmitter) DisconnectSockets(closeConn ...bool) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).DisconnectSockets(closeConn...)
}

func (e *ClusterEmitter) ServerSideEmit(event string, args ...any) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).ServerSideEmit(event, args...)
}

// ServerSideEmitWithAck sends a server-side event to all Socket.IO servers in the cluster and collects their responses.
func (e *ClusterEmitter) ServerSideEmitWithAck(ctx context.Context, event string, timeout time.Duration, args ...any) ([]any, error) {
	if e == nil {
		return nil, errors.New("socketio: nil cluster emitter")
	}
	return e.serverSideEmitWithAckInternal(ctx, timeout, event, args...)
}

// ClusterEmitterBroadcastOperator translates official redis-streams-emitter BroadcastOperator (index.ts:165-398).
type ClusterEmitterBroadcastOperator struct {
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

func (op *ClusterEmitterBroadcastOperator) To(rooms ...Room) *ClusterEmitterBroadcastOperator {
	next := cloneStringSet(op.rooms)
	for _, r := range rooms {
		next[r] = struct{}{}
	}
	return newClusterEmitterOperator(op.bus, op.nsp, next, op.exceptRooms, op.flags)
}

func (op *ClusterEmitterBroadcastOperator) In(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return op.To(rooms...)
}

func (op *ClusterEmitterBroadcastOperator) Except(rooms ...Room) *ClusterEmitterBroadcastOperator {
	next := cloneStringSet(op.exceptRooms)
	for _, r := range rooms {
		next[r] = struct{}{}
	}
	return newClusterEmitterOperator(op.bus, op.nsp, op.rooms, next, op.flags)
}

func (op *ClusterEmitterBroadcastOperator) Compress(c bool) *ClusterEmitterBroadcastOperator {
	nextFlags := op.flags
	b := c
	nextFlags.Compress = &b
	return newClusterEmitterOperator(op.bus, op.nsp, op.rooms, op.exceptRooms, nextFlags)
}

func (op *ClusterEmitterBroadcastOperator) Volatile() *ClusterEmitterBroadcastOperator {
	nextFlags := op.flags
	nextFlags.Volatile = true
	return newClusterEmitterOperator(op.bus, op.nsp, op.rooms, op.exceptRooms, nextFlags)
}

func (op *ClusterEmitterBroadcastOperator) Timeout(d time.Duration) *ClusterEmitterBroadcastOperator {
	if d < 0 {
		d = 0
	}
	nextFlags := op.flags
	td := d
	nextFlags.Timeout = &td
	return newClusterEmitterOperator(op.bus, op.nsp, op.rooms, op.exceptRooms, nextFlags)
}

func (op *ClusterEmitterBroadcastOperator) newEmitter() *ClusterEmitter {
	return NewClusterEmitter(op.bus, op.nsp)
}

// EmitWithAck broadcasts an event to matching clients across the cluster and collects their ACK responses.
func (op *ClusterEmitterBroadcastOperator) EmitWithAck(ctx context.Context, event string, args ...any) ([]any, error) {
	return op.newEmitter().emitWithAckInternal(ctx, op.flags, op.rooms, op.exceptRooms, event, args...)
}

// FetchSocketsContext fetches matching sockets across all nodes in the cluster via ctx.
func (op *ClusterEmitterBroadcastOperator) FetchSocketsContext(ctx context.Context) ([]*RemoteSocket, error) {
	return op.newEmitter().FetchSocketsContext(ctx, op.flags, op.rooms, op.exceptRooms)
}

// ServerSideEmitWithAck sends a server-side event to all cluster nodes and collects their responses.
func (op *ClusterEmitterBroadcastOperator) ServerSideEmitWithAck(ctx context.Context, event string, timeout time.Duration, args ...any) ([]any, error) {
	return op.newEmitter().serverSideEmitWithAckInternal(ctx, timeout, event, args...)
}

func (op *ClusterEmitterBroadcastOperator) Emit(event string, args ...any) error {
	if isReservedEvent(event) {
		return ErrReservedEvent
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
