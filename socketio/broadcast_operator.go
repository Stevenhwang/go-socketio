package socketio

import (
	"context"
	"sync"
	"time"
)

// Direct translation of socket.io/packages/socket.io/lib/broadcast-operator.ts.

// broadcastWithAckCancelable is an optional extension implemented by adapters (such as ClusterAdapterWithHeartbeat)
// that support explicit cleanup of pending broadcastWithAck state when EmitWithAck completes or cancels,
// and provide an abort channel closed if the adapter closes while waiting for acknowledgements.
type broadcastWithAckCancelable interface {
	broadcastWithAckCancelable(
		packet *Packet,
		opts BroadcastOptions,
		clientCountCallback func(int),
		ack func([]any),
	) (cancel func(), abortCh <-chan struct{}, err error)
}

// BroadcastOperator translates official BroadcastOperator (broadcast-operator.ts:20-476).
type BroadcastOperator struct {
	adapter              Adapter
	rooms                map[Room]struct{}
	exceptRooms          map[Room]struct{}
	flags                BroadcastFlags
	expectSingleResponse bool
}

func newBroadcastOperator(
	adapter Adapter,
	rooms map[Room]struct{},
	exceptRooms map[Room]struct{},
	flags BroadcastFlags,
	expectSingleResponse bool,
) *BroadcastOperator {
	return &BroadcastOperator{
		adapter:              adapter,
		rooms:                cloneStringSet(rooms),
		exceptRooms:          cloneStringSet(exceptRooms),
		flags:                flags,
		expectSingleResponse: expectSingleResponse,
	}
}

// To targets rooms when emitting (matching broadcast-operator.ts:48-61).
func (b *BroadcastOperator) To(rooms ...Room) *BroadcastOperator {
	nextRooms := cloneStringSet(b.rooms)
	for _, r := range rooms {
		nextRooms[r] = struct{}{}
	}
	return newBroadcastOperator(b.adapter, nextRooms, b.exceptRooms, b.flags, b.expectSingleResponse)
}

// In is an alias for To (matching broadcast-operator.ts:73-75).
func (b *BroadcastOperator) In(rooms ...Room) *BroadcastOperator {
	return b.To(rooms...)
}

// Except excludes rooms when emitting (matching broadcast-operator.ts:93-106).
func (b *BroadcastOperator) Except(rooms ...Room) *BroadcastOperator {
	nextExcept := cloneStringSet(b.exceptRooms)
	for _, r := range rooms {
		nextExcept[r] = struct{}{}
	}
	return newBroadcastOperator(b.adapter, b.rooms, nextExcept, b.flags, b.expectSingleResponse)
}

// Compress sets the compress flag (matching broadcast-operator.ts:117-125).
func (b *BroadcastOperator) Compress(compress bool) *BroadcastOperator {
	nextFlags := b.flags
	c := compress
	nextFlags.Compress = &c
	return newBroadcastOperator(b.adapter, b.rooms, b.exceptRooms, nextFlags, b.expectSingleResponse)
}

// Volatile marks subsequent emits as volatile (matching broadcast-operator.ts:137-145).
func (b *BroadcastOperator) Volatile() *BroadcastOperator {
	nextFlags := b.flags
	nextFlags.Volatile = true
	return newBroadcastOperator(b.adapter, b.rooms, b.exceptRooms, nextFlags, b.expectSingleResponse)
}

// Local restricts subsequent broadcasts to the current node (matching broadcast-operator.ts:156-164).
func (b *BroadcastOperator) Local() *BroadcastOperator {
	nextFlags := b.flags
	nextFlags.Local = true
	return newBroadcastOperator(b.adapter, b.rooms, b.exceptRooms, nextFlags, b.expectSingleResponse)
}

// Timeout sets a timeout for subsequent emitWithAck operations (matching broadcast-operator.ts:180-186).
func (b *BroadcastOperator) Timeout(d time.Duration) *BroadcastOperator {
	if d < 0 {
		d = 0
	}
	nextFlags := b.flags
	td := d
	nextFlags.Timeout = &td
	return newBroadcastOperator(b.adapter, b.rooms, b.exceptRooms, nextFlags, b.expectSingleResponse)
}

// Emit broadcasts an event to matching clients (matching broadcast-operator.ts:209-233).
func (b *BroadcastOperator) Emit(event string, args ...any) error {
	if isReservedEvent(event) {
		return ErrReservedEvent
	}
	if b.adapter == nil {
		return ErrUnsupported
	}
	data := make([]any, 0, 1+len(args))
	data = append(data, event)
	data = append(data, args...)
	pkt := Packet{
		Type: PacketEvent,
		Data: data,
	}
	return b.adapter.Broadcast(&pkt, BroadcastOptions{
		Rooms:  b.rooms,
		Except: b.exceptRooms,
		Flags:  b.flags,
	})
}

// EmitWithAck emits an event and waits for acknowledgements from all matching clients
// (matching broadcast-operator.ts:235-339).
func (b *BroadcastOperator) EmitWithAck(ctx context.Context, event string, args ...any) ([]any, error) {
	if isReservedEvent(event) {
		return nil, ErrReservedEvent
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.adapter == nil {
		return nil, ErrUnsupported
	}

	data := make([]any, 0, 1+len(args))
	data = append(data, event)
	data = append(data, args...)
	pkt := Packet{
		Type: PacketEvent,
		Data: data,
	}

	waitCtx := ctx
	var cancel context.CancelFunc
	if b.flags.Timeout != nil {
		waitCtx, cancel = context.WithTimeout(ctx, *b.flags.Timeout)
		defer cancel()
	}

	var mu sync.Mutex
	timedOut := false
	done := false
	var responses []any
	var serverCountErr error
	var expectedServerCount = -1
	var actualServerCount = 0
	var expectedClientCount = 0

	doneCh := make(chan struct{})
	closeDone := func() {
		if !done {
			done = true
			close(doneCh)
		}
	}

	var pktID = -1
	bcastOpts := BroadcastOptions{
		Rooms:  b.rooms,
		Except: b.exceptRooms,
		Flags:  b.flags,
	}
	onClientCount := func(clientCount int) {
		mu.Lock()
		expectedClientCount += clientCount
		actualServerCount++
		if !timedOut && expectedServerCount >= 0 && actualServerCount >= expectedServerCount && len(responses) >= expectedClientCount {
			closeDone()
		}
		mu.Unlock()
	}
	onAck := func(args []any) {
		var resp any
		if len(args) == 1 {
			resp = args[0]
		} else if len(args) > 1 {
			resp = args
		}
		mu.Lock()
		if !timedOut {
			responses = append(responses, resp)
			if expectedServerCount >= 0 && actualServerCount >= expectedServerCount && len(responses) >= expectedClientCount {
				closeDone()
			}
		}
		mu.Unlock()
	}

	var cancelBcast func()
	var abortCh <-chan struct{}
	var err error
	if cancelable, ok := b.adapter.(broadcastWithAckCancelable); ok {
		cancelBcast, abortCh, err = cancelable.broadcastWithAckCancelable(&pkt, bcastOpts, onClientCount, onAck)
	} else {
		err = b.adapter.BroadcastWithAck(&pkt, bcastOpts, onClientCount, onAck)
	}
	if err != nil {
		return nil, err
	}
	if cancelBcast != nil {
		defer cancelBcast()
	}
	if pkt.ID != nil {
		pktID = *pkt.ID
	}

	// Determine expected server count (matching broadcast-operator.ts:303-306).
	// When flags.Local is set, only 1 server (this node) receives the broadcast.
	go func() {
		var sc int
		var scErr error
		if b.flags.Local {
			sc = 1
		} else {
			sc, scErr = b.adapter.ServerCount(waitCtx)
		}
		mu.Lock()
		if !timedOut {
			if scErr != nil {
				serverCountErr = scErr
				closeDone()
			} else {
				expectedServerCount = sc
				if actualServerCount >= expectedServerCount && len(responses) >= expectedClientCount {
					closeDone()
				}
			}
		}
		mu.Unlock()
	}()

	formatOut := func() []any {
		out := append([]any(nil), responses...)
		if b.expectSingleResponse {
			if len(out) > 0 {
				return []any{out[0]}
			}
			return nil
		}
		return out
	}

	select {
	case <-doneCh:
		mu.Lock()
		timedOut = true
		out := formatOut()
		scErr := serverCountErr
		id := pktID
		mu.Unlock()
		if scErr != nil {
			if id >= 0 && b.adapter != nil {
				b.adapter.ClearAck(id)
			}
			return out, scErr
		}
		return out, nil
	case <-abortCh:
		mu.Lock()
		timedOut = true
		out := formatOut()
		id := pktID
		mu.Unlock()
		if id >= 0 && b.adapter != nil {
			b.adapter.ClearAck(id)
		}
		return out, ErrClusterClosed
	case <-waitCtx.Done():
		mu.Lock()
		if done {
			timedOut = true
			out := formatOut()
			scErr := serverCountErr
			mu.Unlock()
			return out, scErr
		}
		timedOut = true
		out := append([]any(nil), responses...)
		id := pktID
		mu.Unlock()

		// Official broadcast-operator.ts:246-250: remove pending ack id from local sockets (including id 0!).
		if id >= 0 && b.adapter != nil {
			b.adapter.ClearAck(id)
		}
		if b.flags.Timeout != nil && ctx.Err() == nil {
			return out, ErrAckTimeout
		}
		return out, ctx.Err()
	}
}

// AllSockets returns matching socket IDs (matching broadcast-operator.ts:347-354).
func (b *BroadcastOperator) AllSockets() (map[SocketID]struct{}, error) {
	if b.adapter == nil {
		return nil, ErrUnsupported
	}
	return b.adapter.Sockets(b.rooms)
}

// FetchSockets returns matching local or remote sockets (matching broadcast-operator.ts:380-399).
func (b *BroadcastOperator) FetchSockets() ([]*RemoteSocket, error) {
	return b.FetchSocketsContext(context.Background())
}

// FetchSocketsContext returns matching local or remote sockets with cancellation via ctx.
func (b *BroadcastOperator) FetchSocketsContext(ctx context.Context) ([]*RemoteSocket, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.adapter == nil {
		return nil, ErrUnsupported
	}
	details, err := b.adapter.FetchSockets(BroadcastOptions{
		Rooms:   b.rooms,
		Except:  b.exceptRooms,
		Flags:   b.flags,
		Context: ctx,
	})
	if err != nil {
		return nil, err
	}
	out := make([]*RemoteSocket, 0, len(details))
	var nsp *Namespace
	if b.adapter != nil {
		nsp = b.adapter.Namespace()
	}
	for _, d := range details {
		var localSock *Socket
		if nsp != nil {
			localSock = nsp.nspGetSocket(d.ID)
		}
		out = append(out, newRemoteSocket(b.adapter, d, localSock))
	}
	return out, nil
}

// SocketsJoin makes matching sockets join rooms (matching broadcast-operator.ts:416-425).
func (b *BroadcastOperator) SocketsJoin(rooms ...Room) error {
	if b.adapter == nil {
		return ErrUnsupported
	}
	return b.adapter.AddSockets(BroadcastOptions{
		Rooms:  b.rooms,
		Except: b.exceptRooms,
		Flags:  b.flags,
	}, rooms)
}

// SocketsLeave makes matching sockets leave rooms (matching broadcast-operator.ts:441-450).
func (b *BroadcastOperator) SocketsLeave(rooms ...Room) error {
	if b.adapter == nil {
		return ErrUnsupported
	}
	return b.adapter.DelSockets(BroadcastOptions{
		Rooms:  b.rooms,
		Except: b.exceptRooms,
		Flags:  b.flags,
	}, rooms)
}

// DisconnectSockets disconnects matching sockets (matching broadcast-operator.ts:466-475).
func (b *BroadcastOperator) DisconnectSockets(closeConn ...bool) error {
	if b.adapter == nil {
		return ErrUnsupported
	}
	cls := false
	if len(closeConn) > 0 {
		cls = closeConn[0]
	}
	return b.adapter.DisconnectSockets(BroadcastOptions{
		Rooms:  b.rooms,
		Except: b.exceptRooms,
		Flags:  b.flags,
	}, cls)
}

// RemoteSocket translates official RemoteSocket (broadcast-operator.ts:491-580).
type RemoteSocket struct {
	ID        SocketID
	Handshake Handshake
	Rooms     []Room
	Data      any

	adapter  Adapter
	local    *Socket
	operator *BroadcastOperator
}

func newRemoteSocket(adapter Adapter, details SocketDetails, local *Socket) *RemoteSocket {
	rooms := make([]Room, len(details.Rooms))
	copy(rooms, details.Rooms)
	op := newBroadcastOperator(
		adapter,
		map[Room]struct{}{details.ID: {}},
		nil,
		BroadcastFlags{},
		true,
	)
	return &RemoteSocket{
		ID:        details.ID,
		Handshake: details.Handshake,
		Rooms:     rooms,
		Data:      details.Data,
		adapter:   adapter,
		local:     local,
		operator:  op,
	}
}

// Timeout returns a BroadcastOperator with timeout set for this remote socket (matching broadcast-operator.ts:539-543).
func (r *RemoteSocket) Timeout(d time.Duration) *BroadcastOperator {
	if d < 0 {
		d = 0
	}
	if r.local != nil {
		ad := r.adapter
		if ad == nil {
			ad = r.local.adapter
		}
		return newBroadcastOperator(
			ad,
			map[Room]struct{}{r.ID: {}},
			nil,
			BroadcastFlags{Timeout: &d},
			true,
		)
	}
	return r.operator.Timeout(d)
}

// Emit sends an event to this remote/local socket (matching broadcast-operator.ts:545-550).
func (r *RemoteSocket) Emit(event string, args ...any) error {
	if r.local != nil {
		return r.local.Emit(event, args...)
	}
	return r.operator.Emit(event, args...)
}

// EmitWithAck sends an event and waits for acknowledgement from this socket.
func (r *RemoteSocket) EmitWithAck(ctx context.Context, event string, args ...any) (any, error) {
	if r.local != nil {
		return r.local.EmitWithAck(ctx, event, args...)
	}
	resps, err := r.operator.EmitWithAck(ctx, event, args...)
	if err != nil {
		return nil, err
	}
	if len(resps) == 0 {
		return nil, nil
	}
	return resps[0], nil
}

// EmitWithAckArgs sends an event and waits for all acknowledgement arguments from this socket.
func (r *RemoteSocket) EmitWithAckArgs(ctx context.Context, event string, args ...any) ([]any, error) {
	if r.local != nil {
		return r.local.EmitWithAckArgs(ctx, event, args...)
	}
	return r.operator.EmitWithAck(ctx, event, args...)
}

// Join makes this socket join rooms (matching broadcast-operator.ts:557-559).
func (r *RemoteSocket) Join(rooms ...Room) error {
	if r.local != nil {
		return r.local.Join(rooms...)
	}
	return r.operator.SocketsJoin(rooms...)
}

// Leave makes this socket leave a room (matching broadcast-operator.ts:566-568).
func (r *RemoteSocket) Leave(room Room) error {
	if r.local != nil {
		return r.local.Leave(room)
	}
	return r.operator.SocketsLeave(room)
}

// Disconnect disconnects this socket (matching broadcast-operator.ts:576-579).
func (r *RemoteSocket) Disconnect(closeConn ...bool) error {
	cls := false
	if len(closeConn) > 0 {
		cls = closeConn[0]
	}
	if r.local != nil {
		r.local.Disconnect(cls)
		return nil
	}
	return r.operator.DisconnectSockets(cls)
}
