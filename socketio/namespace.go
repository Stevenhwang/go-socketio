package socketio

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Namespace represents a multiplexed Socket.IO communication channel (default "/").
type Namespace struct {
	name      string
	server    *Server
	isDynamic bool
	parent    *ParentNamespace

	ackSeq       atomic.Int64
	pendingCount atomic.Int32

	mu                  sync.RWMutex
	middlewares         []MiddlewareFunc
	connHandlers        []func(*Socket)
	serverSideListeners map[string][]serverSideListener
	sockets             map[string]*Socket
	pendingRecoveryPIDs map[string]struct{}
	cleanupEmpty        *bool

	adapter Adapter

	hookMu        sync.RWMutex
	createRoomFns []func(room string)
	deleteRoomFns []func(room string)
	joinRoomFns   []func(room, sid string)
	leaveRoomFns  []func(room, sid string)

	initErrMu sync.RWMutex
	initErr   error
}

func newNamespace(name string, srv *Server) (*Namespace, error) {
	nsp := &Namespace{
		name:    name,
		server:  srv,
		sockets: make(map[string]*Socket),
	}
	adapterFac := srv.Adapter()
	if adapterFac != nil {
		nsp.adapter = adapterFac(nsp)
	}
	if nsp.adapter == nil {
		nsp.adapter = NewMemoryAdapter(nsp)
	}
	if srv == nil || srv.isOpen() {
		if err := nsp.adapter.Init(); err != nil {
			_ = nsp.adapter.Close()
			wrapped := fmt.Errorf("%w: nsp=%s: %w", ErrAdapterInitFailed, name, err)
			nsp.setInitErr(wrapped)
			if srv != nil {
				srv.rc.logger.Error("socketio: adapter init failed", "nsp", name, "err", err)
			}
			return nsp, wrapped
		}
	}
	return nsp, nil
}

// AdapterInitError returns any error encountered while initializing this namespace's Adapter.
func (n *Namespace) AdapterInitError() error {
	n.initErrMu.RLock()
	err := n.initErr
	n.initErrMu.RUnlock()
	return err
}

func (n *Namespace) setInitErr(err error) {
	n.initErrMu.Lock()
	n.initErr = err
	n.initErrMu.Unlock()
}

func (n *Namespace) clearInitErr() {
	n.setInitErr(nil)
}

func (n *Namespace) localMemoryAdapter() *MemoryAdapter {
	a := n.getAdapter()
	switch v := a.(type) {
	case *MemoryAdapter:
		return v
	case *ClusterAdapter:
		return v.MemoryAdapter
	case *ClusterAdapterWithHeartbeat:
		if v.ClusterAdapter != nil {
			return v.ClusterAdapter.MemoryAdapter
		}
	}
	return nil
}

// Name returns the normalized namespace name (e.g. "/" or "/admin").
func (n *Namespace) Name() string { return n.name }

// Server returns the Socket.IO Server owning this namespace.
func (n *Namespace) Server() *Server { return n.server }

// Adapter returns the room/broadcast adapter bound to this namespace.
func (n *Namespace) Adapter() Adapter { return n.getAdapter() }

func (n *Namespace) getAdapter() Adapter {
	n.mu.RLock()
	a := n.adapter
	n.mu.RUnlock()
	return a
}

func (n *Namespace) setAdapter(a Adapter) {
	n.mu.Lock()
	n.adapter = a
	n.mu.Unlock()
}

func (n *Namespace) swapAdapter(a Adapter) Adapter {
	n.mu.Lock()
	old := n.adapter
	n.adapter = a
	n.mu.Unlock()
	return old
}

func (n *Namespace) hasSockets() bool {
	n.mu.RLock()
	has := len(n.sockets) > 0
	n.mu.RUnlock()
	return has
}

// Use appends a connection middleware executed before accepting a client into this namespace.
func (n *Namespace) Use(mw MiddlewareFunc) *Namespace {
	if mw == nil {
		return n
	}
	n.mu.Lock()
	n.middlewares = append(n.middlewares, mw)
	n.mu.Unlock()
	return n
}

// OnConnection registers a callback invoked when a socket completes connecting to this namespace.
func (n *Namespace) OnConnection(fn func(s *Socket)) *Namespace {
	if fn == nil {
		return n
	}
	n.mu.Lock()
	n.connHandlers = append(n.connHandlers, fn)
	n.mu.Unlock()
	return n
}

// OffConnection removes connection handlers registered on this namespace.
// When no callbacks are supplied, all connection handlers are removed.
// When one or more callbacks are supplied, the first matching occurrence of each callback is removed
// (matching official namespace.off("connection", fn)).
func (n *Namespace) OffConnection(fn ...func(s *Socket)) *Namespace {
	n.mu.Lock()
	if len(fn) == 0 {
		n.connHandlers = nil
		n.mu.Unlock()
		return n
	}
	list := n.connHandlers
	for _, target := range fn {
		if target == nil {
			continue
		}
		for i, cur := range list {
			if sameFuncPtr(cur, target) {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
	}
	n.connHandlers = list
	n.mu.Unlock()
	return n
}

// OnServerSideEvent registers a handler invoked when a ServerSideEmit event arrives for this namespace.
func (n *Namespace) OnServerSideEvent(event string, fn func(ev ServerSideEvent)) *Namespace {
	if fn == nil {
		return n
	}
	n.mu.Lock()
	if n.serverSideListeners == nil {
		n.serverSideListeners = make(map[string][]serverSideListener)
	}
	n.serverSideListeners[event] = append(n.serverSideListeners[event], serverSideListener{fn: fn, once: false})
	n.mu.Unlock()
	return n
}

// OnceServerSideEvent registers a one-shot handler for the next ServerSideEmit event with the given name.
func (n *Namespace) OnceServerSideEvent(event string, fn func(ev ServerSideEvent)) *Namespace {
	if fn == nil {
		return n
	}
	n.mu.Lock()
	if n.serverSideListeners == nil {
		n.serverSideListeners = make(map[string][]serverSideListener)
	}
	n.serverSideListeners[event] = append(n.serverSideListeners[event], serverSideListener{fn: fn, once: true})
	n.mu.Unlock()
	return n
}

// OffServerSideEvent removes all ServerSideEmit handlers registered for event.
func (n *Namespace) OffServerSideEvent(event string) *Namespace {
	n.mu.Lock()
	delete(n.serverSideListeners, event)
	n.mu.Unlock()
	return n
}

// OnCreateRoom registers a hook invoked when a new room is created in this namespace.
func (n *Namespace) OnCreateRoom(fn func(room string)) *Namespace {
	n.addCreateRoomHook(fn)
	return n
}

// OnDeleteRoom registers a hook invoked when a room becomes empty and is deleted in this namespace.
func (n *Namespace) OnDeleteRoom(fn func(room string)) *Namespace {
	n.addDeleteRoomHook(fn)
	return n
}

// OnJoinRoom registers a hook invoked when a socket joins a room in this namespace.
func (n *Namespace) OnJoinRoom(fn func(room, sid string)) *Namespace {
	n.addJoinRoomHook(fn)
	return n
}

// OnLeaveRoom registers a hook invoked when a socket leaves a room in this namespace.
func (n *Namespace) OnLeaveRoom(fn func(room, sid string)) *Namespace {
	n.addLeaveRoomHook(fn)
	return n
}

// ServerSideEmit sends a server-to-server event to all OTHER Socket.IO servers in the cluster.
func (n *Namespace) ServerSideEmit(event string, args ...any) error {
	return emitServerSideEmit(n.getAdapter(), event, args)
}

// ServerSideEmitWithAck sends a server-to-server event and waits for an acknowledgement
// from every other Socket.IO server in the cluster (or until ctx/default timeout expires).
func (n *Namespace) ServerSideEmitWithAck(ctx context.Context, event string, args ...any) ([]AckResult, error) {
	return emitServerSideEmitWithAck(ctx, n.getAdapter(), event, args)
}

func (n *Namespace) dispatchServerSideEvent(ev ServerSideEvent) {
	n.mu.Lock()
	list := n.serverSideListeners[ev.Name]
	matched := make([]serverSideListener, len(list))
	copy(matched, list)
	if len(list) > 0 {
		remaining := make([]serverSideListener, 0, len(list))
		for _, l := range list {
			if !l.once {
				remaining = append(remaining, l)
			}
		}
		if len(remaining) == 0 {
			delete(n.serverSideListeners, ev.Name)
		} else {
			n.serverSideListeners[ev.Name] = remaining
		}
	}
	n.mu.Unlock()

	for _, l := range matched {
		l.fn(ev)
	}
}

func (n *Namespace) middlewaresSnapshot() []MiddlewareFunc {
	n.mu.RLock()
	out := append([]MiddlewareFunc(nil), n.middlewares...)
	n.mu.RUnlock()
	return out
}

func (n *Namespace) connHandlersSnapshot() []func(*Socket) {
	n.mu.RLock()
	out := append([]func(*Socket){}, n.connHandlers...)
	n.mu.RUnlock()
	return out
}

func (n *Namespace) fireConnection(sock *Socket) {
	n.mu.RLock()
	fns := append([]func(*Socket){}, n.connHandlers...)
	n.mu.RUnlock()
	for _, fn := range fns {
		fn(sock)
	}
}

func (n *Namespace) addSocket(sock *Socket) {
	n.mu.Lock()
	n.sockets[sock.ID()] = sock
	n.mu.Unlock()
}

func (n *Namespace) removeSocket(sid string) {
	n.mu.Lock()
	delete(n.sockets, sid)
	n.mu.Unlock()
}

func (n *Namespace) getSocket(sid string) *Socket {
	n.mu.RLock()
	s := n.sockets[sid]
	n.mu.RUnlock()
	return s
}

func (n *Namespace) tryRestoreSession(pid, offset string) (*RestoredSession, bool) {
	store, ok := n.getAdapter().(SessionStore)
	if !ok {
		return nil, false
	}
	return store.RestoreSession(pid, offset)
}

// claimRecoveryPID atomically reserves pid for an in-flight recovery handshake so two
// concurrent reconnects with the same pid cannot both restore into duplicate sockets sharing one sid.
func (n *Namespace) claimRecoveryPID(pid string) bool {
	if pid == "" {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.pendingRecoveryPIDs == nil {
		n.pendingRecoveryPIDs = make(map[string]struct{})
	}
	if _, exists := n.pendingRecoveryPIDs[pid]; exists {
		return false
	}
	n.pendingRecoveryPIDs[pid] = struct{}{}
	return true
}

func (n *Namespace) releaseRecoveryPID(pid string) {
	if pid == "" {
		return
	}
	n.mu.Lock()
	delete(n.pendingRecoveryPIDs, pid)
	n.mu.Unlock()
}

func (n *Namespace) tryConsumeSession(pid string) {
	defer n.releaseRecoveryPID(pid)
	if consumer, ok := n.getAdapter().(SessionConsumer); ok {
		_ = consumer.DeleteSession(pid)
	}
}

func (n *Namespace) isEmptyForCleanup() bool {
	n.mu.RLock()
	empty := len(n.sockets) == 0
	n.mu.RUnlock()
	return empty && n.pendingCount.Load() == 0
}

// SetCleanupEmpty overrides whether this dynamic child namespace is automatically
// removed once it becomes empty. Calling this with false overrides Server-level CleanupEmptyChildNamespaces.
func (n *Namespace) SetCleanupEmpty(cleanup bool) *Namespace {
	v := cleanup
	n.mu.Lock()
	n.cleanupEmpty = &v
	n.mu.Unlock()
	return n
}

func (n *Namespace) shouldCleanupEmptyChild() bool {
	if !n.isDynamic || n.parent == nil {
		return false
	}
	n.mu.RLock()
	explicit := n.cleanupEmpty
	n.mu.RUnlock()
	if explicit != nil {
		return *explicit
	}
	if parentVal, set := n.parent.getCleanupEmpty(); set {
		return parentVal
	}
	if n.server != nil {
		return n.server.CleanupEmptyChildNamespaces()
	}
	return false
}

// Sockets returns a snapshot slice of all currently connected sockets in this namespace.
func (n *Namespace) Sockets() []*Socket {
	n.mu.RLock()
	out := make([]*Socket, 0, len(n.sockets))
	for _, s := range n.sockets {
		out = append(out, s)
	}
	n.mu.RUnlock()
	return out
}

// AllSockets returns a sorted slice of all currently connected socket IDs in this namespace.
func (n *Namespace) AllSockets() []string {
	n.mu.RLock()
	out := make([]string, 0, len(n.sockets))
	for id := range n.sockets {
		out = append(out, id)
	}
	n.mu.RUnlock()
	sort.Strings(out)
	return out
}

// Count returns the number of currently connected sockets in this namespace.
func (n *Namespace) Count() int {
	n.mu.RLock()
	c := len(n.sockets)
	n.mu.RUnlock()
	return c
}

func (n *Namespace) nextAckID() int {
	return int(n.ackSeq.Add(1) - 1)
}

// Emit broadcasts an event to all connected sockets in this namespace.
func (n *Namespace) Emit(event string, args ...any) error {
	return newBroadcastOperator(n, BroadcastOptions{}).Emit(event, args...)
}

// EmitWithAck broadcasts an event expecting an acknowledgement from all connected sockets.
func (n *Namespace) EmitWithAck(ctx context.Context, event string, args ...any) ([]AckResult, error) {
	return newBroadcastOperator(n, BroadcastOptions{}).EmitWithAck(ctx, event, args...)
}

// Send broadcasts a "message" event to all connected sockets in this namespace.
func (n *Namespace) Send(args ...any) error {
	return n.Emit("message", args...)
}

// Write is an alias for Send.
func (n *Namespace) Write(args ...any) error {
	return n.Send(args...)
}

// SendWithAck broadcasts a "message" event with acknowledgement to all connected sockets.
func (n *Namespace) SendWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return n.EmitWithAck(ctx, "message", args...)
}

// WriteWithAck is an alias for SendWithAck.
func (n *Namespace) WriteWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return n.SendWithAck(ctx, args...)
}

func (n *Namespace) To(rooms ...string) *BroadcastOperator {
	return newBroadcastOperator(n, BroadcastOptions{}).To(rooms...)
}

func (n *Namespace) In(rooms ...string) *BroadcastOperator {
	return newBroadcastOperator(n, BroadcastOptions{}).In(rooms...)
}

func (n *Namespace) Except(rooms ...string) *BroadcastOperator {
	return newBroadcastOperator(n, BroadcastOptions{}).Except(rooms...)
}

func (n *Namespace) Local() *BroadcastOperator {
	return newBroadcastOperator(n, BroadcastOptions{}).Local()
}

func (n *Namespace) Volatile() *BroadcastOperator {
	return newBroadcastOperator(n, BroadcastOptions{}).Volatile()
}

func (n *Namespace) Compress(compress bool) *BroadcastOperator {
	return newBroadcastOperator(n, BroadcastOptions{}).Compress(compress)
}

func (n *Namespace) Timeout(d time.Duration) *BroadcastOperator {
	return newBroadcastOperator(n, BroadcastOptions{}).Timeout(d)
}

func (n *Namespace) SocketsJoin(rooms ...string) error {
	return newBroadcastOperator(n, BroadcastOptions{}).SocketsJoin(rooms...)
}

func (n *Namespace) SocketsLeave(rooms ...string) error {
	return newBroadcastOperator(n, BroadcastOptions{}).SocketsLeave(rooms...)
}

func (n *Namespace) DisconnectSockets(closeTransport bool) error {
	return newBroadcastOperator(n, BroadcastOptions{}).DisconnectSockets(closeTransport)
}

func (n *Namespace) FetchSockets(ctx context.Context) ([]*RemoteSocket, error) {
	return newBroadcastOperator(n, BroadcastOptions{}).FetchSockets(ctx)
}

// Room lifecycle hook registration & dispatch helpers.
func (n *Namespace) addCreateRoomHook(fn func(room string)) {
	if fn == nil {
		return
	}
	n.hookMu.Lock()
	n.createRoomFns = append(n.createRoomFns, fn)
	n.hookMu.Unlock()
}

func (n *Namespace) addDeleteRoomHook(fn func(room string)) {
	if fn == nil {
		return
	}
	n.hookMu.Lock()
	n.deleteRoomFns = append(n.deleteRoomFns, fn)
	n.hookMu.Unlock()
}

func (n *Namespace) addJoinRoomHook(fn func(room, sid string)) {
	if fn == nil {
		return
	}
	n.hookMu.Lock()
	n.joinRoomFns = append(n.joinRoomFns, fn)
	n.hookMu.Unlock()
}

func (n *Namespace) addLeaveRoomHook(fn func(room, sid string)) {
	if fn == nil {
		return
	}
	n.hookMu.Lock()
	n.leaveRoomFns = append(n.leaveRoomFns, fn)
	n.hookMu.Unlock()
}

func (n *Namespace) fireCreateRooms(rooms []string) {
	if len(rooms) == 0 {
		return
	}
	n.hookMu.RLock()
	fns := append([]func(string){}, n.createRoomFns...)
	n.hookMu.RUnlock()
	for _, r := range rooms {
		for _, fn := range fns {
			fn(r)
		}
	}
}

func (n *Namespace) fireDeleteRooms(rooms []string) {
	if len(rooms) == 0 {
		return
	}
	n.hookMu.RLock()
	fns := append([]func(string){}, n.deleteRoomFns...)
	n.hookMu.RUnlock()
	for _, r := range rooms {
		for _, fn := range fns {
			fn(r)
		}
	}
}

func (n *Namespace) fireDeleteRoom(room string) {
	n.fireDeleteRooms([]string{room})
}

func (n *Namespace) fireJoinRooms(evs [][2]string) {
	if len(evs) == 0 {
		return
	}
	n.hookMu.RLock()
	fns := append([]func(string, string){}, n.joinRoomFns...)
	n.hookMu.RUnlock()
	for _, ev := range evs {
		for _, fn := range fns {
			fn(ev[0], ev[1])
		}
	}
}

func (n *Namespace) fireLeaveRoom(room, sid string) {
	n.hookMu.RLock()
	fns := append([]func(string, string){}, n.leaveRoomFns...)
	n.hookMu.RUnlock()
	for _, fn := range fns {
		fn(room, sid)
	}
}
