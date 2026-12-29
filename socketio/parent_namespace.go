package socketio

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Direct translation of socket.io/packages/socket.io/lib/parent-namespace.ts.

var parentNamespaceSeq atomic.Uint64

// ParentNamespace translates official ParentNamespace (parent-namespace.ts:30-109).
type ParentNamespace struct {
	*Namespace

	mu       sync.RWMutex
	children map[string]*Namespace
}

func newParentNamespace(server *Server) *ParentNamespace {
	id := parentNamespaceSeq.Add(1) - 1
	p := &ParentNamespace{
		children: make(map[string]*Namespace),
	}
	p.Namespace = &Namespace{
		name:              "/_" + uitoa(id),
		server:            server,
		sockets:           make(map[SocketID]*Socket),
		preConnectSockets: make(map[SocketID]*Socket),
	}
	p.setAdapter(&parentBroadcastAdapter{parent: p})
	return p
}

func uitoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// Emit broadcasts an event across all child namespaces (matching parent-namespace.ts:54-63).
func (p *ParentNamespace) Emit(event string, args ...any) error {
	if isReservedEvent(event) {
		return ErrReservedEvent
	}
	p.mu.RLock()
	kids := make([]*Namespace, 0, len(p.children))
	for _, c := range p.children {
		kids = append(kids, c)
	}
	p.mu.RUnlock()

	var firstErr error
	for _, c := range kids {
		if err := c.Emit(event, args...); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Send emits a "message" event across all child namespaces (avoiding Go embedding static dispatch to empty p.Namespace).
func (p *ParentNamespace) Send(args ...any) error {
	return p.Emit("message", args...)
}

// Write is an alias for Send on ParentNamespace.
func (p *ParentNamespace) Write(args ...any) error {
	return p.Emit("message", args...)
}

// SocketsJoin makes sockets across all child namespaces join rooms.
func (p *ParentNamespace) SocketsJoin(rooms ...Room) error {
	var firstErr error
	for _, c := range p.childNamespaces() {
		if err := c.SocketsJoin(rooms...); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// SocketsLeave makes sockets across all child namespaces leave rooms.
func (p *ParentNamespace) SocketsLeave(rooms ...Room) error {
	var firstErr error
	for _, c := range p.childNamespaces() {
		if err := c.SocketsLeave(rooms...); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// DisconnectSockets disconnects sockets across all child namespaces.
func (p *ParentNamespace) DisconnectSockets(closeConn ...bool) error {
	var firstErr error
	for _, c := range p.childNamespaces() {
		if err := c.DisconnectSockets(closeConn...); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// EmitWithAck emits across all child namespaces and waits for acknowledgements.
func (p *ParentNamespace) EmitWithAck(ctx context.Context, event string, args ...any) ([]any, error) {
	return p.To().EmitWithAck(ctx, event, args...)
}

// AllSockets returns all connected socket IDs across all child namespaces.
func (p *ParentNamespace) AllSockets() (map[SocketID]struct{}, error) {
	out := make(map[SocketID]struct{})
	for _, c := range p.childNamespaces() {
		sids, err := c.AllSockets()
		if err != nil {
			return nil, err
		}
		for id := range sids {
			out[id] = struct{}{}
		}
	}
	return out, nil
}

// FetchSockets strictly returns ErrParentFetchUnsupported, matching official parent-namespace.ts:101-108.
func (p *ParentNamespace) FetchSockets() ([]*RemoteSocket, error) {
	return nil, ErrParentFetchUnsupported
}

// FetchSocketsContext strictly returns ErrParentFetchUnsupported, matching official parent-namespace.ts:101-108.
func (p *ParentNamespace) FetchSocketsContext(ctx context.Context) ([]*RemoteSocket, error) {
	return nil, ErrParentFetchUnsupported
}

// To returns a ParentBroadcastOperator so chained FetchSockets also returns ErrParentFetchUnsupported.
func (p *ParentNamespace) To(rooms ...Room) *ParentBroadcastOperator {
	return &ParentBroadcastOperator{
		parent: p,
		rooms:  toStringSet(rooms),
	}
}

// In is an alias for To on ParentNamespace.
func (p *ParentNamespace) In(rooms ...Room) *ParentBroadcastOperator {
	return p.To(rooms...)
}

// Except returns a ParentBroadcastOperator excluding rooms.
func (p *ParentNamespace) Except(rooms ...Room) *ParentBroadcastOperator {
	return &ParentBroadcastOperator{
		parent:      p,
		exceptRooms: toStringSet(rooms),
	}
}

// Local returns a ParentBroadcastOperator targeting local child namespaces.
func (p *ParentNamespace) Local() *ParentBroadcastOperator {
	return p.To().Local()
}

// Volatile returns a volatile ParentBroadcastOperator.
func (p *ParentNamespace) Volatile() *ParentBroadcastOperator {
	return p.To().Volatile()
}

// Compress returns a ParentBroadcastOperator with compress flag set.
func (p *ParentNamespace) Compress(c bool) *ParentBroadcastOperator {
	return p.To().Compress(c)
}

// Timeout returns a ParentBroadcastOperator with ack timeout set.
func (p *ParentNamespace) Timeout(d time.Duration) *ParentBroadcastOperator {
	return p.To().Timeout(d)
}

// CreateChild creates and registers a concrete child namespace (matching parent-namespace.ts:65-99).
// If a child namespace with name already exists, it returns the existing instance without duplicating it.
func (p *ParentNamespace) CreateChild(name string) *Namespace {
	p.mu.RLock()
	existing := p.children[name]
	p.mu.RUnlock()
	if existing != nil {
		return existing
	}
	if p.server != nil {
		p.server.mu.RLock()
		existing = p.server.nsps[name]
		p.server.mu.RUnlock()
		if existing != nil {
			return existing
		}
	}

	child := newNamespace(p.server, name)

	p.mu.RLock()
	fns := make([]NamespaceMiddleware, len(p.fns))
	copy(fns, p.fns)
	connFns := make([]func(*Socket), len(p.onConnectionFns))
	copy(connFns, p.onConnectionFns)
	p.mu.RUnlock()

	child.mu.Lock()
	child.fns = append(child.fns, fns...)
	child.onConnectionFns = append(child.onConnectionFns, connFns...)
	if p.server != nil && p.server.cfg.CleanupEmptyChildNamespaces {
		child.onSocketRemoved = func(c *Namespace, _ *Socket) {
			if c.cleanedUp {
				return
			}

			// Acquire locks in strict hierarchy: server.mu -> parent.mu -> child.mu
			// so we atomically verify emptiness, mark c.cleanedUp, and remove references
			// before closing the adapter, preventing new connections from racing onto a dying child.
			var srv *Server
			if p.server != nil {
				srv = p.server
				srv.mu.Lock()
			}
			p.mu.Lock()
			c.mu.Lock()
			if c.cleanedUp || len(c.sockets) != 0 || len(c.preConnectSockets) != 0 {
				c.mu.Unlock()
				p.mu.Unlock()
				if srv != nil {
					srv.mu.Unlock()
				}
				return
			}
			c.cleanedUp = true
			c.onSocketRemoved = nil
			if srv != nil && srv.nsps[c.name] == c {
				delete(srv.nsps, c.name)
			}
			if p.children[c.name] == c {
				delete(p.children, c.name)
			}
			c.mu.Unlock()
			p.mu.Unlock()
			if srv != nil {
				srv.mu.Unlock()
			}

			if ad := c.getAdapter(); ad != nil {
				_ = ad.Close()
			}
		}
	}
	child.mu.Unlock()

	p.mu.Lock()
	if cur := p.children[name]; cur != nil {
		p.mu.Unlock()
		if ad := child.getAdapter(); ad != nil {
			_ = ad.Close()
		}
		return cur
	}
	p.children[name] = child
	p.mu.Unlock()

	if p.server != nil {
		registered, cur := p.server.tryRegisterNamespace(name, child)
		if !registered {
			p.mu.Lock()
			if p.children[name] == child {
				delete(p.children, name)
			}
			p.mu.Unlock()
			if ad := child.getAdapter(); ad != nil {
				_ = ad.Close()
				child.setAdapter(nil)
			}
			if cur != nil {
				return cur
			}
			return child
		}
	}

	// Notify any new_namespace listeners registered on parent namespace and server.sockets (parent-namespace.ts:96).
	p.emitNewNamespace(child)
	if p.server != nil && p.server.sockets != nil {
		p.server.sockets.emitNewNamespace(child)
	}
	return child
}

func (p *ParentNamespace) childNamespaces() []*Namespace {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]*Namespace, 0, len(p.children))
	for _, c := range p.children {
		out = append(out, c)
	}
	return out
}

// ParentBroadcastOperator provides fluent broadcasting over a ParentNamespace while rejecting FetchSockets.
type ParentBroadcastOperator struct {
	parent      *ParentNamespace
	rooms       map[Room]struct{}
	exceptRooms map[Room]struct{}
	flags       BroadcastFlags
}

func (op *ParentBroadcastOperator) To(rooms ...Room) *ParentBroadcastOperator {
	next := &ParentBroadcastOperator{
		parent:      op.parent,
		rooms:       cloneStringSet(op.rooms),
		exceptRooms: cloneStringSet(op.exceptRooms),
		flags:       op.flags,
	}
	if next.rooms == nil {
		next.rooms = make(map[Room]struct{})
	}
	for _, r := range rooms {
		next.rooms[r] = struct{}{}
	}
	return next
}

func (op *ParentBroadcastOperator) In(rooms ...Room) *ParentBroadcastOperator {
	return op.To(rooms...)
}

func (op *ParentBroadcastOperator) Except(rooms ...Room) *ParentBroadcastOperator {
	next := &ParentBroadcastOperator{
		parent:      op.parent,
		rooms:       cloneStringSet(op.rooms),
		exceptRooms: cloneStringSet(op.exceptRooms),
		flags:       op.flags,
	}
	if next.exceptRooms == nil {
		next.exceptRooms = make(map[Room]struct{})
	}
	for _, r := range rooms {
		next.exceptRooms[r] = struct{}{}
	}
	return next
}

func (op *ParentBroadcastOperator) Local() *ParentBroadcastOperator {
	next := &ParentBroadcastOperator{
		parent:      op.parent,
		rooms:       cloneStringSet(op.rooms),
		exceptRooms: cloneStringSet(op.exceptRooms),
		flags:       op.flags,
	}
	next.flags.Local = true
	return next
}

func (op *ParentBroadcastOperator) Volatile() *ParentBroadcastOperator {
	next := &ParentBroadcastOperator{
		parent:      op.parent,
		rooms:       cloneStringSet(op.rooms),
		exceptRooms: cloneStringSet(op.exceptRooms),
		flags:       op.flags,
	}
	next.flags.Volatile = true
	return next
}

func (op *ParentBroadcastOperator) Compress(c bool) *ParentBroadcastOperator {
	next := &ParentBroadcastOperator{
		parent:      op.parent,
		rooms:       cloneStringSet(op.rooms),
		exceptRooms: cloneStringSet(op.exceptRooms),
		flags:       op.flags,
	}
	b := c
	next.flags.Compress = &b
	return next
}

func (op *ParentBroadcastOperator) Timeout(d time.Duration) *ParentBroadcastOperator {
	if d < 0 {
		d = 0
	}
	next := &ParentBroadcastOperator{
		parent:      op.parent,
		rooms:       cloneStringSet(op.rooms),
		exceptRooms: cloneStringSet(op.exceptRooms),
		flags:       op.flags,
	}
	td := d
	next.flags.Timeout = &td
	return next
}

// FetchSockets strictly returns ErrParentFetchUnsupported, matching official parent-namespace.ts:107.
func (op *ParentBroadcastOperator) FetchSockets() ([]*RemoteSocket, error) {
	return nil, ErrParentFetchUnsupported
}

// FetchSocketsContext strictly returns ErrParentFetchUnsupported, matching official parent-namespace.ts:107.
func (op *ParentBroadcastOperator) FetchSocketsContext(ctx context.Context) ([]*RemoteSocket, error) {
	return nil, ErrParentFetchUnsupported
}

// Emit broadcasts to all child namespaces.
func (op *ParentBroadcastOperator) Emit(event string, args ...any) error {
	if isReservedEvent(event) {
		return ErrReservedEvent
	}
	ad := op.parent.getAdapter()
	if ad == nil {
		return ErrUnsupported
	}
	data := make([]any, 0, 1+len(args))
	data = append(data, event)
	data = append(data, args...)
	pkt := Packet{Type: PacketEvent, Data: data}
	return ad.Broadcast(&pkt, BroadcastOptions{
		Rooms:  op.rooms,
		Except: op.exceptRooms,
		Flags:  op.flags,
	})
}

// EmitWithAck broadcasts to all child namespaces and collects acknowledgements.
func (op *ParentBroadcastOperator) EmitWithAck(ctx context.Context, event string, args ...any) ([]any, error) {
	if isReservedEvent(event) {
		return nil, ErrReservedEvent
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	waitCtx := ctx
	var cancel context.CancelFunc
	if op.flags.Timeout != nil {
		waitCtx, cancel = context.WithTimeout(ctx, *op.flags.Timeout)
		defer cancel()
	}
	var all []any
	for _, child := range op.parent.childNamespaces() {
		childOp := newBroadcastOperator(child.getAdapter(), op.rooms, op.exceptRooms, op.flags, false)
		resps, err := childOp.EmitWithAck(waitCtx, event, args...)
		if err != nil {
			return all, err
		}
		all = append(all, resps...)
	}
	return all, nil
}

// AllSockets returns matching socket IDs across all child namespaces.
func (op *ParentBroadcastOperator) AllSockets() (map[SocketID]struct{}, error) {
	out := make(map[SocketID]struct{})
	for _, child := range op.parent.childNamespaces() {
		childOp := newBroadcastOperator(child.getAdapter(), op.rooms, op.exceptRooms, op.flags, false)
		sids, err := childOp.AllSockets()
		if err != nil {
			return nil, err
		}
		for id := range sids {
			out[id] = struct{}{}
		}
	}
	return out, nil
}

// SocketsJoin makes matching sockets across all child namespaces join rooms.
func (op *ParentBroadcastOperator) SocketsJoin(rooms ...Room) error {
	var firstErr error
	for _, child := range op.parent.childNamespaces() {
		childOp := newBroadcastOperator(child.getAdapter(), op.rooms, op.exceptRooms, op.flags, false)
		if err := childOp.SocketsJoin(rooms...); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// SocketsLeave makes matching sockets across all child namespaces leave rooms.
func (op *ParentBroadcastOperator) SocketsLeave(rooms ...Room) error {
	var firstErr error
	for _, child := range op.parent.childNamespaces() {
		childOp := newBroadcastOperator(child.getAdapter(), op.rooms, op.exceptRooms, op.flags, false)
		if err := childOp.SocketsLeave(rooms...); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// DisconnectSockets disconnects matching sockets across all child namespaces.
func (op *ParentBroadcastOperator) DisconnectSockets(closeConn ...bool) error {
	var firstErr error
	for _, child := range op.parent.childNamespaces() {
		childOp := newBroadcastOperator(child.getAdapter(), op.rooms, op.exceptRooms, op.flags, false)
		if err := childOp.DisconnectSockets(closeConn...); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// parentBroadcastAdapter translates official ParentBroadcastAdapter (parent-namespace.ts:115-121).
type parentBroadcastAdapter struct {
	parent *ParentNamespace
}

func (a *parentBroadcastAdapter) Init() error           { return nil }
func (a *parentBroadcastAdapter) Close() error          { return nil }
func (a *parentBroadcastAdapter) Namespace() *Namespace { return a.parent.Namespace }
func (a *parentBroadcastAdapter) ClearAck(id int) {
	for _, child := range a.parent.childNamespaces() {
		child.clearAck(id)
	}
}
func (a *parentBroadcastAdapter) ServerCount(ctx context.Context) (int, error) { return 1, nil }
func (a *parentBroadcastAdapter) AddAll(SocketID, map[Room]struct{}) error     { return nil }
func (a *parentBroadcastAdapter) Del(SocketID, Room) error                     { return nil }
func (a *parentBroadcastAdapter) DelAll(SocketID) error                        { return nil }
func (a *parentBroadcastAdapter) Sockets(map[Room]struct{}) (map[SocketID]struct{}, error) {
	return nil, nil
}
func (a *parentBroadcastAdapter) SocketRooms(SocketID) []Room { return nil }
func (a *parentBroadcastAdapter) FetchSockets(BroadcastOptions) ([]SocketDetails, error) {
	return nil, ErrParentFetchUnsupported
}
func (a *parentBroadcastAdapter) AddSockets(BroadcastOptions, []Room) error      { return nil }
func (a *parentBroadcastAdapter) DelSockets(BroadcastOptions, []Room) error      { return nil }
func (a *parentBroadcastAdapter) DisconnectSockets(BroadcastOptions, bool) error { return nil }
func (a *parentBroadcastAdapter) ServerSideEmit([]any) error                     { return ErrUnsupported }
func (a *parentBroadcastAdapter) ServerSideEmitWithAck(ctx context.Context, _ time.Duration, _ []any) ([]any, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, ErrUnsupported
}
func (a *parentBroadcastAdapter) PersistSession(SessionToPersist) error { return nil }
func (a *parentBroadcastAdapter) RestoreSession(context.Context, PrivateSessionID, string) (*Session, error) {
	return nil, nil
}

func (a *parentBroadcastAdapter) Broadcast(packet *Packet, opts BroadcastOptions) error {
	if packet == nil {
		return nil
	}
	var firstErr error
	for _, child := range a.parent.childNamespaces() {
		if ad := child.getAdapter(); ad != nil {
			pktCopy := *packet
			if err := ad.Broadcast(&pktCopy, opts); err != nil && firstErr == nil {
				firstErr = err
			}
		} else if firstErr == nil {
			firstErr = ErrUnsupported
		}
	}
	return firstErr
}

func (a *parentBroadcastAdapter) BroadcastWithAck(packet *Packet, opts BroadcastOptions, clientCountCallback func(int), ack func([]any)) error {
	if clientCountCallback != nil {
		clientCountCallback(0)
	}
	return nil
}

func toStringSet(items []string) map[string]struct{} {
	out := make(map[string]struct{}, len(items))
	for _, item := range items {
		out[item] = struct{}{}
	}
	return out
}

func (n *Namespace) emitNewNamespace(child *Namespace) {
	n.mu.RLock()
	fns := make([]func(*Namespace), len(n.onNewNspFns))
	copy(fns, n.onNewNspFns)
	n.mu.RUnlock()
	for _, fn := range fns {
		fn(child)
	}
}
