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

// FetchSockets strictly returns ErrParentFetchUnsupported, matching official parent-namespace.ts:101-108.
func (p *ParentNamespace) FetchSockets() ([]*RemoteSocket, error) {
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

// CreateChild creates and registers a concrete child namespace (matching parent-namespace.ts:65-99).
func (p *ParentNamespace) CreateChild(name string) *Namespace {
	child := newNamespace(p.server, name)

	p.Namespace.mu.RLock()
	fns := make([]NamespaceMiddleware, len(p.Namespace.fns))
	copy(fns, p.Namespace.fns)
	connFns := make([]func(*Socket), len(p.Namespace.onConnectionFns))
	copy(connFns, p.Namespace.onConnectionFns)
	p.Namespace.mu.RUnlock()

	child.mu.Lock()
	child.fns = append(child.fns, fns...)
	child.onConnectionFns = append(child.onConnectionFns, connFns...)
	if p.server != nil && p.server.cfg.CleanupEmptyChildNamespaces {
		child.onSocketRemoved = func(c *Namespace, _ *Socket) {
			c.mu.RLock()
			empty := len(c.sockets) == 0
			c.mu.RUnlock()
			if !empty {
				return
			}
			if ad := c.getAdapter(); ad != nil {
				_ = ad.Close()
			}
			p.server.deleteNamespace(c.name)
			p.mu.Lock()
			delete(p.children, c.name)
			p.mu.Unlock()
		}
	}
	child.mu.Unlock()

	p.mu.Lock()
	p.children[name] = child
	p.mu.Unlock()

	if p.server != nil {
		p.server.registerNamespace(name, child)
	}

	// Notify any new_namespace listeners registered on server.sockets (parent-namespace.ts:96).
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

// Emit broadcasts to all child namespaces.
func (op *ParentBroadcastOperator) Emit(event string, args ...any) error {
	if isReservedEvent(event) {
		return ErrReservedEvent
	}
	data := make([]any, 0, 1+len(args))
	data = append(data, event)
	data = append(data, args...)
	pkt := Packet{Type: PacketEvent, Data: data}
	ad := op.parent.getAdapter()
	return ad.Broadcast(&pkt, BroadcastOptions{
		Rooms:  op.rooms,
		Except: op.exceptRooms,
		Flags:  op.flags,
	})
}

// parentBroadcastAdapter translates official ParentBroadcastAdapter (parent-namespace.ts:115-121).
type parentBroadcastAdapter struct {
	parent *ParentNamespace
}

func (a *parentBroadcastAdapter) Init() error                                  { return nil }
func (a *parentBroadcastAdapter) Close() error                                 { return nil }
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
func (a *parentBroadcastAdapter) PersistSession(SessionToPersist) error          { return nil }
func (a *parentBroadcastAdapter) RestoreSession(context.Context, PrivateSessionID, string) (*Session, error) {
	return nil, nil
}

func (a *parentBroadcastAdapter) Broadcast(packet *Packet, opts BroadcastOptions) error {
	for _, child := range a.parent.childNamespaces() {
		if ad := child.getAdapter(); ad != nil {
			_ = ad.Broadcast(packet, opts)
		}
	}
	return nil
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
