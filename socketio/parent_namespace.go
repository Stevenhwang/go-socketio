package socketio

import (
	"context"
	"sort"
	"time"
)

// OnceServerSideEvent registers a one-shot server-side event handler propagated to all future dynamic child namespaces.
func (p *ParentNamespace) OnceServerSideEvent(event string, fn func(ev ServerSideEvent)) *ParentNamespace {
	if fn == nil {
		return p
	}
	p.mu.Lock()
	if p.serverSideListeners == nil {
		p.serverSideListeners = make(map[string][]serverSideListener)
	}
	p.serverSideListeners[event] = append(p.serverSideListeners[event], serverSideListener{fn: fn, once: true})
	p.mu.Unlock()
	return p
}

// OffServerSideEvent removes all propagated server-side event handlers for event.
func (p *ParentNamespace) OffServerSideEvent(event string) *ParentNamespace {
	p.mu.Lock()
	delete(p.serverSideListeners, event)
	p.mu.Unlock()
	return p
}

// ServerSideEmit sends a server-side event to every active dynamic child namespace of this parent.
func (p *ParentNamespace) ServerSideEmit(event string, args ...any) error {
	if IsReservedServerSideEvent(event) {
		return ErrReservedEvent
	}
	for _, ch := range p.Children() {
		if err := ch.ServerSideEmit(event, args...); err != nil {
			return err
		}
	}
	return nil
}

// ServerSideEmitWithAck sends a server-side event across all active dynamic child namespaces
// and aggregates acknowledgements from every peer node of each child namespace.
func (p *ParentNamespace) ServerSideEmitWithAck(ctx context.Context, event string, args ...any) ([]AckResult, error) {
	if IsReservedServerSideEvent(event) {
		return nil, ErrReservedEvent
	}
	children := p.Children()
	if len(children) == 0 {
		return []AckResult{}, nil
	}
	var all []AckResult
	for _, ch := range children {
		res, err := ch.ServerSideEmitWithAck(ctx, event, args...)
		all = append(all, res...)
		if err != nil {
			return all, err
		}
	}
	return all, nil
}

// Emit broadcasts an event across all currently active dynamic child namespaces of this parent.
func (p *ParentNamespace) Emit(event string, args ...any) error {
	return p.newOperator().Emit(event, args...)
}

// EmitWithAck broadcasts an event expecting acknowledgements across all active dynamic child namespaces.
func (p *ParentNamespace) EmitWithAck(ctx context.Context, event string, args ...any) ([]AckResult, error) {
	return p.newOperator().EmitWithAck(ctx, event, args...)
}

// Send broadcasts a "message" event across all active dynamic child namespaces.
func (p *ParentNamespace) Send(args ...any) error { return p.Emit("message", args...) }

// Write is an alias for Send.
func (p *ParentNamespace) Write(args ...any) error { return p.Send(args...) }

// SendWithAck broadcasts a "message" event expecting acknowledgements across all active dynamic child namespaces.
func (p *ParentNamespace) SendWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return p.EmitWithAck(ctx, "message", args...)
}

// WriteWithAck is an alias for SendWithAck.
func (p *ParentNamespace) WriteWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return p.SendWithAck(ctx, args...)
}

// To returns an immutable ParentBroadcastOperator targeting rooms across all active child namespaces.
func (p *ParentNamespace) To(rooms ...string) *ParentBroadcastOperator {
	return p.newOperator().To(rooms...)
}

// In is an alias for To.
func (p *ParentNamespace) In(rooms ...string) *ParentBroadcastOperator {
	return p.To(rooms...)
}

// Except returns an immutable ParentBroadcastOperator excluding rooms across all active child namespaces.
func (p *ParentNamespace) Except(rooms ...string) *ParentBroadcastOperator {
	return p.newOperator().Except(rooms...)
}

// Local restricts delivery to sockets on the current server instance across all active child namespaces.
func (p *ParentNamespace) Local() *ParentBroadcastOperator { return p.newOperator().Local() }

// Volatile enables volatile delivery across all active child namespaces.
func (p *ParentNamespace) Volatile() *ParentBroadcastOperator { return p.newOperator().Volatile() }

// Compress configures HTTP polling compression across all active child namespaces.
func (p *ParentNamespace) Compress(compress bool) *ParentBroadcastOperator {
	return p.newOperator().Compress(compress)
}

// Timeout configures acknowledgement timeout across all active child namespaces.
func (p *ParentNamespace) Timeout(d time.Duration) *ParentBroadcastOperator {
	return p.newOperator().Timeout(d)
}

// SocketsJoin makes matching sockets across all active child namespaces join rooms.
func (p *ParentNamespace) SocketsJoin(rooms ...string) error {
	return p.newOperator().SocketsJoin(rooms...)
}

// SocketsLeave makes matching sockets across all active child namespaces leave rooms.
func (p *ParentNamespace) SocketsLeave(rooms ...string) error {
	return p.newOperator().SocketsLeave(rooms...)
}

// DisconnectSockets disconnects matching sockets across all active child namespaces.
func (p *ParentNamespace) DisconnectSockets(closeTransport bool) error {
	return p.newOperator().DisconnectSockets(closeTransport)
}

// FetchSockets fetches matching RemoteSockets across all active dynamic child namespaces of this parent.
func (p *ParentNamespace) FetchSockets(ctx context.Context) ([]*RemoteSocket, error) {
	return p.newOperator().FetchSockets(ctx)
}

// AllSockets returns a sorted, deduplicated slice of all connected socket IDs across all active child namespaces.
func (p *ParentNamespace) AllSockets() []string {
	seen := make(map[string]struct{})
	for _, ch := range p.Children() {
		for _, id := range ch.AllSockets() {
			seen[id] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func (p *ParentNamespace) newOperator() *ParentBroadcastOperator {
	return &ParentBroadcastOperator{parent: p}
}

// ParentBroadcastOperator builds immutable broadcast operations across all active child namespaces
// of a ParentNamespace.
type ParentBroadcastOperator struct {
	parent     *ParentNamespace
	rooms      []string
	except     []string
	flags      BroadcastFlags
	timeout    time.Duration
	hasTimeout bool
}

func (op *ParentBroadcastOperator) clone() *ParentBroadcastOperator {
	var comp *bool
	if op.flags.Compress != nil {
		v := *op.flags.Compress
		comp = &v
	}
	return &ParentBroadcastOperator{
		parent: op.parent,
		rooms:  append([]string(nil), op.rooms...),
		except: append([]string(nil), op.except...),
		flags: BroadcastFlags{
			Volatile:   op.flags.Volatile,
			Compress:   comp,
			Local:      op.flags.Local,
			Timeout:    op.flags.Timeout,
			TimeoutSet: op.flags.TimeoutSet,
		},
		timeout:    op.timeout,
		hasTimeout: op.hasTimeout,
	}
}

func (op *ParentBroadcastOperator) To(rooms ...string) *ParentBroadcastOperator {
	cp := op.clone()
	cp.rooms = append(cp.rooms, rooms...)
	return cp
}

func (op *ParentBroadcastOperator) In(rooms ...string) *ParentBroadcastOperator {
	return op.To(rooms...)
}

func (op *ParentBroadcastOperator) Except(rooms ...string) *ParentBroadcastOperator {
	cp := op.clone()
	cp.except = append(cp.except, rooms...)
	return cp
}

func (op *ParentBroadcastOperator) Local() *ParentBroadcastOperator {
	cp := op.clone()
	cp.flags.Local = true
	return cp
}

func (op *ParentBroadcastOperator) Volatile() *ParentBroadcastOperator {
	cp := op.clone()
	cp.flags.Volatile = true
	return cp
}

func (op *ParentBroadcastOperator) Compress(compress bool) *ParentBroadcastOperator {
	cp := op.clone()
	v := compress
	cp.flags.Compress = &v
	return cp
}

func (op *ParentBroadcastOperator) Timeout(d time.Duration) *ParentBroadcastOperator {
	cp := op.clone()
	cp.timeout = d
	cp.hasTimeout = true
	cp.flags.Timeout = d
	cp.flags.TimeoutSet = true
	return cp
}

func (op *ParentBroadcastOperator) applyTo(ch *Namespace) *BroadcastOperator {
	bop := newBroadcastOperator(ch, BroadcastOptions{
		Rooms:  op.rooms,
		Except: op.except,
		Flags:  op.flags,
	})
	if op.hasTimeout {
		bop = bop.Timeout(op.timeout)
	}
	return bop
}

// Emit broadcasts event to matching sockets across all active child namespaces.
func (op *ParentBroadcastOperator) Emit(event string, args ...any) error {
	if IsReservedEvent(event) {
		return ErrReservedEvent
	}
	for _, ch := range op.parent.Children() {
		if err := op.applyTo(ch).Emit(event, args...); err != nil {
			return err
		}
	}
	return nil
}

// EmitWithAck broadcasts event expecting acknowledgements from all matching sockets across all active child namespaces.
func (op *ParentBroadcastOperator) EmitWithAck(ctx context.Context, event string, args ...any) ([]AckResult, error) {
	if IsReservedEvent(event) {
		return nil, ErrReservedEvent
	}
	children := op.parent.Children()
	if len(children) == 0 {
		return []AckResult{}, nil
	}
	var (
		all     []AckResult
		firstEr error
	)
	for _, ch := range children {
		res, err := op.applyTo(ch).EmitWithAck(ctx, event, args...)
		all = append(all, res...)
		if err != nil && firstEr == nil {
			firstEr = err
		}
	}
	return all, firstEr
}

func (op *ParentBroadcastOperator) Send(args ...any) error  { return op.Emit("message", args...) }
func (op *ParentBroadcastOperator) Write(args ...any) error { return op.Send(args...) }
func (op *ParentBroadcastOperator) SendWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return op.EmitWithAck(ctx, "message", args...)
}
func (op *ParentBroadcastOperator) WriteWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return op.SendWithAck(ctx, args...)
}

func (op *ParentBroadcastOperator) SocketsJoin(rooms ...string) error {
	for _, ch := range op.parent.Children() {
		if err := op.applyTo(ch).SocketsJoin(rooms...); err != nil {
			return err
		}
	}
	return nil
}

func (op *ParentBroadcastOperator) SocketsLeave(rooms ...string) error {
	for _, ch := range op.parent.Children() {
		if err := op.applyTo(ch).SocketsLeave(rooms...); err != nil {
			return err
		}
	}
	return nil
}

func (op *ParentBroadcastOperator) DisconnectSockets(closeTransport bool) error {
	for _, ch := range op.parent.Children() {
		if err := op.applyTo(ch).DisconnectSockets(closeTransport); err != nil {
			return err
		}
	}
	return nil
}

// FetchSockets fetches matching RemoteSockets across all active child namespaces matching this operator.
func (op *ParentBroadcastOperator) FetchSockets(ctx context.Context) ([]*RemoteSocket, error) {
	children := op.parent.Children()
	if len(children) == 0 {
		return []*RemoteSocket{}, nil
	}
	var all []*RemoteSocket
	var firstErr error
	for _, ch := range children {
		res, err := op.applyTo(ch).FetchSockets(ctx)
		all = append(all, res...)
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return all, firstErr
}
