package socketio

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

// Direct translation of socket.io/packages/socket.io/lib/namespace.ts.

// NamespaceMiddleware translates namespace.use() middleware (namespace.ts:219-258).
type NamespaceMiddleware func(sock *Socket, next func(err error))

type onceConnEntry struct {
	id uint64
	fn func(*Socket)
}

// Namespace translates official Namespace (socket.io/packages/socket.io/lib/namespace.ts:121-787).
type Namespace struct {
	name   string
	server *Server

	adapterMu sync.RWMutex
	adapter   Adapter

	initErrMu sync.RWMutex
	initErr   error

	mu                sync.RWMutex
	sockets           map[SocketID]*Socket
	preConnectSockets map[SocketID]*Socket
	fns               []NamespaceMiddleware
	onConnectionFns   []func(*Socket)
	onceConnFns       []onceConnEntry
	connFnSeq         uint64
	onNewNspFns       []func(*Namespace)
	onSocketRemoved   func(nsp *Namespace, sock *Socket)
	cleanedUp         bool

	serverSideEmitter eventEmitter
	ids               atomic.Int64
}

func newNamespace(server *Server, name string) *Namespace {
	n := &Namespace{
		name:              name,
		server:            server,
		sockets:           make(map[SocketID]*Socket),
		preConnectSockets: make(map[SocketID]*Socket),
	}
	n.initAdapter()
	return n
}

// Name returns the namespace pathname (e.g. "/" or "/chat").
func (n *Namespace) Name() string { return n.name }

// Server returns the owning Socket.IO Server.
func (n *Namespace) Server() *Server { return n.server }

// Adapter returns the namespace's active Adapter.
func (n *Namespace) Adapter() Adapter { return n.getAdapter() }

func (n *Namespace) getAdapter() Adapter {
	n.adapterMu.RLock()
	defer n.adapterMu.RUnlock()
	return n.adapter
}

func (n *Namespace) setAdapter(a Adapter) {
	n.adapterMu.Lock()
	n.adapter = a
	n.adapterMu.Unlock()
}

func (n *Namespace) setInitErr(err error) {
	if err == nil {
		return
	}
	n.initErrMu.Lock()
	if n.initErr == nil {
		n.initErr = err
	}
	n.initErrMu.Unlock()
}

// InitError returns any adapter initialization error encountered when this namespace was created.
func (n *Namespace) InitError() error {
	n.initErrMu.RLock()
	defer n.initErrMu.RUnlock()
	return n.initErr
}

// Parser returns the Parser configured on this namespace's server.
func (n *Namespace) Parser() Parser {
	if n != nil && n.server != nil {
		return n.server.Parser()
	}
	return DefaultParser{}
}

func (n *Namespace) initAdapter() error {
	if n.server == nil {
		return nil
	}
	fac := n.server.getAdapterFactory()
	if fac == nil {
		n.setAdapter(NewMemoryAdapter(n))
		return nil
	}
	ad := fac(n)
	n.setAdapter(ad)
	if ad != nil {
		if err := ad.Init(); err != nil {
			n.setInitErr(err)
			if n.name == "/" {
				n.server.setInitErr(err)
			} else {
				// Close and detach failed dynamic/extra namespace adapter so goroutines do not leak
				// and subsequent calls do not invoke methods on a closed broken adapter.
				_ = ad.Close()
				n.setAdapter(nil)
			}
			return err
		}
	}
	return nil
}

// nspName, nspNextID, nspGetSocket implement namespaceAdapterHost.
func (n *Namespace) nspName() string { return n.name }

func (n *Namespace) nspNextID() int {
	return int(n.ids.Add(1) - 1)
}

func (n *Namespace) nspGetSocket(id string) *Socket {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.sockets[id]
}

func (n *Namespace) clearAck(id int) {
	for _, sock := range n.allSockets() {
		sock.deleteAck(id)
	}
}

func (n *Namespace) cleanupPreConnectForClient(client *Client) {
	if client == nil {
		return
	}
	n.mu.RLock()
	var toClean []*Socket
	for _, s := range n.preConnectSockets {
		if s.client == client {
			toClean = append(toClean, s)
		}
	}
	n.mu.RUnlock()
	for _, s := range toClean {
		s.cleanup()
	}
}

// Sockets returns a snapshot map of currently connected sockets in this namespace.
func (n *Namespace) Sockets() map[SocketID]*Socket {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make(map[SocketID]*Socket, len(n.sockets))
	maps.Copy(out, n.sockets)
	return out
}

func (n *Namespace) allSockets() []*Socket {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]*Socket, 0, len(n.sockets))
	for _, s := range n.sockets {
		out = append(out, s)
	}
	return out
}

// Use registers a connection middleware for this namespace (matching namespace.ts:219-227).
func (n *Namespace) Use(fn NamespaceMiddleware) *Namespace {
	if fn == nil {
		return n
	}
	n.mu.Lock()
	n.fns = append(n.fns, fn)
	n.mu.Unlock()
	return n
}

// OnConnection registers a callback invoked when a client connects to this namespace
// (matching official on("connection") / on("connect"), namespace.ts:35-41).
func (n *Namespace) OnConnection(fn func(*Socket)) *Namespace {
	if fn == nil {
		return n
	}
	n.mu.Lock()
	n.onConnectionFns = append(n.onConnectionFns, fn)
	n.mu.Unlock()
	return n
}

// OnceConnection registers a one-time callback invoked on the next client connection to this namespace.
func (n *Namespace) OnceConnection(fn func(*Socket)) *Namespace {
	if fn == nil {
		return n
	}
	var fired atomic.Bool
	var listenerID atomic.Uint64
	n.mu.Lock()
	n.connFnSeq++
	id := n.connFnSeq
	listenerID.Store(id)
	n.onceConnFns = append(n.onceConnFns, onceConnEntry{
		id: id,
		fn: func(s *Socket) {
			if !fired.CompareAndSwap(false, true) {
				return
			}
			n.removeOnceConnByID(listenerID.Load())
			fn(s)
		},
	})
	n.mu.Unlock()
	return n
}

func (n *Namespace) removeOnceConnByID(id uint64) {
	n.mu.Lock()
	for i, e := range n.onceConnFns {
		if e.id == id {
			copy(n.onceConnFns[i:], n.onceConnFns[i+1:])
			n.onceConnFns[len(n.onceConnFns)-1] = onceConnEntry{}
			n.onceConnFns = n.onceConnFns[:len(n.onceConnFns)-1]
			break
		}
	}
	n.mu.Unlock()
}

// OffConnection removes connection callbacks registered on this namespace.
// When no handler is provided, all connection callbacks are removed.
// When one or more handlers are provided, only matching handlers are removed.
func (n *Namespace) OffConnection(fn ...func(*Socket)) *Namespace {
	n.mu.Lock()
	if len(fn) == 0 {
		n.onConnectionFns = nil
		n.onceConnFns = nil
	} else {
		for _, h := range fn {
			if h == nil {
				continue
			}
			target := funcPtr(h)
			for i, cb := range n.onConnectionFns {
				if funcPtr(cb) == target {
					copy(n.onConnectionFns[i:], n.onConnectionFns[i+1:])
					n.onConnectionFns[len(n.onConnectionFns)-1] = nil
					n.onConnectionFns = n.onConnectionFns[:len(n.onConnectionFns)-1]
					break
				}
			}
		}
	}
	n.mu.Unlock()
	return n
}

// ConnectionListenerCount returns the number of persistent connection callbacks registered on this namespace.
func (n *Namespace) ConnectionListenerCount() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return len(n.onConnectionFns)
}

// OnNewNamespace registers a callback invoked whenever a new namespace is created
// (matching official io.of("/").on("new_namespace"), namespace.ts:54-61, 825).
func (n *Namespace) OnNewNamespace(fn func(*Namespace)) *Namespace {
	if fn == nil {
		return n
	}
	n.mu.Lock()
	n.onNewNspFns = append(n.onNewNspFns, fn)
	n.mu.Unlock()
	return n
}

// OffNewNamespace removes all new_namespace callbacks on this namespace.
func (n *Namespace) OffNewNamespace() *Namespace {
	n.mu.Lock()
	n.onNewNspFns = nil
	n.mu.Unlock()
	return n
}

// OnServerSideEvent registers a listener for incoming serverSideEmit events from cluster peers
// (matching namespace.ts:516-531, 596-598).
func (n *Namespace) OnServerSideEvent(event string, fn EventHandler) *Namespace {
	if fn == nil {
		return n
	}
	n.serverSideEmitter.on(event, func(args ...any) {
		var evArgs []any
		var ack AckFunc
		if len(args) > 0 {
			evArgs, _ = args[0].([]any)
		}
		if len(args) > 1 {
			ack, _ = args[1].(AckFunc)
		}
		fn(evArgs, ack)
	})
	return n
}

// OnceServerSideEvent registers a one-time listener for an incoming serverSideEmit event.
func (n *Namespace) OnceServerSideEvent(event string, fn EventHandler) *Namespace {
	if fn == nil {
		return n
	}
	var fired atomic.Bool
	var listenerID atomic.Int64
	id := n.serverSideEmitter.on(event, func(args ...any) {
		if !fired.CompareAndSwap(false, true) {
			return
		}
		n.serverSideEmitter.offByID(event, listenerID.Load())
		var evArgs []any
		var ack AckFunc
		if len(args) > 0 {
			evArgs, _ = args[0].([]any)
		}
		if len(args) > 1 {
			ack, _ = args[1].(AckFunc)
		}
		fn(evArgs, ack)
	})
	listenerID.Store(id)
	return n
}

// OffServerSideEvent removes all serverSideEmit listeners registered for event on this namespace.
func (n *Namespace) OffServerSideEvent(event string) *Namespace {
	n.serverSideEmitter.offEvent(event)
	return n
}

// HasServerSideListeners reports whether any serverSideEmit listeners are registered for event.
func (n *Namespace) HasServerSideListeners(event string) bool {
	return n.serverSideEmitter.hasListeners(event)
}

// To targets rooms when emitting on this namespace (matching namespace.ts:278-283).
func (n *Namespace) To(rooms ...Room) *BroadcastOperator {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).To(rooms...)
}

// In is an alias for To (matching namespace.ts:297-302).
func (n *Namespace) In(rooms ...Room) *BroadcastOperator {
	return n.To(rooms...)
}

// Except excludes rooms when emitting on this namespace (matching namespace.ts:322-327).
func (n *Namespace) Except(rooms ...Room) *BroadcastOperator {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).Except(rooms...)
}

// Compress sets the compress flag for broadcasting on this namespace (matching namespace.ts:623-628).
func (n *Namespace) Compress(compress bool) *BroadcastOperator {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).Compress(compress)
}

// Volatile marks subsequent broadcasts on this namespace as volatile (matching namespace.ts:642-647).
func (n *Namespace) Volatile() *BroadcastOperator {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).Volatile()
}

// Local restricts subsequent broadcasts on this namespace to this node (matching namespace.ts:660-665).
func (n *Namespace) Local() *BroadcastOperator {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).Local()
}

// Timeout sets the timeout for subsequent EmitWithAck calls on this namespace (matching namespace.ts:683-688).
func (n *Namespace) Timeout(d time.Duration) *BroadcastOperator {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).Timeout(d)
}

// Emit broadcasts an event to all connected clients in this namespace (matching namespace.ts:462-470).
func (n *Namespace) Emit(event string, args ...any) error {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).Emit(event, args...)
}

// EmitWithAck broadcasts an event to all connected clients in this namespace and waits for acknowledgements.
func (n *Namespace) EmitWithAck(ctx context.Context, event string, args ...any) ([]any, error) {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).EmitWithAck(ctx, event, args...)
}

// Send emits a "message" event to all connected clients in this namespace (matching namespace.ts:489-494).
func (n *Namespace) Send(args ...any) error {
	return n.Emit("message", args...)
}

// Write is an alias for Send (matching namespace.ts:501-506).
func (n *Namespace) Write(args ...any) error {
	return n.Emit("message", args...)
}

// ServerSideEmit sends a message to other Socket.IO servers in the cluster (matching namespace.ts:536-549).
func (n *Namespace) ServerSideEmit(event string, args ...any) error {
	if isServerReservedEvent(event) {
		return ErrReservedEvent
	}
	ad := n.getAdapter()
	if ad == nil {
		return ErrUnsupported
	}
	pkt := make([]any, 0, 1+len(args))
	pkt = append(pkt, event)
	pkt = append(pkt, args...)
	return ad.ServerSideEmit(pkt)
}

// ServerSideEmitWithAck sends a message to cluster peers and waits for acknowledgements
// (matching namespace.ts:569-587).
func (n *Namespace) ServerSideEmitWithAck(ctx context.Context, event string, timeout time.Duration, args ...any) ([]any, error) {
	if isServerReservedEvent(event) {
		return nil, ErrReservedEvent
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pkt := make([]any, 0, 1+len(args))
	pkt = append(pkt, event)
	pkt = append(pkt, args...)
	ad := n.getAdapter()
	if ad == nil {
		return nil, ErrUnsupported
	}
	return ad.ServerSideEmitWithAck(ctx, timeout, pkt)
}

func (n *Namespace) onServerSideEmit(args []any) {
	if len(args) == 0 {
		return
	}
	event := formatEventName(args[0])
	if isServerReservedEvent(event) {
		return
	}
	rest := args[1:]
	var ack AckFunc
	if len(rest) > 0 {
		if fn, ok := rest[len(rest)-1].(AckFunc); ok {
			ack = fn
			rest = rest[:len(rest)-1]
		}
	}
	n.serverSideEmitter.emit(event, rest, ack)
}

// AllSockets returns all connected socket IDs in this namespace (matching namespace.ts:606-610).
func (n *Namespace) AllSockets() (map[SocketID]struct{}, error) {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).AllSockets()
}

// FetchSockets returns matching sockets in this namespace (matching namespace.ts:716-720).
func (n *Namespace) FetchSockets() ([]*RemoteSocket, error) {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).FetchSockets()
}

// FetchSocketsContext returns matching sockets in this namespace with cancellation via ctx.
func (n *Namespace) FetchSocketsContext(ctx context.Context) ([]*RemoteSocket, error) {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).FetchSocketsContext(ctx)
}

// SocketsJoin makes all sockets in this namespace join rooms (matching namespace.ts:738-742).
func (n *Namespace) SocketsJoin(rooms ...Room) error {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).SocketsJoin(rooms...)
}

// SocketsLeave makes all sockets in this namespace leave rooms (matching namespace.ts:760-764).
func (n *Namespace) SocketsLeave(rooms ...Room) error {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).SocketsLeave(rooms...)
}

// DisconnectSockets disconnects sockets in this namespace (matching namespace.ts:782-786).
func (n *Namespace) DisconnectSockets(closeConn ...bool) error {
	return newBroadcastOperator(n.getAdapter(), nil, nil, BroadcastFlags{}, false).DisconnectSockets(closeConn...)
}

// add translates official Namespace._add & _createSocket (namespace.ts:335-406).
// onRegistered registers the socket on Client BEFORE writing the CONNECT packet (returns false if client closed);
// onFinish is invoked whenever add finishes or aborts.
// Returns false if this namespace was concurrently cleaned up (caller should re-resolve the namespace).
func (n *Namespace) add(client *Client, auth map[string]any, onRegistered func(*Socket) bool, onFinish func()) bool {
	sock := n.createSocket(client, auth)

	n.mu.Lock()
	if n.cleanedUp {
		n.mu.Unlock()
		if onFinish != nil {
			onFinish()
		}
		return false
	}
	n.preConnectSockets[sock.id] = sock
	skipMiddlewares := n.server != nil &&
		n.server.cfg.ConnectionStateRecovery.Enabled &&
		n.server.skipRecoveryMiddlewares() &&
		sock.recovered &&
		client.conn.ReadyState() == engineio.SocketReadyOpen
	fns := make([]NamespaceMiddleware, len(n.fns))
	copy(fns, n.fns)
	n.mu.Unlock()

	finish := func() {
		if onFinish != nil {
			onFinish()
		}
	}

	if skipMiddlewares {
		n.doConnect(sock, onRegistered)
		finish()
		return true
	}

	var runNext func(i int, err error)
	runNext = func(i int, err error) {
		if client.conn.ReadyState() != engineio.SocketReadyOpen {
			sock.cleanup()
			finish()
			return
		}
		if err != nil {
			sock.cleanup()
			payload := buildConnectErrorPayload(err)
			sock.sendErrorPacket(payload)
			finish()
			return
		}
		if i < len(fns) {
			var once sync.Once
			fns[i](sock, func(nextErr error) {
				once.Do(func() {
					runNext(i+1, nextErr)
				})
			})
			return
		}
		n.doConnect(sock, onRegistered)
		finish()
	}

	runNext(0, nil)
	return true
}

func (n *Namespace) createSocket(client *Client, auth map[string]any) *Socket {
	if n.server != nil && n.server.cfg.ConnectionStateRecovery.Enabled && auth != nil {
		sessionID, ok1 := auth["pid"].(string)
		offset, ok2 := auth["offset"].(string)
		if ok1 && ok2 && sessionID != "" && offset != "" {
			ad := n.getAdapter()
			if ad != nil {
				sess, err := ad.RestoreSession(context.Background(), sessionID, offset)
				if err == nil && sess != nil {
					return newSocket(n, client, auth, sess)
				}
			}
		}
	}
	return newSocket(n, client, auth, nil)
}

func (n *Namespace) doConnect(sock *Socket, onRegistered func(*Socket) bool) {
	if sock.isCleanedUp() || (n.server != nil && n.server.isClosed()) {
		sock.cleanup()
		return
	}
	// Mark connected and join own room first, then register in Client BEFORE writing the CONNECT packet
	// so any immediate client reply packet finds c.nsps[nsp.name] already populated.
	sock.prepareConnect()
	if onRegistered != nil && !onRegistered(sock) {
		sock.cleanup()
		return
	}

	n.mu.Lock()
	delete(n.preConnectSockets, sock.id)
	n.sockets[sock.id] = sock
	connFns := make([]func(*Socket), len(n.onConnectionFns))
	copy(connFns, n.onConnectionFns)
	var onceFns []func(*Socket)
	if len(n.onceConnFns) > 0 {
		onceFns = make([]func(*Socket), len(n.onceConnFns))
		for i, e := range n.onceConnFns {
			onceFns[i] = e.fn
		}
	}
	n.mu.Unlock()

	// Official namespace.ts:421: internal onconnect runs before user connection handlers.
	sock.sendConnectPacket()
	if !sock.Connected() {
		return
	}
	for _, cb := range connFns {
		cb(sock)
	}
	for _, cb := range onceFns {
		cb(sock)
	}
}

// remove translates official Namespace._remove (namespace.ts:434-438).
func (n *Namespace) remove(sock *Socket) {
	n.mu.Lock()
	_, inMain := n.sockets[sock.id]
	if inMain {
		delete(n.sockets, sock.id)
	} else {
		delete(n.preConnectSockets, sock.id)
	}
	empty := len(n.sockets) == 0
	onRemoved := n.onSocketRemoved
	n.mu.Unlock()

	if empty && onRemoved != nil {
		onRemoved(n, sock)
	}
}

func buildConnectErrorPayload(err error) map[string]any {
	if err == nil {
		return map[string]any{}
	}
	if ceVal, ok := errors.AsType[ConnectError](err); ok {
		out := map[string]any{"message": ceVal.Message}
		if ceVal.Data != nil {
			out["data"] = ceVal.Data
		}
		return out
	}
	return map[string]any{"message": err.Error()}
}
