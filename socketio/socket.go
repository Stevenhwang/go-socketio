package socketio

import (
	"context"
	"encoding/json"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/internal/idgen"
)

// EventMiddlewareFunc runs before dispatching each incoming Event on a Socket.
// Returning a non-nil error aborts event dispatch and invokes registered OnError handlers.
type EventMiddlewareFunc func(ev Event) error

// EmitOptions configures per-emit delivery options on a Socket.
type EmitOptions struct {
	Volatile   bool
	Compress   *bool
	Local      bool
	Timeout    time.Duration
	TimeoutSet bool
}

// SocketEmitter is an immutable modifier chain returned by Socket.Volatile/Compress/Local/Timeout.
type SocketEmitter struct {
	socket     *Socket
	opts       EmitOptions
	hasTimeout bool
}

func (e *SocketEmitter) Volatile() *SocketEmitter {
	cp := *e
	cp.opts.Volatile = true
	return &cp
}

// Compress configures per-message HTTP long-polling compression for emitted packets.
// On WebSocket connections using github.com/coder/websocket, compression is controlled
// per connection by Engine.Config.PerMessageDeflate rather than per frame.
func (e *SocketEmitter) Compress(compress bool) *SocketEmitter {
	cp := *e
	v := compress
	cp.opts.Compress = &v
	return &cp
}

func (e *SocketEmitter) Local() *SocketEmitter {
	cp := *e
	cp.opts.Local = true
	return &cp
}

func (e *SocketEmitter) Timeout(d time.Duration) *SocketEmitter {
	cp := *e
	cp.opts.Timeout = d
	cp.opts.TimeoutSet = true
	cp.hasTimeout = true
	return &cp
}

// Broadcast returns a BroadcastOperator with this emitter's flags applied, excluding the socket itself.
func (e *SocketEmitter) Broadcast() *BroadcastOperator {
	hasT := e.hasTimeout || e.opts.TimeoutSet || e.opts.Timeout > 0
	op := newBroadcastOperator(e.socket.nsp, BroadcastOptions{
		Except: []string{e.socket.ID()},
		Flags: BroadcastFlags{
			Volatile:   e.opts.Volatile,
			Compress:   e.opts.Compress,
			Local:      e.opts.Local,
			Timeout:    e.opts.Timeout,
			TimeoutSet: hasT,
		},
	})
	if hasT {
		op = op.Timeout(e.opts.Timeout)
	}
	return op
}

func (e *SocketEmitter) To(rooms ...string) *BroadcastOperator {
	return e.Broadcast().To(rooms...)
}

func (e *SocketEmitter) In(rooms ...string) *BroadcastOperator {
	return e.Broadcast().In(rooms...)
}

func (e *SocketEmitter) Except(rooms ...string) *BroadcastOperator {
	return e.Broadcast().Except(rooms...)
}

func (e *SocketEmitter) Emit(event string, args ...any) error {
	s := e.socket
	s.mu.RLock()
	connected := s.connected
	recoverable := s.recoverable
	s.mu.RUnlock()
	recoveryActive := s.nsp.server.rc.recoveryEnabled && !e.opts.Volatile && s.pid != "" && recoverable
	if !connected && !recoveryActive {
		return ErrNotConnected
	}
	return s.emitWithOptions(e.opts, event, args...)
}

func (e *SocketEmitter) EmitWithAck(ctx context.Context, event string, args ...any) ([]AckResult, error) {
	if !e.socket.Connected() {
		return nil, ErrNotConnected
	}
	parentCtx := ctx
	if err := parentCtx.Err(); err != nil {
		return nil, err
	}
	if e.hasTimeout || e.opts.TimeoutSet || e.opts.Timeout > 0 {
		if e.opts.Timeout <= 0 {
			// Caller ctx is active with Timeout(0): emit event and return ErrAckTimeout immediately,
			// matching official JS setTimeout(..., 0).
			ackID := e.socket.nsp.nextAckID()
			enc, err := EncodeEventPacket(e.socket.nsp.Name(), true, ackID, event, args, e.socket.nsp.server.rc.parserCfg)
			if err != nil {
				return nil, err
			}
			e.socket.fireAnyOutgoing(event, args)
			if err := e.socket.sendEncoded(enc, BroadcastFlags{
				Volatile: e.opts.Volatile,
				Compress: e.opts.Compress,
			}); err != nil {
				return nil, err
			}
			return nil, ErrAckTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.opts.Timeout)
		defer cancel()
		res, err := e.socket.emitWithAckOptions(ctx, e.opts, event, args...)
		if err != nil && parentCtx.Err() == nil && ctx.Err() == context.DeadlineExceeded {
			if len(res.Args) > 0 || len(res.Binaries) > 0 {
				return []AckResult{res}, ErrAckTimeout
			}
			return nil, ErrAckTimeout
		}
		if err != nil {
			return nil, err
		}
		return []AckResult{res}, nil
	}
	res, err := e.socket.emitWithAckOptions(ctx, e.opts, event, args...)
	if err != nil {
		return nil, err
	}
	return []AckResult{res}, nil
}

func (e *SocketEmitter) Send(args ...any) error {
	return e.Emit("message", args...)
}

func (e *SocketEmitter) Write(args ...any) error {
	return e.Send(args...)
}

func (e *SocketEmitter) SendWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return e.EmitWithAck(ctx, "message", args...)
}

func (e *SocketEmitter) WriteWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return e.SendWithAck(ctx, args...)
}

type eventListener struct {
	fn   func(ev Event)
	once bool
}

type reservedBinding struct {
	userFn  func(ev Event)
	boundFn any
	once    bool
	called  *atomic.Bool
	remove  func()
}

type pendingAck struct {
	fn        func(res AckResult)
	onGone    func()
	multi     bool
	triggered atomic.Bool
}

// Socket represents a single client connection within a specific Namespace.
type Socket struct {
	id            string
	pid           string
	recovered     bool
	restoredRooms []string
	missedPackets []EncodedPacket
	nsp           *Namespace
	client        *client
	conn          *engineio.Socket
	handshake     Handshake

	ctx          context.Context
	cancel       context.CancelFunc
	inMiddleware atomic.Bool

	roomMu           sync.RWMutex // orders Join/Leave against disconnect DelAll so rooms never leak
	mu               sync.RWMutex
	connected        bool
	disconnecting    bool
	closed           bool
	recoverable      bool
	connectedAt      time.Time
	closeErr         error
	data             map[string]any
	listeners        map[string][]eventListener
	reservedBindings map[string][]reservedBinding
	anyListeners     []func(ev Event)
	anyOutgoing      []func(event string, args []any)
	eventMiddlewares []EventMiddlewareFunc
	errorFns         []func(error)
	disconnectingFn  []func(DisconnectReason, error)
	disconnectFn     []func(DisconnectReason, error)
	pendingAcks      map[int]*pendingAck

	evMu      sync.Mutex
	evCond    *sync.Cond
	evQueue   []queuedSocketTask
	evRunning bool
	evClosed  bool
}

type queuedSocketTask struct {
	run func()
}

func newSocket(nsp *Namespace, c *client, hs Handshake) *Socket {
	ctx, cancel := context.WithCancel(c.conn.Context())
	var pid string
	if nsp.server.rc.recoveryEnabled {
		pid = idgen.NewID()
	}
	s := &Socket{
		id:          idgen.NewID(),
		pid:         pid,
		nsp:         nsp,
		client:      c,
		conn:        c.conn,
		handshake:   hs,
		ctx:         ctx,
		cancel:      cancel,
		data:        make(map[string]any),
		listeners:   make(map[string][]eventListener),
		pendingAcks: make(map[int]*pendingAck),
	}
	s.evCond = sync.NewCond(&s.evMu)
	return s
}

func newRestoredSocket(nsp *Namespace, c *client, hs Handshake, restored *RestoredSession) *Socket {
	ctx, cancel := context.WithCancel(c.conn.Context())
	data := restored.Data
	if data == nil {
		data = make(map[string]any)
	}
	s := &Socket{
		id:            restored.SID,
		pid:           restored.PID,
		recovered:     true,
		restoredRooms: append([]string(nil), restored.Rooms...),
		missedPackets: append([]EncodedPacket(nil), restored.MissedPackets...),
		nsp:           nsp,
		client:        c,
		conn:          c.conn,
		handshake:     hs,
		ctx:           ctx,
		cancel:        cancel,
		data:          data,
		listeners:     make(map[string][]eventListener),
		pendingAcks:   make(map[int]*pendingAck),
	}
	s.evCond = sync.NewCond(&s.evMu)
	return s
}

func (s *Socket) enqueueEventTask(task queuedSocketTask) {
	s.evMu.Lock()
	if s.evClosed {
		s.evMu.Unlock()
		return
	}
	s.evQueue = append(s.evQueue, task)
	if !s.evRunning {
		s.evRunning = true
		go s.runEventQueue()
	}
	s.evCond.Signal()
	s.evMu.Unlock()
}

func (s *Socket) runEventQueue() {
	for {
		s.evMu.Lock()
		for len(s.evQueue) == 0 && !s.evClosed {
			s.evCond.Wait()
		}
		if s.evClosed {
			s.evQueue = nil
			s.evRunning = false
			s.evMu.Unlock()
			return
		}
		task := s.evQueue[0]
		s.evQueue[0] = queuedSocketTask{}
		s.evQueue = s.evQueue[1:]
		s.evMu.Unlock()

		task.run()
	}
}

func (s *Socket) hasPendingEvents() bool {
	s.evMu.Lock()
	has := len(s.evQueue) > 0 || s.evRunning
	s.evMu.Unlock()
	return has
}

func (s *Socket) stopEventQueue() {
	s.evMu.Lock()
	s.evClosed = true
	s.evQueue = nil
	s.evCond.Broadcast()
	s.evMu.Unlock()
}

func (s *Socket) cancelPendingAcks() {
	s.mu.Lock()
	acks := s.pendingAcks
	s.pendingAcks = make(map[int]*pendingAck)
	s.mu.Unlock()
	for _, entry := range acks {
		if entry.onGone != nil {
			entry.onGone()
		}
	}
}

// ID returns the unique public Socket.IO socket ID (distinct from the Engine.IO sid).
func (s *Socket) ID() string { return s.id }

// Recovered reports whether this socket session was restored via Connection State Recovery.
func (s *Socket) Recovered() bool { return s.recovered }

// EngineID returns the underlying Engine.IO session ID.
func (s *Socket) EngineID() string { return s.conn.ID() }

// Conn returns the underlying Engine.IO v4 socket.
func (s *Socket) Conn() *engineio.Socket { return s.conn }

// Namespace returns the Namespace this socket belongs to.
func (s *Socket) Namespace() *Namespace { return s.nsp }

// Handshake returns immutable handshake metadata (headers, query, auth, remote address, request).
func (s *Socket) Handshake() Handshake { return s.handshake }

// Connected reports whether the socket is currently connected to its namespace.
// During OnDisconnecting, Connected remains true (matching official socket.ts:645-647) so
// handlers can still emit final messages; Join/Leave/Disconnect separately guard against disconnecting.
func (s *Socket) Connected() bool {
	s.mu.RLock()
	c := s.connected
	s.mu.RUnlock()
	return c
}

func (s *Socket) markClosed() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

func (s *Socket) isDisconnecting() bool {
	s.mu.RLock()
	d := s.disconnecting
	s.mu.RUnlock()
	return d
}

// Disconnected reports whether the socket is currently disconnected.
func (s *Socket) Disconnected() bool { return !s.Connected() }

// Context is cancelled when this namespace socket disconnects.
func (s *Socket) Context() context.Context { return s.ctx }

// Transport returns the underlying Engine.IO active transport.
func (s *Socket) Transport() engineio.Transport { return s.conn.Transport() }

// SetData stores arbitrary per-socket user data safely.
func (s *Socket) SetData(key string, val any) {
	s.mu.Lock()
	s.data[key] = val
	s.mu.Unlock()
}

// GetData retrieves per-socket user data safely.
func (s *Socket) GetData(key string) (any, bool) {
	s.mu.RLock()
	v, ok := s.data[key]
	s.mu.RUnlock()
	return v, ok
}

// AllData returns a shallow copy of the socket's user data map.
func (s *Socket) AllData() map[string]any {
	s.mu.RLock()
	cp := make(map[string]any, len(s.data))
	for k, v := range s.data {
		cp[k] = v
	}
	s.mu.RUnlock()
	return cp
}

// Use appends a per-packet middleware executed before dispatching each incoming Event.
func (s *Socket) Use(mw EventMiddlewareFunc) *Socket {
	if mw == nil {
		return s
	}
	s.mu.Lock()
	s.eventMiddlewares = append(s.eventMiddlewares, mw)
	s.mu.Unlock()
	return s
}

// OnError registers a handler invoked when per-packet event middleware returns an error.
func (s *Socket) OnError(fn func(err error)) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.errorFns = append(s.errorFns, fn)
	s.mu.Unlock()
	return s
}

// On registers a handler for incoming events with the given name.
// Reserved lifecycle events ("disconnect", "disconnecting", "error") are routed to their
// corresponding lifecycle callbacks (matching official socket.ts).
func (s *Socket) On(event string, fn func(ev Event)) *Socket {
	if fn == nil {
		return s
	}
	switch event {
	case "disconnect":
		return s.registerReservedListener(event, fn, false)
	case "disconnecting":
		return s.registerReservedListener(event, fn, false)
	case "error":
		return s.registerReservedListener(event, fn, false)
	}
	s.mu.Lock()
	s.listeners[event] = append(s.listeners[event], eventListener{fn: fn, once: false})
	s.mu.Unlock()
	return s
}

// Once registers a one-shot handler for the next incoming event with the given name.
func (s *Socket) Once(event string, fn func(ev Event)) *Socket {
	if fn == nil {
		return s
	}
	switch event {
	case "disconnect", "disconnecting", "error":
		return s.registerReservedListener(event, fn, true)
	}
	s.mu.Lock()
	s.listeners[event] = append(s.listeners[event], eventListener{fn: fn, once: true})
	s.mu.Unlock()
	return s
}

func (s *Socket) registerReservedListener(event string, fn func(ev Event), once bool) *Socket {
	called := &atomic.Bool{}
	var wBound any
	s.mu.Lock()
	if s.reservedBindings == nil {
		s.reservedBindings = make(map[string][]reservedBinding)
	}
	removeOnceBinding := func(bound any) {
		s.mu.Lock()
		switch event {
		case "disconnect":
			if bf, ok := bound.(func(DisconnectReason, error)); ok {
				s.disconnectFn = removeFunc(s.disconnectFn, bf)
			}
		case "disconnecting":
			if bf, ok := bound.(func(DisconnectReason, error)); ok {
				s.disconnectingFn = removeFunc(s.disconnectingFn, bf)
			}
		case "error":
			if bf, ok := bound.(func(error)); ok {
				s.errorFns = removeFunc(s.errorFns, bf)
			}
		}
		if bindings := s.reservedBindings[event]; len(bindings) > 0 {
			kept := bindings[:0]
			for _, rb := range bindings {
				if !sameFuncPtr(rb.boundFn, bound) {
					kept = append(kept, rb)
				}
			}
			if len(kept) == 0 {
				delete(s.reservedBindings, event)
			} else {
				s.reservedBindings[event] = kept
			}
		}
		s.mu.Unlock()
	}
	switch event {
	case "disconnect":
		var w func(DisconnectReason, error)
		w = func(r DisconnectReason, _ error) {
			if once && !called.CompareAndSwap(false, true) {
				return
			}
			if once {
				removeOnceBinding(w)
			}
			raw, _ := json.Marshal(r)
			fn(Event{Name: "disconnect", Args: []json.RawMessage{raw}})
		}
		wBound = w
		s.disconnectFn = append(s.disconnectFn, w)
		s.reservedBindings[event] = append(s.reservedBindings[event], reservedBinding{userFn: fn, boundFn: w, once: once, called: called, remove: func() { removeOnceBinding(w) }})
	case "disconnecting":
		var w func(DisconnectReason, error)
		w = func(r DisconnectReason, _ error) {
			if once && !called.CompareAndSwap(false, true) {
				return
			}
			if once {
				removeOnceBinding(w)
			}
			raw, _ := json.Marshal(r)
			fn(Event{Name: "disconnecting", Args: []json.RawMessage{raw}})
		}
		wBound = w
		s.disconnectingFn = append(s.disconnectingFn, w)
		s.reservedBindings[event] = append(s.reservedBindings[event], reservedBinding{userFn: fn, boundFn: w, once: once, called: called, remove: func() { removeOnceBinding(w) }})
	case "error":
		var w func(error)
		w = func(err error) {
			if once && !called.CompareAndSwap(false, true) {
				return
			}
			if once {
				removeOnceBinding(w)
			}
			msg := ""
			if err != nil {
				msg = err.Error()
			}
			raw, _ := json.Marshal(msg)
			fn(Event{Name: "error", Args: []json.RawMessage{raw}})
		}
		wBound = w
		s.errorFns = append(s.errorFns, w)
		s.reservedBindings[event] = append(s.reservedBindings[event], reservedBinding{userFn: fn, boundFn: w, once: once, called: called, remove: func() { removeOnceBinding(w) }})
	}
	_ = wBound
	s.mu.Unlock()
	return s
}

func sameFuncPtr(a, b any) bool {
	if a == nil || b == nil {
		return false
	}
	va := reflect.ValueOf(a)
	vb := reflect.ValueOf(b)
	if va.Kind() != reflect.Func || vb.Kind() != reflect.Func || va.IsNil() || vb.IsNil() {
		return false
	}
	return va.Pointer() == vb.Pointer()
}

// Off removes handlers registered for the given event name.
// When no callbacks are supplied, all listeners for event are removed.
// When one or more callbacks are supplied, the first matching occurrence of each callback is removed
// (matching official StrictEventEmitter.off(event, fn)).
func (s *Socket) Off(event string, fn ...func(ev Event)) *Socket {
	s.mu.Lock()
	defer s.mu.Unlock()
	if event == "disconnect" || event == "disconnecting" || event == "error" {
		if len(fn) == 0 {
			for _, rb := range s.reservedBindings[event] {
				switch event {
				case "disconnect":
					if bf, ok := rb.boundFn.(func(DisconnectReason, error)); ok {
						s.disconnectFn = removeFunc(s.disconnectFn, bf)
					}
				case "disconnecting":
					if bf, ok := rb.boundFn.(func(DisconnectReason, error)); ok {
						s.disconnectingFn = removeFunc(s.disconnectingFn, bf)
					}
				case "error":
					if bf, ok := rb.boundFn.(func(error)); ok {
						s.errorFns = removeFunc(s.errorFns, bf)
					}
				}
			}
			delete(s.reservedBindings, event)
			return s
		}
		bindings := s.reservedBindings[event]
		for _, target := range fn {
			if target == nil {
				continue
			}
			for i, rb := range bindings {
				if sameFuncPtr(rb.userFn, target) {
					switch event {
					case "disconnect":
						if bf, ok := rb.boundFn.(func(DisconnectReason, error)); ok {
							s.disconnectFn = removeFunc(s.disconnectFn, bf)
						}
					case "disconnecting":
						if bf, ok := rb.boundFn.(func(DisconnectReason, error)); ok {
							s.disconnectingFn = removeFunc(s.disconnectingFn, bf)
						}
					case "error":
						if bf, ok := rb.boundFn.(func(error)); ok {
							s.errorFns = removeFunc(s.errorFns, bf)
						}
					}
					bindings = append(bindings[:i], bindings[i+1:]...)
					break
				}
			}
		}
		if len(bindings) == 0 {
			delete(s.reservedBindings, event)
		} else {
			s.reservedBindings[event] = bindings
		}
		return s
	}
	if len(fn) == 0 {
		delete(s.listeners, event)
		return s
	}
	list := s.listeners[event]
	if len(list) > 0 {
		for _, target := range fn {
			if target == nil {
				continue
			}
			for i, l := range list {
				if sameFuncPtr(l.fn, target) {
					list = append(list[:i], list[i+1:]...)
					break
				}
			}
		}
		if len(list) == 0 {
			delete(s.listeners, event)
		} else {
			s.listeners[event] = list
		}
	}
	return s
}

func removeFunc[T any](slice []T, target T) []T {
	for i, cur := range slice {
		if sameFuncPtr(cur, target) {
			return append(slice[:i], slice[i+1:]...)
		}
	}
	return slice
}

// Listeners returns a snapshot slice of callbacks registered for the given event name.
func (s *Socket) Listeners(event string) []func(ev Event) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if bindings := s.reservedBindings[event]; len(bindings) > 0 {
		out := make([]func(Event), len(bindings))
		for i, b := range bindings {
			out[i] = b.userFn
		}
		return out
	}
	list := s.listeners[event]
	out := make([]func(Event), len(list))
	for i, l := range list {
		out[i] = l.fn
	}
	return out
}

// ListenerCount returns the number of callbacks currently registered for event.
func (s *Socket) ListenerCount(event string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if bindings := s.reservedBindings[event]; len(bindings) > 0 {
		return len(bindings)
	}
	return len(s.listeners[event])
}

// OnAny registers a catch-all handler invoked for every incoming event on this socket.
func (s *Socket) OnAny(fn func(ev Event)) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.anyListeners = append(s.anyListeners, fn)
	s.mu.Unlock()
	return s
}

// PrependAny prepends a catch-all handler so it runs before previously registered OnAny handlers.
func (s *Socket) PrependAny(fn func(ev Event)) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.anyListeners = append([]func(ev Event){fn}, s.anyListeners...)
	s.mu.Unlock()
	return s
}

// OffAny removes catch-all incoming event handlers.
// When no callbacks are supplied, all catch-all handlers are removed.
// When one or more callbacks are supplied, the first matching occurrence of each callback is removed
// (matching official socket.offAny(listener)).
func (s *Socket) OffAny(fn ...func(ev Event)) {
	s.mu.Lock()
	if len(fn) == 0 {
		s.anyListeners = nil
		s.mu.Unlock()
		return
	}
	list := s.anyListeners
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
	s.anyListeners = list
	s.mu.Unlock()
}

// ListenersAny returns a snapshot slice of registered catch-all incoming event handlers.
func (s *Socket) ListenersAny() []func(ev Event) {
	s.mu.RLock()
	cp := append([]func(ev Event){}, s.anyListeners...)
	s.mu.RUnlock()
	return cp
}

// OnAnyOutgoing registers a catch-all handler invoked before emitting outgoing EVENT packets.
func (s *Socket) OnAnyOutgoing(fn func(event string, args []any)) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.anyOutgoing = append(s.anyOutgoing, fn)
	s.mu.Unlock()
	return s
}

// PrependAnyOutgoing prepends a catch-all outgoing event handler.
func (s *Socket) PrependAnyOutgoing(fn func(event string, args []any)) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.anyOutgoing = append([]func(string, []any){fn}, s.anyOutgoing...)
	s.mu.Unlock()
	return s
}

// OffAnyOutgoing removes catch-all outgoing event handlers.
// When no callbacks are supplied, all catch-all outgoing handlers are removed.
// When one or more callbacks are supplied, the first matching occurrence of each callback is removed
// (matching official socket.offAnyOutgoing(listener)).
func (s *Socket) OffAnyOutgoing(fn ...func(event string, args []any)) {
	s.mu.Lock()
	if len(fn) == 0 {
		s.anyOutgoing = nil
		s.mu.Unlock()
		return
	}
	list := s.anyOutgoing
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
	s.anyOutgoing = list
	s.mu.Unlock()
}

// ListenersAnyOutgoing returns a snapshot slice of registered catch-all outgoing event handlers.
func (s *Socket) ListenersAnyOutgoing() []func(event string, args []any) {
	s.mu.RLock()
	cp := append([]func(string, []any){}, s.anyOutgoing...)
	s.mu.RUnlock()
	return cp
}

// OnDisconnecting registers a handler invoked immediately before room cleanup on disconnect.
func (s *Socket) OnDisconnecting(fn func(reason DisconnectReason)) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.disconnectingFn = append(s.disconnectingFn, func(reason DisconnectReason, _ error) {
		fn(reason)
	})
	s.mu.Unlock()
	return s
}

// OnDisconnectingWithError registers a disconnecting handler that also receives the underlying transport error.
func (s *Socket) OnDisconnectingWithError(fn func(reason DisconnectReason, err error)) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.disconnectingFn = append(s.disconnectingFn, fn)
	s.mu.Unlock()
	return s
}

// OnDisconnect registers a handler invoked after room cleanup on disconnect.
func (s *Socket) OnDisconnect(fn func(reason DisconnectReason)) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.disconnectFn = append(s.disconnectFn, func(reason DisconnectReason, _ error) {
		fn(reason)
	})
	s.mu.Unlock()
	return s
}

// OnDisconnectWithError registers a disconnect handler that also receives the underlying transport error.
func (s *Socket) OnDisconnectWithError(fn func(reason DisconnectReason, err error)) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.disconnectFn = append(s.disconnectFn, fn)
	s.mu.Unlock()
	return s
}

// Emit sends an event packet to this socket.
func (s *Socket) Emit(event string, args ...any) error {
	return s.emitWithOptions(EmitOptions{}, event, args...)
}

// EmitWithAck emits an event packet and waits for the client's acknowledgement or ctx cancellation.
func (s *Socket) EmitWithAck(ctx context.Context, event string, args ...any) (AckResult, error) {
	return s.emitWithAckOptions(ctx, EmitOptions{}, event, args...)
}

// Send is a convenience alias for Emit("message", args...).
func (s *Socket) Send(args ...any) error {
	return s.Emit("message", args...)
}

// Write is an alias for Send.
func (s *Socket) Write(args ...any) error {
	return s.Emit("message", args...)
}

// SendWithAck emits a "message" event and waits for the client's acknowledgement.
func (s *Socket) SendWithAck(ctx context.Context, args ...any) (AckResult, error) {
	return s.EmitWithAck(ctx, "message", args...)
}

// WriteWithAck is an alias for SendWithAck.
func (s *Socket) WriteWithAck(ctx context.Context, args ...any) (AckResult, error) {
	return s.SendWithAck(ctx, args...)
}

func (s *Socket) Volatile() *SocketEmitter {
	return &SocketEmitter{socket: s, opts: EmitOptions{Volatile: true}}
}
func (s *Socket) Compress(compress bool) *SocketEmitter {
	v := compress
	return &SocketEmitter{socket: s, opts: EmitOptions{Compress: &v}}
}
func (s *Socket) Local() *SocketEmitter {
	return &SocketEmitter{socket: s, opts: EmitOptions{Local: true}}
}
func (s *Socket) Timeout(d time.Duration) *SocketEmitter {
	return &SocketEmitter{
		socket:     s,
		opts:       EmitOptions{Timeout: d, TimeoutSet: true},
		hasTimeout: true,
	}
}
func (s *Socket) WithOptions(opts EmitOptions) *SocketEmitter {
	return &SocketEmitter{socket: s, opts: opts}
}

// To returns a BroadcastOperator targeting the specified rooms in this socket's namespace,
// excluding this socket itself.
func (s *Socket) To(rooms ...string) *BroadcastOperator {
	return s.Broadcast().To(rooms...)
}

// In is an alias for To.
func (s *Socket) In(rooms ...string) *BroadcastOperator {
	return s.To(rooms...)
}

// Except returns a BroadcastOperator targeting all other sockets in this namespace except the given rooms.
func (s *Socket) Except(rooms ...string) *BroadcastOperator {
	return s.Broadcast().Except(rooms...)
}

func (s *Socket) emitWithOptions(opts EmitOptions, event string, args ...any) error {
	s.mu.RLock()
	connected := s.connected
	recoverable := s.recoverable
	s.mu.RUnlock()
	recoveryActive := s.nsp.server.rc.recoveryEnabled && !opts.Volatile && s.pid != "" && (connected || recoverable)
	if !connected && !recoveryActive {
		return ErrNotConnected
	}
	if recoveryActive {
		offset := s.nsp.server.nextOffset()
		withOffset := make([]any, len(args)+1)
		copy(withOffset, args)
		withOffset[len(args)] = offset
		enc, err := EncodeEventPacket(s.nsp.Name(), false, 0, event, withOffset, s.nsp.server.rc.parserCfg)
		if err != nil {
			return err
		}
		// Match official SessionAwareAdapter (in-memory-adapter.ts:461-498): Local().Emit()
		// targets this node only for delivery, but still records its offset in the shared SessionStore.
		if store, ok := s.nsp.getAdapter().(SessionStore); ok {
			_ = store.RecordPacket(offset, enc, BroadcastOptions{
				Rooms:                 []string{s.id},
				SessionOffset:         offset,
				SessionOffsetAppended: true,
				Flags:                 BroadcastFlags{Compress: opts.Compress},
			})
		} else if mem := s.nsp.localMemoryAdapter(); mem != nil {
			_ = mem.RecordPacket(offset, enc, BroadcastOptions{
				Rooms:                 []string{s.id},
				SessionOffset:         offset,
				SessionOffsetAppended: true,
				Flags:                 BroadcastFlags{Compress: opts.Compress},
			})
		}
		if !connected {
			// Disconnected locally while recoverable: broadcast to cluster so if the client recovered
			// on another node it receives the event (matching official socket.ts:261-267).
			s.fireAnyOutgoing(event, args)
			if !opts.Local {
				return s.nsp.getAdapter().Broadcast(enc, BroadcastOptions{
					Rooms:                 []string{s.id},
					SessionOffset:         offset,
					SessionOffsetAppended: true,
					Flags:                 BroadcastFlags{Compress: opts.Compress},
				})
			}
			return nil
		}
		s.fireAnyOutgoing(event, args)
		sendErr := s.sendEncoded(enc, BroadcastFlags{
			Compress: opts.Compress,
		})
		// When recovery is active on a cluster adapter, also broadcast to remote peers
		// (skipping local re-delivery) in case this client already migrated to another node
		// (matching official socket.ts:261-267).
		if !opts.Local {
			if rb, ok := s.nsp.getAdapter().(remoteOnlyBroadcaster); ok {
				rb.broadcastRemoteOnly(enc, BroadcastOptions{
					Rooms:                 []string{s.id},
					SessionOffset:         offset,
					SessionOffsetAppended: true,
					Flags:                 BroadcastFlags{Compress: opts.Compress},
				})
			}
		}
		return sendErr
	}
	enc, err := EncodeEventPacket(s.nsp.Name(), false, 0, event, args, s.nsp.server.rc.parserCfg)
	if err != nil {
		return err
	}
	s.fireAnyOutgoing(event, args)
	return s.sendEncoded(enc, BroadcastFlags{
		Volatile: opts.Volatile,
		Compress: opts.Compress,
	})
}

func (s *Socket) emitWithAckOptions(ctx context.Context, opts EmitOptions, event string, args ...any) (AckResult, error) {
	if !s.Connected() {
		return AckResult{}, ErrNotConnected
	}
	if err := ctx.Err(); err != nil {
		return AckResult{}, err
	}
	ackID := s.nsp.nextAckID()
	enc, err := EncodeEventPacket(s.nsp.Name(), true, ackID, event, args, s.nsp.server.rc.parserCfg)
	if err != nil {
		return AckResult{}, err
	}

	ch := make(chan AckResult, 1)
	var once sync.Once
	s.registerSingleAck(ackID, func(res AckResult) {
		once.Do(func() {
			ch <- res
		})
	}, func() {
		once.Do(func() {
			close(ch)
		})
	})

	s.fireAnyOutgoing(event, args)
	if err := s.sendEncoded(enc, BroadcastFlags{
		Volatile: opts.Volatile,
		Compress: opts.Compress,
	}); err != nil {
		s.unregisterAck(ackID)
		return AckResult{}, err
	}

	select {
	case res, ok := <-ch:
		if !ok {
			return AckResult{}, ErrSocketClosed
		}
		return res, nil
	case <-ctx.Done():
		s.unregisterAck(ackID)
		return AckResult{}, ctx.Err()
	case <-s.ctx.Done():
		s.unregisterAck(ackID)
		return AckResult{}, ErrSocketClosed
	}
}

func (s *Socket) sendEncoded(pkt EncodedPacket, flags BroadcastFlags) error {
	if flags.Volatile && !s.conn.IsWritable() {
		return nil
	}
	var sendOpts engineio.SendOptions
	if flags.Compress != nil {
		sendOpts.Compress = flags.Compress
	}
	if err := s.conn.SendMessage(engineio.Message{Data: []byte(pkt.Header), IsBinary: false}, sendOpts); err != nil {
		return err
	}
	for _, bin := range pkt.Binaries {
		if err := s.conn.SendMessage(engineio.Message{Data: bin, IsBinary: true}, sendOpts); err != nil {
			return err
		}
	}
	return nil
}

// Join adds this socket to one or more rooms in its namespace.
func (s *Socket) Join(rooms ...string) error {
	s.roomMu.RLock()
	defer s.roomMu.RUnlock()

	s.mu.RLock()
	disc := s.disconnecting
	connected := s.connected
	s.mu.RUnlock()
	if disc || (!connected && !s.inMiddleware.Load()) {
		return ErrNotConnected
	}
	return s.nsp.getAdapter().AddAll(s.id, rooms...)
}

// Leave removes this socket from one or more rooms in its namespace.
func (s *Socket) Leave(rooms ...string) error {
	s.roomMu.RLock()
	defer s.roomMu.RUnlock()

	s.mu.Lock()
	disc := s.disconnecting
	connected := s.connected
	if disc || (!connected && !s.inMiddleware.Load()) {
		s.mu.Unlock()
		return ErrNotConnected
	}
	if s.recovered && len(s.restoredRooms) > 0 && len(rooms) > 0 {
		toRemove := make(map[string]struct{}, len(rooms))
		for _, r := range rooms {
			toRemove[r] = struct{}{}
		}
		kept := s.restoredRooms[:0]
		for _, r := range s.restoredRooms {
			if _, rm := toRemove[r]; !rm {
				kept = append(kept, r)
			}
		}
		s.restoredRooms = kept
	}
	s.mu.Unlock()
	adapter := s.nsp.getAdapter()
	for _, room := range rooms {
		if err := adapter.Del(s.id, room); err != nil {
			return err
		}
	}
	return nil
}

// Rooms returns the sorted list of rooms this socket currently belongs to.
func (s *Socket) Rooms() []string {
	return s.nsp.getAdapter().Rooms(s.id)
}

// Broadcast returns an immutable BroadcastOperator targeting all other sockets
// in this socket's namespace (excluding this socket's own ID).
func (s *Socket) Broadcast() *BroadcastOperator {
	return newBroadcastOperator(s.nsp, BroadcastOptions{
		Except: []string{s.id},
	})
}

// Disconnect disconnects this socket. When closeTransport is false, only this
// namespace connection is closed (sending Socket.IO DISCONNECT) while keeping
// the underlying Engine.IO session open. When closeTransport is true, all
// namespaces on this Engine.IO session and the transport itself are closed.
func (s *Socket) Disconnect(closeTransport bool) error {
	s.mu.Lock()
	if !s.connected {
		s.mu.Unlock()
		return nil
	}
	if closeTransport {
		// Match official socket.ts:645-647, 707-709: allow Disconnect(true) even while
		// inside OnDisconnecting (s.connected && s.disconnecting) to force-close the Engine.IO transport.
		s.mu.Unlock()
		s.client.disconnectAllWithReason(ReasonServerNamespaceDisconn, true)
		_ = s.conn.Disconnect(false)
		return nil
	}
	if s.disconnecting {
		s.mu.Unlock()
		return nil
	}
	// Atomically claim disconnecting state BEFORE transmitting PacketDisconnect so concurrent
	// Disconnect(false) calls cannot send duplicate DISCONNECT packets on the wire.
	s.disconnecting = true
	s.mu.Unlock()
	header, err := EncodePacket(Packet{
		Type:      PacketDisconnect,
		Namespace: s.nsp.Name(),
	})
	if err == nil {
		_ = s.sendEncoded(EncodedPacket{Header: header}, BroadcastFlags{})
	}
	s.closeWithReasonClaimed(ReasonServerNamespaceDisconn)
	return nil
}

func (s *Socket) setCloseErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.closeErr == nil {
		s.closeErr = err
	}
	s.mu.Unlock()
}

func (s *Socket) registerSingleAck(id int, fn func(res AckResult), onGone func()) {
	s.mu.Lock()
	s.pendingAcks[id] = &pendingAck{fn: fn, onGone: onGone, multi: false}
	s.mu.Unlock()
}

func (s *Socket) tryRegisterBroadcastAck(id int, fn func(res AckResult), onGone func()) bool {
	s.mu.Lock()
	if !s.connected {
		s.mu.Unlock()
		if onGone != nil {
			onGone()
		}
		return false
	}
	s.pendingAcks[id] = &pendingAck{fn: fn, onGone: onGone, multi: true}
	s.mu.Unlock()
	return true
}

func (s *Socket) unregisterAck(id int) {
	s.mu.Lock()
	delete(s.pendingAcks, id)
	s.mu.Unlock()
}

func (s *Socket) fireError(err error) {
	if err == nil {
		return
	}
	s.mu.RLock()
	errFns := append([]func(error){}, s.errorFns...)
	s.mu.RUnlock()
	for _, fn := range errFns {
		fn(err)
	}
}

func (s *Socket) fireAnyOutgoing(event string, args []any) {
	s.mu.RLock()
	fns := append([]func(string, []any){}, s.anyOutgoing...)
	s.mu.RUnlock()
	for _, fn := range fns {
		fn(event, args)
	}
}

func (s *Socket) fireAnyOutgoingEncodedPacket(pkt EncodedPacket, omitTrailingOffset bool) {
	if len(pkt.Header) == 0 {
		return
	}
	s.mu.RLock()
	hasListeners := len(s.anyOutgoing) > 0
	pCfg := DefaultParserConfig()
	if s.nsp != nil && s.nsp.server != nil {
		pCfg = s.nsp.server.rc.parserCfg.withDefaults()
	}
	s.mu.RUnlock()
	if !hasListeners {
		return
	}

	decoded, err := DecodePacket(pkt.Header, pCfg)
	if err != nil || (decoded.Type != PacketEvent && decoded.Type != PacketBinaryEvent) {
		return
	}
	name, rawArgs, ok := extractEventName(decoded.Data)
	if !ok {
		return
	}
	if omitTrailingOffset && !decoded.HasAckID && len(rawArgs) > 0 {
		rawArgs = rawArgs[:len(rawArgs)-1]
	}
	var args []any
	if len(pkt.Binaries) > 0 {
		reconstructed, err := ReconstructPacketArgs(decoded.Data, pkt.Binaries, pCfg.MaxBinaryDepth)
		if err != nil || len(reconstructed) == 0 {
			return
		}
		args = reconstructed[1:]
		if omitTrailingOffset && !decoded.HasAckID && len(args) > 0 {
			args = args[:len(args)-1]
		}
	} else {
		args = make([]any, len(rawArgs))
		for i, raw := range rawArgs {
			var v any
			if err := json.Unmarshal(raw, &v); err == nil {
				args[i] = v
			}
		}
	}
	s.fireAnyOutgoing(name, args)
}

func (s *Socket) handlePacket(pkt Packet, binaries [][]byte) {
	switch pkt.Type {
	case PacketDisconnect:
		s.cancelPendingAcks()
		if s.hasPendingEvents() {
			s.enqueueEventTask(queuedSocketTask{
				run: func() {
					s.closeWithReason(ReasonClientNamespaceDisconn)
				},
			})
		} else {
			s.closeWithReason(ReasonClientNamespaceDisconn)
		}

	case PacketEvent:
		name, rawArgs, ok := extractEventName(pkt.Data)
		if !ok {
			s.client.protocolViolation(ErrInvalidPacket)
			return
		}
		ev := Event{
			Name:     name,
			Args:     rawArgs,
			Binaries: binaries,
			HasAck:   pkt.HasAckID,
			AckID:    pkt.AckID,
			maxDepth: s.nsp.server.rc.parserCfg.MaxBinaryDepth,
		}
		if pkt.HasAckID {
			ackID := pkt.AckID
			ev.ackState = &eventAckState{
				fn: func(ackArgs ...any) error {
					enc, err := EncodeAckPacket(s.nsp.Name(), ackID, ackArgs, s.nsp.server.rc.parserCfg)
					if err != nil {
						return err
					}
					return s.sendEncoded(enc, BroadcastFlags{})
				},
			}
		}
		s.enqueueEventTask(queuedSocketTask{
			run: func() {
				if !s.Connected() {
					return
				}
				s.dispatchEvent(ev)
			},
		})

	case PacketAck:
		args, ok := extractAckArgs(pkt.Data)
		if !ok || !pkt.HasAckID {
			// Match official JS socket.ts:601-610: ignore bad ack without closing transport.
			return
		}
		res := AckResult{
			Args:     args,
			Binaries: binaries,
			maxDepth: s.nsp.server.rc.parserCfg.MaxBinaryDepth,
		}
		// Dispatch ACK immediately so blocking EmitWithAck calls inside event handlers never deadlock.
		s.dispatchAck(pkt.AckID, res)
	}
}

func (s *Socket) dispatchEvent(ev Event) {
	// Match official JS socket.ts:562-568: _anyListeners run BEFORE socket.use middleware.
	s.mu.RLock()
	anyFns := append([]func(Event){}, s.anyListeners...)
	mws := append([]EventMiddlewareFunc{}, s.eventMiddlewares...)
	s.mu.RUnlock()

	for _, fn := range anyFns {
		fn(ev)
	}

	for _, mw := range mws {
		if err := mw(ev); err != nil {
			s.fireError(err)
			return
		}
		if !s.Connected() {
			return
		}
	}

	if !s.Connected() {
		return
	}

	s.mu.Lock()
	list := s.listeners[ev.Name]
	matched := make([]eventListener, len(list))
	copy(matched, list)
	if len(list) > 0 {
		remaining := make([]eventListener, 0, len(list))
		for _, l := range list {
			if !l.once {
				remaining = append(remaining, l)
			}
		}
		if len(remaining) == 0 {
			delete(s.listeners, ev.Name)
		} else {
			s.listeners[ev.Name] = remaining
		}
	}
	var reservedErrBindings []reservedBinding
	if ev.Name == "error" && len(s.reservedBindings["error"]) > 0 {
		reservedErrBindings = make([]reservedBinding, len(s.reservedBindings["error"]))
		copy(reservedErrBindings, s.reservedBindings["error"])
	}
	s.mu.Unlock()

	for _, l := range matched {
		l.fn(ev)
	}
	// Match official socket.ts:193, 627-633, 821: when a client explicitly emits "error",
	// dispatch the raw Event arguments directly to On("error") listeners (preserving once removal);
	// server/internal errors still invoke boundFn via fireError(err).
	for _, rb := range reservedErrBindings {
		if rb.once && rb.called != nil && !rb.called.CompareAndSwap(false, true) {
			continue
		}
		if rb.once && rb.remove != nil {
			rb.remove()
		}
		rb.userFn(ev)
	}
}

func (s *Socket) dispatchAck(ackID int, res AckResult) {
	s.mu.Lock()
	entry, ok := s.pendingAcks[ackID]
	if ok {
		delete(s.pendingAcks, ackID)
	}
	s.mu.Unlock()

	if !ok {
		return
	}
	if entry.multi {
		if !entry.triggered.CompareAndSwap(false, true) {
			return
		}
	}
	entry.fn(res)
}

// closeWithReason executes the exact-once Socket.IO namespace disconnect sequence:
// 1. cancel ctx & notify pending acks, 2. fire OnDisconnecting (rooms still intact),
// 3. persist session if Connection State Recovery enabled & reason is recoverable,
// 4. leave all rooms and remove from namespace/client, 5. clear pending acks & mark disconnected,
// 6. fire OnDisconnect (rooms cleared) and clean up empty dynamic child namespaces if configured.
func (s *Socket) closeWithReason(reason DisconnectReason) {
	s.mu.Lock()
	if !s.connected || s.disconnecting {
		s.closed = true
		s.mu.Unlock()
		return
	}
	s.disconnecting = true
	s.mu.Unlock()
	s.closeWithReasonClaimed(reason)
}

func (s *Socket) closeWithReasonClaimed(reason DisconnectReason) {
	s.mu.Lock()
	if !s.connected {
		s.disconnecting = false
		s.closed = true
		s.mu.Unlock()
		return
	}
	disconnectingFns := append([]func(DisconnectReason, error){}, s.disconnectingFn...)
	disconnectFns := append([]func(DisconnectReason, error){}, s.disconnectFn...)
	closeErr := s.closeErr
	acks := s.pendingAcks
	s.pendingAcks = make(map[int]*pendingAck)
	willRecover := s.nsp.server.rc.recoveryEnabled && s.pid != "" && isRecoverableDisconnectReason(reason)
	s.mu.Unlock()

	// 1. Stop event queue, cancel socket context and notify any waiting EmitWithAck / BroadcastWithAck callers.
	s.stopEventQueue()
	s.cancel()
	for _, entry := range acks {
		if entry.onGone != nil {
			if entry.multi && entry.triggered.Load() {
				continue
			}
			entry.onGone()
		}
	}

	// 2. Fire OnDisconnecting while rooms are still intact and Connected() remains true so final emits succeed.
	for _, fn := range disconnectingFns {
		fn(reason, closeErr)
	}

	// 3. Persist session BEFORE room cleanup when Connection State Recovery is enabled.
	if willRecover {
		if store, ok := s.nsp.getAdapter().(SessionStore); ok {
			_ = store.PersistSession(PersistedSession{
				SID:            s.id,
				PID:            s.pid,
				Rooms:          s.Rooms(),
				Data:           s.AllData(),
				ConnectedAt:    s.connectedAt,
				DisconnectedAt: time.Now(),
			})
		}
	}

	// 4. Mark disconnected and run DelAll under roomMu.Lock() so concurrent Join calls
	// can neither observe connected=true after DelAll nor leak rooms into the adapter.
	s.roomMu.Lock()
	s.mu.Lock()
	s.connected = false
	s.disconnecting = false
	s.closed = true
	s.recoverable = willRecover
	s.mu.Unlock()

	_ = s.nsp.getAdapter().DelAll(s.id)
	s.roomMu.Unlock()
	s.nsp.removeSocket(s.id)
	s.client.removeSocket(s.id)

	// 5. Fire OnDisconnect after room cleanup.
	for _, fn := range disconnectFns {
		fn(reason, closeErr)
	}

	// 6. Clean up empty dynamic child namespace if configured.
	if s.nsp.shouldCleanupEmptyChild() {
		s.nsp.server.cleanupEmptyChildNamespace(s.nsp)
	}
}

func isRecoverableDisconnectReason(reason DisconnectReason) bool {
	switch reason {
	case ReasonTransportClose,
		ReasonTransportError,
		ReasonForcedClose,
		ReasonPingTimeout,
		ReasonServerShutdown,
		ReasonForcedServerClose:
		return true
	default:
		return false
	}
}
