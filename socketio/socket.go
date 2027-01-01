package socketio

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

// Direct translation of socket.io/packages/socket.io/lib/socket.ts.

// AckFunc sends an acknowledgement back to the client (matching socket.ts:577-594).
type AckFunc func(args ...any)

// EventHandler handles a client-emitted event on a Socket.
type EventHandler func(args []any, ack AckFunc)

// AnyEventHandler handles any incoming client event on a Socket (matching socket.ts:943-947).
type AnyEventHandler func(event string, args []any, ack AckFunc)

// OutgoingEventHandler handles any outgoing event emitted to the client (matching socket.ts:1022-1026).
type OutgoingEventHandler func(event string, args []any)

// EventMiddleware translates socket.use() middleware (socket.ts:851-882).
type EventMiddleware func(event string, args []any, next func(err error))

type registeredAnyListener struct {
	id int64
	fn AnyEventHandler
}

type registeredOutgoingListener struct {
	id int64
	fn OutgoingEventHandler
}

type ackEntry struct {
	fn           func(args []any)
	timer        *time.Timer
	onTimeout    func()
	onDisconnect func(err error)
}

type ackAbortEntry struct {
	id uint64
	fn func()
}

type connectPayload struct {
	SID string `json:"sid"`
	PID string `json:"pid,omitempty"`
}

// Socket translates official Socket (socket.io/packages/socket.io/lib/socket.ts:86-1117).
type Socket struct {
	id        SocketID
	pid       PrivateSessionID
	recovered bool
	handshake Handshake

	nsp     *Namespace
	client  *Client
	server  *Server
	adapter Adapter

	mu                   sync.Mutex
	data                 any
	connected            bool
	joinDisabled         bool
	acks                 map[int]ackEntry
	fns                  []EventMiddleware
	flags                BroadcastFlags
	anyListeners         []registeredAnyListener
	anyOutgoingListeners []registeredOutgoingListener
	nextListenerID       int64
	closing              bool
	cleanedUp            bool
	ackAbortSeq          uint64
	ackAborts            []ackAbortEntry

	// Reserved lifecycle callbacks (Go-idiomatic typed handlers).
	// Use SetOnDisconnect / SetOnDisconnecting / SetOnError for concurrent updates.
	OnDisconnect    func(reason DisconnectReason, description any)
	OnDisconnecting func(reason DisconnectReason, description any)
	OnError         func(err error)

	emitter eventEmitter
}

func newSocket(nsp *Namespace, client *Client, auth map[string]any, previousSession *Session) *Socket {
	s := &Socket{
		nsp:     nsp,
		client:  client,
		server:  nsp.server,
		adapter: nsp.getAdapter(),
		acks:    make(map[int]ackEntry),
	}

	if previousSession != nil {
		s.id = previousSession.SID
		s.pid = previousSession.PID
		s.data = previousSession.Data
		for _, room := range previousSession.Rooms {
			_ = s.joinSingle(room)
		}
		for _, missed := range previousSession.MissedPackets {
			s.sendPacket(Packet{
				Type: PacketEvent,
				Data: missed,
			}, writeOptions{})
		}
		s.recovered = true
	} else {
		s.id = generateID()
		if s.server != nil && s.server.cfg.ConnectionStateRecovery.Enabled {
			s.pid = generateID()
		}
	}

	s.handshake = s.buildHandshake(auth)
	return s
}

// ID returns the public Socket.IO socket ID (socket.ts:99).
func (s *Socket) ID() SocketID { return s.id }

// PID returns the private session ID used for connection state recovery (socket.ts:134).
func (s *Socket) PID() PrivateSessionID { return s.pid }

// Recovered reports whether this socket recovered a previous session (socket.ts:104).
func (s *Socket) Recovered() bool { return s.recovered }

// Handshake returns a defensive copy of the client's handshake metadata (socket.ts:108).
func (s *Socket) Handshake() Handshake {
	h := s.handshake
	if s.handshake.Headers != nil {
		h.Headers = s.handshake.Headers.Clone()
	}
	if s.handshake.Query != nil {
		q := make(map[string]string, len(s.handshake.Query))
		maps.Copy(q, s.handshake.Query)
		h.Query = q
	}
	if s.handshake.QueryValues != nil {
		qv := make(url.Values, len(s.handshake.QueryValues))
		for k, vals := range s.handshake.QueryValues {
			qv[k] = append([]string(nil), vals...)
		}
		h.QueryValues = qv
	}
	if s.handshake.Auth != nil {
		a := make(map[string]any, len(s.handshake.Auth))
		maps.Copy(a, s.handshake.Auth)
		h.Auth = a
	}
	return h
}

// SetOnDisconnect safely sets the disconnect callback.
func (s *Socket) SetOnDisconnect(fn func(reason DisconnectReason, description any)) {
	s.mu.Lock()
	s.OnDisconnect = fn
	s.mu.Unlock()
}

// SetOnDisconnecting safely sets the disconnecting callback.
func (s *Socket) SetOnDisconnecting(fn func(reason DisconnectReason, description any)) {
	s.mu.Lock()
	s.OnDisconnecting = fn
	s.mu.Unlock()
}

// SetOnError safely sets the error callback.
func (s *Socket) SetOnError(fn func(err error)) {
	s.mu.Lock()
	s.OnError = fn
	s.mu.Unlock()
}

// Data returns arbitrary user data attached to this socket (socket.ts:113).
func (s *Socket) Data() any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data
}

// SetData attaches arbitrary user data to this socket (socket.ts:113).
func (s *Socket) SetData(v any) {
	s.mu.Lock()
	s.data = v
	s.mu.Unlock()
}

// Connected reports whether this socket is currently connected (socket.ts:127, 887).
func (s *Socket) Connected() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connected
}

// Disconnected reports whether this socket is currently disconnected (socket.ts:887).
func (s *Socket) Disconnected() bool {
	return !s.Connected()
}

// Namespace returns the Namespace this socket belongs to (socket.ts:159).
func (s *Socket) Namespace() *Namespace { return s.nsp }

// Conn returns the underlying Engine.IO v4 Socket (socket.ts:910-912).
func (s *Socket) Conn() *engineio.Socket {
	if s.client == nil || s.client.conn == nil {
		return nil
	}
	return s.client.conn
}

// Request returns the originating HTTP request (socket.ts:894-896).
func (s *Socket) Request() *http.Request {
	if s.client == nil {
		return nil
	}
	return s.client.request()
}

func (s *Socket) getAdapter() Adapter {
	if s.nsp != nil {
		if ad := s.nsp.getAdapter(); ad != nil {
			return ad
		}
	}
	return s.adapter
}

// Rooms returns the rooms this socket currently belongs to (socket.ts:926-928).
func (s *Socket) Rooms() []Room {
	ad := s.getAdapter()
	if ad == nil {
		return []Room{}
	}
	rooms := ad.SocketRooms(s.id)
	if rooms == nil {
		return []Room{}
	}
	return rooms
}

func (s *Socket) details() SocketDetails {
	s.mu.Lock()
	d := s.data
	s.mu.Unlock()
	return SocketDetails{
		ID:        s.id,
		Handshake: s.handshake,
		Rooms:     s.Rooms(),
		Data:      d,
	}
}

func (s *Socket) buildHandshake(auth map[string]any) Handshake {
	req := s.Request()
	now := time.Now()
	h := Handshake{
		Headers:     make(http.Header),
		Time:        now.Format("Mon Jan 02 2006 15:04:05 GMT-0700 (MST)"),
		Address:     "",
		XDomain:     false,
		Secure:      true,
		Issued:      now.UnixMilli(),
		URL:         "",
		Query:       make(map[string]string),
		QueryValues: make(url.Values),
		Auth:        auth,
	}
	if h.Auth == nil {
		h.Auth = make(map[string]any)
	}
	if conn := s.Conn(); conn != nil {
		h.Address = conn.RemoteAddress()
	}
	if req != nil {
		if req.Header != nil {
			h.Headers = req.Header.Clone()
		}
		h.XDomain = req.Header.Get("Origin") != ""
		h.Secure = req.TLS != nil || (s.server != nil && s.server.isRequestSecure(req))
		if req.URL != nil {
			h.URL = req.URL.RequestURI()
			q := make(map[string]string)
			qv := make(url.Values)
			for k, vals := range req.URL.Query() {
				if len(vals) > 0 {
					q[k] = vals[len(vals)-1]
					qv[k] = append([]string(nil), vals...)
				}
			}
			h.Query = q
			h.QueryValues = qv
		}
	}
	return h
}

func (s *Socket) wrapEventHandler(fn EventHandler) func(args ...any) {
	return func(args ...any) {
		var evArgs []any
		var ack AckFunc
		if len(args) > 0 {
			evArgs, _ = args[0].([]any)
		}
		if len(args) > 1 {
			ack, _ = args[1].(AckFunc)
		}
		fn(evArgs, ack)
	}
}

// On registers a listener for an incoming client event (matching socket.ts + Scheme A).
func (s *Socket) On(event string, fn EventHandler) *Socket {
	if fn == nil {
		return s
	}
	s.emitter.onWithPtr(event, s.wrapEventHandler(fn), funcPtr(fn))
	return s
}

// PrependListener prepends a listener for an incoming client event ahead of existing listeners
// (matching socket.ts StrictEventEmitter.prependListener).
func (s *Socket) PrependListener(event string, fn EventHandler) *Socket {
	if fn == nil {
		return s
	}
	s.emitter.prependWithPtr(event, s.wrapEventHandler(fn), funcPtr(fn))
	return s
}

// Once registers a one-time listener for an incoming client event.
func (s *Socket) Once(event string, fn EventHandler) *Socket {
	if fn == nil {
		return s
	}
	s.registerOnce(event, fn, false)
	return s
}

// PrependOnceListener prepends a one-time listener for an incoming client event ahead of existing listeners.
func (s *Socket) PrependOnceListener(event string, fn EventHandler) *Socket {
	if fn == nil {
		return s
	}
	s.registerOnce(event, fn, true)
	return s
}

func (s *Socket) registerOnce(event string, fn EventHandler, prepend bool) {
	var listenerID atomic.Int64
	var fired atomic.Bool
	wrapper := func(args ...any) {
		if !fired.CompareAndSwap(false, true) {
			return
		}
		s.emitter.offByID(event, listenerID.Load())
		var evArgs []any
		var ack AckFunc
		if len(args) > 0 {
			evArgs, _ = args[0].([]any)
		}
		if len(args) > 1 {
			ack, _ = args[1].(AckFunc)
		}
		fn(evArgs, ack)
	}
	if prepend {
		listenerID.Store(s.emitter.prependWithPtr(event, wrapper, funcPtr(fn)))
	} else {
		listenerID.Store(s.emitter.onWithPtr(event, wrapper, funcPtr(fn)))
	}
}

// Off removes listeners registered for event on this socket.
// When no handler is provided (sock.Off("ev")), all listeners for event are removed.
// When one or more handlers are provided (sock.Off("ev", fn)), only matching listeners are removed.
func (s *Socket) Off(event string, fn ...EventHandler) *Socket {
	if len(fn) == 0 {
		s.emitter.offEvent(event)
		return s
	}
	for _, h := range fn {
		if h != nil {
			target := funcPtr(h)
			s.emitter.offByPtr(event, target)
		}
	}
	return s
}

// RemoveAllListeners removes all event listeners, catch-all incoming listeners, and catch-all outgoing listeners.
func (s *Socket) RemoveAllListeners() *Socket {
	s.emitter.offAll()
	s.mu.Lock()
	s.anyListeners = nil
	s.anyOutgoingListeners = nil
	s.mu.Unlock()
	return s
}

// Listeners returns the number of listeners currently registered for event.
func (s *Socket) Listeners(event string) int {
	return s.emitter.listeners(event)
}

// HasListeners reports whether at least one listener is registered for event.
func (s *Socket) HasListeners(event string) bool {
	return s.emitter.hasListeners(event)
}

// EventNames returns the names of incoming events that currently have listeners registered on this socket.
func (s *Socket) EventNames() []string {
	return s.emitter.eventNames()
}

// Use adds a per-event middleware for incoming events on this socket (matching socket.ts:851-854).
func (s *Socket) Use(fn EventMiddleware) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.fns = append(s.fns, fn)
	s.mu.Unlock()
	return s
}

// OnAny registers a catch-all listener for incoming client events (matching socket.ts:943-947).
func (s *Socket) OnAny(fn AnyEventHandler) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.nextListenerID++
	id := s.nextListenerID
	s.anyListeners = append(s.anyListeners, registeredAnyListener{id: id, fn: fn})
	s.mu.Unlock()
	return s
}

// PrependAny prepends a catch-all listener for incoming client events (matching socket.ts:955-959).
func (s *Socket) PrependAny(fn AnyEventHandler) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.nextListenerID++
	id := s.nextListenerID
	s.anyListeners = append([]registeredAnyListener{{id: id, fn: fn}}, s.anyListeners...)
	s.mu.Unlock()
	return s
}

// OffAny removes catch-all incoming event listeners (all when fn == nil).
func (s *Socket) OffAny(fn AnyEventHandler) *Socket {
	s.mu.Lock()
	if fn == nil {
		s.anyListeners = nil
	} else {
		target := funcPtr(fn)
		for i, l := range s.anyListeners {
			if funcPtr(l.fn) == target {
				s.anyListeners = append(s.anyListeners[:i], s.anyListeners[i+1:]...)
				break
			}
		}
	}
	s.mu.Unlock()
	return s
}

// OnAnyOutgoing registers a catch-all listener for outgoing events (matching socket.ts:1022-1026).
func (s *Socket) OnAnyOutgoing(fn OutgoingEventHandler) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.nextListenerID++
	id := s.nextListenerID
	s.anyOutgoingListeners = append(s.anyOutgoingListeners, registeredOutgoingListener{id: id, fn: fn})
	s.mu.Unlock()
	return s
}

// PrependAnyOutgoing prepends a catch-all listener for outgoing events (matching socket.ts:1041-1045).
func (s *Socket) PrependAnyOutgoing(fn OutgoingEventHandler) *Socket {
	if fn == nil {
		return s
	}
	s.mu.Lock()
	s.nextListenerID++
	id := s.nextListenerID
	s.anyOutgoingListeners = append([]registeredOutgoingListener{{id: id, fn: fn}}, s.anyOutgoingListeners...)
	s.mu.Unlock()
	return s
}

// OffAnyOutgoing removes catch-all outgoing event listeners (all when fn == nil).
func (s *Socket) OffAnyOutgoing(fn OutgoingEventHandler) *Socket {
	s.mu.Lock()
	if fn == nil {
		s.anyOutgoingListeners = nil
	} else {
		target := funcPtr(fn)
		for i, l := range s.anyOutgoingListeners {
			if funcPtr(l.fn) == target {
				s.anyOutgoingListeners = append(s.anyOutgoingListeners[:i], s.anyOutgoingListeners[i+1:]...)
				break
			}
		}
	}
	s.mu.Unlock()
	return s
}

// ListenersAny returns a snapshot of registered catch-all incoming event listeners
// (matching socket.ts:1003-1005).
func (s *Socket) ListenersAny() []AnyEventHandler {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.anyListeners) == 0 {
		return nil
	}
	out := make([]AnyEventHandler, len(s.anyListeners))
	for i, l := range s.anyListeners {
		out[i] = l.fn
	}
	return out
}

// ListenersAnyOutgoing returns a snapshot of registered catch-all outgoing event listeners
// (matching socket.ts:1089-1091).
func (s *Socket) ListenersAnyOutgoing() []OutgoingEventHandler {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.anyOutgoingListeners) == 0 {
		return nil
	}
	out := make([]OutgoingEventHandler, len(s.anyOutgoingListeners))
	for i, l := range s.anyOutgoingListeners {
		out[i] = l.fn
	}
	return out
}

// Compress sets the compress flag for the next emit (matching socket.ts:728-731).
// Note: for goroutine-safe fluent chaining on a shared Socket, use sock.Emitter().Compress(...) instead.
func (s *Socket) Compress(compress bool) *Socket {
	s.mu.Lock()
	c := compress
	s.flags.Compress = &c
	s.mu.Unlock()
	return s
}

// Volatile sets the volatile flag for the next emit (matching socket.ts:745-748).
// Note: for goroutine-safe fluent chaining on a shared Socket, use sock.Emitter().Volatile() instead.
func (s *Socket) Volatile() *Socket {
	s.mu.Lock()
	s.flags.Volatile = true
	s.mu.Unlock()
	return s
}

// Timeout sets the ack timeout for the next EmitWithAck (matching socket.ts:796-806).
// Note: for goroutine-safe fluent chaining on a shared Socket, use sock.Emitter().Timeout(d) instead.
func (s *Socket) Timeout(d time.Duration) *Socket {
	if d < 0 {
		d = 0
	}
	s.mu.Lock()
	td := d
	s.flags.Timeout = &td
	s.mu.Unlock()
	return s
}

// Emitter returns a goroutine-safe, immutable fluent emitter bound to this Socket.
// Unlike Socket.Compress/Volatile/Timeout, chaining on SocketEmitter never mutates shared Socket state.
func (s *Socket) Emitter() *SocketEmitter {
	return &SocketEmitter{socket: s}
}

// SocketEmitter provides goroutine-safe immutable fluent emission targeting a single Socket.
type SocketEmitter struct {
	socket *Socket
	flags  BroadcastFlags
}

func (e *SocketEmitter) Compress(compress bool) *SocketEmitter {
	next := &SocketEmitter{socket: e.socket, flags: e.flags}
	c := compress
	next.flags.Compress = &c
	return next
}

func (e *SocketEmitter) Volatile() *SocketEmitter {
	next := &SocketEmitter{socket: e.socket, flags: e.flags}
	next.flags.Volatile = true
	return next
}

func (e *SocketEmitter) Timeout(d time.Duration) *SocketEmitter {
	if d < 0 {
		d = 0
	}
	next := &SocketEmitter{socket: e.socket, flags: e.flags}
	td := d
	next.flags.Timeout = &td
	return next
}

func (e *SocketEmitter) Emit(event string, args ...any) error {
	if e.socket == nil {
		return errors.New("socketio: nil socket")
	}
	_, err := e.socket.emitWithFlags(event, args, nil, e.flags)
	return err
}

func (e *SocketEmitter) Send(args ...any) error {
	return e.Emit("message", args...)
}

func (e *SocketEmitter) Write(args ...any) error {
	return e.Emit("message", args...)
}

func (e *SocketEmitter) EmitWithAck(ctx context.Context, event string, args ...any) (any, error) {
	all, err := e.EmitWithAckArgs(ctx, event, args...)
	if err != nil {
		return nil, err
	}
	if len(all) == 0 {
		return nil, nil
	}
	return all[0], nil
}

func (e *SocketEmitter) EmitWithAckArgs(ctx context.Context, event string, args ...any) ([]any, error) {
	if e.socket == nil {
		return nil, errors.New("socketio: nil socket")
	}
	return e.socket.emitWithAckArgsWithFlags(ctx, event, args, e.flags)
}

func (e *SocketEmitter) To(rooms ...Room) *BroadcastOperator {
	return e.socket.newBroadcastOperatorWithFlags(e.flags).To(rooms...)
}

func (e *SocketEmitter) In(rooms ...Room) *BroadcastOperator {
	return e.To(rooms...)
}

func (e *SocketEmitter) Except(rooms ...Room) *BroadcastOperator {
	return e.socket.newBroadcastOperatorWithFlags(e.flags).Except(rooms...)
}

func (e *SocketEmitter) Broadcast() *BroadcastOperator {
	return e.socket.newBroadcastOperatorWithFlags(e.flags)
}

func (e *SocketEmitter) Local() *BroadcastOperator {
	return e.socket.newBroadcastOperatorWithFlags(e.flags).Local()
}

// Emit sends an event to this client (matching socket.ts:235-274).
func (s *Socket) Emit(event string, args ...any) error {
	_, err := s.emitWithOptionalAck(event, args, nil)
	return err
}

// Send emits a "message" event to this client (matching socket.ts:415-418).
func (s *Socket) Send(args ...any) error {
	return s.Emit("message", args...)
}

// Write is an alias for Send (matching socket.ts:425-428).
func (s *Socket) Write(args ...any) error {
	return s.Emit("message", args...)
}

func (s *Socket) emitWithOptionalAck(event string, args []any, ackCb func(args []any)) (int, error) {
	if isReservedEvent(event) {
		s.mu.Lock()
		s.flags = BroadcastFlags{}
		s.mu.Unlock()
		return -1, ErrReservedEvent
	}
	s.mu.Lock()
	flags := s.flags
	s.flags = BroadcastFlags{}
	s.mu.Unlock()
	return s.emitWithFlags(event, args, ackCb, flags)
}

func (s *Socket) emitWithFlags(event string, args []any, ackCb func(args []any), flags BroadcastFlags) (int, error) {
	if isReservedEvent(event) {
		return -1, ErrReservedEvent
	}
	s.mu.Lock()
	connected := s.connected && !s.closing
	s.mu.Unlock()
	if !connected {
		return -1, errors.New("socketio: socket disconnected")
	}

	data := make([]any, 0, 1+len(args))
	data = append(data, event)
	data = append(data, args...)
	pkt := Packet{
		Type: PacketEvent,
		Data: data,
	}

	csrEnabled := s.server != nil && s.server.cfg.ConnectionStateRecovery.Enabled

	ackID := -1
	if ackCb != nil {
		if s.nsp != nil {
			ackID = s.nsp.nspNextID()
		}
		pkt.ID = &ackID
		if !s.registerAckCallback(ackID, ackCb, flags.Timeout) {
			return -1, errors.New("socketio: socket disconnected")
		}
	}

	opts := writeOptionsFromFlags(flags)
	if flags.Volatile && !s.isTransportWritable() {
		if ackID >= 0 {
			s.deleteAck(ackID)
		}
		return -1, ErrVolatileDropped
	}
	ad := s.getAdapter()

	if csrEnabled && ad != nil {
		bcastOpts := BroadcastOptions{
			Rooms:  map[string]struct{}{s.id: {}},
			Except: map[string]struct{}{},
			Flags:  flags,
		}
		var err error
		if recorder, ok := ad.(localCSRRecorder); ok {
			err = recorder.recordLocalBroadcast(&pkt, bcastOpts)
		} else {
			bcastOpts.Flags.Local = true
			err = ad.Broadcast(&pkt, bcastOpts)
		}
		if err != nil {
			if ackID >= 0 {
				s.deleteAck(ackID)
			}
			return -1, err
		}
		return ackID, nil
	}
	s.notifyOutgoingListeners(&pkt)
	if s.client != nil {
		if err := s.sendPacketChecked(pkt, opts); err != nil {
			if ackID >= 0 {
				s.deleteAck(ackID)
			}
			return -1, err
		}
	}
	return ackID, nil
}

// EmitWithAck sends an event and waits for the first ACK argument from the client
// (matching socket.ts:294-332).
func (s *Socket) EmitWithAck(ctx context.Context, event string, args ...any) (any, error) {
	all, err := s.EmitWithAckArgs(ctx, event, args...)
	if err != nil {
		return nil, err
	}
	if len(all) == 0 {
		return nil, nil
	}
	return all[0], nil
}

// EmitWithAckArgs sends an event and waits for all ACK arguments from the client.
func (s *Socket) EmitWithAckArgs(ctx context.Context, event string, args ...any) ([]any, error) {
	if isReservedEvent(event) {
		s.mu.Lock()
		s.flags = BroadcastFlags{}
		s.mu.Unlock()
		return nil, ErrReservedEvent
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		s.mu.Lock()
		s.flags = BroadcastFlags{}
		s.mu.Unlock()
		return nil, err
	}

	s.mu.Lock()
	if !s.connected || s.closing {
		s.flags = BroadcastFlags{}
		s.mu.Unlock()
		return nil, errors.New("socketio: socket disconnected")
	}
	flags := s.flags
	s.flags = BroadcastFlags{}
	s.mu.Unlock()

	return s.emitWithAckArgsWithFlags(ctx, event, args, flags)
}

func (s *Socket) emitWithAckArgsWithFlags(ctx context.Context, event string, args []any, flags BroadcastFlags) ([]any, error) {
	if isReservedEvent(event) {
		return nil, ErrReservedEvent
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	abortCh := make(chan struct{})
	var abortOnce sync.Once
	abortFn := func() {
		abortOnce.Do(func() {
			close(abortCh)
		})
	}

	s.mu.Lock()
	if !s.connected || s.closing {
		s.mu.Unlock()
		return nil, errors.New("socketio: socket disconnected")
	}
	if flags.Volatile && !s.isTransportWritable() {
		s.mu.Unlock()
		return nil, ErrVolatileDropped
	}
	timeout := flags.Timeout
	s.ackAbortSeq++
	abortID := s.ackAbortSeq
	s.ackAborts = append(s.ackAborts, ackAbortEntry{id: abortID, fn: abortFn})
	s.mu.Unlock()
	defer s.removeAckAbort(abortID)

	waitCtx := ctx
	var cancel context.CancelFunc
	hasTimeout := timeout != nil
	if hasTimeout {
		waitCtx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}

	type ackResult struct {
		args []any
	}
	ch := make(chan ackResult, 1)

	ackID, err := s.emitWithFlags(event, args, func(respArgs []any) {
		ch <- ackResult{args: respArgs}
	}, flags)
	if err != nil {
		return nil, err
	}

	select {
	case res := <-ch:
		return res.args, nil
	case <-abortCh:
		if ackID >= 0 {
			s.deleteAck(ackID)
		}
		return nil, errors.New("socketio: socket disconnected")
	case <-waitCtx.Done():
		if ackID >= 0 {
			s.deleteAck(ackID)
		}
		if hasTimeout && ctx.Err() == nil {
			return nil, ErrAckTimeout
		}
		return nil, ctx.Err()
	}
}

func (s *Socket) removeAckAbort(id uint64) {
	s.mu.Lock()
	for i, e := range s.ackAborts {
		if e.id == id {
			copy(s.ackAborts[i:], s.ackAborts[i+1:])
			s.ackAborts[len(s.ackAborts)-1] = ackAbortEntry{}
			s.ackAborts = s.ackAborts[:len(s.ackAborts)-1]
			break
		}
	}
	s.mu.Unlock()
}

// EmitWithAckCallback sends an event to this client without blocking and invokes cb once when
// the client acknowledges, the configured Timeout expires (ErrAckTimeout), or the socket disconnects.
func (s *Socket) EmitWithAckCallback(event string, cb func(args []any, err error), args ...any) error {
	if isReservedEvent(event) {
		s.mu.Lock()
		s.flags = BroadcastFlags{}
		s.mu.Unlock()
		return ErrReservedEvent
	}
	if cb == nil {
		_, err := s.emitWithOptionalAck(event, args, nil)
		return err
	}
	s.mu.Lock()
	if !s.connected || s.closing {
		s.flags = BroadcastFlags{}
		s.mu.Unlock()
		return errors.New("socketio: socket disconnected")
	}
	flags := s.flags
	s.flags = BroadcastFlags{}
	s.mu.Unlock()

	var once sync.Once
	invoke := func(respArgs []any, err error) {
		once.Do(func() {
			cb(respArgs, err)
		})
	}

	ackID := -1
	if s.nsp != nil {
		ackID = s.nsp.nspNextID()
	}
	pkt := Packet{
		Type: PacketEvent,
		Data: append([]any{event}, args...),
		ID:   &ackID,
	}
	opts := writeOptionsFromFlags(flags)
	if flags.Volatile && !s.isTransportWritable() {
		invoke(nil, ErrVolatileDropped)
		return ErrVolatileDropped
	}
	if !s.registerAckCallbackWithHandlers(
		ackID,
		func(respArgs []any) { invoke(respArgs, nil) },
		flags.Timeout,
		func() { invoke(nil, ErrAckTimeout) },
		func(err error) { invoke(nil, err) },
	) {
		return errors.New("socketio: socket disconnected")
	}

	csrEnabled := s.server != nil && s.server.cfg.ConnectionStateRecovery.Enabled
	ad := s.getAdapter()
	if csrEnabled && ad != nil {
		bcastOpts := BroadcastOptions{
			Rooms:  map[string]struct{}{s.id: {}},
			Except: map[string]struct{}{},
			Flags:  flags,
		}
		var err error
		if recorder, ok := ad.(localCSRRecorder); ok {
			err = recorder.recordLocalBroadcast(&pkt, bcastOpts)
		} else {
			bcastOpts.Flags.Local = true
			err = ad.Broadcast(&pkt, bcastOpts)
		}
		if err != nil {
			s.deleteAck(ackID)
			invoke(nil, err)
			return err
		}
		return nil
	}
	s.notifyOutgoingListeners(&pkt)
	if s.client != nil {
		if err := s.sendPacketChecked(pkt, opts); err != nil {
			s.deleteAck(ackID)
			invoke(nil, err)
			return err
		}
	}
	return nil
}

func (s *Socket) isTransportWritable() bool {
	if s == nil || s.client == nil || s.client.conn == nil {
		return false
	}
	trans := s.client.conn.Transport()
	return trans != nil && trans.IsWritable()
}

func (s *Socket) registerAckCallback(id int, ack func(args []any), timeout *time.Duration) bool {
	return s.registerAckCallbackWithHandlers(id, ack, timeout, nil, nil)
}

func (s *Socket) registerAckCallbackWithHandlers(
	id int,
	ack func(args []any),
	timeout *time.Duration,
	onTimeout func(),
	onDisconnect func(err error),
) bool {
	s.mu.Lock()
	if !s.connected || s.closing {
		s.mu.Unlock()
		return false
	}
	if s.acks == nil {
		s.acks = make(map[int]ackEntry)
	}
	if prev, exists := s.acks[id]; exists && prev.timer != nil {
		prev.timer.Stop()
	}
	if timeout == nil {
		s.acks[id] = ackEntry{
			fn:           ack,
			onDisconnect: onDisconnect,
		}
		s.mu.Unlock()
		return true
	}
	d := max(0, *timeout)
	var timer *time.Timer
	timer = time.AfterFunc(d, func() {
		s.mu.Lock()
		matched := false
		if cur, exists := s.acks[id]; exists && cur.timer == timer {
			delete(s.acks, id)
			matched = true
		}
		s.mu.Unlock()
		if matched && onTimeout != nil {
			onTimeout()
		}
	})
	s.acks[id] = ackEntry{
		fn: func(args []any) {
			timer.Stop()
			ack(args)
		},
		timer:        timer,
		onTimeout:    onTimeout,
		onDisconnect: onDisconnect,
	}
	s.mu.Unlock()
	return true
}

func (s *Socket) deleteAck(id int) {
	s.mu.Lock()
	if e, ok := s.acks[id]; ok {
		if e.timer != nil {
			e.timer.Stop()
		}
		delete(s.acks, id)
	}
	s.mu.Unlock()
}

// To targets rooms when broadcasting, excluding this socket (matching socket.ts:355-357, 1109-1116).
func (s *Socket) To(rooms ...Room) *BroadcastOperator {
	return s.newBroadcastOperator().To(rooms...)
}

// In is an alias for To (matching socket.ts:371-373).
func (s *Socket) In(rooms ...Room) *BroadcastOperator {
	return s.newBroadcastOperator().In(rooms...)
}

// Except excludes rooms when broadcasting, excluding this socket (matching socket.ts:394-396).
func (s *Socket) Except(rooms ...Room) *BroadcastOperator {
	return s.newBroadcastOperator().Except(rooms...)
}

// Broadcast returns a BroadcastOperator targeting all sockets except this one (matching socket.ts:762-764).
func (s *Socket) Broadcast() *BroadcastOperator {
	return s.newBroadcastOperator()
}

// Local returns a node-local BroadcastOperator excluding this socket (matching socket.ts:777-779).
func (s *Socket) Local() *BroadcastOperator {
	return s.newBroadcastOperator().Local()
}

func (s *Socket) newBroadcastOperator() *BroadcastOperator {
	s.mu.Lock()
	flags := s.flags
	s.flags = BroadcastFlags{}
	s.mu.Unlock()
	return s.newBroadcastOperatorWithFlags(flags)
}

func (s *Socket) newBroadcastOperatorWithFlags(flags BroadcastFlags) *BroadcastOperator {
	return newBroadcastOperator(
		s.getAdapter(),
		nil,
		map[Room]struct{}{s.id: {}},
		flags,
		false,
	)
}

// Join adds this socket to one or more rooms (matching socket.ts:461-468).
func (s *Socket) Join(rooms ...Room) error {
	s.mu.Lock()
	disabled := s.joinDisabled
	s.mu.Unlock()
	ad := s.getAdapter()
	if disabled || ad == nil || len(rooms) == 0 {
		return nil
	}
	set := make(map[Room]struct{}, len(rooms))
	for _, r := range rooms {
		set[r] = struct{}{}
	}
	return ad.AddAll(s.id, set)
}

func (s *Socket) joinSingle(room Room) error {
	ad := s.getAdapter()
	if ad == nil {
		return nil
	}
	return ad.AddAll(s.id, map[Room]struct{}{room: {}})
}

// Leave removes this socket from a room (matching socket.ts:485-489).
func (s *Socket) Leave(room Room) error {
	ad := s.getAdapter()
	if ad == nil {
		return nil
	}
	return ad.Del(s.id, room)
}

func (s *Socket) leaveAll() {
	if ad := s.getAdapter(); ad != nil {
		_ = ad.DelAll(s.id)
	}
}

// Disconnect disconnects this socket (matching socket.ts:706-715).
// If closeConn is true, closes the underlying Engine.IO connection across all namespaces.
func (s *Socket) Disconnect(closeConn ...bool) {
	cls := false
	if len(closeConn) > 0 {
		cls = closeConn[0]
	}
	if !s.Connected() {
		return
	}
	if cls {
		if s.client != nil {
			s.client.disconnect()
		} else {
			s.onClose(ReasonForcedClose, nil)
		}
		return
	}
	s.sendPacket(Packet{Type: PacketDisconnect}, writeOptions{})
	s.onClose(ReasonServerNamespaceDisconnect, nil)
}

// prepareConnect marks the socket connected and joins its own room before registering in Client.
func (s *Socket) isCleanedUp() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cleanedUp
}

func (s *Socket) prepareConnect() {
	s.mu.Lock()
	s.connected = true
	s.mu.Unlock()

	_ = s.joinSingle(s.id)
}

// sendConnectPacket writes the Socket.IO CONNECT packet to the client transport.
func (s *Socket) sendConnectPacket() {
	payload := connectPayload{SID: s.id}
	if s.pid != "" {
		payload.PID = s.pid
	}
	s.sendPacket(Packet{
		Type: PacketConnect,
		Data: payload,
	}, writeOptions{})
}

// onPacket translates official Socket._onpacket (socket.ts:528-545).
func (s *Socket) onPacket(pkt Packet) {
	switch pkt.Type {
	case PacketEvent, PacketBinaryEvent:
		s.onEvent(pkt)
	case PacketAck, PacketBinaryAck:
		s.onAck(pkt)
	case PacketDisconnect:
		s.onDisconnect()
	}
}

func (s *Socket) onEvent(pkt Packet) {
	rawSlice, _ := toEventArgsSlice(pkt.Data)
	if len(rawSlice) == 0 {
		return
	}
	eventName := formatEventName(rawSlice[0])
	rest := make([]any, len(rawSlice)-1)
	copy(rest, rawSlice[1:])

	var ackFn AckFunc
	if pkt.ID != nil {
		ackFn = s.makeAckFunc(*pkt.ID)
	}

	s.mu.Lock()
	anyList := make([]AnyEventHandler, len(s.anyListeners))
	for i, l := range s.anyListeners {
		anyList[i] = l.fn
	}
	s.mu.Unlock()

	if len(anyList) > 0 {
		// Official socket.ts:554-567, 936: onAny receives event name separately and event args without duplicating event name.
		for _, l := range anyList {
			argsCopy := make([]any, len(rest))
			copy(argsCopy, rest)
			l(eventName, argsCopy, ackFn)
		}
	}

	s.dispatch(eventName, rest, ackFn)
}

func (s *Socket) dispatch(event string, args []any, ackFn AckFunc) {
	s.mu.Lock()
	fns := make([]EventMiddleware, len(s.fns))
	copy(fns, s.fns)
	s.mu.Unlock()

	var runNext func(i int, err error)
	runNext = func(i int, err error) {
		if err != nil {
			s.fireError(err)
			return
		}
		if i < len(fns) {
			argsCopy := make([]any, len(args))
			copy(argsCopy, args)
			var once sync.Once
			fns[i](event, argsCopy, func(nextErr error) {
				once.Do(func() {
					runNext(i+1, nextErr)
				})
			})
			return
		}
		if !s.Connected() {
			return
		}
		s.emitter.emit(event, args, ackFn)
	}

	runNext(0, nil)
}

func (s *Socket) makeAckFunc(id int) AckFunc {
	var once sync.Once
	return func(args ...any) {
		once.Do(func() {
			data := make([]any, len(args))
			copy(data, args)
			ackID := id
			s.sendPacket(Packet{
				Type: PacketAck,
				ID:   &ackID,
				Data: data,
			}, writeOptions{})
		})
	}
}

func (s *Socket) onAck(pkt Packet) {
	if pkt.ID == nil {
		return
	}
	s.mu.Lock()
	entry, ok := s.acks[*pkt.ID]
	if ok {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		delete(s.acks, *pkt.ID)
	}
	s.mu.Unlock()

	if ok && entry.fn != nil {
		args, _ := toEventArgsSlice(pkt.Data)
		entry.fn(args)
	}
}

func (s *Socket) onDisconnect() {
	s.onClose(ReasonClientNamespaceDisconnect, nil)
}

func (s *Socket) fireError(err error) {
	s.mu.Lock()
	fn := s.OnError
	s.mu.Unlock()
	if fn != nil {
		fn(err)
	}
	s.emitter.emit("error", []any{err}, nil)
}

// onClose translates official Socket._onclose (socket.ts:644-678).
func (s *Socket) onClose(reason DisconnectReason, description any) {
	s.mu.Lock()
	if !s.connected || s.closing {
		s.mu.Unlock()
		return
	}
	s.closing = true
	onDisconnecting := s.OnDisconnecting
	onDisconnectFn := s.OnDisconnect
	csrEnabled := s.server != nil && s.server.cfg.ConnectionStateRecovery.Enabled
	s.mu.Unlock()

	if onDisconnecting != nil {
		onDisconnecting(reason, description)
	}
	if s.emitter.hasListeners("disconnecting") {
		s.emitter.emit("disconnecting", []any{reason, description}, nil)
	}

	ad := s.getAdapter()
	if csrEnabled && s.pid != "" {
		if _, recoverable := recoverableDisconnectReasons[reason]; recoverable && ad != nil {
			rooms := s.Rooms()
			data := s.Data()
			_ = ad.PersistSession(SessionToPersist{
				SID:   s.id,
				PID:   s.pid,
				Rooms: rooms,
				Data:  data,
			})
		}
	}

	s.cleanup()
	if s.client != nil {
		s.client.remove(s)
	}

	s.mu.Lock()
	s.connected = false
	s.mu.Unlock()

	if onDisconnectFn != nil {
		onDisconnectFn(reason, description)
	}
	s.emitter.emit("disconnect", []any{reason, description}, nil)
}

func (s *Socket) cleanup() {
	s.mu.Lock()
	var discCbs []func(error)
	for id, entry := range s.acks {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		if entry.onDisconnect != nil {
			discCbs = append(discCbs, entry.onDisconnect)
		}
		delete(s.acks, id)
	}
	aborts := s.ackAborts
	s.ackAborts = nil
	s.joinDisabled = true
	s.cleanedUp = true
	s.mu.Unlock()

	for _, e := range aborts {
		e.fn()
	}
	for _, cb := range discCbs {
		cb(errors.New("socketio: socket disconnected"))
	}

	s.leaveAll()
	if s.nsp != nil {
		s.nsp.remove(s)
	}
}

func (s *Socket) sendErrorPacket(data any) {
	s.sendPacket(Packet{
		Type: PacketConnectError,
		Data: data,
	}, writeOptions{})
}

func (s *Socket) sendPacket(pkt Packet, opts writeOptions) {
	_ = s.sendPacketChecked(pkt, opts)
}

func (s *Socket) sendPacketChecked(pkt Packet, opts writeOptions) error {
	if pkt.NSP == "" && s.nsp != nil {
		pkt.NSP = s.nsp.name
	}
	if opts.Compress == nil {
		t := true
		opts.Compress = &t
	}
	if s.client != nil {
		return s.client.packetChecked(pkt, opts)
	}
	return nil
}

func (s *Socket) notifyOutgoingListeners(packet *Packet) {
	if packet == nil || packet.Type != PacketEvent {
		return
	}
	raw, ok := toEventArgsSlice(packet.Data)
	if !ok || len(raw) == 0 {
		return
	}
	event := formatEventName(raw[0])
	args := make([]any, len(raw)-1)
	copy(args, raw[1:])

	s.mu.Lock()
	listeners := make([]OutgoingEventHandler, len(s.anyOutgoingListeners))
	for i, l := range s.anyOutgoingListeners {
		listeners[i] = l.fn
	}
	s.mu.Unlock()

	for _, l := range listeners {
		argsCopy := make([]any, len(args))
		copy(argsCopy, args)
		l(event, argsCopy)
	}
}

func writeOptionsFromFlags(flags BroadcastFlags) writeOptions {
	return writeOptions{
		Compress: flags.Compress,
		Volatile: flags.Volatile,
	}
}

func formatEventName(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case int:
		return strconv.Itoa(x)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		if x == float64(int64(x)) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case float32:
		f := float64(x)
		if f == float64(int64(f)) {
			return strconv.FormatInt(int64(f), 10)
		}
		return strconv.FormatFloat(f, 'f', -1, 32)
	default:
		return ""
	}
}

func funcPtr(fn any) uintptr {
	return reflect.ValueOf(fn).Pointer()
}
