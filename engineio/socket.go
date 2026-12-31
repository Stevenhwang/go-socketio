package engineio

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Direct translation of socket.io/packages/engine.io/lib/socket.ts.

// SocketReadyState mirrors official Socket readyState ("opening" | "open" | "closing" | "closed").
type SocketReadyState string

const (
	SocketReadyOpening SocketReadyState = "opening"
	SocketReadyOpen    SocketReadyState = "open"
	SocketReadyClosing SocketReadyState = "closing"
	SocketReadyClosed  SocketReadyState = "closed"
)

// Socket corresponds to official Socket (socket.io/packages/engine.io/lib/socket.ts:20-624).
type Socket struct {
	id            string
	server        *Server
	protocol      int
	request       *http.Request
	remoteAddress string

	cbMu                    sync.RWMutex
	mu                      sync.Mutex
	readyState              SocketReadyState
	transport               Transport
	upgrading               bool
	upgraded                bool
	writeBuffer             []Packet
	packetsFn               []func(Transport)
	sentCallbackFn          [][]func(Transport)
	closeAfterDrain         func()
	pingTimeoutTimer        *time.Timer
	pingIntervalTimer       *time.Timer
	pingTimeoutGen          uint64
	pingIntervalGen         uint64
	awaitingPong            bool
	hasRefreshedPingTimeout bool
	pingDeadline            time.Time
	upgradeCancel           func()
	transportGen            uint64
	flushing                bool
	flushingTrans           Transport

	deferMessages   bool
	pendingMessages []pendingMsgEntry
	extraOnMessage  []listenerEntry[func(Message)]
	extraOnClose    []listenerEntry[func(CloseReason, error)]
	nextListenerSeq uint64

	// Public callbacks (Go-idiomatic typed handlers, invoked outside mu and cbMu).
	OnOpen          func()
	OnPacket        func(Packet)
	OnData          func(Message)
	OnMessage       func(Message)
	OnHeartbeat     func()
	OnUpgrading     func(Transport)
	OnUpgrade       func(Transport)
	OnPacketCreate  func(*Packet)
	OnFlush         func([]Packet)
	OnDrain         func()
	OnClose         func(reason CloseReason, err error)
	internalOnClose func(reason CloseReason, err error)
}

// SetOnOpen safely sets the open callback (effective before open completes).
func (s *Socket) SetOnOpen(fn func()) {
	s.cbMu.Lock()
	s.OnOpen = fn
	s.cbMu.Unlock()
}

// SetOnPacket safely sets the packet callback.
func (s *Socket) SetOnPacket(fn func(Packet)) {
	s.cbMu.Lock()
	s.OnPacket = fn
	s.cbMu.Unlock()
}

// SetOnData safely sets the incoming data callback (fires alongside OnMessage, matching official socket.ts:213).
func (s *Socket) SetOnData(fn func(Message)) {
	s.cbMu.Lock()
	s.OnData = fn
	s.cbMu.Unlock()
}

// SetOnHeartbeat safely sets the heartbeat callback.
func (s *Socket) SetOnHeartbeat(fn func()) {
	s.cbMu.Lock()
	s.OnHeartbeat = fn
	s.cbMu.Unlock()
}

// SetOnUpgrading safely sets the upgrading callback.
func (s *Socket) SetOnUpgrading(fn func(Transport)) {
	s.cbMu.Lock()
	s.OnUpgrading = fn
	s.cbMu.Unlock()
}

// SetOnUpgrade safely sets the upgrade callback.
func (s *Socket) SetOnUpgrade(fn func(Transport)) {
	s.cbMu.Lock()
	s.OnUpgrade = fn
	s.cbMu.Unlock()
}

// SetOnPacketCreate safely sets the packetCreate callback.
func (s *Socket) SetOnPacketCreate(fn func(*Packet)) {
	s.cbMu.Lock()
	s.OnPacketCreate = fn
	s.cbMu.Unlock()
}

// SetOnFlush safely sets the flush callback.
func (s *Socket) SetOnFlush(fn func([]Packet)) {
	s.cbMu.Lock()
	s.OnFlush = fn
	s.cbMu.Unlock()
}

// SetOnDrain safely sets the drain callback.
func (s *Socket) SetOnDrain(fn func()) {
	s.cbMu.Lock()
	s.OnDrain = fn
	s.cbMu.Unlock()
}

type pendingMsgEntry struct {
	msg                Message
	deliveredToPrimary bool
	deliveredExtra     map[uint64]bool
}

// SetOnMessage safely sets the incoming message callback and delivers any pending messages not yet delivered to it.
func (s *Socket) SetOnMessage(fn func(Message)) {
	s.cbMu.Lock()
	s.OnMessage = fn
	var toDeliver []Message
	if fn != nil {
		for i := range s.pendingMessages {
			if !s.pendingMessages[i].deliveredToPrimary {
				s.pendingMessages[i].deliveredToPrimary = true
				toDeliver = append(toDeliver, s.pendingMessages[i].msg)
			}
		}
	}
	s.cbMu.Unlock()
	if fn != nil && len(toDeliver) > 0 {
		for _, m := range toDeliver {
			fn(m)
		}
	}
}

func (s *Socket) beginDeferMessages() {
	s.cbMu.Lock()
	s.deferMessages = true
	s.cbMu.Unlock()
}

func (s *Socket) endDeferMessages() {
	s.cbMu.Lock()
	s.deferMessages = false
	pending := s.pendingMessages
	s.pendingMessages = nil
	fn := s.OnMessage
	var extra []listenerEntry[func(Message)]
	if len(s.extraOnMessage) > 0 {
		extra = append(extra, s.extraOnMessage...)
	}
	s.cbMu.Unlock()
	if len(pending) > 0 {
		for _, entry := range pending {
			if fn != nil && !entry.deliveredToPrimary {
				fn(entry.msg)
			}
			for _, e := range extra {
				if !entry.deliveredExtra[e.id] {
					e.fn(entry.msg)
				}
			}
		}
	}
}

// SetOnClose safely sets the close callback.
func (s *Socket) SetOnClose(fn func(reason CloseReason, err error)) {
	s.cbMu.Lock()
	s.OnClose = fn
	s.cbMu.Unlock()
}

// setInternalOnClose registers an internal lifecycle close listener without exposing it to user overwrites.
func (s *Socket) setInternalOnClose(fn func(reason CloseReason, err error)) {
	s.cbMu.Lock()
	s.internalOnClose = fn
	s.cbMu.Unlock()
}

type listenerEntry[T any] struct {
	id uint64
	fn T
}

// AddOnMessage registers an additive incoming message listener without clobbering existing listeners
// (used by higher layers such as socketio.Server.Bind).
func (s *Socket) AddOnMessage(fn func(Message)) (remove func()) {
	if fn == nil {
		return func() {}
	}
	s.cbMu.Lock()
	s.nextListenerSeq++
	id := s.nextListenerSeq
	s.extraOnMessage = append(s.extraOnMessage, listenerEntry[func(Message)]{id: id, fn: fn})
	var toDeliver []Message
	for i := range s.pendingMessages {
		if !s.pendingMessages[i].deliveredExtra[id] {
			if s.pendingMessages[i].deliveredExtra == nil {
				s.pendingMessages[i].deliveredExtra = make(map[uint64]bool)
			}
			s.pendingMessages[i].deliveredExtra[id] = true
			toDeliver = append(toDeliver, s.pendingMessages[i].msg)
		}
	}
	s.cbMu.Unlock()
	if len(toDeliver) > 0 {
		for _, m := range toDeliver {
			fn(m)
		}
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			s.cbMu.Lock()
			for i, e := range s.extraOnMessage {
				if e.id == id {
					copy(s.extraOnMessage[i:], s.extraOnMessage[i+1:])
					s.extraOnMessage[len(s.extraOnMessage)-1] = listenerEntry[func(Message)]{}
					s.extraOnMessage = s.extraOnMessage[:len(s.extraOnMessage)-1]
					break
				}
			}
			s.cbMu.Unlock()
		})
	}
}

// AddOnClose registers an additive close listener without clobbering existing listeners.
func (s *Socket) AddOnClose(fn func(reason CloseReason, err error)) (remove func()) {
	if fn == nil {
		return func() {}
	}
	s.cbMu.Lock()
	s.nextListenerSeq++
	id := s.nextListenerSeq
	s.extraOnClose = append(s.extraOnClose, listenerEntry[func(CloseReason, error)]{id: id, fn: fn})
	s.cbMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			s.cbMu.Lock()
			for i, e := range s.extraOnClose {
				if e.id == id {
					copy(s.extraOnClose[i:], s.extraOnClose[i+1:])
					s.extraOnClose[len(s.extraOnClose)-1] = listenerEntry[func(CloseReason, error)]{}
					s.extraOnClose = s.extraOnClose[:len(s.extraOnClose)-1]
					break
				}
			}
			s.cbMu.Unlock()
		})
	}
}

// ClearCallbacks safely clears OnMessage, OnData, and OnClose callbacks.
func (s *Socket) ClearCallbacks() {
	s.cbMu.Lock()
	s.OnMessage = nil
	s.OnData = nil
	s.OnClose = nil
	s.cbMu.Unlock()
}

func newSocket(id string, server *Server, transport Transport, req *http.Request, protocol int) *Socket {
	s := initSocket(id, server, transport, req, protocol)
	s.onOpen()
	return s
}

func initSocket(id string, server *Server, transport Transport, req *http.Request, protocol int) *Socket {
	remoteAddr := ""
	if req != nil {
		if server != nil {
			remoteAddr = server.ResolveRemoteAddress(req)
		} else {
			host, _, err := net.SplitHostPort(req.RemoteAddr)
			if err == nil {
				remoteAddr = host
			} else {
				remoteAddr = req.RemoteAddr
			}
		}
	}
	s := &Socket{
		id:            id,
		server:        server,
		protocol:      protocol,
		request:       req,
		remoteAddress: remoteAddr,
		readyState:    SocketReadyOpening,
	}
	if server != nil && server.opts.OnOpen != nil {
		openCb := server.opts.OnOpen
		s.OnOpen = func() { openCb(s) }
	}
	s.setTransport(transport)
	return s
}

// ID returns the Engine.IO session ID.
func (s *Socket) ID() string {
	return s.id
}

// Protocol returns the Engine.IO protocol version (4).
func (s *Socket) Protocol() int {
	return s.protocol
}

// Request returns the first HTTP request of the session.
func (s *Socket) Request() *http.Request {
	return s.request
}

// RemoteAddress returns the cached client IP address.
func (s *Socket) RemoteAddress() string {
	return s.remoteAddress
}

// ReadyState returns the current socket state.
func (s *Socket) ReadyState() SocketReadyState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readyState
}

// Transport returns the active low-level transport.
func (s *Socket) Transport() Transport {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transport
}

// IsUpgraded reports whether the socket has upgraded its transport.
func (s *Socket) IsUpgraded() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.upgraded
}

// TransportName returns the name of the active transport ("polling" or "websocket").
func (s *Socket) TransportName() string {
	s.mu.Lock()
	trans := s.transport
	s.mu.Unlock()
	if trans == nil {
		return ""
	}
	return trans.Name()
}

// onOpen translates official Socket.onOpen (socket.ts:128-157).
// Returns true if the socket transitioned to open, or false if it was already closed.
func (s *Socket) onOpen() bool {
	s.mu.Lock()
	if s.readyState != SocketReadyOpening {
		s.mu.Unlock()
		return false
	}
	s.readyState = SocketReadyOpen
	trans := s.transport
	s.mu.Unlock()

	s.cbMu.RLock()
	onOpenFn := s.OnOpen
	s.cbMu.RUnlock()

	if trans != nil {
		if ts, ok := trans.(TransportSIDSetter); ok {
			ts.SetSID(s.id)
		} else if tb, ok := trans.(interface{ setSID(string) }); ok {
			tb.setSID(s.id)
		}
	}

	upgrades := s.getAvailableUpgrades(trans)
	var pingIntervalMs, pingTimeoutMs, maxPayload int64
	if s.server != nil {
		pingIntervalMs = s.server.pingIntervalMs()
		pingTimeoutMs = s.server.pingTimeoutMs()
		maxPayload = s.server.maxHTTPBufferSize()
	}
	openPkt, err := EncodeOpenPacket(OpenPayload{
		SID:          s.id,
		Upgrades:     upgrades,
		PingInterval: pingIntervalMs,
		PingTimeout:  pingTimeoutMs,
		MaxPayload:   maxPayload,
	})
	if err == nil {
		s.sendRawPacket(openPkt, nil)
	}

	if s.server != nil {
		if initPkt := s.server.initialPacket(); initPkt != nil {
			pkt := Packet{
				Type:     PacketMessage,
				Data:     append([]byte(nil), initPkt.Data...),
				IsBinary: initPkt.IsBinary,
			}
			s.sendRawPacket(pkt, nil)
		}
		if s.server.logger != nil {
			s.server.logger.Debug("engineio socket opened", "sid", s.id, "transport", s.TransportName())
		}
	}

	if onOpenFn != nil {
		onOpenFn()
	}

	s.schedulePing()
	return true
}

// onPacket translates official Socket.onPacket (socket.ts:165-217).
func (s *Socket) onPacket(pkt Packet) {
	s.mu.Lock()
	if s.readyState != SocketReadyOpen {
		s.mu.Unlock()
		return
	}

	if s.pingTimeoutTimer != nil && !s.hasRefreshedPingTimeout && pkt.Type != PacketPong && s.server != nil {
		// Official socket.ts:173-182: got packet while waiting for pong - refresh ping timeout once.
		s.hasRefreshedPingTimeout = true
		s.pingTimeoutGen++
		gen := s.pingTimeoutGen
		s.pingTimeoutTimer.Stop()
		timeout := s.server.pingTimeout()
		if timeout > 0 {
			s.pingDeadline = time.Now().Add(timeout)
			s.pingTimeoutTimer = time.AfterFunc(timeout, func() {
				s.onPingTimeout(gen)
			})
		} else {
			s.pingTimeoutTimer = nil
			s.awaitingPong = false
			s.pingDeadline = time.Time{}
		}
	}

	var pingIntervalVal time.Duration
	if s.server != nil {
		pingIntervalVal = s.server.pingInterval()
	}

	s.cbMu.RLock()
	onPacketFn := s.OnPacket
	onDataFn := s.OnData
	onMessageFn := s.OnMessage
	onHeartbeatFn := s.OnHeartbeat
	deferMsg := s.deferMessages
	var extraMsgFns []func(Message)
	if len(s.extraOnMessage) > 0 {
		extraMsgFns = make([]func(Message), len(s.extraOnMessage))
		for i, e := range s.extraOnMessage {
			extraMsgFns[i] = e.fn
		}
	}
	s.cbMu.RUnlock()
	s.mu.Unlock()

	if onPacketFn != nil {
		onPacketFn(pkt)
	}

	switch pkt.Type {
	case PacketPing:
		// Engine.IO v4: client must not send ping (EIO v3 only).
		s.onError(errors.New("invalid heartbeat direction"))
		return

	case PacketPong:
		s.mu.Lock()
		s.awaitingPong = false
		if s.pingTimeoutTimer != nil {
			s.pingTimeoutTimer.Stop()
			s.pingTimeoutTimer = nil
		}
		s.pingTimeoutGen++
		s.hasRefreshedPingTimeout = false
		s.pingDeadline = time.Time{}
		if s.pingIntervalTimer != nil && s.server != nil {
			s.pingIntervalGen++
			igen := s.pingIntervalGen
			s.pingIntervalTimer.Stop()
			if pingIntervalVal > 0 {
				s.pingIntervalTimer = time.AfterFunc(pingIntervalVal, func() {
					s.onPingInterval(igen)
				})
			} else {
				s.pingIntervalTimer = nil
			}
		}
		s.mu.Unlock()
		if onHeartbeatFn != nil {
			onHeartbeatFn()
		}

	case PacketClose:
		s.onClose(CloseReasonTransportClose, nil)

	case PacketError:
		s.onClose(CloseReasonParseError, nil)

	case PacketMessage:
		msg := Message{Data: pkt.Data, IsBinary: pkt.IsBinary}
		if onDataFn != nil {
			onDataFn(msg)
		}
		if onMessageFn != nil {
			if deferMsg {
				s.cbMu.Lock()
				if s.deferMessages {
					extraMap := make(map[uint64]bool, len(s.extraOnMessage))
					for _, e := range s.extraOnMessage {
						extraMap[e.id] = true
					}
					s.pendingMessages = append(s.pendingMessages, pendingMsgEntry{
						msg:                msg,
						deliveredToPrimary: true,
						deliveredExtra:     extraMap,
					})
				}
				s.cbMu.Unlock()
			}
			onMessageFn(msg)
			for _, efn := range extraMsgFns {
				efn(msg)
			}
		} else if len(extraMsgFns) > 0 {
			if deferMsg {
				s.cbMu.Lock()
				if s.deferMessages {
					extraMap := make(map[uint64]bool, len(s.extraOnMessage))
					for _, e := range s.extraOnMessage {
						extraMap[e.id] = true
					}
					s.pendingMessages = append(s.pendingMessages, pendingMsgEntry{
						msg:                msg,
						deliveredToPrimary: false,
						deliveredExtra:     extraMap,
					})
				}
				s.cbMu.Unlock()
			}
			for _, efn := range extraMsgFns {
				efn(msg)
			}
		} else {
			s.cbMu.Lock()
			if s.deferMessages {
				s.pendingMessages = append(s.pendingMessages, pendingMsgEntry{msg: msg})
				s.cbMu.Unlock()
			} else {
				onMsg := s.OnMessage
				onD := s.OnData
				var extra []func(Message)
				for _, e := range s.extraOnMessage {
					extra = append(extra, e.fn)
				}
				s.cbMu.Unlock()
				if onD != nil && onDataFn == nil {
					onD(msg)
				}
				if onMsg != nil {
					onMsg(msg)
				}
				for _, efn := range extra {
					efn(msg)
				}
			}
		}
	}
}

// onError translates official Socket.onError (socket.ts:225-228).
func (s *Socket) onError(err error) {
	s.onClose(CloseReasonTransportError, err)
}

// schedulePing translates official Socket.schedulePing (socket.ts:236-246).
// A non-positive PingInterval disables server-initiated pings instead of spinning on a zero-duration timer.
func (s *Socket) schedulePing() {
	if s.server == nil {
		return
	}
	interval := s.server.pingInterval()
	if interval <= 0 {
		return
	}
	s.mu.Lock()
	if s.readyState != SocketReadyOpen {
		s.mu.Unlock()
		return
	}
	if s.pingIntervalTimer != nil {
		s.pingIntervalTimer.Stop()
	}
	s.pingIntervalGen++
	gen := s.pingIntervalGen
	s.pingIntervalTimer = time.AfterFunc(interval, func() {
		s.onPingInterval(gen)
	})
	s.mu.Unlock()
}

func (s *Socket) onPingInterval(gen uint64) {
	if s.server == nil {
		return
	}
	timeout := s.server.pingTimeout()
	s.mu.Lock()
	if s.readyState != SocketReadyOpen || s.pingIntervalGen != gen {
		s.mu.Unlock()
		return
	}
	s.hasRefreshedPingTimeout = false
	s.awaitingPong = true
	if s.pingTimeoutTimer != nil {
		s.pingTimeoutTimer.Stop()
		s.pingTimeoutTimer = nil
	}
	s.pingTimeoutGen++
	if timeout > 0 {
		tgen := s.pingTimeoutGen
		s.pingDeadline = time.Now().Add(timeout)
		s.pingTimeoutTimer = time.AfterFunc(timeout, func() {
			s.onPingTimeout(tgen)
		})
	} else {
		s.pingDeadline = time.Time{}
	}
	s.mu.Unlock()

	pingPkt := TextPacket(PacketPing, "")
	s.sendRawPacket(pingPkt, nil)
}

func (s *Socket) onPingTimeout(gen uint64) {
	s.mu.Lock()
	if s.readyState == SocketReadyClosed || !s.awaitingPong || s.pingTimeoutGen != gen {
		s.mu.Unlock()
		return
	}
	expired := !s.pingDeadline.IsZero() && !time.Now().Before(s.pingDeadline)
	s.mu.Unlock()
	if !expired {
		return
	}
	if s.server != nil && s.server.logger != nil {
		s.server.logger.Debug("engineio ping timeout", "sid", s.id)
	}
	s.onClose(CloseReasonPingTimeout, nil)
}

// setTransport translates official Socket.setTransport (socket.ts:272-293).
// setTransport translates official Socket.setTransport (socket.ts:272-293).
func (s *Socket) setTransport(trans Transport) {
	gen := s.attachTransport(trans)
	s.mu.Lock()
	if s.transport == trans {
		s.transportGen = gen
	}
	s.mu.Unlock()
}

func (s *Socket) attachTransport(trans Transport) uint64 {
	s.mu.Lock()
	s.transportGen++
	gen := s.transportGen
	s.mu.Unlock()

	var active atomic.Bool
	cbs := TransportCallbacks{
		OnPacket: func(pkt Packet) {
			if active.Load() && s.isCurrentTransport(trans, gen) {
				s.onPacket(pkt)
			}
		},
		OnDrain: func() {
			if active.Load() && s.isCurrentTransport(trans, gen) {
				s.onDrain()
			}
		},
		OnReady: func() {
			if active.Load() && s.isCurrentTransport(trans, gen) {
				s.flush()
			}
		},
		OnClose: func() {
			if active.Load() && s.isCurrentTransport(trans, gen) {
				s.onClose(CloseReasonTransportClose, nil)
			}
		},
		OnError: func(err error) {
			if active.Load() && s.isCurrentTransport(trans, gen) {
				s.onError(err)
			}
		},
		OnHeaders: func(h http.Header, r *http.Request) {
			if active.Load() && s.isCurrentTransport(trans, gen) {
				s.applyTransportHeaders(h, r)
			}
		},
	}
	if cs, ok := trans.(TransportCallbackSetter); ok {
		cs.SetTransportCallbacks(cbs)
	} else if cs, ok := trans.(interface {
		setCallbacks(onPacket func(Packet), onDrain func(), onReady func(), onClose func(), onError func(error), onHeaders func(http.Header, *http.Request))
	}); ok {
		cs.setCallbacks(cbs.OnPacket, cbs.OnDrain, cbs.OnReady, cbs.OnClose, cbs.OnError, cbs.OnHeaders)
	}

	s.mu.Lock()
	if s.readyState == SocketReadyClosed {
		s.mu.Unlock()
		trans.Close(nil)
		return gen
	}
	s.transport = trans
	s.transportGen = gen
	active.Store(true)
	s.mu.Unlock()
	return gen
}

func (s *Socket) isCurrentTransport(trans Transport, gen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transport == trans && s.transportGen == gen
}

func (s *Socket) applyTransportHeaders(h http.Header, r *http.Request) {
	if s.server == nil {
		return
	}
	if r != nil && s.server.cookieCfg != nil && r.URL != nil {
		if q := r.URL.Query(); q.Get("sid") == "" {
			s.server.setHandshakeCookie(h, s.id)
		}
	}
	// Official server.ts:521-530: initial_headers fires on initial request regardless of cookie config.
	if r != nil && r.URL != nil {
		if q := r.URL.Query(); q.Get("sid") == "" {
			s.server.fireInitialHeaders(h, r)
		}
		s.server.fireHeaders(h, r)
	}
}

// onDrain translates official Socket.onDrain (socket.ts:300-310) + close-after-drain hook.
// Note: Socket.OnDrain is emitted once per flush in flush(), not here (matching socket.ts:300-310, 555).
func (s *Socket) onDrain() {
	s.mu.Lock()
	trans := s.transport
	var seqFn []func(Transport)
	if len(s.sentCallbackFn) > 0 {
		seqFn = s.sentCallbackFn[0]
		s.sentCallbackFn = s.sentCallbackFn[1:]
	}
	var closeAfterDrain func()
	if s.readyState == SocketReadyClosing && s.closeAfterDrain != nil && len(s.writeBuffer) == 0 {
		closeAfterDrain = s.closeAfterDrain
		s.closeAfterDrain = nil
	}
	s.mu.Unlock()

	for _, fn := range seqFn {
		if fn != nil {
			fn(trans)
		}
	}
	if closeAfterDrain != nil {
		closeAfterDrain()
	}
}

func (s *Socket) tryStartUpgrading() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.upgrading || s.upgraded || s.readyState != SocketReadyOpen {
		return false
	}
	s.upgrading = true
	return true
}

func (s *Socket) cancelUpgrading() {
	s.mu.Lock()
	s.upgrading = false
	s.mu.Unlock()
}

// maybeUpgrade translates official Socket._maybeUpgrade (socket.ts:318-405).
// If s.upgrading was not pre-claimed via tryStartUpgrading, it atomically claims it here.
func (s *Socket) maybeUpgrade(newTrans Transport) bool {
	s.mu.Lock()
	if s.upgraded || s.readyState != SocketReadyOpen {
		s.mu.Unlock()
		newTrans.Close(nil)
		return false
	}
	// Allow caller (handleUpgrade) to have already set upgrading=true atomically.
	s.upgrading = true
	var upgMu sync.Mutex
	done := false
	var active atomic.Bool
	var upgradeTimeoutTimer *time.Timer
	var checkTicker *time.Ticker
	var checkStop chan struct{}

	stopTimers := func() {
		upgMu.Lock()
		done = true
		if upgradeTimeoutTimer != nil {
			upgradeTimeoutTimer.Stop()
			upgradeTimeoutTimer = nil
		}
		if checkTicker != nil {
			checkTicker.Stop()
			checkTicker = nil
		}
		if checkStop != nil {
			close(checkStop)
			checkStop = nil
		}
		upgMu.Unlock()
	}

	claimAbort := func() bool {
		if !active.Load() {
			return false
		}
		upgMu.Lock()
		if done {
			upgMu.Unlock()
			return false
		}
		done = true
		if upgradeTimeoutTimer != nil {
			upgradeTimeoutTimer.Stop()
			upgradeTimeoutTimer = nil
		}
		if checkTicker != nil {
			checkTicker.Stop()
			checkTicker = nil
		}
		if checkStop != nil {
			close(checkStop)
			checkStop = nil
		}
		upgMu.Unlock()
		return true
	}

	cleanup := func() {
		stopTimers()

		s.mu.Lock()
		s.upgrading = false
		s.upgradeCancel = nil
		s.mu.Unlock()

		if cl, ok := newTrans.(interface{ clearCallbacks(bool) }); ok {
			cl.clearCallbacks(false)
		}
	}

	s.upgradeCancel = func() {
		upgMu.Lock()
		alreadyDone := done
		upgMu.Unlock()
		if alreadyDone {
			return
		}
		cleanup()
		newTrans.Close(nil)
	}

	check := func() {
		s.mu.Lock()
		cur := s.transport
		s.mu.Unlock()
		if cur != nil && cur.Name() == "polling" && cur.IsWritable() {
			cur.Send([]Packet{{Type: PacketNoop}})
		}
	}

	var upgradeTimeout time.Duration
	if s.server != nil {
		upgradeTimeout = s.server.upgradeTimeout()
	}

	// Register callbacks before releasing s.mu / arming timer so newTrans is fully wired.
	type callbackSetter interface {
		setCallbacks(onPacket func(Packet), onDrain func(), onReady func(), onClose func(), onError func(error), onHeaders func(http.Header, *http.Request))
	}
	if cs, ok := newTrans.(callbackSetter); ok {
		cs.setCallbacks(
			func(pkt Packet) {
				if !active.Load() {
					return
				}
				upgMu.Lock()
				isDone := done
				upgMu.Unlock()
				if isDone {
					return
				}
				if pkt.Type == PacketPing && string(pkt.Data) == "probe" {
					newTrans.Send([]Packet{TextPacket(PacketPong, "probe")})
					s.cbMu.RLock()
					onUpgradingFn := s.OnUpgrading
					s.cbMu.RUnlock()
					if onUpgradingFn != nil {
						onUpgradingFn(newTrans)
					}
					upgMu.Lock()
					if !done && checkTicker == nil {
						checkTicker = time.NewTicker(100 * time.Millisecond)
						checkStop = make(chan struct{})
						tk := checkTicker
						stop := checkStop
						upgMu.Unlock()
						go func() {
							for {
								select {
								case <-tk.C:
									check()
								case <-stop:
									return
								}
							}
						}()
					} else {
						upgMu.Unlock()
					}
				} else if pkt.Type == PacketUpgrade {
					// Atomically stop upgrade timers and commit transport swap under s.mu.
					upgMu.Lock()
					if done {
						upgMu.Unlock()
						newTrans.Close(nil)
						return
					}
					done = true
					if upgradeTimeoutTimer != nil {
						upgradeTimeoutTimer.Stop()
						upgradeTimeoutTimer = nil
					}
					if checkTicker != nil {
						checkTicker.Stop()
						checkTicker = nil
					}
					if checkStop != nil {
						close(checkStop)
						checkStop = nil
					}
					upgMu.Unlock()

					s.mu.Lock()
					if s.readyState == SocketReadyClosed || s.readyState == SocketReadyClosing {
						s.upgrading = false
						s.upgradeCancel = nil
						s.mu.Unlock()
						newTrans.Close(nil)
						return
					}
					oldTrans := s.transport
					s.transport = nil
					s.transportGen++
					s.upgrading = false
					s.upgraded = true
					s.upgradeCancel = nil
					if s.pingTimeoutTimer != nil {
						s.pingTimeoutTimer.Stop()
						s.pingTimeoutTimer = nil
					}
					s.pingTimeoutGen++
					s.pingDeadline = time.Time{}
					s.mu.Unlock()

					active.Store(false)
					if cl, ok := newTrans.(interface{ clearCallbacks(bool) }); ok {
						cl.clearCallbacks(false)
					}

					if oldTrans != nil {
						oldTrans.Discard()
						if cl, ok := oldTrans.(interface{ clearCallbacks(bool) }); ok {
							cl.clearCallbacks(true)
						}
						oldTrans.Close(nil)
					}

					s.setTransport(newTrans)
					if newTrans.ReadyState() == TransportReadyClosed {
						s.onClose(CloseReasonTransportClose, nil)
						return
					}

					s.mu.Lock()
					isClosed := s.readyState == SocketReadyClosed
					s.mu.Unlock()
					if isClosed {
						newTrans.Close(nil)
						return
					}
					if s.server != nil && s.server.logger != nil {
						s.server.logger.Debug("engineio transport upgraded", "sid", s.id, "transport", newTrans.Name())
					}
					s.cbMu.RLock()
					onUpgradeFn := s.OnUpgrade
					s.cbMu.RUnlock()
					if onUpgradeFn != nil {
						onUpgradeFn(newTrans)
					}
					s.flush()
				} else if claimAbort() {
					cleanup()
					newTrans.Close(nil)
				}
			},
			nil, nil,
			func() {
				if claimAbort() {
					cleanup()
				}
			},
			func(err error) {
				_ = err
				if claimAbort() {
					cleanup()
					newTrans.Close(nil)
				}
			},
			nil,
		)
	}

	// Arm upgradeTimeoutTimer under upgMu so concurrent cleanup() can never race or leak it.
	upgMu.Lock()
	if !done {
		upgradeTimeoutTimer = time.AfterFunc(upgradeTimeout, func() {
			if claimAbort() {
				active.Store(false)
				cleanup()
				if newTrans.ReadyState() == TransportReadyOpen {
					newTrans.Close(nil)
				}
			}
		})
	}
	upgMu.Unlock()

	active.Store(true)
	s.mu.Unlock()
	return true
}

// clearTransport translates official Socket.clearTransport (socket.ts:412-432).
func (s *Socket) clearTransport() {
	s.mu.Lock()
	trans := s.transport
	closed := s.readyState == SocketReadyClosed
	s.transport = nil
	s.transportGen++
	if s.pingTimeoutTimer != nil {
		s.pingTimeoutTimer.Stop()
		s.pingTimeoutTimer = nil
	}
	s.pingTimeoutGen++
	s.pingDeadline = time.Time{}
	s.mu.Unlock()

	if trans != nil {
		if cl, ok := trans.(interface{ clearCallbacks(bool) }); ok {
			// Official socket.ts:423: silence further transport errors on discarded/cleared transport.
			cl.clearCallbacks(true)
		}
		if closed {
			// Ensure a closed socket's polling transport tears down immediately without arming a 30s orderly close timer.
			trans.Discard()
		}
		trans.Close(nil)
	}
}

// onClose translates official Socket.onClose (socket.ts:439-457).
func (s *Socket) onClose(reason CloseReason, err error) {
	s.mu.Lock()
	if s.readyState == SocketReadyClosed {
		s.mu.Unlock()
		return
	}
	s.readyState = SocketReadyClosed

	if s.pingIntervalTimer != nil {
		s.pingIntervalTimer.Stop()
		s.pingIntervalTimer = nil
	}
	s.pingIntervalGen++
	if s.pingTimeoutTimer != nil {
		s.pingTimeoutTimer.Stop()
		s.pingTimeoutTimer = nil
	}
	s.pingTimeoutGen++
	s.pingDeadline = time.Time{}

	s.packetsFn = nil
	s.sentCallbackFn = nil
	s.closeAfterDrain = nil
	s.writeBuffer = nil
	upgradeCancel := s.upgradeCancel
	s.upgradeCancel = nil
	s.mu.Unlock()

	if s.server != nil && s.server.logger != nil {
		if err != nil {
			s.server.logger.Debug("engineio socket closed", "sid", s.id, "reason", reason, "err", err)
		} else {
			s.server.logger.Debug("engineio socket closed", "sid", s.id, "reason", reason)
		}
	}

	if upgradeCancel != nil {
		upgradeCancel()
	}
	s.clearTransport()

	s.cbMu.RLock()
	onCloseFn := s.OnClose
	internalOnClose := s.internalOnClose
	var extraCloseFns []func(CloseReason, error)
	if len(s.extraOnClose) > 0 {
		extraCloseFns = make([]func(CloseReason, error), len(s.extraOnClose))
		for i, e := range s.extraOnClose {
			extraCloseFns[i] = e.fn
		}
	}
	s.cbMu.RUnlock()

	if internalOnClose != nil {
		internalOnClose(reason, err)
	}
	if onCloseFn != nil {
		onCloseFn(reason, err)
	}
	for _, fn := range extraCloseFns {
		fn(reason, err)
	}
}

// Send translates official Socket.send (socket.ts:467-470).
func (s *Socket) Send(data []byte, isBinary bool, opts ...SendOptions) {
	var opt SendOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	compress := true
	if opt.Compress != nil {
		compress = *opt.Compress
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	pkt := Packet{
		Type:     PacketMessage,
		Data:     cp,
		IsBinary: isBinary,
		Compress: &compress,
	}
	s.sendRawPacket(pkt, opt.OnSent)
}

// SendText sends a plaintext message packet.
func (s *Socket) SendText(text string, opts ...SendOptions) {
	var opt SendOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	compress := true
	if opt.Compress != nil {
		compress = *opt.Compress
	}
	pkt := TextPacket(PacketMessage, text)
	pkt.Compress = &compress
	s.sendRawPacket(pkt, opt.OnSent)
}

// SendBinary sends a binary message packet.
func (s *Socket) SendBinary(data []byte, opts ...SendOptions) {
	var opt SendOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	compress := true
	if opt.Compress != nil {
		compress = *opt.Compress
	}
	pkt := BinaryPacket(data)
	pkt.Compress = &compress
	s.sendRawPacket(pkt, opt.OnSent)
}

// Write is an alias for Send (matching official socket.ts:479-482).
func (s *Socket) Write(data []byte, isBinary bool, opts ...SendOptions) {
	s.Send(data, isBinary, opts...)
}

// sendRawPacket translates official Socket.sendPacket (socket.ts:494-528).
func (s *Socket) sendRawPacket(pkt Packet, onSent func(Transport)) {
	s.mu.Lock()
	if s.readyState == SocketReadyClosing || s.readyState == SocketReadyClosed {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	s.cbMu.RLock()
	onCreateFn := s.OnPacketCreate
	s.cbMu.RUnlock()
	if onCreateFn != nil {
		onCreateFn(&pkt)
	}

	s.mu.Lock()
	if s.readyState == SocketReadyClosing || s.readyState == SocketReadyClosed {
		s.mu.Unlock()
		return
	}
	s.writeBuffer = append(s.writeBuffer, pkt)
	if onSent != nil {
		s.packetsFn = append(s.packetsFn, onSent)
	}
	s.mu.Unlock()

	s.flush()
}

// flush translates official Socket.flush (socket.ts:535-558) with single-flight write serialization
// and unsent-packet recovery across concurrent sends and transport upgrades.
func (s *Socket) flush() {
	for {
		s.mu.Lock()
		if s.flushing || s.readyState == SocketReadyClosed || s.transport == nil || !s.transport.IsWritable() || len(s.writeBuffer) == 0 {
			s.mu.Unlock()
			return
		}
		wbuf := s.writeBuffer
		s.writeBuffer = nil
		trans := s.transport
		s.flushing = true
		s.flushingTrans = trans
		var batchFns []func(Transport)
		if len(s.packetsFn) > 0 {
			batchFns = s.packetsFn
			s.sentCallbackFn = append(s.sentCallbackFn, batchFns)
			s.packetsFn = nil
		} else {
			s.sentCallbackFn = append(s.sentCallbackFn, nil)
		}
		s.mu.Unlock()

		s.cbMu.RLock()
		onFlushFn := s.OnFlush
		onDrainFn := s.OnDrain
		s.cbMu.RUnlock()

		if onFlushFn != nil {
			onFlushFn(wbuf)
		}
		if s.server != nil {
			s.server.fireFlush(s, wbuf)
		}

		wrote := true
		if pt, ok := trans.(*pollingTransport); ok {
			wrote = pt.sendChecked(wbuf)
		} else {
			trans.Send(wbuf)
		}

		if !wrote {
			// Polling transport had no live pollSlot (e.g. discarded during upgrade or aborted GET poll).
			// Restore unsent packets unless already closed so they are sent on the active transport.
			s.mu.Lock()
			if s.readyState != SocketReadyClosed {
				s.writeBuffer = append(append([]Packet(nil), wbuf...), s.writeBuffer...)
				if len(s.sentCallbackFn) > 0 {
					s.sentCallbackFn = s.sentCallbackFn[:len(s.sentCallbackFn)-1]
				}
				if len(batchFns) > 0 {
					restored := make([]func(Transport), 0, len(batchFns)+len(s.packetsFn))
					restored = append(restored, batchFns...)
					restored = append(restored, s.packetsFn...)
					s.packetsFn = restored
				}
			}
			s.flushing = false
			s.flushingTrans = nil
			s.mu.Unlock()
			continue
		}

		s.mu.Lock()
		stillOpen := s.readyState != SocketReadyClosed
		s.mu.Unlock()

		if stillOpen {
			if onDrainFn != nil {
				onDrainFn()
			}
			if s.server != nil {
				s.server.fireDrain(s)
			}
		}

		s.mu.Lock()
		s.flushing = false
		s.flushingTrans = nil
		more := s.readyState != SocketReadyClosed && s.transport != nil && s.transport.IsWritable() && len(s.writeBuffer) > 0
		s.mu.Unlock()
		if !more {
			return
		}
	}
}

func (s *Socket) getAvailableUpgrades(trans Transport) []string {
	if trans == nil || s.server == nil {
		return []string{}
	}
	return s.server.Upgrades(trans.Name())
}

// Close translates official Socket.close (socket.ts:585-611).
func (s *Socket) Close(discard bool) {
	s.mu.Lock()
	if discard && (s.readyState == SocketReadyOpening || s.readyState == SocketReadyOpen || s.readyState == SocketReadyClosing) {
		s.readyState = SocketReadyClosing
		s.mu.Unlock()
		s.closeTransport(true)
		return
	}
	if s.readyState != SocketReadyOpen && s.readyState != SocketReadyOpening {
		s.mu.Unlock()
		return
	}
	s.readyState = SocketReadyClosing
	if len(s.writeBuffer) > 0 {
		s.closeAfterDrain = func() {
			s.closeTransport(false)
		}
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	s.closeTransport(false)
}

func (s *Socket) closeTransport(discard bool) {
	s.mu.Lock()
	trans := s.transport
	s.mu.Unlock()
	if trans == nil || (discard && trans.ReadyState() == TransportReadyClosed) {
		s.onClose(CloseReasonForcedClose, nil)
		return
	}
	if discard {
		trans.Discard()
	}
	trans.Close(func() {
		s.onClose(CloseReasonForcedClose, nil)
	})
}

// EncodeOpenPayload is a helper used in tests to inspect open packet JSON.
func EncodeOpenPayload(p OpenPayload) (string, error) {
	b, err := json.Marshal(p)
	return string(b), err
}
