package engineio

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sync"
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

	// Public callbacks (Go-idiomatic typed handlers, invoked outside mu and cbMu).
	OnOpen          func()
	OnPacket        func(Packet)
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

// SetOnMessage safely sets the incoming message callback.
func (s *Socket) SetOnMessage(fn func(Message)) {
	s.cbMu.Lock()
	s.OnMessage = fn
	s.cbMu.Unlock()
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

// ClearCallbacks safely clears OnMessage and OnClose callbacks.
func (s *Socket) ClearCallbacks() {
	s.cbMu.Lock()
	s.OnMessage = nil
	s.OnClose = nil
	s.cbMu.Unlock()
}

func newSocket(id string, server *Server, transport Transport, req *http.Request, protocol int) *Socket {
	remoteAddr := ""
	if req != nil {
		host, _, err := net.SplitHostPort(req.RemoteAddr)
		if err == nil {
			remoteAddr = host
		} else {
			remoteAddr = req.RemoteAddr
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
	s.setTransport(transport)
	s.onOpen()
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
func (s *Socket) onOpen() {
	s.mu.Lock()
	s.readyState = SocketReadyOpen
	trans := s.transport
	onOpenFn := s.OnOpen
	s.mu.Unlock()

	if trans != nil {
		if tb, ok := trans.(interface{ setSID(string) }); ok {
			tb.setSID(s.id)
		}
	}

	upgrades := s.getAvailableUpgrades(trans)
	openPkt, err := EncodeOpenPacket(OpenPayload{
		SID:          s.id,
		Upgrades:     upgrades,
		PingInterval: s.server.pingIntervalMs(),
		PingTimeout:  s.server.pingTimeoutMs(),
		MaxPayload:   s.server.maxHTTPBufferSize(),
	})
	if err == nil {
		s.sendRawPacket(openPkt, nil)
	}

	if onOpenFn != nil {
		onOpenFn()
	}

	s.schedulePing()
}

// onPacket translates official Socket.onPacket (socket.ts:165-217).
func (s *Socket) onPacket(pkt Packet) {
	s.mu.Lock()
	if s.readyState != SocketReadyOpen {
		s.mu.Unlock()
		return
	}

	if s.protocol != 3 && s.pingTimeoutTimer != nil && !s.hasRefreshedPingTimeout && pkt.Type != PacketPong {
		// Official socket.ts:173-182: got packet while waiting for pong - refresh ping timeout once.
		s.hasRefreshedPingTimeout = true
		s.pingTimeoutGen++
		gen := s.pingTimeoutGen
		s.pingTimeoutTimer.Stop()
		timeout := s.server.pingTimeout()
		s.pingDeadline = time.Now().Add(timeout)
		s.pingTimeoutTimer = time.AfterFunc(timeout, func() {
			s.onPingTimeout(gen)
		})
	}

	s.cbMu.RLock()
	onMessageFn := s.OnMessage
	s.cbMu.RUnlock()
	onPacketFn := s.OnPacket
	onHeartbeatFn := s.OnHeartbeat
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
		if s.pingIntervalTimer != nil {
			s.pingIntervalGen++
			igen := s.pingIntervalGen
			s.pingIntervalTimer.Stop()
			interval := s.server.pingInterval()
			s.pingIntervalTimer = time.AfterFunc(interval, func() {
				s.onPingInterval(igen)
			})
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
		if onMessageFn != nil {
			onMessageFn(Message{Data: pkt.Data, IsBinary: pkt.IsBinary})
		}
	}
}

// onError translates official Socket.onError (socket.ts:225-228).
func (s *Socket) onError(err error) {
	s.onClose(CloseReasonTransportError, err)
}

// schedulePing translates official Socket.schedulePing (socket.ts:236-246).
func (s *Socket) schedulePing() {
	interval := s.server.pingInterval()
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
	}
	s.pingTimeoutGen++
	tgen := s.pingTimeoutGen
	s.pingDeadline = time.Now().Add(timeout)
	s.pingTimeoutTimer = time.AfterFunc(timeout, func() {
		s.onPingTimeout(tgen)
	})
	s.mu.Unlock()

	pingPkt := TextPacket(PacketPing, "")
	s.sendRawPacket(pingPkt, nil)
}

// resetPingTimeout translates official Socket.resetPingTimeout (socket.ts:253-264).
func (s *Socket) resetPingTimeout() {
	timeout := s.server.pingTimeout()
	s.mu.Lock()
	if s.readyState != SocketReadyOpen || !s.awaitingPong {
		s.mu.Unlock()
		return
	}
	if s.pingTimeoutTimer != nil {
		s.pingTimeoutTimer.Stop()
	}
	s.pingTimeoutGen++
	gen := s.pingTimeoutGen
	s.pingDeadline = time.Now().Add(timeout)
	s.pingTimeoutTimer = time.AfterFunc(timeout, func() {
		s.onPingTimeout(gen)
	})
	s.mu.Unlock()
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
	s.onClose(CloseReasonPingTimeout, nil)
}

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
	s.transport = trans
	s.transportGen++
	gen := s.transportGen
	s.mu.Unlock()

	type callbackSetter interface {
		setCallbacks(onPacket func(Packet), onDrain func(), onReady func(), onClose func(), onError func(error), onHeaders func(http.Header, *http.Request))
	}
	if cs, ok := trans.(callbackSetter); ok {
		cs.setCallbacks(
			func(pkt Packet) {
				if s.isCurrentTransport(trans, gen) {
					s.onPacket(pkt)
				}
			},
			func() {
				if s.isCurrentTransport(trans, gen) {
					s.onDrain()
				}
			},
			func() {
				if s.isCurrentTransport(trans, gen) {
					s.flush()
				}
			},
			func() {
				if s.isCurrentTransport(trans, gen) {
					s.onClose(CloseReasonTransportClose, nil)
				}
			},
			func(err error) {
				if s.isCurrentTransport(trans, gen) {
					s.onError(err)
				}
			},
			func(h http.Header, r *http.Request) {
				s.applyTransportHeaders(h, r)
			},
		)
	}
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
	onDrainFn := s.OnDrain
	s.mu.Unlock()

	for _, fn := range seqFn {
		if fn != nil {
			fn(trans)
		}
	}
	if onDrainFn != nil {
		onDrainFn()
	}
	if closeAfterDrain != nil {
		closeAfterDrain()
	}
}

// maybeUpgrade translates official Socket._maybeUpgrade (socket.ts:318-405).
func (s *Socket) maybeUpgrade(newTrans Transport) {
	s.mu.Lock()
	if s.upgrading || s.upgraded || s.readyState != SocketReadyOpen {
		s.mu.Unlock()
		newTrans.Close(nil)
		return
	}
	s.upgrading = true
	var upgMu sync.Mutex
	done := false
	var upgradeTimeoutTimer *time.Timer
	var checkTicker *time.Ticker
	var checkStop chan struct{}

	cleanup := func() {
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

		s.mu.Lock()
		s.upgrading = false
		s.upgradeCancel = nil
		s.mu.Unlock()

		if cl, ok := newTrans.(interface{ clearCallbacks(bool) }); ok {
			cl.clearCallbacks(false)
		}
	}

	s.upgradeCancel = func() {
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

	upgradeTimeout := s.server.upgradeTimeout()
	s.mu.Unlock()

	upgradeTimeoutTimer = time.AfterFunc(upgradeTimeout, func() {
		cleanup()
		if newTrans.ReadyState() == TransportReadyOpen {
			newTrans.Close(nil)
		}
	})

	type callbackSetter interface {
		setCallbacks(onPacket func(Packet), onDrain func(), onReady func(), onClose func(), onError func(error), onHeaders func(http.Header, *http.Request))
	}
	if cs, ok := newTrans.(callbackSetter); ok {
		cs.setCallbacks(
			func(pkt Packet) {
				if pkt.Type == PacketPing && string(pkt.Data) == "probe" {
					newTrans.Send([]Packet{TextPacket(PacketPong, "probe")})
					s.mu.Lock()
					onUpgradingFn := s.OnUpgrading
					s.mu.Unlock()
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
					s.mu.Lock()
					closed := s.readyState == SocketReadyClosed
					s.mu.Unlock()
					if closed {
						cleanup()
						newTrans.Close(nil)
						return
					}
					cleanup()

					s.mu.Lock()
					oldTrans := s.transport
					s.upgraded = true
					s.mu.Unlock()

					if oldTrans != nil {
						oldTrans.Discard()
					}
					s.clearTransport()
					s.setTransport(newTrans)

					s.mu.Lock()
					onUpgradeFn := s.OnUpgrade
					closing := s.readyState == SocketReadyClosing
					s.mu.Unlock()

					if onUpgradeFn != nil {
						onUpgradeFn(newTrans)
					}
					s.flush()
					if closing {
						newTrans.Close(func() {
							s.onClose(CloseReasonForcedClose, nil)
						})
					}
				} else {
					cleanup()
					newTrans.Close(nil)
				}
			},
			nil, nil,
			func() {
				cleanup()
			},
			func(err error) {
				_ = err
				cleanup()
				newTrans.Close(nil)
			},
			nil,
		)
	}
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

	if upgradeCancel != nil {
		upgradeCancel()
	}
	s.clearTransport()

	s.cbMu.RLock()
	onCloseFn := s.OnClose
	internalOnClose := s.internalOnClose
	s.cbMu.RUnlock()

	if internalOnClose != nil {
		internalOnClose(reason, err)
	}
	if onCloseFn != nil {
		onCloseFn(reason, err)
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
	}
	if !compress {
		f := false
		pkt.Compress = &f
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
	if !compress {
		f := false
		pkt.Compress = &f
	}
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
	if !compress {
		f := false
		pkt.Compress = &f
	}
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
	onCreateFn := s.OnPacketCreate
	s.mu.Unlock()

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

// flush translates official Socket.flush (socket.ts:535-558).
func (s *Socket) flush() {
	s.mu.Lock()
	if s.readyState == SocketReadyClosed || s.transport == nil || !s.transport.IsWritable() || len(s.writeBuffer) == 0 {
		s.mu.Unlock()
		return
	}
	wbuf := s.writeBuffer
	s.writeBuffer = nil
	trans := s.transport
	if len(s.packetsFn) > 0 {
		s.sentCallbackFn = append(s.sentCallbackFn, s.packetsFn)
		s.packetsFn = nil
	} else {
		s.sentCallbackFn = append(s.sentCallbackFn, nil)
	}
	onFlushFn := s.OnFlush
	s.mu.Unlock()

	if onFlushFn != nil {
		onFlushFn(wbuf)
	}
	if s.server != nil {
		s.server.fireFlush(s, wbuf)
	}

	trans.Send(wbuf)

	s.mu.Lock()
	onDrainFn := s.OnDrain
	s.mu.Unlock()
	if onDrainFn != nil {
		onDrainFn()
	}
	if s.server != nil {
		s.server.fireDrain(s)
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
	if discard && (s.readyState == SocketReadyOpen || s.readyState == SocketReadyClosing) {
		s.mu.Unlock()
		s.closeTransport(true)
		return
	}
	if s.readyState != SocketReadyOpen {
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
	if trans == nil {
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
