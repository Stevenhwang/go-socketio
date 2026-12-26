package engineio

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// ReadyState represents the lifecycle state of an Engine.IO session.
type ReadyState int32

const (
	StateOpening ReadyState = iota
	StateOpen
	StateClosing
	StateClosed
)

// CloseReason describes why an Engine.IO session closed.
type CloseReason string

const (
	CloseReasonTransportClose CloseReason = "transport close"
	CloseReasonTransportError CloseReason = "transport error"
	CloseReasonForcedClose    CloseReason = "forced close"
	CloseReasonPingTimeout    CloseReason = "ping timeout"
	CloseReasonParseError     CloseReason = "parse error"
	CloseReasonServerShutdown CloseReason = "server shutting down"
)

// Message represents an application-level Engine.IO message payload.
type Message struct {
	Data     []byte
	IsBinary bool
}

// SendOptions controls per-message transmission options.
type SendOptions struct {
	// Compress controls per-message compression for HTTP long-polling (gzip/deflate).
	// nil defaults to true. On WebSocket connections using github.com/coder/websocket,
	// compression is configured per connection via Config.PerMessageDeflate rather than per frame.
	Compress *bool
	// OnSent, when non-nil, is called once the packet has been written out by the active transport.
	OnSent func(transport Transport)
}

type pollGetWaiter struct {
	respCh          chan pollGetResp
	compressCapable bool
	cookieSID       string
}

type pollGetResp struct {
	data            string
	compressAllowed bool
	err             error
	wasInitial      bool
	sentFns         []func(Transport)
}

type sentCallbackEntry struct {
	fn     func(Transport)
	sentCh chan struct{}
}

type writeBufferEntry struct {
	pkt            Packet
	compress       bool
	onSent         func(Transport)
	createdEmitted bool
}

type sockSendReq struct {
	pkt  Packet
	opts SendOptions
	err  chan error
}

type sockCloseReq struct {
	discard bool
	reason  CloseReason
	errVal  error
	err     chan error
}

type sockAttachUpgradeReq struct {
	ws   *wsTransport
	resp chan bool
}

type sockFlushInitWSReq struct {
	err chan error
}

type dispatchEventKind int

const (
	dispatchMessage dispatchEventKind = iota
	dispatchUpgrade
	dispatchUpgrading
	dispatchHeartbeat
	dispatchPacket
	dispatchPacketCreate
	dispatchFlush
	dispatchDrain
	dispatchClose
	dispatchPostBatch
	dispatchOpen
	dispatchError
)

type dispatchEvent struct {
	kind      dispatchEventKind
	msg       Message
	pkt       Packet
	transport Transport
	packets   []Packet
	reason    CloseReason
	err       error
	done      chan struct{}
}

// Socket represents a single Engine.IO v4 client session.
type Socket struct {
	id               string
	server           *Server
	initialReq       *http.Request // immutable clone snapshot
	remoteAddr       string
	rc               resolvedConfig
	supportsBin      bool
	initialConnFired atomic.Bool
	registered       atomic.Bool

	ctx    context.Context
	cancel context.CancelFunc

	// Snapshots readable concurrently from any goroutine
	readyState      atomic.Int32
	writable        atomic.Bool
	transMu         sync.RWMutex
	activeTr        Transport
	closedWriteBufM sync.RWMutex
	closedWriteBuf  []Packet
	postCancelMu    sync.Mutex
	postCancel      context.CancelFunc
	upgradedAt      atomic.Bool

	// Callbacks protected by cbMu (copied before invoking)
	cbMu              sync.RWMutex
	onMessageFns      []func(Message)
	onUpgradeFns      []func(Transport)
	onUpgradingFns    []func(Transport)
	onHeartbeatFns    []func()
	onPacketFns       []func(Packet)
	onPacketCreateFns []func(Packet)
	onFlushFns        []func([]Packet)
	onDrainFns        []func()
	onOpenFns         []func()
	onErrorFns        []func(error)
	onCloseFns        []func(CloseReason, error)

	// Single-owner goroutine channels (s.run)
	sendCh           chan sockSendReq
	closeCh          chan sockCloseReq
	pollGetCh        chan pollGetWaiter
	pollAbortCh      chan *pollGetWaiter
	pollDoneCh       chan struct{}
	pollPostStartCh  chan chan bool
	pollPostResetCh  chan struct{}
	pollPostDataCh   chan pollPostDataReq
	pollPacketCh     chan wsInboundPacket
	attachWSCh       chan sockAttachUpgradeReq
	wsClosedCh       chan wsClosedEvent
	wsWritableCh     chan *wsTransport
	startHeartbeatCh chan startHeartbeatEvent
	writeBufReqCh    chan chan []Packet
	flushInitWSCh    chan sockFlushInitWSReq

	// Owned exclusively by s.run()
	heartbeatStarted        bool
	initialWSPending        bool
	writeBuffer             []writeBufferEntry
	activePoll              *pollGetWaiter
	pollFlushing            bool
	pollingDiscarded        bool
	activePost              bool
	pendingNoop             bool
	pendingClose            bool
	closingPending          bool
	closeDiscard            bool
	closeAfterFlush         bool
	closeReason             CloseReason
	closeErr                error
	upgrading               bool
	upgraded                bool
	upgradeWS               *wsTransport
	pingIntervalTimer       *time.Timer
	pingTimeoutTimer        *time.Timer
	upgradeTimeoutTimer     *time.Timer
	closeTimeoutTimer       *time.Timer
	awaitingPong            bool
	hasRefreshedPingTimeout bool
	pingDeadline            time.Time
	pollInitialDone         bool

	// Owned exclusively by dispatchLoop()
	dispatchMu    sync.Mutex
	dispatchCond  *sync.Cond
	dispatchQueue []dispatchEvent
	dispatchDone  bool
	loopExited    chan struct{}
}

type pollPostDataReq struct {
	packets []Packet
	resp    chan error
}

type wsInboundPacket struct {
	fromUpgrade bool
	ws          *wsTransport
	pkt         Packet
}

type wsClosedEvent struct {
	fromUpgrade bool
	ws          *wsTransport
	err         error
}

type startHeartbeatEvent struct{}

func newSocket(id string, srv *Server, initReq *http.Request, tr Transport, supportsBin bool, initialPackets []Packet, _ bool, rc resolvedConfig) *Socket {
	ctx, cancel := context.WithCancel(context.Background())
	buf := make([]writeBufferEntry, 0, len(initialPackets))
	for _, p := range initialPackets {
		buf = append(buf, writeBufferEntry{pkt: p, compress: true, createdEmitted: true})
	}
	s := &Socket{
		id:               id,
		server:           srv,
		initialReq:       cloneRequestSnapshot(initReq),
		remoteAddr:       extractRemoteAddr(initReq),
		rc:               rc,
		supportsBin:      supportsBin,
		ctx:              ctx,
		cancel:           cancel,
		activeTr:         tr,
		writeBuffer:      buf,
		sendCh:           make(chan sockSendReq, 64),
		closeCh:          make(chan sockCloseReq, 8),
		pollGetCh:        make(chan pollGetWaiter, 16),
		pollAbortCh:      make(chan *pollGetWaiter, 16),
		pollDoneCh:       make(chan struct{}, 8),
		pollPostStartCh:  make(chan chan bool, 8),
		pollPostResetCh:  make(chan struct{}, 8),
		pollPostDataCh:   make(chan pollPostDataReq, 8),
		pollPacketCh:     make(chan wsInboundPacket, 64),
		attachWSCh:       make(chan sockAttachUpgradeReq, 4),
		wsClosedCh:       make(chan wsClosedEvent, 8),
		wsWritableCh:     make(chan *wsTransport, 16),
		startHeartbeatCh: make(chan startHeartbeatEvent, 2),
		writeBufReqCh:    make(chan chan []Packet, 4),
		flushInitWSCh:    make(chan sockFlushInitWSReq, 2),
		loopExited:       make(chan struct{}),
	}
	s.dispatchCond = sync.NewCond(&s.dispatchMu)
	s.readyState.Store(int32(StateOpen))
	if tr != nil && tr.Name() == TransportWebSocket {
		s.upgraded = true
		s.upgradedAt.Store(true)
		s.writable.Store(true)
	} else {
		s.writable.Store(false)
	}
	go s.dispatchLoop()
	// Add to server WaitGroup under s.mu before launching s.run() to avoid WaitGroup/Wait race.
	if s.server != nil {
		if !s.server.addWG() {
			s.readyState.Store(int32(StateClosed))
			s.writable.Store(false)
			cancel()
			if tr != nil {
				_ = tr.Close(true)
			}
			s.closeDispatchQueue()
			<-s.loopExited
			return s
		}
	}
	go s.run()
	return s
}

func (s *Socket) startHeartbeat() {
	select {
	case s.startHeartbeatCh <- startHeartbeatEvent{}:
	case <-s.ctx.Done():
	}
}

func (s *Socket) flushInitialWS() error {
	errCh := make(chan error, 1)
	select {
	case s.flushInitWSCh <- sockFlushInitWSReq{err: errCh}:
	case <-s.ctx.Done():
		return ErrClosed
	}
	select {
	case err := <-errCh:
		return err
	case <-s.ctx.Done():
		return ErrClosed
	}
}

func cloneRequestSnapshot(r *http.Request) *http.Request {
	if r == nil {
		return nil
	}
	var clonedURL *url.URL
	if r.URL != nil {
		u := *r.URL
		clonedURL = &u
	}
	return &http.Request{
		Method:     r.Method,
		URL:        clonedURL,
		Proto:      r.Proto,
		Header:     r.Header.Clone(),
		Host:       r.Host,
		RemoteAddr: r.RemoteAddr,
		TLS:        r.TLS,
	}
}

func extractRemoteAddr(r *http.Request) string {
	if r == nil {
		return ""
	}
	return r.RemoteAddr
}

// ID returns the unique Engine.IO session identifier (sid).
func (s *Socket) ID() string { return s.id }

// Server returns the owning Engine.IO server.
func (s *Socket) Server() *Server { return s.server }

// RemoteAddr returns the remote network address (host:port) from the handshake request.
func (s *Socket) RemoteAddr() string { return s.remoteAddr }

// RemoteIP returns the bare IP address extracted from RemoteAddr without port.
func (s *Socket) RemoteIP() string {
	if s.remoteAddr == "" {
		return ""
	}
	host, _, err := net.SplitHostPort(s.remoteAddr)
	if err != nil {
		return s.remoteAddr
	}
	return host
}

// InitialRequest returns an immutable snapshot of the HTTP handshake request.
func (s *Socket) InitialRequest() *http.Request { return s.initialReq }

// Transport returns the currently active transport.
func (s *Socket) Transport() Transport {
	s.transMu.RLock()
	tr := s.activeTr
	s.transMu.RUnlock()
	return tr
}

// ReadyState returns the current lifecycle state of the session.
func (s *Socket) ReadyState() ReadyState { return ReadyState(s.readyState.Load()) }

// IsUpgraded reports whether the transport has upgraded from polling to WebSocket.
func (s *Socket) IsUpgraded() bool { return s.upgradedAt.Load() }

func (s *Socket) closedWriteBufSnapshotLocked() []Packet {
	s.closedWriteBufM.RLock()
	defer s.closedWriteBufM.RUnlock()
	if len(s.closedWriteBuf) == 0 {
		return nil
	}
	out := make([]Packet, len(s.closedWriteBuf))
	for i, p := range s.closedWriteBuf {
		cp := make([]byte, len(p.Data))
		copy(cp, p.Data)
		out[i] = Packet{Type: p.Type, Data: cp, IsBinary: p.IsBinary}
	}
	return out
}

// WriteBuffer returns a snapshot copy of currently buffered outgoing packets.
// Buffered packets remain readable inside OnClose callbacks.
func (s *Socket) WriteBuffer() []Packet {
	if s.ReadyState() == StateClosed {
		return s.closedWriteBufSnapshotLocked()
	}
	resp := make(chan []Packet, 1)
	select {
	case s.writeBufReqCh <- resp:
	case <-s.ctx.Done():
		if s.ReadyState() == StateClosed {
			return s.closedWriteBufSnapshotLocked()
		}
		return nil
	}
	select {
	case pkts := <-resp:
		return pkts
	case <-s.ctx.Done():
		if s.ReadyState() == StateClosed {
			return s.closedWriteBufSnapshotLocked()
		}
		return nil
	}
}

// Context is cancelled when the Engine.IO session closes.
func (s *Socket) Context() context.Context { return s.ctx }

// Done returns a channel that is closed when the Engine.IO session closes.
func (s *Socket) Done() <-chan struct{} { return s.ctx.Done() }

// IsWritable reports whether the active transport can transmit immediately without buffering.
func (s *Socket) IsWritable() bool { return s.writable.Load() }

// OnMessage registers a handler invoked for each incoming Engine.IO message packet.
func (s *Socket) OnMessage(fn func(Message)) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onMessageFns = append(s.onMessageFns, fn)
	s.cbMu.Unlock()
}

// OnUpgrade registers a handler invoked when the transport upgrade completes.
func (s *Socket) OnUpgrade(fn func(Transport)) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onUpgradeFns = append(s.onUpgradeFns, fn)
	s.cbMu.Unlock()
}

// OnUpgrading registers a handler invoked when a transport upgrade begins (on 2probe).
func (s *Socket) OnUpgrading(fn func(Transport)) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onUpgradingFns = append(s.onUpgradingFns, fn)
	s.cbMu.Unlock()
}

// OnHeartbeat registers a handler invoked whenever a client pong is received.
func (s *Socket) OnHeartbeat(fn func()) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onHeartbeatFns = append(s.onHeartbeatFns, fn)
	s.cbMu.Unlock()
}

// OnPacket registers a handler invoked whenever any incoming packet is received.
func (s *Socket) OnPacket(fn func(Packet)) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onPacketFns = append(s.onPacketFns, fn)
	s.cbMu.Unlock()
}

// OnPacketCreate registers a handler invoked whenever an outgoing packet is created.
func (s *Socket) OnPacketCreate(fn func(Packet)) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onPacketCreateFns = append(s.onPacketCreateFns, fn)
	s.cbMu.Unlock()
}

// OnFlush registers a handler invoked when buffered packets are flushed to the transport.
func (s *Socket) OnFlush(fn func([]Packet)) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onFlushFns = append(s.onFlushFns, fn)
	s.cbMu.Unlock()
}

// OnDrain registers a handler invoked when the active transport finishes draining queued writes.
func (s *Socket) OnDrain(fn func()) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onDrainFns = append(s.onDrainFns, fn)
	s.cbMu.Unlock()
}

// OnClose registers a handler invoked once when the Engine.IO session closes.
func (s *Socket) OnClose(fn func(reason CloseReason, err error)) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onCloseFns = append(s.onCloseFns, fn)
	s.cbMu.Unlock()
}

// OnOpen registers a handler invoked once when the Engine.IO session opens (immediately after handshake).
func (s *Socket) OnOpen(fn func()) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onOpenFns = append(s.onOpenFns, fn)
	s.cbMu.Unlock()
}

// OnError registers a handler invoked when a transport, protocol, or parse error occurs on this session.
func (s *Socket) OnError(fn func(err error)) {
	if fn == nil {
		return
	}
	s.cbMu.Lock()
	s.onErrorFns = append(s.onErrorFns, fn)
	s.cbMu.Unlock()
}

// Protocol returns the Engine.IO protocol version negotiated for this session (4).
func (s *Socket) Protocol() int { return ProtocolVersion }

// Send transmits a UTF-8 text message packet (wire '4').
func (s *Socket) Send(data []byte) error {
	cp := make([]byte, len(data))
	copy(cp, data)
	return s.SendMessage(Message{Data: cp, IsBinary: false})
}

// Write is an alias for Send.
func (s *Socket) Write(data []byte) error {
	return s.Send(data)
}

// SendText transmits a UTF-8 string message packet (wire '4').
func (s *Socket) SendText(text string) error {
	return s.SendMessage(Message{Data: []byte(text), IsBinary: false})
}

// SendBinary transmits a binary message packet (raw WS binary frame or b<base64> on polling / b64=1 WS).
func (s *Socket) SendBinary(data []byte) error {
	return s.SendMessage(Message{Data: data, IsBinary: true})
}

// SendMessage transmits a text or binary Engine.IO message packet.
func (s *Socket) SendMessage(msg Message, opts ...SendOptions) error {
	var opt SendOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	data := make([]byte, len(msg.Data))
	copy(data, msg.Data)
	pkt := Packet{
		Type:     PacketMessage,
		Data:     data,
		IsBinary: msg.IsBinary,
	}
	return s.SendPacket(pkt, opt)
}

// SendPacket transmits a raw Engine.IO packet with optional per-message Compress and OnSent callbacks.
func (s *Socket) SendPacket(pkt Packet, opts ...SendOptions) error {
	var opt SendOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	cp := pkt
	if pkt.Data != nil {
		cp.Data = make([]byte, len(pkt.Data))
		copy(cp.Data, pkt.Data)
	}
	resp := make(chan error, 1)
	req := sockSendReq{pkt: cp, opts: opt, err: resp}
	select {
	case s.sendCh <- req:
	case <-s.ctx.Done():
		return ErrClosed
	}
	select {
	case err := <-resp:
		return err
	default:
		select {
		case err := <-resp:
			return err
		case <-s.ctx.Done():
			select {
			case err := <-resp:
				return err
			default:
				return ErrClosed
			}
		}
	}
}

// Close gracefully closes the Engine.IO session.
func (s *Socket) Close() error {
	return s.Disconnect(false)
}

// Disconnect closes the Engine.IO session. If discard is true, buffered or pending
// close packets are discarded immediately.
func (s *Socket) Disconnect(discard bool) error {
	return s.disconnectWithReason(CloseReasonForcedClose, discard, nil)
}

// DisconnectWithReason closes the Engine.IO session with an explicit CloseReason and optional error.
func (s *Socket) DisconnectWithReason(reason CloseReason, discard bool, errVal error) error {
	return s.disconnectWithReason(reason, discard, errVal)
}

func (s *Socket) disconnectWithReason(reason CloseReason, discard bool, errVal error) error {
	resp := make(chan error, 1)
	req := sockCloseReq{discard: discard, reason: reason, errVal: errVal, err: resp}
	select {
	case s.closeCh <- req:
	case <-s.ctx.Done():
		return nil
	}
	select {
	case err := <-resp:
		return err
	default:
		select {
		case err := <-resp:
			return err
		case <-s.ctx.Done():
			select {
			case err := <-resp:
				return err
			default:
				return nil
			}
		}
	}
}

func (s *Socket) enqueueDispatch(ev dispatchEvent) {
	s.dispatchMu.Lock()
	if s.dispatchDone {
		s.dispatchMu.Unlock()
		return
	}
	s.dispatchQueue = append(s.dispatchQueue, ev)
	s.dispatchCond.Signal()
	s.dispatchMu.Unlock()
}

func (s *Socket) closeDispatchQueue() {
	s.dispatchMu.Lock()
	s.dispatchDone = true
	s.dispatchCond.Signal()
	s.dispatchMu.Unlock()
}

func (s *Socket) dispatchLoop() {
	for {
		s.dispatchMu.Lock()
		for len(s.dispatchQueue) == 0 && !s.dispatchDone {
			s.dispatchCond.Wait()
		}
		if len(s.dispatchQueue) == 0 && s.dispatchDone {
			s.dispatchMu.Unlock()
			close(s.loopExited)
			return
		}
		ev := s.dispatchQueue[0]
		s.dispatchQueue[0] = dispatchEvent{}
		s.dispatchQueue = s.dispatchQueue[1:]
		s.dispatchMu.Unlock()

		switch ev.kind {
		case dispatchMessage:
			s.cbMu.RLock()
			fns := append([]func(Message){}, s.onMessageFns...)
			s.cbMu.RUnlock()
			for _, fn := range fns {
				fn(ev.msg)
			}
		case dispatchUpgrade:
			s.cbMu.RLock()
			fns := append([]func(Transport){}, s.onUpgradeFns...)
			s.cbMu.RUnlock()
			for _, fn := range fns {
				fn(ev.transport)
			}
		case dispatchUpgrading:
			s.cbMu.RLock()
			fns := append([]func(Transport){}, s.onUpgradingFns...)
			s.cbMu.RUnlock()
			for _, fn := range fns {
				fn(ev.transport)
			}
		case dispatchHeartbeat:
			s.cbMu.RLock()
			fns := append([]func(){}, s.onHeartbeatFns...)
			s.cbMu.RUnlock()
			for _, fn := range fns {
				fn()
			}
		case dispatchPacket:
			s.cbMu.RLock()
			fns := append([]func(Packet){}, s.onPacketFns...)
			s.cbMu.RUnlock()
			for _, fn := range fns {
				fn(ev.pkt)
			}
		case dispatchPacketCreate:
			s.cbMu.RLock()
			fns := append([]func(Packet){}, s.onPacketCreateFns...)
			s.cbMu.RUnlock()
			for _, fn := range fns {
				fn(ev.pkt)
			}
		case dispatchFlush:
			s.cbMu.RLock()
			sockFns := append([]func([]Packet){}, s.onFlushFns...)
			s.cbMu.RUnlock()
			for _, fn := range sockFns {
				fn(ev.packets)
			}
			if s.server != nil {
				s.server.fireFlush(s, ev.packets)
			}
		case dispatchDrain:
			s.cbMu.RLock()
			sockFns := append([]func(){}, s.onDrainFns...)
			s.cbMu.RUnlock()
			for _, fn := range sockFns {
				fn()
			}
			if s.server != nil {
				s.server.fireDrain(s)
			}
		case dispatchOpen:
			s.cbMu.RLock()
			fns := append([]func(){}, s.onOpenFns...)
			s.cbMu.RUnlock()
			for _, fn := range fns {
				fn()
			}
		case dispatchError:
			s.cbMu.RLock()
			fns := append([]func(error){}, s.onErrorFns...)
			s.cbMu.RUnlock()
			for _, fn := range fns {
				fn(ev.err)
			}
		case dispatchClose:
			s.cbMu.RLock()
			fns := append([]func(CloseReason, error){}, s.onCloseFns...)
			s.cbMu.RUnlock()
			for _, fn := range fns {
				fn(ev.reason, ev.err)
			}
		case dispatchPostBatch:
			s.cbMu.RLock()
			msgFns := append([]func(Message){}, s.onMessageFns...)
			pktFns := append([]func(Packet){}, s.onPacketFns...)
			hbFns := append([]func(){}, s.onHeartbeatFns...)
			s.cbMu.RUnlock()
			for _, pkt := range ev.packets {
				for _, pf := range pktFns {
					pf(pkt)
				}
				switch pkt.Type {
				case PacketMessage:
					data := make([]byte, len(pkt.Data))
					copy(data, pkt.Data)
					msg := Message{Data: data, IsBinary: pkt.IsBinary}
					for _, fn := range msgFns {
						fn(msg)
					}
				case PacketPong:
					for _, fn := range hbFns {
						fn()
					}
				}
			}
			if ev.done != nil {
				close(ev.done)
			}
		}
	}
}

func (s *Socket) run() {
	if s.server != nil {
		defer s.server.wg.Done()
	}
	defer func() {
		s.stopTimers()
		s.closeDispatchQueue()
		<-s.loopExited
	}()

	var pingIntervalC <-chan time.Time
	var pingTimeoutC <-chan time.Time
	var upgradeTimeoutC <-chan time.Time
	var closeTimeoutC <-chan time.Time

	for {
		if s.pingIntervalTimer != nil {
			pingIntervalC = s.pingIntervalTimer.C
		} else {
			pingIntervalC = nil
		}
		if s.pingTimeoutTimer != nil {
			pingTimeoutC = s.pingTimeoutTimer.C
		} else {
			pingTimeoutC = nil
		}
		if s.upgradeTimeoutTimer != nil {
			upgradeTimeoutC = s.upgradeTimeoutTimer.C
		} else {
			upgradeTimeoutC = nil
		}
		if s.closeTimeoutTimer != nil {
			closeTimeoutC = s.closeTimeoutTimer.C
		} else {
			closeTimeoutC = nil
		}

		select {
		case req := <-s.sendCh:
			req.err <- s.handleSendLocked(req)

		case req := <-s.closeCh:
			req.err <- s.handleCloseLocked(req.discard, req.reason, req.errVal)
			if s.ReadyState() == StateClosed {
				return
			}

		case req := <-s.pollGetCh:
			s.handlePollGetLocked(req)

		case waiter := <-s.pollAbortCh:
			if s.activePoll == waiter {
				s.activePoll = nil
			}
			if !s.pollingDiscarded && !s.upgraded {
				s.finishCloseLocked(CloseReasonTransportError, errors.New("poll connection closed prematurely"))
				return
			}

		case <-s.pollDoneCh:
			wasInitial := s.pollFlushing && !s.pollInitialDone
			s.pollFlushing = false
			if wasInitial {
				s.pollInitialDone = true
			}
			s.updateWritableLocked()
			if s.ReadyState() == StateClosed {
				return
			}
			if s.activePoll != nil {
				if s.closingPending {
					waiter := s.activePoll
					s.activePoll = nil
					s.pendingClose = false
					s.closingPending = false
					batch, sentFns := s.drainWriteBufferWithCloseLocked()
					if s.deliverPollBatchLocked(waiter, batch, false, false, sentFns) {
						s.closeAfterFlush = true
					} else {
						s.closeAfterFlush = false
						s.finishCloseLocked(s.closeReason, s.closeErr)
						return
					}
				} else {
					s.tryFlushPollLocked()
				}
			} else if s.closeAfterFlush {
				s.pendingClose = false
				s.closingPending = false
				s.closeAfterFlush = false
				s.finishCloseLocked(s.closeReason, s.closeErr)
				return
			}

		case req := <-s.flushInitWSCh:
			req.err <- s.handleFlushInitWSLocked()

		case <-s.pollPostResetCh:
			s.activePost = false

		case respCh := <-s.pollPostStartCh:
			if s.ReadyState() == StateClosed || s.pollingDiscarded || s.upgraded || s.Transport().Name() != TransportPolling {
				respCh <- false
				continue
			}
			if s.activePost {
				respCh <- false
				if s.activePoll != nil {
					w := s.activePoll
					s.activePoll = nil
					s.deliverPollBatchLocked(w, []Packet{TextPacket(PacketClose, "")}, false, false, nil)
				}
				s.finishCloseLocked(CloseReasonTransportError, errors.New("data request overlap from client"))
				return
			}
			s.activePost = true
			respCh <- true

		case req := <-s.pollPostDataCh:
			if s.ReadyState() == StateClosed || s.pollingDiscarded || s.upgraded {
				s.activePost = false
				req.resp <- ErrClosed
				continue
			}
			s.activePost = false
			s.processIncomingPacketsLocked(req.packets, req.resp)
			if s.ReadyState() == StateClosed {
				return
			}

		case in := <-s.pollPacketCh:
			s.handleWSPacketLocked(in)
			if s.ReadyState() == StateClosed {
				return
			}

		case wc := <-s.wsClosedCh:
			if wc.fromUpgrade {
				if s.upgradeWS == wc.ws {
					s.cleanupUpgradeLocked()
				}
			} else if s.upgraded && s.Transport() == wc.ws {
				reason, closeErr := classifyWSCloseErr(wc.err)
				s.finishCloseLocked(reason, closeErr)
				return
			}

		case ws := <-s.wsWritableCh:
			if s.upgraded && s.Transport() == ws && s.ReadyState() == StateOpen {
				s.writable.Store(ws.isWritable())
			}

		case req := <-s.attachWSCh:
			if s.ReadyState() != StateOpen || s.upgrading || s.upgraded || s.Transport().Name() != TransportPolling {
				req.resp <- false
				continue
			}
			s.upgrading = true
			s.upgradeWS = req.ws
			req.resp <- true
			if s.rc.cfg.UpgradeTimeout >= 0 {
				s.upgradeTimeoutTimer = time.NewTimer(s.rc.cfg.UpgradeTimeout)
			}

		case <-s.startHeartbeatCh:
			if !s.heartbeatStarted && s.ReadyState() == StateOpen {
				s.heartbeatStarted = true
				// Match official Engine.IO v4 (socket.ts:155): arm ONLY pingIntervalTimer on open;
				// pingTimeoutTimer is started once the first ping ("2") packet is actually sent.
				if s.rc.cfg.PingInterval >= 0 {
					if s.pingIntervalTimer != nil {
						stopTimer(s.pingIntervalTimer)
					}
					s.pingIntervalTimer = time.NewTimer(s.rc.cfg.PingInterval)
				}
			}

		case respCh := <-s.writeBufReqCh:
			pkts := make([]Packet, len(s.writeBuffer))
			for i, e := range s.writeBuffer {
				cp := make([]byte, len(e.pkt.Data))
				copy(cp, e.pkt.Data)
				pkts[i] = Packet{Type: e.pkt.Type, Data: cp, IsBinary: e.pkt.IsBinary}
			}
			respCh <- pkts

		case <-pingIntervalC:
			s.pingIntervalTimer = nil
			if s.ReadyState() != StateOpen {
				continue
			}
			s.awaitingPong = true
			s.hasRefreshedPingTimeout = false
			s.writePacketLocked(TextPacket(PacketPing, ""), true, nil)
			if s.ReadyState() == StateClosed {
				return
			}
			if s.rc.cfg.PingTimeout > 0 && s.ReadyState() == StateOpen {
				if s.pingTimeoutTimer != nil {
					stopTimer(s.pingTimeoutTimer)
				}
				s.pingTimeoutTimer = time.NewTimer(s.rc.cfg.PingTimeout)
				s.pingDeadline = time.Now().Add(s.rc.cfg.PingTimeout)
			}

		case <-pingTimeoutC:
			s.pingTimeoutTimer = nil
			s.pingDeadline = time.Time{}
			if s.ReadyState() != StateOpen {
				continue
			}
			if s.activePoll != nil {
				w := s.activePoll
				s.activePoll = nil
				s.deliverPollBatchLocked(w, []Packet{TextPacket(PacketClose, "")}, false, false, nil)
			}
			s.finishCloseLocked(CloseReasonPingTimeout, nil)
			return

		case <-upgradeTimeoutC:
			s.upgradeTimeoutTimer = nil
			s.cleanupUpgradeLocked()

		case <-closeTimeoutC:
			s.closeTimeoutTimer = nil
			s.finishCloseLocked(s.closeReason, s.closeErr)
			return
		}
	}
}

func (s *Socket) handleSendLocked(req sockSendReq) error {
	if s.ReadyState() == StateClosing || s.ReadyState() == StateClosed || s.closingPending {
		return ErrClosed
	}
	compress := true
	if req.opts.Compress != nil {
		compress = *req.opts.Compress
	}
	s.writePacketLocked(req.pkt, compress, req.opts.OnSent)
	return nil
}

func (s *Socket) handleFlushInitWSLocked() error {
	if s.ReadyState() == StateClosed {
		return ErrClosed
	}
	s.initialWSPending = false
	if len(s.writeBuffer) == 0 {
		return nil
	}
	entries := s.writeBuffer
	s.writeBuffer = nil
	pkts := make([]Packet, len(entries))
	var sentFns []func(Transport)
	for i, e := range entries {
		pkts[i] = e.pkt
		s.enqueueDispatch(dispatchEvent{kind: dispatchPacketCreate, pkt: e.pkt})
		if e.onSent != nil {
			sentFns = append(sentFns, e.onSent)
		}
	}
	tr := s.Transport()
	if ws, ok := tr.(*wsTransport); ok {
		var onLast func(Transport)
		if len(sentFns) > 0 {
			onLast = func(t Transport) {
				for _, fn := range sentFns {
					fn(t)
				}
			}
		}
		s.enqueueDispatch(dispatchEvent{kind: dispatchFlush, packets: append([]Packet(nil), pkts...)})
		sentCb := func(t Transport) {
			if onLast != nil {
				onLast(t)
			}
			s.enqueueDispatch(dispatchEvent{kind: dispatchDrain})
		}
		if err := ws.SendWithCallback(pkts, sentCb); err != nil {
			return err
		}
		return nil
	}
	if tr == nil {
		return ErrClosed
	}
	if err := tr.Send(pkts); err != nil {
		return err
	}
	for _, fn := range sentFns {
		fn(tr)
	}
	s.enqueueDispatch(dispatchEvent{kind: dispatchFlush, packets: append([]Packet(nil), pkts...)})
	s.enqueueDispatch(dispatchEvent{kind: dispatchDrain})
	return nil
}

func (s *Socket) resetActivePost() {
	select {
	case s.pollPostResetCh <- struct{}{}:
	default:
	}
}

func (s *Socket) setActivePostBodyCancel(fn func()) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	var closeOnce sync.Once
	closeCh := func() {
		closeOnce.Do(func() {
			close(ch)
		})
	}
	s.postCancelMu.Lock()
	s.postCancel = func() {
		if fn != nil {
			fn()
		}
		closeCh()
	}
	s.postCancelMu.Unlock()
	return ch, func() {
		s.postCancelMu.Lock()
		s.postCancel = nil
		s.postCancelMu.Unlock()
		closeCh()
	}
}

func (s *Socket) abortActivePostBody() {
	s.postCancelMu.Lock()
	fn := s.postCancel
	s.postCancel = nil
	s.postCancelMu.Unlock()
	if fn != nil {
		fn()
	}
}

func (s *Socket) handleCloseLocked(discard bool, reason CloseReason, errVal error) error {
	if s.ReadyState() == StateClosed {
		return nil
	}
	if discard {
		s.closeDiscard = true
		s.finishCloseLocked(reason, errVal)
		return nil
	}
	if s.ReadyState() == StateClosing || s.closingPending {
		return nil
	}
	s.readyState.Store(int32(StateClosing))
	s.closeReason = reason
	s.closeErr = errVal
	s.closeDiscard = discard

	if s.upgraded {
		wasInitWS := s.initialWSPending
		s.initialWSPending = false
		if len(s.writeBuffer) > 0 {
			entries := s.writeBuffer
			s.writeBuffer = nil
			pkts := make([]Packet, len(entries))
			var sentFns []func(Transport)
			for i, e := range entries {
				pkts[i] = e.pkt
				if wasInitWS {
					s.enqueueDispatch(dispatchEvent{kind: dispatchPacketCreate, pkt: e.pkt})
				}
				if e.onSent != nil {
					sentFns = append(sentFns, e.onSent)
				}
			}
			tr := s.Transport()
			if ws, ok := tr.(*wsTransport); ok {
				var onLast func(Transport)
				if len(sentFns) > 0 {
					onLast = func(t Transport) {
						for _, fn := range sentFns {
							fn(t)
						}
					}
				}
				_ = ws.SendWithCallback(pkts, onLast)
			} else {
				_ = tr.Send(pkts)
				for _, fn := range sentFns {
					fn(tr)
				}
			}
		}
		s.finishCloseLocked(reason, errVal)
		return nil
	}

	if s.activePoll != nil && !s.pollFlushing {
		waiter := s.activePoll
		s.activePoll = nil
		batch, sentFns := s.drainWriteBufferWithCloseLocked()
		s.deliverPollBatchLocked(waiter, batch, false, false, sentFns)
		s.finishCloseLocked(reason, errVal)
		return nil
	}

	s.closingPending = true
	s.pendingClose = true
	s.closeTimeoutTimer = time.NewTimer(30 * time.Second)
	return nil
}

func (s *Socket) drainWriteBufferWithCloseLocked() ([]Packet, []func(Transport)) {
	batch := make([]Packet, 0, len(s.writeBuffer)+1)
	var sentFns []func(Transport)
	hasClose := false
	for _, e := range s.writeBuffer {
		batch = append(batch, e.pkt)
		if e.pkt.Type == PacketClose {
			hasClose = true
		}
		if e.onSent != nil {
			sentFns = append(sentFns, e.onSent)
		}
	}
	if !hasClose {
		batch = append(batch, TextPacket(PacketClose, ""))
	}
	s.writeBuffer = nil
	return batch, sentFns
}

func classifyWSCloseErr(err error) (CloseReason, error) {
	if err == nil || isTransportDisconnectErr(err) {
		return CloseReasonTransportClose, nil
	}
	if errors.Is(err, ErrInvalidPacket) {
		return CloseReasonParseError, err
	}
	return CloseReasonTransportError, err
}

func (s *Socket) handlePollGetLocked(req pollGetWaiter) {
	if s.awaitingPong && !s.pingDeadline.IsZero() && !time.Now().Before(s.pingDeadline) {
		req.respCh <- pollGetResp{err: NewProtocolError(ErrCodeUnknownSID, "")}
		s.finishCloseLocked(CloseReasonPingTimeout, nil)
		return
	}
	if s.ReadyState() == StateClosed || s.pollingDiscarded || s.upgraded || s.Transport().Name() != TransportPolling {
		req.respCh <- pollGetResp{err: ErrTransportClosed}
		return
	}
	if s.activePoll != nil || s.pollFlushing {
		if s.activePoll != nil {
			first := s.activePoll
			s.activePoll = nil
			s.deliverPollBatchLocked(first, []Packet{TextPacket(PacketClose, "")}, false, false, nil)
		}
		req.respCh <- pollGetResp{err: NewProtocolError(ErrCodeBadRequest, "overlap from client")}
		s.finishCloseLocked(CloseReasonTransportError, errors.New("overlap from client"))
		return
	}
	s.activePoll = &req
	s.updateWritableLocked()
	if s.closingPending {
		if !s.pollFlushing {
			waiter := s.activePoll
			s.activePoll = nil
			batch, sentFns := s.drainWriteBufferWithCloseLocked()
			s.closingPending = false
			s.pendingClose = false
			if s.deliverPollBatchLocked(waiter, batch, false, false, sentFns) {
				s.closeAfterFlush = true
			} else {
				s.closeAfterFlush = false
				s.finishCloseLocked(s.closeReason, s.closeErr)
			}
		}
		return
	}
	s.tryFlushPollLocked()
}

func (s *Socket) tryFlushPollLocked() {
	if s.activePoll == nil || s.pollFlushing || s.pollingDiscarded || s.upgraded {
		return
	}
	if s.pendingNoop {
		s.pendingNoop = false
		waiter := s.activePoll
		s.activePoll = nil
		s.deliverPollBatchLocked(waiter, []Packet{TextPacket(PacketNoop, "")}, false, false, nil)
		s.updateWritableLocked()
		return
	}
	if len(s.writeBuffer) > 0 {
		waiter := s.activePoll
		s.activePoll = nil
		entries := s.writeBuffer
		s.writeBuffer = nil

		pkts := make([]Packet, len(entries))
		anyCompress := false
		var sentFns []func(Transport)
		for i, e := range entries {
			pkts[i] = e.pkt
			if e.compress {
				anyCompress = true
			}
			if e.onSent != nil {
				sentFns = append(sentFns, e.onSent)
			}
		}
		wasInitial := !s.pollInitialDone
		s.deliverPollBatchLocked(waiter, pkts, anyCompress, wasInitial, sentFns)
		s.updateWritableLocked()
		return
	}
	s.updateWritableLocked()
}

func (s *Socket) deliverPollBatchLocked(waiter *pollGetWaiter, batch []Packet, compressAllowed bool, wasInitial bool, sentFns []func(Transport)) bool {
	encoded, err := EncodePayload(batch)
	if err != nil {
		waiter.respCh <- pollGetResp{err: err}
		return false
	}
	s.pollFlushing = true
	s.enqueueDispatch(dispatchEvent{kind: dispatchFlush, packets: append([]Packet(nil), batch...)})
	waiter.respCh <- pollGetResp{
		data:            encoded,
		compressAllowed: compressAllowed && waiter.compressCapable,
		wasInitial:      wasInitial,
		sentFns:         sentFns,
	}
	return true
}

// firePollPostWriteHooks runs OnSent callbacks and queues dispatchDrain after the HTTP
// long-polling response bytes have been written, matching official engine.io polling.ts:269-272.
func (s *Socket) firePollPostWriteHooks(sentFns []func(Transport), emitDrain bool) {
	tr := s.Transport()
	if len(sentFns) > 0 {
		go func() {
			for _, fn := range sentFns {
				fn(tr)
			}
		}()
	}
	if emitDrain {
		s.enqueueDispatch(dispatchEvent{kind: dispatchDrain})
	}
}

func (s *Socket) writePacketLocked(pkt Packet, compress bool, onSent func(Transport)) {
	if s.ReadyState() == StateClosed {
		return
	}
	// When initialWSPending is true, handleFlushInitWSLocked already emits dispatchPacketCreate once per packet.
	if !s.initialWSPending {
		s.enqueueDispatch(dispatchEvent{kind: dispatchPacketCreate, pkt: pkt})
	}

	if s.upgraded && !s.initialWSPending {
		tr := s.Transport()
		if ws, ok := tr.(*wsTransport); ok {
			var sentCb func(Transport)
			if onSent != nil {
				sentCb = func(t Transport) {
					onSent(t)
					s.enqueueDispatch(dispatchEvent{kind: dispatchDrain})
				}
			} else {
				sentCb = func(t Transport) {
					s.enqueueDispatch(dispatchEvent{kind: dispatchDrain})
				}
			}
			s.enqueueDispatch(dispatchEvent{kind: dispatchFlush, packets: []Packet{pkt}})
			if err := ws.SendWithCallback([]Packet{pkt}, sentCb); err != nil {
				s.finishCloseLocked(CloseReasonTransportError, err)
			}
		} else {
			if err := tr.Send([]Packet{pkt}); err != nil {
				s.finishCloseLocked(CloseReasonTransportError, err)
			} else if onSent != nil {
				onSent(tr)
			}
		}
		s.updateWritableLocked()
		return
	}

	s.writeBuffer = append(s.writeBuffer, writeBufferEntry{
		pkt:            pkt,
		compress:       compress,
		onSent:         onSent,
		createdEmitted: true,
	})
	if s.activePoll != nil && !s.pollFlushing {
		s.tryFlushPollLocked()
	}
	s.updateWritableLocked()
}

func (s *Socket) updateWritableLocked() {
	if s.ReadyState() != StateOpen {
		s.writable.Store(false)
		return
	}
	if s.upgraded {
		if ws, ok := s.Transport().(*wsTransport); ok {
			s.writable.Store(ws.isWritable())
			return
		}
		s.writable.Store(false)
		return
	}
	s.writable.Store(s.activePoll != nil && !s.pollFlushing)
}

func (s *Socket) processIncomingPacketsLocked(packets []Packet, postResp chan error) {
	if s.ReadyState() != StateOpen {
		if postResp != nil {
			postResp <- ErrClosed
		}
		return
	}
	var orderedPkts []Packet // PacketMessage and PacketPong in exact wire order
	var closeReceived bool
	var invalidErr error
	var invalidReason CloseReason

	flushPrecedingMessages := func(notifyPostResp bool) bool {
		if len(orderedPkts) == 0 {
			if notifyPostResp && postResp != nil {
				postResp <- nil
			}
			return s.ReadyState() != StateClosed
		}
		if postResp != nil {
			doneCh := make(chan struct{})
			s.enqueueDispatch(dispatchEvent{
				kind:    dispatchPostBatch,
				packets: orderedPkts,
				done:    doneCh,
			})
			if notifyPostResp {
				s.waitForDispatchBatchLocked(doneCh, postResp)
				return false // postResp already answered
			}
			// Wait for preceding valid messages to dispatch before closing on invalid packet.
			s.waitForDispatchDoneNoReply(doneCh)
			return s.ReadyState() != StateClosed
		}
		for _, pkt := range orderedPkts {
			if pkt.Type == PacketPong {
				s.enqueueDispatch(dispatchEvent{kind: dispatchHeartbeat})
			} else {
				data := make([]byte, len(pkt.Data))
				copy(data, pkt.Data)
				s.enqueueDispatch(dispatchEvent{
					kind: dispatchMessage,
					msg:  Message{Data: data, IsBinary: pkt.IsBinary},
				})
			}
		}
		return s.ReadyState() != StateClosed
	}

	for _, pkt := range packets {
		s.enqueueDispatch(dispatchEvent{kind: dispatchPacket, pkt: pkt})

		if s.awaitingPong && !s.hasRefreshedPingTimeout && s.pingTimeoutTimer != nil {
			s.hasRefreshedPingTimeout = true
			s.pingTimeoutTimer.Reset(s.rc.cfg.PingTimeout)
			s.pingDeadline = time.Now().Add(s.rc.cfg.PingTimeout)
		}

		switch pkt.Type {
		case PacketClose:
			closeReceived = true
		case PacketPong:
			if s.pingTimeoutTimer != nil {
				stopTimer(s.pingTimeoutTimer)
				s.pingTimeoutTimer = nil
			}
			s.awaitingPong = false
			s.hasRefreshedPingTimeout = false
			s.pingDeadline = time.Time{}
			s.pingDeadline = time.Time{}
			if s.rc.cfg.PingInterval >= 0 {
				if s.pingIntervalTimer == nil {
					s.pingIntervalTimer = time.NewTimer(s.rc.cfg.PingInterval)
				} else {
					s.pingIntervalTimer.Reset(s.rc.cfg.PingInterval)
				}
			}
			orderedPkts = append(orderedPkts, pkt)
		case PacketPing:
			invalidReason = CloseReasonTransportError
			invalidErr = errors.New("invalid heartbeat direction")
		case PacketMessage:
			orderedPkts = append(orderedPkts, pkt)
		case PacketOpen, PacketNoop, PacketUpgrade:
			// Official Engine.IO silently ignores client-sent open/noop/upgrade packets.
			continue
		default:
			invalidReason = CloseReasonParseError
			invalidErr = ErrInvalidPacket
		}

		if invalidErr != nil || closeReceived {
			break
		}
	}

	if invalidErr != nil {
		flushPrecedingMessages(false)
		if postResp != nil {
			postResp <- ErrInvalidPacket
		}
		if invalidReason == CloseReasonTransportError && invalidErr.Error() == "invalid heartbeat direction" {
			if s.activePoll != nil {
				w := s.activePoll
				s.activePoll = nil
				s.deliverPollBatchLocked(w, []Packet{TextPacket(PacketClose, "")}, false, false, nil)
			}
		}
		s.finishCloseLocked(invalidReason, invalidErr)
		return
	}

	if len(orderedPkts) > 0 {
		if !flushPrecedingMessages(postResp != nil) {
			return
		}
	} else if postResp != nil {
		postResp <- nil
	}

	if closeReceived {
		if s.activePoll != nil && !s.pollFlushing {
			w := s.activePoll
			s.activePoll = nil
			s.deliverPollBatchLocked(w, []Packet{TextPacket(PacketNoop, "")}, false, false, nil)
		}
		s.finishCloseLocked(CloseReasonTransportClose, nil)
	}
}

func (s *Socket) waitForDispatchDoneNoReply(doneCh <-chan struct{}) {
	for {
		var pingIntervalC <-chan time.Time
		var pingTimeoutC <-chan time.Time
		var upgradeTimeoutC <-chan time.Time
		var closeTimeoutC <-chan time.Time
		if s.pingIntervalTimer != nil {
			pingIntervalC = s.pingIntervalTimer.C
		}
		if s.pingTimeoutTimer != nil {
			pingTimeoutC = s.pingTimeoutTimer.C
		}
		if s.upgradeTimeoutTimer != nil {
			upgradeTimeoutC = s.upgradeTimeoutTimer.C
		}
		if s.closeTimeoutTimer != nil {
			closeTimeoutC = s.closeTimeoutTimer.C
		}
		select {
		case <-doneCh:
			return
		case req := <-s.sendCh:
			req.err <- s.handleSendLocked(req)
		case req := <-s.closeCh:
			req.err <- s.handleCloseLocked(req.discard, req.reason, req.errVal)
			if s.ReadyState() == StateClosed {
				return
			}
		case req := <-s.writeBufReqCh:
			pkts := make([]Packet, len(s.writeBuffer))
			for i, e := range s.writeBuffer {
				cp := make([]byte, len(e.pkt.Data))
				copy(cp, e.pkt.Data)
				pkts[i] = Packet{Type: e.pkt.Type, Data: cp, IsBinary: e.pkt.IsBinary}
			}
			req <- pkts
		case req := <-s.attachWSCh:
			if s.ReadyState() != StateOpen || s.upgrading || s.upgraded || s.Transport().Name() != TransportPolling {
				req.resp <- false
			} else {
				s.upgrading = true
				s.upgradeWS = req.ws
				req.resp <- true
				if s.rc.cfg.UpgradeTimeout >= 0 {
					s.upgradeTimeoutTimer = time.NewTimer(s.rc.cfg.UpgradeTimeout)
				}
			}
		case waiter := <-s.pollAbortCh:
			if s.activePoll == waiter {
				s.activePoll = nil
			}
		case <-s.pollDoneCh:
			wasInitial := s.pollFlushing && !s.pollInitialDone
			s.pollFlushing = false
			if wasInitial {
				s.pollInitialDone = true
			}
			s.updateWritableLocked()
			if s.closeAfterFlush && s.ReadyState() == StateOpen {
				s.pendingClose = false
				s.closingPending = false
				s.closeAfterFlush = false
				s.finishCloseLocked(s.closeReason, s.closeErr)
			}
		case in := <-s.pollPacketCh:
			s.handleWSPacketLocked(in)
			if s.ReadyState() == StateClosed {
				return
			}
		case wc := <-s.wsClosedCh:
			if wc.fromUpgrade {
				if s.upgradeWS == wc.ws {
					s.cleanupUpgradeLocked()
				}
			} else if s.upgraded && s.Transport() == wc.ws {
				reason, closeErr := classifyWSCloseErr(wc.err)
				s.finishCloseLocked(reason, closeErr)
				return
			}
		case ws := <-s.wsWritableCh:
			if s.upgraded && s.Transport() == ws && s.ReadyState() == StateOpen {
				s.writable.Store(ws.isWritable())
			}
		case <-pingIntervalC:
			s.pingIntervalTimer = nil
			if s.ReadyState() == StateOpen {
				s.awaitingPong = true
				s.hasRefreshedPingTimeout = false
				s.writePacketLocked(TextPacket(PacketPing, ""), true, nil)
			}
		case <-pingTimeoutC:
			s.pingTimeoutTimer = nil
			if s.ReadyState() == StateOpen {
				s.finishCloseLocked(CloseReasonPingTimeout, nil)
				return
			}
		case <-upgradeTimeoutC:
			s.upgradeTimeoutTimer = nil
			s.cleanupUpgradeLocked()
		case <-closeTimeoutC:
			s.closeTimeoutTimer = nil
			s.finishCloseLocked(s.closeReason, s.closeErr)
			return
		}
	}
}

// waitForDispatchBatchLocked lets s.run() continue servicing send/close/poll/timer events while
// waiting for dispatchLoop to process a POST batch and signal doneCh.
func (s *Socket) waitForDispatchBatchLocked(doneCh <-chan struct{}, postResp chan error) {
	for {
		var pingIntervalC <-chan time.Time
		var pingTimeoutC <-chan time.Time
		var upgradeTimeoutC <-chan time.Time
		var closeTimeoutC <-chan time.Time
		if s.pingIntervalTimer != nil {
			pingIntervalC = s.pingIntervalTimer.C
		}
		if s.pingTimeoutTimer != nil {
			pingTimeoutC = s.pingTimeoutTimer.C
		}
		if s.upgradeTimeoutTimer != nil {
			upgradeTimeoutC = s.upgradeTimeoutTimer.C
		}
		if s.closeTimeoutTimer != nil {
			closeTimeoutC = s.closeTimeoutTimer.C
		}

		select {
		case <-doneCh:
			postResp <- nil
			return
		case req := <-s.sendCh:
			req.err <- s.handleSendLocked(req)
		case req := <-s.closeCh:
			req.err <- s.handleCloseLocked(req.discard, req.reason, req.errVal)
			if s.ReadyState() == StateClosed {
				postResp <- nil
				return
			}
		case req := <-s.writeBufReqCh:
			pkts := make([]Packet, len(s.writeBuffer))
			for i, e := range s.writeBuffer {
				cp := make([]byte, len(e.pkt.Data))
				copy(cp, e.pkt.Data)
				pkts[i] = Packet{Type: e.pkt.Type, Data: cp, IsBinary: e.pkt.IsBinary}
			}
			req <- pkts
		case req := <-s.attachWSCh:
			if s.ReadyState() != StateOpen || s.upgrading || s.upgraded || s.Transport().Name() != TransportPolling {
				req.resp <- false
			} else {
				s.upgrading = true
				s.upgradeWS = req.ws
				req.resp <- true
				if s.rc.cfg.UpgradeTimeout >= 0 {
					s.upgradeTimeoutTimer = time.NewTimer(s.rc.cfg.UpgradeTimeout)
				}
			}
		case startResp := <-s.pollPostStartCh:
			if s.ReadyState() == StateClosed || s.pollingDiscarded || s.upgraded {
				startResp <- false
			} else {
				// Overlapping POST while previous POST is still dispatching -> reject & close.
				startResp <- false
				s.activePost = false
				if s.activePoll != nil {
					w := s.activePoll
					s.activePoll = nil
					s.deliverPollBatchLocked(w, []Packet{TextPacket(PacketClose, "")}, false, false, nil)
				}
				s.finishCloseLocked(CloseReasonTransportError, errors.New("data request overlap from client"))
				postResp <- nil
				return
			}
		case req := <-s.pollGetCh:
			s.handlePollGetLocked(req)
			if s.ReadyState() == StateClosed {
				postResp <- nil
				return
			}
		case waiter := <-s.pollAbortCh:
			if s.activePoll == waiter {
				s.activePoll = nil
			}
			if !s.pollingDiscarded && !s.upgraded {
				s.finishCloseLocked(CloseReasonTransportError, errors.New("poll connection closed prematurely"))
				postResp <- nil
				return
			}
		case <-s.pollDoneCh:
			wasInitial := s.pollFlushing && !s.pollInitialDone
			s.pollFlushing = false
			if wasInitial {
				s.pollInitialDone = true
			}
			s.updateWritableLocked()
			if s.ReadyState() == StateClosed {
				postResp <- nil
				return
			}
			if s.activePoll != nil {
				if s.closingPending {
					waiter := s.activePoll
					s.activePoll = nil
					s.pendingClose = false
					s.closingPending = false
					batch, sentFns := s.drainWriteBufferWithCloseLocked()
					if s.deliverPollBatchLocked(waiter, batch, false, false, sentFns) {
						s.closeAfterFlush = true
					} else {
						s.closeAfterFlush = false
						s.finishCloseLocked(s.closeReason, s.closeErr)
						postResp <- nil
						return
					}
				} else {
					s.tryFlushPollLocked()
				}
			} else if s.closeAfterFlush {
				s.pendingClose = false
				s.closingPending = false
				s.closeAfterFlush = false
				s.finishCloseLocked(s.closeReason, s.closeErr)
				postResp <- nil
				return
			}
		case in := <-s.pollPacketCh:
			s.handleWSPacketLocked(in)
			if s.ReadyState() == StateClosed {
				postResp <- nil
				return
			}
		case wc := <-s.wsClosedCh:
			if wc.fromUpgrade {
				if s.upgradeWS == wc.ws {
					s.cleanupUpgradeLocked()
				}
			} else if s.upgraded && s.Transport() == wc.ws {
				reason, closeErr := classifyWSCloseErr(wc.err)
				s.finishCloseLocked(reason, closeErr)
				postResp <- nil
				return
			}
		case ws := <-s.wsWritableCh:
			if s.upgraded && s.Transport() == ws && s.ReadyState() == StateOpen {
				s.writable.Store(ws.isWritable())
			}
		case req := <-s.attachWSCh:
			if s.ReadyState() != StateOpen || s.upgrading || s.upgraded || s.Transport().Name() != TransportPolling {
				req.resp <- false
			} else {
				s.upgrading = true
				s.upgradeWS = req.ws
				req.resp <- true
				if s.rc.cfg.UpgradeTimeout >= 0 {
					s.upgradeTimeoutTimer = time.NewTimer(s.rc.cfg.UpgradeTimeout)
				}
			}
		case <-pingIntervalC:
			s.pingIntervalTimer = nil
			if s.ReadyState() == StateOpen {
				s.awaitingPong = true
				s.hasRefreshedPingTimeout = false
				s.writePacketLocked(TextPacket(PacketPing, ""), true, nil)
				if s.ReadyState() == StateClosed {
					postResp <- nil
					return
				}
				if s.rc.cfg.PingTimeout > 0 && s.ReadyState() == StateOpen {
					if s.pingTimeoutTimer != nil {
						stopTimer(s.pingTimeoutTimer)
					}
					s.pingTimeoutTimer = time.NewTimer(s.rc.cfg.PingTimeout)
					s.pingDeadline = time.Now().Add(s.rc.cfg.PingTimeout)
				}
			}
		case <-pingTimeoutC:
			s.pingTimeoutTimer = nil
			s.pingDeadline = time.Time{}
			if s.ReadyState() == StateOpen {
				if s.activePoll != nil {
					w := s.activePoll
					s.activePoll = nil
					s.deliverPollBatchLocked(w, []Packet{TextPacket(PacketClose, "")}, false, false, nil)
				}
				s.finishCloseLocked(CloseReasonPingTimeout, nil)
				postResp <- nil
				return
			}
		case <-upgradeTimeoutC:
			s.upgradeTimeoutTimer = nil
			s.cleanupUpgradeLocked()
		case <-closeTimeoutC:
			s.closeTimeoutTimer = nil
			s.finishCloseLocked(s.closeReason, s.closeErr)
			postResp <- nil
			return
		}
	}
}

func (s *Socket) handleWSPacketLocked(in wsInboundPacket) {
	if in.fromUpgrade && !s.upgraded {
		if s.upgradeWS != in.ws {
			return
		}
		if !s.upgraded && in.pkt.Type != PacketUpgrade {
			s.enqueueDispatch(dispatchEvent{kind: dispatchPacket, pkt: in.pkt})
		}
		switch in.pkt.Type {
		case PacketPing:
			if string(in.pkt.Data) != "probe" {
				s.cleanupUpgradeLocked()
				return
			}
			_ = in.ws.Send([]Packet{TextPacket(PacketPong, "probe")})
			s.enqueueDispatch(dispatchEvent{kind: dispatchUpgrading, transport: in.ws})
			s.pendingNoop = true
			if s.activePoll != nil && !s.pollFlushing {
				s.pendingNoop = false
				waiter := s.activePoll
				s.activePoll = nil
				s.deliverPollBatchLocked(waiter, []Packet{TextPacket(PacketNoop, "")}, false, false, nil)
				s.updateWritableLocked()
			}
		case PacketUpgrade:
			if s.upgradeTimeoutTimer != nil {
				stopTimer(s.upgradeTimeoutTimer)
				s.upgradeTimeoutTimer = nil
			}
			oldWS := s.upgradeWS
			s.upgradeWS = nil
			s.upgrading = false
			s.upgraded = true
			s.upgradedAt.Store(true)
			s.pollingDiscarded = true
			s.pendingNoop = false
			s.abortActivePostBody()
			if s.activePoll != nil {
				waiter := s.activePoll
				s.activePoll = nil
				s.deliverPollBatchLocked(waiter, []Packet{TextPacket(PacketClose, "")}, false, false, nil)
			}
			if s.pingTimeoutTimer != nil {
				stopTimer(s.pingTimeoutTimer)
				s.pingTimeoutTimer = nil
			}
			// Fix dead heartbeat after upgrade when awaitingPong was true:
			// ensure pingIntervalTimer is always scheduled if heartbeat is enabled.
			if s.rc.cfg.PingInterval > 0 && s.pingIntervalTimer == nil {
				s.pingIntervalTimer = time.NewTimer(s.rc.cfg.PingInterval)
			}
			s.awaitingPong = false
			s.hasRefreshedPingTimeout = false
			s.pingDeadline = time.Time{}

			s.transMu.Lock()
			s.activeTr = oldWS
			s.transMu.Unlock()
			s.writable.Store(oldWS.isWritable())

			if s.ReadyState() == StateClosing {
				if len(s.writeBuffer) > 0 {
					batch, sentFns := s.drainWriteBufferWithCloseLocked()
					if oldWS != nil {
						var onLast func(Transport)
						if len(sentFns) > 0 {
							onLast = func(t Transport) {
								for _, fn := range sentFns {
									fn(t)
								}
							}
						}
						_ = oldWS.SendWithCallback(batch, onLast)
					}
				}
				_ = oldWS.Close(false)
				s.finishCloseLocked(CloseReasonForcedClose, nil)
				return
			}

			s.enqueueDispatch(dispatchEvent{kind: dispatchUpgrade, transport: oldWS})
			if len(s.writeBuffer) > 0 {
				entries := s.writeBuffer
				s.writeBuffer = nil
				pkts := make([]Packet, len(entries))
				var sentFns []func(Transport)
				for i, e := range entries {
					pkts[i] = e.pkt
					if !e.createdEmitted {
						s.enqueueDispatch(dispatchEvent{kind: dispatchPacketCreate, pkt: e.pkt})
					}
					if e.onSent != nil {
						sentFns = append(sentFns, e.onSent)
					}
				}
				s.enqueueDispatch(dispatchEvent{kind: dispatchFlush, packets: pkts})
				sentCb := func(t Transport) {
					for _, fn := range sentFns {
						fn(t)
					}
					s.enqueueDispatch(dispatchEvent{kind: dispatchDrain})
				}
				if oldWS != nil {
					if err := oldWS.SendWithCallback(pkts, sentCb); err != nil {
						s.finishCloseLocked(CloseReasonTransportError, err)
						return
					}
				}
			}
			s.updateWritableLocked()
		default:
			s.cleanupUpgradeLocked()
		}
		return
	}

	if in.ws != nil && s.Transport() != in.ws {
		return
	}
	s.processIncomingPacketsLocked([]Packet{in.pkt}, nil)
}

func (s *Socket) cleanupUpgradeLocked() {
	if s.upgradeTimeoutTimer != nil {
		stopTimer(s.upgradeTimeoutTimer)
		s.upgradeTimeoutTimer = nil
	}
	if s.upgradeWS != nil {
		ws := s.upgradeWS
		s.upgradeWS = nil
		_ = ws.Close(true)
	}
	s.upgrading = false
	s.pendingNoop = false
}

func (s *Socket) finishCloseLocked(reason CloseReason, err error) {
	if s.readyState.Load() == int32(StateClosed) {
		return
	}
	if len(s.writeBuffer) > 0 {
		snap := make([]Packet, len(s.writeBuffer))
		for i, e := range s.writeBuffer {
			cp := make([]byte, len(e.pkt.Data))
			copy(cp, e.pkt.Data)
			snap[i] = Packet{Type: e.pkt.Type, Data: cp, IsBinary: e.pkt.IsBinary}
		}
		s.closedWriteBufM.Lock()
		s.closedWriteBuf = snap
		s.closedWriteBufM.Unlock()
	}
	s.readyState.Store(int32(StateClosed))
	s.writable.Store(false)
	s.stopTimers()

	// Handle any pending polling GET according to close mode.
	if s.activePoll != nil {
		w := s.activePoll
		s.activePoll = nil
		if s.closeDiscard || reason == CloseReasonServerShutdown {
			// Discard close / server shutdown: abort pending poll without sending "1".
			w.respCh <- pollGetResp{err: ErrTransportClosed}
		} else if reason == CloseReasonPingTimeout {
			w.respCh <- pollGetResp{err: NewProtocolError(ErrCodeUnknownSID, "")}
		} else {
			s.deliverPollBatchLocked(w, []Packet{TextPacket(PacketClose, "")}, false, false, nil)
		}
	}
	s.activePost = false
	s.abortActivePostBody()

	if s.upgradeWS != nil {
		ws := s.upgradeWS
		s.upgradeWS = nil
		_ = ws.Close(true)
	}

	// Remove from server registry, cancel ctx, and deliver OnClose BEFORE closing transport
	// so listeners (such as Socket.IO Connection State Recovery persistence) run immediately
	// without waiting on peer close handshakes.
	if s.server != nil && s.registered.Load() {
		s.server.removeClient(s.id)
	}

	s.cancel()
	if err != nil {
		s.enqueueDispatch(dispatchEvent{kind: dispatchError, err: err})
	}
	s.enqueueDispatch(dispatchEvent{
		kind:   dispatchClose,
		reason: reason,
		err:    err,
	})

	if tr := s.Transport(); tr != nil {
		discard := reason == CloseReasonServerShutdown || s.closeDiscard || reason == CloseReasonTransportError || reason == CloseReasonPingTimeout || reason == CloseReasonParseError
		if discard {
			go func() { _ = tr.Close(true) }()
		} else {
			_ = tr.Close(false)
		}
	}
}

func (s *Socket) stopTimers() {
	if s.pingIntervalTimer != nil {
		stopTimer(s.pingIntervalTimer)
		s.pingIntervalTimer = nil
	}
	if s.pingTimeoutTimer != nil {
		stopTimer(s.pingTimeoutTimer)
		s.pingTimeoutTimer = nil
	}
	if s.upgradeTimeoutTimer != nil {
		stopTimer(s.upgradeTimeoutTimer)
		s.upgradeTimeoutTimer = nil
	}
	if s.closeTimeoutTimer != nil {
		stopTimer(s.closeTimeoutTimer)
		s.closeTimeoutTimer = nil
	}
}

func stopTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}

func isNormalWSClose(err error) bool {
	if err == nil {
		return true
	}
	status := websocket.CloseStatus(err)
	return status == websocket.StatusNormalClosure || status == websocket.StatusGoingAway || status == websocket.StatusNoStatusRcvd
}
