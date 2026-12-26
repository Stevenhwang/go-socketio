package socketio

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

type pendingConnect struct {
	socket *Socket
	cancel context.CancelFunc
}

// client multiplexes multiple Socket.IO v5 namespace connections over a single
// underlying Engine.IO v4 connection.
type client struct {
	server    *Server
	conn      *engineio.Socket
	parserCfg ParserConfig

	connectTimerMu sync.Mutex
	connectTimer   *time.Timer

	mu               sync.Mutex
	socketsByID      map[string]*Socket
	socketsByNsp     map[string]*Socket
	pendingNsps      map[string]*pendingConnect
	disconnectedNsps map[string]time.Time
	connectedAny     bool
	closed           bool
	onCloseHook      func()

	// Binary packet reconstruction state (accessed sequentially from Engine.IO OnMessage).
	pendingBinaryPkt Packet
	pendingBinaries  [][]byte
}

func newClient(srv *Server, conn *engineio.Socket) *client {
	c := &client{
		server:           srv,
		conn:             conn,
		parserCfg:        srv.rc.parserCfg,
		socketsByID:      make(map[string]*Socket),
		socketsByNsp:     make(map[string]*Socket),
		pendingNsps:      make(map[string]*pendingConnect),
		disconnectedNsps: make(map[string]time.Time),
	}

	// Start connectTimeout: if client never connects to any namespace within ConnectTimeout,
	// forcibly close the underlying Engine.IO connection (matching official socket.io/lib/client.ts:111-118).
	if ct := srv.ConnectTimeout(); ct >= 0 {
		c.connectTimerMu.Lock()
		if !c.closed {
			c.connectTimer = time.AfterFunc(ct, func() {
				c.mu.Lock()
				hasAny := c.connectedAny || c.closed
				c.mu.Unlock()
				if !hasAny {
					_ = c.conn.Disconnect(false)
				}
			})
		}
		c.connectTimerMu.Unlock()
	}

	conn.OnMessage(func(msg engineio.Message) {
		c.onEngineMessage(msg)
	})
	conn.OnClose(func(reason engineio.CloseReason, err error) {
		c.onEngineClose(reason, err)
	})
	return c
}

func (c *client) onEngineMessage(msg engineio.Message) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return
	}

	if msg.IsBinary {
		c.onBinaryFrame(msg.Data)
		return
	}

	raw := string(msg.Data)
	pkt, err := DecodePacket(raw, c.parserCfg)
	if err != nil {
		c.server.rc.logger.Debug("socketio: decode error, closing connection", "sid", c.conn.ID(), "err", err)
		c.protocolViolation(err)
		return
	}

	if c.pendingBinaries != nil || c.pendingBinaryPkt.Type != 0 {
		c.server.rc.logger.Debug("socketio: plaintext packet while awaiting binary attachments", "sid", c.conn.ID())
		c.protocolViolation(ErrInvalidPacket)
		return
	}

	switch pkt.Type {
	case PacketConnect:
		c.handleConnect(pkt)
	case PacketBinaryEvent, PacketBinaryAck:
		c.pendingBinaryPkt = pkt
		c.pendingBinaries = make([][]byte, 0, pkt.Attachments)
	case PacketEvent, PacketAck, PacketDisconnect:
		c.dispatchNamespacePacket(pkt, nil)
	default:
		c.server.rc.logger.Debug("socketio: invalid client packet type", "sid", c.conn.ID(), "type", pkt.Type)
		c.protocolViolation(ErrInvalidPacket)
	}
}

func (c *client) onBinaryFrame(data []byte) {
	if c.pendingBinaryPkt.Type == 0 {
		c.protocolViolation(ErrInvalidPacket)
		return
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	c.pendingBinaries = append(c.pendingBinaries, cp)

	if len(c.pendingBinaries) == c.pendingBinaryPkt.Attachments {
		pkt := c.pendingBinaryPkt
		binaries := c.pendingBinaries
		c.pendingBinaryPkt = Packet{}
		c.pendingBinaries = nil

		if !hasValidPlaceholders(pkt.Data, len(binaries), c.parserCfg.MaxBinaryDepth) {
			c.protocolViolation(ErrInvalidPayload)
			return
		}
		if err := verifyBinaryReconstructable(pkt.Data, binaries, c.parserCfg.MaxBinaryDepth); err != nil {
			c.protocolViolation(err)
			return
		}

		if pkt.Type == PacketBinaryEvent {
			pkt.Type = PacketEvent
		} else {
			pkt.Type = PacketAck
		}
		pkt.Attachments = 0
		c.dispatchNamespacePacket(pkt, binaries)
	}
}

func (c *client) dispatchNamespacePacket(pkt Packet, binaries [][]byte) {
	nspName := NormalizeNamespace(pkt.Namespace)
	c.mu.Lock()
	sock := c.socketsByNsp[nspName]
	disconnAt, recentlyDisconn := c.disconnectedNsps[nspName]
	c.mu.Unlock()

	if sock == nil {
		// Match official client.ts:290-292 + socket.ts:820-824: ignore packets arriving right after
		// a namespace DISCONNECT (41) instead of killing the entire Engine.IO connection and sibling namespaces.
		if recentlyDisconn && time.Since(disconnAt) < 5*time.Second {
			return
		}
		c.server.rc.logger.Debug("socketio: packet for unconnected namespace", "sid", c.conn.ID(), "nsp", nspName, "type", pkt.Type)
		c.protocolViolation(ErrInvalidPacket)
		return
	}
	sock.handlePacket(pkt, binaries)
}

func (c *client) isClosed() bool {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	return closed
}

func (c *client) handleConnect(pkt Packet) {
	nspName := NormalizeNamespace(pkt.Namespace)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	if _, exists := c.socketsByNsp[nspName]; exists {
		c.mu.Unlock()
		c.protocolViolation(ErrInvalidPacket)
		return
	}
	if _, pending := c.pendingNsps[nspName]; pending {
		c.mu.Unlock()
		c.protocolViolation(ErrInvalidPacket)
		return
	}
	c.mu.Unlock()

	if !c.server.isOpen() {
		return
	}
	if c.conn.ReadyState() != engineio.StateOpen {
		return
	}

	auth := json.RawMessage("{}")
	if len(pkt.Data) > 0 {
		auth = append(json.RawMessage(nil), pkt.Data...)
	}

	// Look up registered static namespace or dynamic parent namespace.
	nsp := c.server.getOrCreateNamespace(nspName, auth)
	if nsp == nil {
		c.server.rc.logger.Debug("socketio: connection rejected for unknown namespace", "sid", c.conn.ID(), "nsp", nspName)
		payload, _ := json.Marshal(&ConnectError{Message: "Invalid namespace"})
		header, err := EncodePacket(Packet{
			Type:      PacketConnectError,
			Namespace: nspName,
			Data:      payload,
		})
		if err == nil {
			_ = c.conn.SendMessage(engineio.Message{Data: []byte(header), IsBinary: false})
		}
		return
	}

	// Guard empty dynamic child namespace against cleanup between lookup and finishConnect.
	nsp.pendingCount.Add(1)
	pendingReleased := false
	releasePending := func() {
		if !pendingReleased {
			pendingReleased = true
			if nsp.pendingCount.Add(-1) == 0 && nsp.shouldCleanupEmptyChild() && !nsp.hasSockets() {
				c.server.cleanupEmptyChildNamespace(nsp)
			}
		}
	}

	hs := buildHandshake(c.conn, auth)

	// Attempt Connection State Recovery if enabled and auth carries string pid and string offset
	// (matching official socket.io/lib/namespace.ts:386-405: typeof sessionId === "string" && typeof offset === "string").
	var sock *Socket
	var claimedRecoveryPID string
	if c.server.rc.recoveryEnabled && len(pkt.Data) > 0 {
		var rawAuth map[string]json.RawMessage
		if err := json.Unmarshal(pkt.Data, &rawAuth); err == nil && rawAuth != nil {
			var pidStr, offStr string
			pidRaw, hasPID := rawAuth["pid"]
			offRaw, hasOff := rawAuth["offset"]
			pidValid := hasPID && len(bytes.TrimSpace(pidRaw)) > 0 && bytes.TrimSpace(pidRaw)[0] == '"' && json.Unmarshal(pidRaw, &pidStr) == nil && pidStr != ""
			offValid := hasOff && len(bytes.TrimSpace(offRaw)) > 0 && bytes.TrimSpace(offRaw)[0] == '"' && json.Unmarshal(offRaw, &offStr) == nil && offStr != ""
			if pidValid && offValid {
				if nsp.claimRecoveryPID(pidStr) {
					claimedRecoveryPID = pidStr
					restored, ok := nsp.tryRestoreSession(pidStr, offStr)
					if ok {
						sock = newRestoredSocket(nsp, c, hs, restored)
						// Join restored rooms (including personal room) BEFORE middleware runs so
						// middleware observes sock.Rooms() and sock.AllData() when SkipMiddlewares is false.
						restoredRooms := ensurePersonalRoom(sock.ID(), sock.restoredRooms)
						_ = nsp.getAdapter().AddAll(sock.ID(), restoredRooms...)
					} else {
						nsp.releaseRecoveryPID(claimedRecoveryPID)
						claimedRecoveryPID = ""
					}
				}
			}
		}
	}
	if sock == nil {
		sock = newSocket(nsp, c, hs)
	}

	mws := nsp.middlewaresSnapshot()
	if len(mws) == 0 || (c.server.rc.recoverySkipMW && sock.recovered && c.conn.ReadyState() == engineio.StateOpen) {
		c.finishConnect(nsp, sock, releasePending, claimedRecoveryPID)
		return
	}

	pendingCtx, cancelPending := context.WithCancel(context.Background())
	sock.inMiddleware.Store(true)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		cancelPending()
		sock.cancel()
		_ = nsp.getAdapter().DelAll(sock.ID())
		if claimedRecoveryPID != "" {
			nsp.releaseRecoveryPID(claimedRecoveryPID)
		}
		releasePending()
		return
	}
	c.pendingNsps[nspName] = &pendingConnect{socket: sock, cancel: cancelPending}
	c.mu.Unlock()

	go c.runMiddlewares(pendingCtx, nsp, sock, mws, cancelPending, releasePending, claimedRecoveryPID)
}

func (c *client) runMiddlewares(
	ctx context.Context,
	nsp *Namespace,
	sock *Socket,
	mws []MiddlewareFunc,
	cancelPending context.CancelFunc,
	releasePending func(),
	claimedRecoveryPID string,
) {
	defer func() {
		sock.inMiddleware.Store(false)
		cancelPending()
		releasePending()
	}()
	cleanupAbortedSocket := func() {
		_ = nsp.getAdapter().DelAll(sock.ID())
		sock.cancel()
		if claimedRecoveryPID != "" {
			nsp.releaseRecoveryPID(claimedRecoveryPID)
		}
	}

	for _, mw := range mws {
		select {
		case <-ctx.Done():
			c.clearPending(nsp.Name())
			cleanupAbortedSocket()
			return
		default:
		}
		if err := mw(sock); err != nil {
			c.clearPending(nsp.Name())
			cleanupAbortedSocket()
			select {
			case <-ctx.Done():
				return
			default:
			}
			payload, mErr := BuildConnectErrorPayload(err)
			if mErr != nil {
				payload, _ = json.Marshal(&ConnectError{Message: err.Error()})
			}
			header, encErr := EncodePacket(Packet{
				Type:      PacketConnectError,
				Namespace: nsp.Name(),
				Data:      payload,
			})
			if encErr == nil {
				_ = c.conn.SendMessage(engineio.Message{Data: []byte(header), IsBinary: false})
			}
			return
		}
	}

	c.clearPending(nsp.Name())
	select {
	case <-ctx.Done():
		cleanupAbortedSocket()
		return
	default:
	}
	if c.conn.ReadyState() != engineio.StateOpen {
		cleanupAbortedSocket()
		return
	}
	c.finishConnect(nsp, sock, releasePending, claimedRecoveryPID)
}

func (c *client) clearPending(nspName string) {
	c.mu.Lock()
	delete(c.pendingNsps, nspName)
	c.mu.Unlock()
}

func (c *client) finishConnect(nsp *Namespace, sock *Socket, releasePending func(), claimedRecoveryPID string) {
	defer func() {
		if releasePending != nil {
			releasePending()
		}
	}()

	// Atomically verify open state, join personal/restored rooms BEFORE publishing into
	// c.socketsByNsp so early pipelined events observe the personal room and Broadcast()
	// excludes the sender (matching official socket.ts:508-511).
	c.mu.Lock()
	sock.mu.Lock()
	if c.closed || sock.closed || !c.server.isOpen() {
		sock.closed = true
		sock.mu.Unlock()
		c.mu.Unlock()
		_ = nsp.getAdapter().DelAll(sock.ID())
		sock.cancel()
		if claimedRecoveryPID != "" {
			nsp.releaseRecoveryPID(claimedRecoveryPID)
		}
		return
	}
	// Guard against overwriting an existing live socket sharing the same sid (e.g. duplicate recovery).
	if sock.recovered && nsp.getSocket(sock.ID()) != nil {
		sock.closed = true
		sock.mu.Unlock()
		c.mu.Unlock()
		sock.cancel()
		if claimedRecoveryPID != "" {
			nsp.releaseRecoveryPID(claimedRecoveryPID)
		}
		return
	}
	sock.connected = true
	sock.connectedAt = time.Now()
	sock.recoverable = false
	sock.mu.Unlock()

	if sock.recovered {
		rooms := sock.Rooms()
		if len(rooms) == 0 {
			rooms = []string{sock.ID()}
		} else {
			rooms = ensurePersonalRoom(sock.ID(), rooms)
		}
		_ = nsp.getAdapter().AddAll(sock.ID(), rooms...)
	} else {
		_ = nsp.getAdapter().AddAll(sock.ID(), sock.ID())
	}

	sock.mu.Lock()
	if c.closed || sock.closed || !c.server.isOpen() {
		sock.closed = true
		sock.mu.Unlock()
		c.mu.Unlock()
		_ = nsp.getAdapter().DelAll(sock.ID())
		sock.cancel()
		if claimedRecoveryPID != "" {
			nsp.releaseRecoveryPID(claimedRecoveryPID)
		}
		return
	}
	c.connectedAny = true
	delete(c.disconnectedNsps, nsp.Name())
	c.socketsByID[sock.ID()] = sock
	c.socketsByNsp[nsp.Name()] = sock
	nsp.addSocket(sock)
	sock.mu.Unlock()
	c.mu.Unlock()

	c.stopConnectTimer()

	// On state recovery, replay missed EVENT packets BEFORE sending the CONNECT ack
	// (matches official Socket.IO v4.6+ wire protocol & socket.io-client receiveBuffer).
	if sock.recovered && len(sock.missedPackets) > 0 {
		for _, mp := range sock.missedPackets {
			_ = sock.sendEncoded(mp, BroadcastFlags{})
		}
		sock.mu.Lock()
		sock.missedPackets = nil
		sock.mu.Unlock()
	}

	// Write CONNECT ack packet FIRST before invoking OnConnection handlers,
	// guaranteeing initial emits inside OnConnection follow the CONNECT ack.
	var ackPayloadBytes []byte
	if sock.pid != "" {
		ackPayloadBytes, _ = json.Marshal(struct {
			SID string `json:"sid"`
			PID string `json:"pid"`
		}{SID: sock.ID(), PID: sock.pid})
	} else {
		ackPayloadBytes, _ = json.Marshal(struct {
			SID string `json:"sid"`
		}{SID: sock.ID()})
	}
	ackHeader, err := EncodePacket(Packet{
		Type:      PacketConnect,
		Namespace: nsp.Name(),
		Data:      ackPayloadBytes,
	})
	var sendErr error
	if err == nil {
		sendErr = c.conn.SendMessage(engineio.Message{Data: []byte(ackHeader), IsBinary: false})
	} else {
		sendErr = err
	}
	if sendErr != nil || c.conn.ReadyState() != engineio.StateOpen {
		_ = nsp.getAdapter().DelAll(sock.ID())
		nsp.removeSocket(sock.ID())
		c.removeSocket(sock.ID())
		sock.markClosed()
		if claimedRecoveryPID != "" {
			nsp.releaseRecoveryPID(claimedRecoveryPID)
		}
		return
	}
	closedNow := !sock.Connected() || c.isClosed() || !c.server.isOpen()
	if closedNow {
		_ = nsp.getAdapter().DelAll(sock.ID())
		nsp.removeSocket(sock.ID())
		c.removeSocket(sock.ID())
		sock.markClosed()
		// If the client explicitly disconnected via Socket.IO DISCONNECT (non-recoverable)
		// after the recovery CONNECT ack was already sent, consume the stale recovery pid
		// so it cannot be replayed later (matches official explicit disconnect semantics).
		if sock.recovered && sock.pid != "" && (c.isClosed() || !c.server.isOpen()) {
			nsp.tryConsumeSession(sock.pid)
		} else if claimedRecoveryPID != "" {
			nsp.releaseRecoveryPID(claimedRecoveryPID)
		}
		return
	}

	// Consume restored session pid once recovery succeeds (after CONNECT ack transmitted).
	if sock.recovered && sock.pid != "" {
		nsp.tryConsumeSession(sock.pid)
	}

	c.server.rc.logger.Debug("socketio: socket connected", "nsp", nsp.Name(), "id", sock.ID(), "engine_sid", c.conn.ID())
	nsp.fireConnection(sock)
}

func (c *client) removeSocket(sid string) {
	c.mu.Lock()
	if sock, ok := c.socketsByID[sid]; ok {
		delete(c.socketsByID, sid)
		nspName := sock.nsp.Name()
		if cur, exists := c.socketsByNsp[nspName]; exists && cur.ID() == sid {
			delete(c.socketsByNsp, nspName)
			if c.disconnectedNsps == nil {
				c.disconnectedNsps = make(map[string]time.Time)
			}
			c.disconnectedNsps[nspName] = time.Now()
		}
	}
	c.mu.Unlock()
}

func (c *client) stopConnectTimer() {
	c.connectTimerMu.Lock()
	if c.connectTimer != nil {
		c.connectTimer.Stop()
		c.connectTimer = nil
	}
	c.connectTimerMu.Unlock()
}

func (c *client) disconnectTransport() {
	c.disconnectAll(ReasonForcedClose)
	_ = c.conn.Disconnect(false)
}

func (c *client) notifySocketsError(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	socks := make([]*Socket, 0, len(c.socketsByID))
	for _, s := range c.socketsByID {
		socks = append(socks, s)
	}
	c.mu.Unlock()
	for _, s := range socks {
		s.fireError(err)
	}
}

func (c *client) disconnectAllWithReason(reason DisconnectReason, sendDisconnectPackets bool) {
	c.disconnectAllWithReasonAndError(reason, nil, sendDisconnectPackets)
}

func (c *client) disconnectAllWithReasonAndError(reason DisconnectReason, closeErr error, sendDisconnectPackets bool) {
	c.stopConnectTimer()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	socks := make([]*Socket, 0, len(c.socketsByID))
	for _, s := range c.socketsByID {
		socks = append(socks, s)
	}
	pending := make([]*pendingConnect, 0, len(c.pendingNsps))
	for _, p := range c.pendingNsps {
		pending = append(pending, p)
	}
	c.pendingNsps = make(map[string]*pendingConnect)
	onClose := c.onCloseHook
	c.mu.Unlock()
	if onClose != nil {
		onClose()
	}

	for _, p := range pending {
		p.cancel()
		if p.socket != nil {
			_ = p.socket.nsp.getAdapter().DelAll(p.socket.ID())
			p.socket.cancel()
		}
	}
	if sendDisconnectPackets {
		for _, sock := range socks {
			if sock.Connected() {
				header, err := EncodePacket(Packet{
					Type:      PacketDisconnect,
					Namespace: sock.nsp.Name(),
				})
				if err == nil {
					_ = sock.sendEncoded(EncodedPacket{Header: header}, BroadcastFlags{})
				}
			}
		}
	}
	for _, sock := range socks {
		sock.markClosed()
		if closeErr != nil {
			sock.setCloseErr(closeErr)
		}
		sock.closeWithReason(reason)
	}
}

func (c *client) protocolViolation(err error) {
	c.server.rc.logger.Debug("socketio: protocol violation, closing connection", "sid", c.conn.ID(), "err", err)
	c.notifySocketsError(err)
	c.disconnectAllWithReasonAndError(ReasonParseError, err, false)
	_ = c.conn.Disconnect(false)
}

func ensurePersonalRoom(sid string, rooms []string) []string {
	out := append([]string(nil), rooms...)
	for _, r := range out {
		if r == sid {
			return out
		}
	}
	return append(out, sid)
}

func (c *client) onEngineClose(reason engineio.CloseReason, err error) {
	c.stopConnectTimer()
	sioReason := mapEngineCloseReason(reason)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	socks := make([]*Socket, 0, len(c.socketsByID))
	for _, s := range c.socketsByID {
		socks = append(socks, s)
	}
	pending := make([]*pendingConnect, 0, len(c.pendingNsps))
	for _, p := range c.pendingNsps {
		pending = append(pending, p)
	}
	c.socketsByID = make(map[string]*Socket)
	c.socketsByNsp = make(map[string]*Socket)
	c.pendingNsps = make(map[string]*pendingConnect)
	onClose := c.onCloseHook
	c.mu.Unlock()
	if onClose != nil {
		onClose()
	}

	for _, p := range pending {
		p.cancel()
		_ = p.socket.nsp.getAdapter().DelAll(p.socket.ID())
		p.socket.cancel()
	}
	for _, sock := range socks {
		sock.markClosed()
		if err != nil {
			sock.fireError(err)
		}
		sock.setCloseErr(err)
		sock.cancelPendingAcks()
		if sock.hasPendingEvents() {
			sock.enqueueEventTask(queuedSocketTask{
				run: func() {
					sock.closeWithReason(sioReason)
				},
			})
		} else {
			sock.closeWithReason(sioReason)
		}
	}
}

func (c *client) disconnectAll(reason DisconnectReason) {
	c.disconnectAllWithReason(reason, false)
}

func mapEngineCloseReason(reason engineio.CloseReason) DisconnectReason {
	switch reason {
	case engineio.CloseReasonTransportClose:
		return ReasonTransportClose
	case engineio.CloseReasonTransportError:
		return ReasonTransportError
	case engineio.CloseReasonForcedClose:
		return ReasonForcedClose
	case engineio.CloseReasonPingTimeout:
		return ReasonPingTimeout
	case engineio.CloseReasonParseError:
		return ReasonParseError
	case engineio.CloseReasonServerShutdown:
		return ReasonServerShutdown
	default:
		return ReasonTransportClose
	}
}

func buildHandshake(conn *engineio.Socket, auth json.RawMessage) Handshake {
	now := time.Now()
	remoteAddr := ""
	var req *http.Request
	if conn != nil {
		remoteAddr = conn.RemoteAddr()
		req = conn.InitialRequest()
	}
	hs := Handshake{
		Headers:    make(http.Header),
		Query:      make(url.Values),
		Auth:       auth,
		RemoteAddr: remoteAddr,
		Secure:     true, // matching official socket.ts:208 (!this.request || !!this.request.connection.encrypted)
		XDomain:    false,
		Time:       now,
		Issued:     now.UnixMilli(),
	}
	if req != nil {
		hs.Request = req
		if req.Header != nil {
			hs.Headers = req.Header.Clone()
			hs.XDomain = req.Header.Get("Origin") != ""
		}
		if req.URL != nil {
			hs.URL = req.URL.String()
			// Preserve all original query parameters (including EIO, transport, sid, t, b64), matching official socket.ts:212.
			hs.Query = req.URL.Query()
		}
		hs.Secure = req.TLS != nil
	}
	return hs
}
