package engineio

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	wsWriteTimeout     = 15 * time.Second
	wsGracefulDrainMax = 200 * time.Millisecond
)

type wsFrame struct {
	msgType websocket.MessageType
	payload []byte
	onSent  func(Transport)
}

type wsTransport struct {
	conn                *websocket.Conn
	supportsBinary      bool
	maxPayload          int64
	maxPayloadUnlimited bool
	writeCh             chan wsFrame
	drainReqCh          chan chan struct{}
	ctx                 context.Context
	cancel              context.CancelFunc
	done                chan struct{}
	readerOnce          sync.Once
	closeOnce           sync.Once
	writable            atomic.Bool
	pending             atomic.Int32
	closed              atomic.Bool
	state               atomic.Int32

	onPacket   func(t *wsTransport, pkt Packet)
	onError    func(t *wsTransport, err error)
	onWritable func(t *wsTransport)
}

func newWSTransport(
	conn *websocket.Conn,
	supportsBinary bool,
	maxPayload int64,
	maxPayloadUnlimited bool,
	onPacket func(*wsTransport, Packet),
	onError func(*wsTransport, error),
	onWritable func(*wsTransport),
) *wsTransport {
	ctx, cancel := context.WithCancel(context.Background())
	t := &wsTransport{
		conn:                conn,
		supportsBinary:      supportsBinary,
		maxPayload:          maxPayload,
		maxPayloadUnlimited: maxPayloadUnlimited,
		writeCh:             make(chan wsFrame, 128),
		drainReqCh:          make(chan chan struct{}, 4),
		ctx:                 ctx,
		cancel:              cancel,
		done:                make(chan struct{}),
		onPacket:            onPacket,
		onError:             onError,
		onWritable:          onWritable,
	}
	t.writable.Store(true)
	t.state.Store(int32(TransportOpen))
	go t.writerLoop()
	return t
}

// startReader starts the WebSocket reader loop once. Callers must register any
// owning socket/holder reference before invoking startReader so early frames
// (such as an immediate 2probe) cannot be dropped.
func (t *wsTransport) startReader() {
	t.readerOnce.Do(func() {
		go t.readerLoop()
	})
}

func (t *wsTransport) Name() TransportName        { return TransportWebSocket }
func (t *wsTransport) SupportsBinary() bool       { return t.supportsBinary }
func (t *wsTransport) ReadyState() TransportState { return TransportState(t.state.Load()) }
func (t *wsTransport) IsWritable() bool           { return !t.closed.Load() && t.writable.Load() }
func (t *wsTransport) isWritable() bool           { return t.IsWritable() }

func (t *wsTransport) Send(packets []Packet) error {
	return t.SendWithCallback(packets, nil)
}

func (t *wsTransport) SendWithCallback(packets []Packet, onLastSent func(Transport)) error {
	if t.closed.Load() {
		return ErrTransportClosed
	}
	n := len(packets)
	for i, pkt := range packets {
		text, bin, isBin, err := EncodePacket(pkt, t.supportsBinary)
		if err != nil {
			return err
		}
		var frame wsFrame
		if isBin {
			frame = wsFrame{msgType: websocket.MessageBinary, payload: bin}
		} else {
			frame = wsFrame{msgType: websocket.MessageText, payload: []byte(text)}
		}
		if i == n-1 && onLastSent != nil {
			frame.onSent = onLastSent
		}
		t.pending.Add(1)
		if int(t.pending.Load()) >= cap(t.writeCh)/2 {
			t.writable.Store(false)
		}
		select {
		case t.writeCh <- frame:
		case <-t.ctx.Done():
			t.pending.Add(-1)
			return ErrTransportClosed
		}
	}
	return nil
}

func (t *wsTransport) waitForDrain(timeout time.Duration) {
	if t.closed.Load() {
		return
	}
	drained := make(chan struct{}, 1)
	select {
	case t.drainReqCh <- drained:
	case <-t.ctx.Done():
		return
	case <-time.After(timeout):
		return
	}
	select {
	case <-drained:
	case <-t.ctx.Done():
	case <-time.After(timeout):
	}
}

func (t *wsTransport) Close(discard bool) error {
	if !discard && !t.closed.Load() {
		t.state.Store(int32(TransportClosing))
		t.waitForDrain(wsGracefulDrainMax)
	}
	t.closeOnce.Do(func() {
		t.closed.Store(true)
		t.state.Store(int32(TransportClosed))
		t.writable.Store(false)
		status := websocket.StatusNormalClosure
		if discard {
			status = websocket.StatusGoingAway
		}
		done := make(chan struct{})
		go func() {
			_ = t.conn.Close(status, "")
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(200 * time.Millisecond):
			_ = t.conn.CloseNow()
		}
		t.cancel()
		close(t.done)
	})
	return nil
}

func (t *wsTransport) writerLoop() {
	inFlight := false
	var drainPending []chan struct{}
	notifyDrainedIfIdle := func() {
		if !inFlight && len(t.writeCh) == 0 && len(drainPending) > 0 {
			for _, ch := range drainPending {
				close(ch)
			}
			drainPending = drainPending[:0]
		}
	}

	for {
		notifyDrainedIfIdle()
		select {
		case <-t.ctx.Done():
			for _, ch := range drainPending {
				close(ch)
			}
			return
		case ch := <-t.drainReqCh:
			if !inFlight && len(t.writeCh) == 0 {
				close(ch)
			} else {
				drainPending = append(drainPending, ch)
			}
		case frame := <-t.writeCh:
			inFlight = true
			writeCtx, cancel := context.WithTimeout(t.ctx, wsWriteTimeout)
			err := t.conn.Write(writeCtx, frame.msgType, frame.payload)
			cancel()
			if err != nil {
				inFlight = false
				t.pending.Add(-1)
				if !t.closed.Load() && t.onError != nil {
					t.onError(t, err)
				}
				_ = t.Close(true)
				continue
			}
			if frame.onSent != nil {
				frame.onSent(t)
			}
			inFlight = false
			if int(t.pending.Add(-1)) < cap(t.writeCh)/2 && !t.closed.Load() {
				if !t.writable.Load() {
					t.writable.Store(true)
					if t.onWritable != nil {
						t.onWritable(t)
					}
				}
			}
		}
	}
}

func (t *wsTransport) readerLoop() {
	if t.maxPayload > 0 {
		t.conn.SetReadLimit(t.maxPayload)
	} else if t.maxPayloadUnlimited || t.maxPayload <= 0 {
		// coder/websocket defaults to 32 KiB; -1 explicitly disables the read limit.
		t.conn.SetReadLimit(-1)
	}
	for {
		msgType, data, err := t.conn.Read(t.ctx)
		if err != nil {
			var closeErr error
			if isTransportDisconnectErr(err) {
				closeErr = nil
			} else if errors.Is(err, websocket.ErrMessageTooBig) {
				closeErr = ErrPayloadTooLarge
			} else {
				closeErr = err
			}
			if !t.closed.Load() && t.onError != nil {
				t.onError(t, closeErr)
			}
			_ = t.Close(true)
			return
		}
		var pkt Packet
		if msgType == websocket.MessageBinary {
			pkt = DecodePacketBinary(data)
		} else {
			pkt, err = DecodePacketText(string(data))
			if err != nil {
				if !t.closed.Load() && t.onError != nil {
					t.onError(t, ErrInvalidPacket)
				}
				_ = t.Close(true)
				return
			}
		}
		if t.onPacket != nil {
			t.onPacket(t, pkt)
		}
	}
}

func acceptWebSocket(w http.ResponseWriter, r *http.Request, rc resolvedConfig) (*websocket.Conn, error) {
	opts := &websocket.AcceptOptions{
		// Origin syntax and optional CheckOrigin are verified explicitly before calling Accept.
		InsecureSkipVerify: true,
	}
	if rc.deflateEnabled && !rc.deflateDisabled {
		if rc.deflateNoCtxTakeover {
			opts.CompressionMode = websocket.CompressionNoContextTakeover
		} else {
			opts.CompressionMode = websocket.CompressionContextTakeover
		}
		if rc.deflateThreshold > 0 {
			opts.CompressionThreshold = rc.deflateThreshold
		} else {
			opts.CompressionThreshold = DefaultPerMessageDeflateThreshold
		}
	}
	return websocket.Accept(w, r, opts)
}

func abortUpgrade(w http.ResponseWriter, err *ProtocolError) {
	w.Header().Set("Connection", "close")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusBadRequest)
	_, _ = w.Write([]byte(err.Message))
}

func isWebSocketUpgrade(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	if r.Header.Get("Upgrade") == "" {
		return false
	}
	for _, token := range strings.Split(r.Header.Get("Connection"), ",") {
		if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
			return strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket")
		}
	}
	return false
}

func isTransportDisconnectErr(err error) bool {
	if err == nil {
		return true
	}
	if isNormalWSClose(err) || errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "use of closed network connection") ||
		strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "broken pipe")
}

func isInvalidOriginHeader(origin string) bool {
	if origin == "" {
		return false
	}
	for _, r := range origin {
		// HTAB (0x09) is permitted in HTTP header values; reject control chars (<0x20 except 0x09), DEL (0x7f), and code points > 255
		// (matching official Engine.IO checkInvalidHeaderChar).
		if (r < 0x20 && r != 0x09) || r >= 0x7f {
			return true
		}
	}
	return false
}
