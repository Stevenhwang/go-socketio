package engineio

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	wsWriteTimeout     = 15 * time.Second
	wsGracefulDrainMax = 200 * time.Millisecond
	wsHighWaterMark    = 64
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

	writeMu      sync.Mutex
	writeQueue   []wsFrame
	drainWaiters []chan struct{}
	writeSignal  chan struct{}

	ctx             context.Context
	cancel          context.CancelFunc
	done            chan struct{}
	readerOnce      sync.Once
	readerStarted   atomic.Bool
	closeOnce       sync.Once
	writable        atomic.Bool
	pending         atomic.Int32
	closed          atomic.Bool
	closeAfterDrain atomic.Bool
	writerLoopGID   atomic.Uint64
	state           atomic.Int32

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
		writeSignal:         make(chan struct{}, 1),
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
		t.readerStarted.Store(true)
		go t.readerLoop()
	})
}

func (t *wsTransport) Name() TransportName        { return TransportWebSocket }
func (t *wsTransport) SupportsBinary() bool       { return t.supportsBinary }
func (t *wsTransport) ReadyState() TransportState { return TransportState(t.state.Load()) }
func (t *wsTransport) IsWritable() bool           { return !t.closed.Load() && t.writable.Load() }
func (t *wsTransport) isWritable() bool           { return t.IsWritable() }

func (t *wsTransport) signalWriter() {
	select {
	case t.writeSignal <- struct{}{}:
	default:
	}
}

func (t *wsTransport) notifyDrainedLocked() {
	if len(t.writeQueue) == 0 && t.pending.Load() == 0 && len(t.drainWaiters) > 0 {
		for _, ch := range t.drainWaiters {
			close(ch)
		}
		t.drainWaiters = nil
	}
}

func (t *wsTransport) Send(packets []Packet) error {
	return t.SendWithCallback(packets, nil)
}

func (t *wsTransport) SendWithCallback(packets []Packet, onLastSent func(Transport)) error {
	if t.closed.Load() {
		return ErrTransportClosed
	}
	n := len(packets)
	if n == 0 {
		return nil
	}
	frames := make([]wsFrame, 0, n)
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
		frames = append(frames, frame)
	}

	t.writeMu.Lock()
	if t.closed.Load() {
		t.writeMu.Unlock()
		return ErrTransportClosed
	}
	t.writeQueue = append(t.writeQueue, frames...)
	newPending := t.pending.Add(int32(len(frames)))
	if int(newPending) >= wsHighWaterMark {
		t.writable.Store(false)
	}
	t.writeMu.Unlock()
	t.signalWriter()
	return nil
}

func (t *wsTransport) waitForDrain(timeout time.Duration) {
	if t.closed.Load() {
		return
	}
	drained := make(chan struct{})
	t.writeMu.Lock()
	if t.closed.Load() || (len(t.writeQueue) == 0 && t.pending.Load() == 0) {
		t.writeMu.Unlock()
		return
	}
	t.drainWaiters = append(t.drainWaiters, drained)
	t.writeMu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-drained:
	case <-t.ctx.Done():
	case <-timer.C:
	}
}

func (t *wsTransport) currentGID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	s := string(buf[:n])
	const prefix = "goroutine "
	if !strings.HasPrefix(s, prefix) {
		return 0
	}
	s = s[len(prefix):]
	var id uint64
	for i := 0; i < len(s) && s[i] >= '0' && s[i] <= '9'; i++ {
		id = id*10 + uint64(s[i]-'0')
	}
	return id
}

func (t *wsTransport) Close(discard bool) error {
	// If graceful Close(false) is invoked synchronously from inside SendOptions.OnSent
	// on writerLoop itself, do not block writerLoop in waitForDrain(200ms) (which would
	// deadlock draining and drop queued frames). Instead let writerLoop finish draining
	// remaining queued frames and then finalize closure.
	if !discard && t.writerLoopGID.Load() != 0 && t.writerLoopGID.Load() == t.currentGID() {
		t.state.Store(int32(TransportClosing))
		t.closeAfterDrain.Store(true)
		t.signalWriter()
		return nil
	}
	if !discard && !t.closed.Load() {
		t.state.Store(int32(TransportClosing))
		t.waitForDrain(wsGracefulDrainMax)
	}
	t.finalizeClose(discard)
	return nil
}

func (t *wsTransport) finalizeClose(discard bool) {
	t.closeOnce.Do(func() {
		t.closed.Store(true)
		t.state.Store(int32(TransportClosed))
		t.writable.Store(false)

		// Discard queued frames and wake any drain waiters immediately.
		t.writeMu.Lock()
		t.writeQueue = nil
		for _, ch := range t.drainWaiters {
			close(ch)
		}
		t.drainWaiters = nil
		t.writeMu.Unlock()

		status := websocket.StatusNormalClosure
		if discard {
			status = websocket.StatusGoingAway
		}

		// When discarding or when no readerLoop is running (e.g. rejected upgrade),
		// cancel immediately and close the underlying connection without blocking on
		// coder/websocket's 5s waitCloseHandshake/waitGoroutines deadlock.
		if discard || !t.readerStarted.Load() {
			t.cancel()
			_ = t.conn.CloseNow()
			close(t.done)
			return
		}

		done := make(chan struct{})
		go func() {
			_ = t.conn.Close(status, "")
			close(done)
		}()
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-done:
			timer.Stop()
		case <-timer.C:
		}
		// Cancel BEFORE CloseNow so readerLoop's Read(t.ctx) releases coder/websocket's readMu
		// and CloseNow cannot block in waitGoroutines waiting on Close's waitCloseHandshake.
		t.cancel()
		_ = t.conn.CloseNow()
		close(t.done)
	})
}

func (t *wsTransport) popFrame() (wsFrame, bool) {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	if len(t.writeQueue) == 0 {
		return wsFrame{}, false
	}
	f := t.writeQueue[0]
	// Clear reference to allow GC and avoid unbounded backing array retention.
	t.writeQueue[0] = wsFrame{}
	t.writeQueue = t.writeQueue[1:]
	if len(t.writeQueue) == 0 {
		t.writeQueue = nil
	}
	return f, true
}

func (t *wsTransport) writerLoop() {
	t.writerLoopGID.Store(t.currentGID())
	defer t.writerLoopGID.Store(0)

	for {
		t.writeMu.Lock()
		t.notifyDrainedLocked()
		hasNext := len(t.writeQueue) > 0
		t.writeMu.Unlock()

		if !hasNext {
			if t.closeAfterDrain.Load() {
				t.finalizeClose(false)
				return
			}
			select {
			case <-t.ctx.Done():
				return
			case <-t.writeSignal:
				continue
			}
		}

		frame, ok := t.popFrame()
		if !ok {
			continue
		}
		if t.ctx.Err() != nil {
			t.pending.Add(-1)
			return
		}

		writeCtx, cancel := context.WithTimeout(t.ctx, wsWriteTimeout)
		err := t.conn.Write(writeCtx, frame.msgType, frame.payload)
		cancel()

		if err != nil {
			t.pending.Add(-1)
			if !t.closed.Load() && t.onError != nil {
				t.onError(t, err)
			}
			t.finalizeClose(true)
			return
		}
		rem := t.pending.Add(-1)
		t.writeMu.Lock()
		t.notifyDrainedLocked()
		idle := len(t.writeQueue) == 0
		t.writeMu.Unlock()

		if !t.closed.Load() && (idle || int(rem) < wsHighWaterMark) {
			if !t.writable.Load() {
				t.writable.Store(true)
				if t.onWritable != nil {
					t.onWritable(t)
				}
			}
		}
		if frame.onSent != nil {
			frame.onSent(t)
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
