package engineio

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// Direct translation of socket.io/packages/engine.io/lib/transports/websocket.ts.

const wsWriteTimeout = 10 * time.Second

type wsTransport struct {
	transportBase
	conn            *websocket.Conn
	sendMu          sync.Mutex
	writeMu         sync.Mutex
	closeCtx        context.Context
	closeCancel     context.CancelFunc
	startReading    chan struct{}
	startOnce       sync.Once
	dispatchCh      chan Packet
	dispatchOnce    sync.Once
	readErrored     bool
	pendingCloseFns []func()
}

func newWebSocketTransport(conn *websocket.Conn, query map[string]string) *wsTransport {
	closeCtx, closeCancel := context.WithCancel(context.Background())
	t := &wsTransport{
		transportBase: initTransportBase(query),
		conn:          conn,
		closeCtx:      closeCtx,
		closeCancel:   closeCancel,
		startReading:  make(chan struct{}),
		dispatchCh:    make(chan Packet, 64),
	}
	t.writable = true
	go t.dispatchLoop()
	go t.readLoop()
	return t
}

func (t *wsTransport) enableRead() {
	t.startOnce.Do(func() {
		close(t.startReading)
	})
}

func (t *wsTransport) closeDispatch() {
	t.dispatchOnce.Do(func() {
		close(t.dispatchCh)
	})
}

// dispatchLoop delivers incoming packets in strict FIFO order without blocking conn.Read()
// (preventing deadlocks when an event handler blocks on EmitWithAck and keeping heartbeat reads unblocked).
func (t *wsTransport) dispatchLoop() {
	for pkt := range t.dispatchCh {
		t.emitPacket(pkt)
	}
}

func (t *wsTransport) Name() string {
	return "websocket"
}

func (t *wsTransport) OnRequest(w http.ResponseWriter, r *http.Request) {}

// readLoop delivers incoming WebSocket frames matching websocket.ts:20-26.
func (t *wsTransport) readLoop() {
	select {
	case <-t.startReading:
	case <-t.closeCtx.Done():
		t.closeDispatch()
		return
	}
	defer t.closeDispatch()
	if t.conn == nil {
		return
	}

	for {
		msgType, data, err := t.conn.Read(t.closeCtx)
		if err != nil {
			// If the message exceeded MaxHTTPBufferSize, coder/websocket queued a StatusMessageTooBig (1009)
			// close frame. Complete the close handshake cleanly so the peer receives CloseEvent code 1009
			// (matching official ws server.ts:926 + websocket.ts:25 and engine.io-client/test/socket.js:237).
			if errors.Is(err, websocket.ErrMessageTooBig) {
				t.mu.Lock()
				t.readErrored = true
				stillOpen := t.readyState == TransportReadyOpen
				t.mu.Unlock()
				// coder/websocket already wrote the RFC 6455 StatusMessageTooBig (1009) close frame
				// before returning ErrMessageTooBig; yield briefly so the peer receives CloseEvent code 1009
				// before clearTransport() calls CloseNow().
				time.Sleep(25 * time.Millisecond)
				if stillOpen {
					t.emitError(err)
				} else if fn, ok := t.markClosedAndTakeCallback(); ok && fn != nil {
					fn()
				}
				return
			}
			// If transport is still open and read failed abnormally (e.g. TCP reset),
			// emit transport error (CloseReasonTransportError, err); otherwise emit close (CloseReasonTransportClose).
			t.mu.Lock()
			stillOpen := t.readyState == TransportReadyOpen
			t.readErrored = true
			t.mu.Unlock()
			if stillOpen && websocket.CloseStatus(err) == -1 && !errors.Is(err, context.Canceled) {
				t.emitError(err)
				return
			}
			// Official websocket.ts:25: socket.once("close", this.onClose.bind(this)).
			if fn, ok := t.markClosedAndTakeCallback(); ok && fn != nil {
				fn()
			}
			return
		}

		var pkt Packet
		if msgType == websocket.MessageBinary {
			pkt = DecodePacketBinary(data)
		} else {
			var decErr error
			pkt, decErr = DecodePacketText(string(data))
			if decErr != nil {
				pkt = ErrorPacket()
			}
		}
		select {
		case t.dispatchCh <- pkt:
		case <-t.closeCtx.Done():
			return
		}
	}
}

// Send translates official WebSocket.send (websocket.ts:44-105).
func (t *wsTransport) Send(packets []Packet) {
	if len(packets) == 0 || t.conn == nil {
		return
	}
	t.sendMu.Lock()
	t.mu.Lock()
	if t.readyState != TransportReadyOpen {
		t.mu.Unlock()
		t.sendMu.Unlock()
		return
	}
	t.writable = false
	t.mu.Unlock()

	t.writeMu.Lock()
	var writeErr error
	for _, pkt := range packets {
		text, bin, isBin, err := EncodePacket(pkt, t.supportsBinary)
		if err != nil {
			writeErr = err
			break
		}
		writeCtx, cancel := context.WithTimeout(t.closeCtx, wsWriteTimeout)
		if isBin {
			writeErr = t.conn.Write(writeCtx, websocket.MessageBinary, bin)
		} else {
			writeErr = t.conn.Write(writeCtx, websocket.MessageText, []byte(text))
		}
		cancel()
		if writeErr != nil {
			break
		}
	}
	t.writeMu.Unlock()

	if writeErr != nil {
		t.mu.Lock()
		closedOrClosing := t.readyState != TransportReadyOpen
		t.mu.Unlock()
		t.sendMu.Unlock()
		if !closedOrClosing {
			// Official websocket.ts:98-99: this.onError("write error", err.stack).
			t.emitError(writeErr)
		}
		return
	}

	// Official websocket.ts:101-103: emit("drain"); this.writable = true; emit("ready");
	t.mu.Lock()
	if t.readyState != TransportReadyOpen {
		t.mu.Unlock()
		t.sendMu.Unlock()
		return
	}
	t.mu.Unlock()

	t.emitDrain()

	t.mu.Lock()
	if t.readyState != TransportReadyOpen {
		t.mu.Unlock()
		t.sendMu.Unlock()
		return
	}
	t.writable = true
	t.mu.Unlock()
	t.sendMu.Unlock()

	t.emitReady()
}

// Close translates official Transport.close (transport.ts:134-139).
func (t *wsTransport) Close(fn func()) {
	t.mu.Lock()
	if t.readyState == TransportReadyClosed {
		t.mu.Unlock()
		if fn != nil {
			fn()
		}
		return
	}
	if t.readyState == TransportReadyClosing {
		if fn != nil {
			t.pendingCloseFns = append(t.pendingCloseFns, fn)
		}
		t.mu.Unlock()
		return
	}
	t.readyState = TransportReadyClosing
	if fn != nil {
		t.pendingCloseFns = append(t.pendingCloseFns, fn)
	}
	discarded := t.discarded
	t.mu.Unlock()

	t.doClose(discarded)
}

// doClose translates official WebSocket.doClose (websocket.ts:107-111).
func (t *wsTransport) doClose(discarded bool) {
	t.mu.Lock()
	readErrored := t.readErrored
	conn := t.conn
	t.mu.Unlock()

	if discarded || readErrored || conn == nil {
		t.enableRead()
		t.closeCancel()
		// Connection is discarded or read side has already failed: tear down immediately.
		if conn != nil {
			_ = conn.CloseNow()
		}
	} else {
		// Perform the RFC 6455 close handshake before canceling t.closeCtx so readLoop can
		// cleanly process the peer's close reply frame.
		done := make(chan struct{})
		go func() {
			// Official ws.close() sends a close frame with no status code (StatusNoStatusRcvd).
			_ = conn.Close(websocket.StatusNoStatusRcvd, "")
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(200 * time.Millisecond):
			// Unresponsive peer did not complete close handshake within 200ms; force-close asynchronously
			// so Close()/Shutdown() never stalls for coder/websocket's 5s handshake timeout.
			t.closeCancel()
			go func() {
				_ = conn.CloseNow()
				<-done
			}()
		}
		t.enableRead()
		t.closeCancel()
	}
	// Transition to closed and drain all pending close callbacks registered while closing.
	t.mu.Lock()
	t.readyState = TransportReadyClosed
	t.writable = false
	fns := t.pendingCloseFns
	t.pendingCloseFns = nil
	t.mu.Unlock()
	for _, f := range fns {
		if f != nil {
			f()
		}
	}
	// Because Close() already transitioned readyState to TransportReadyClosing,
	// markClosedAndTakeCallback() completes the closed transition without firing
	// onClose (which would otherwise race ahead of fn and report "transport close").
	if closeFn, ok := t.markClosedAndTakeCallback(); ok && closeFn != nil {
		closeFn()
	}
}
