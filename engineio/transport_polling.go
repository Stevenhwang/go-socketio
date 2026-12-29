package engineio

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Direct translation of socket.io/packages/engine.io/lib/transports/polling.ts.

const pollingCloseTimeout = 30 * time.Second

type pollSlot struct {
	req     *http.Request
	w       http.ResponseWriter
	done    chan struct{}
	written bool
}

type pollingTransport struct {
	transportBase
	opts TransportOptions

	writeMu     sync.Mutex
	dataReq     *http.Request
	dataAborted bool
	pollSlot    *pollSlot
	pollWaitCh  chan struct{} // closed when a pollSlot attaches while POST "1" waits briefly
	shouldClose func()
	closeTimer  *time.Timer
	closeGen    uint64
}

func newPollingTransport(query map[string]string, opts TransportOptions) *pollingTransport {
	return &pollingTransport{
		transportBase: initTransportBase(query),
		opts:          opts,
	}
}

func (p *pollingTransport) Name() string {
	return "polling"
}

func (p *pollingTransport) OnRequest(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		p.onPollRequest(w, r)
	case http.MethodPost:
		p.onDataRequest(w, r)
	default:
		w.WriteHeader(http.StatusInternalServerError)
	}
}

// onPollRequest translates official Polling.onPollRequest (polling.ts:59-94).
func (p *pollingTransport) onPollRequest(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	if p.readyState == TransportReadyClosed {
		p.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if p.pollSlot != nil {
		p.mu.Unlock()
		p.emitError(errors.New("overlap from client"))
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	slot := &pollSlot{
		req:  r,
		w:    w,
		done: make(chan struct{}),
	}
	p.pollSlot = slot
	p.writable = true
	if p.pollWaitCh != nil {
		close(p.pollWaitCh)
		p.pollWaitCh = nil
	}
	p.mu.Unlock()

	p.emitReady()

	// Official polling.ts:90-93: if still writable and had a pending close, send noop.
	var sendNoop bool
	p.mu.Lock()
	if p.writable && p.shouldClose != nil {
		sendNoop = true
	}
	p.mu.Unlock()
	if sendNoop {
		p.Send([]Packet{{Type: PacketNoop}})
	}

	// Wait until doWrite finishes writing the response or the client aborts prematurely.
	select {
	case <-slot.done:
		// Response written by doWrite.
	case <-r.Context().Done():
		p.mu.Lock()
		aborted := false
		var onErr func(error)
		if p.pollSlot == slot && !slot.written {
			p.pollSlot = nil
			p.writable = false
			if !p.discarded {
				aborted = true
				if !p.errorNotified {
					p.errorNotified = true
					onErr = p.onError
				}
			}
		}
		p.mu.Unlock()
		if aborted && onErr != nil {
			onErr(errors.New("poll connection closed prematurely"))
		}
	}
}

// onDataRequest translates official Polling.onDataRequest (polling.ts:101-192).
func (p *pollingTransport) onDataRequest(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	if p.dataReq != nil {
		p.mu.Unlock()
		p.emitError(errors.New("data request overlap from client"))
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	p.mu.Unlock()

	mediaType := strings.TrimSpace(strings.Split(r.Header.Get("Content-Type"), ";")[0])
	isBinary := strings.EqualFold(mediaType, "application/octet-stream")
	if isBinary {
		// Official polling.ts:112-115: application/octet-stream is invalid for Engine.IO v4 polling.
		p.emitError(errors.New("invalid content"))
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if r.Body == nil {
		w.WriteHeader(http.StatusBadRequest)
		p.emitError(errors.New("data request connection closed prematurely"))
		return
	}

	p.mu.Lock()
	p.dataReq = r
	p.dataAborted = false
	p.mu.Unlock()

	var timedOut atomic.Bool
	bodyTimeout := p.opts.HTTPRequestBodyTimeout
	var timer *time.Timer
	if bodyTimeout > 0 {
		timer = time.AfterFunc(bodyTimeout, func() {
			p.mu.Lock()
			if p.dataReq == r {
				timedOut.Store(true)
				p.mu.Unlock()
				rc := http.NewResponseController(w)
				_ = rc.SetReadDeadline(time.Now())
				return
			}
			p.mu.Unlock()
		})
		defer timer.Stop()
	}

	maxSize := p.opts.MaxHTTPBufferSize
	maxChunks := p.opts.MaxBufferedChunks

	var buf bytes.Buffer
	var contentLength int64
	chunks := 0
	var readErr error
	readBuf := make([]byte, 4096)

	for {
		n, err := r.Body.Read(readBuf)
		if n > 0 {
			contentLength += int64(n)
			if maxSize > 0 && contentLength > maxSize {
				p.mu.Lock()
				p.dataReq = nil
				p.mu.Unlock()
				rc := http.NewResponseController(w)
				_ = rc.SetReadDeadline(time.Now())
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				// Return promptly so net/http finishes sending the 413 response on the wire before
				// closing the concurrent long-poll GET with Engine.IO packet "1".
				go p.emitErrorAfterFlush(errPayloadTooLarge)
				return
			}
			chunks++
			if maxChunks > 0 && chunks > maxChunks {
				p.mu.Lock()
				p.dataReq = nil
				p.mu.Unlock()
				rc := http.NewResponseController(w)
				_ = rc.SetReadDeadline(time.Now())
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				go p.emitErrorAfterFlush(errTooManyChunks)
				return
			}
			buf.Write(readBuf[:n])
		}
		if err != nil {
			if err != io.EOF {
				readErr = err
			}
			break
		}
	}

	if timer != nil {
		timer.Stop()
	}
	// If the read deadline was touched or timed out right as EOF arrived, restore keep-alive read deadline.
	if timedOut.Load() {
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Time{})
	}

	if readErr != nil || r.Context().Err() != nil {
		p.mu.Lock()
		wasTimedOut := timedOut.Load()
		p.dataReq = nil
		p.mu.Unlock()
		if wasTimedOut {
			w.WriteHeader(http.StatusRequestTimeout)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			p.emitError(errors.New("http request timeout"))
		} else {
			p.emitError(errors.New("data request connection closed prematurely"))
		}
		return
	}

	// Check if transport was aborted or fully closed while reading request body before delivering packets.
	// When TransportReadyClosing, only allow a POST "1" close packet to finish orderly close (never deliver data packets).
	p.mu.Lock()
	abortedBeforeData := p.dataAborted || p.readyState == TransportReadyClosed
	isClosing := p.readyState == TransportReadyClosing
	p.mu.Unlock()
	if !abortedBeforeData {
		if isClosing {
			packets, _ := DecodePayload(buf.String())
			for _, pkt := range packets {
				if pkt.Type == PacketClose {
					p.handleClientClose()
					break
				}
			}
		} else {
			// Official polling.ts:175: deliver payload before writing "ok" response.
			p.onData(buf.String())
		}
	}

	p.mu.Lock()
	aborted := abortedBeforeData || p.dataAborted
	p.dataReq = nil
	p.dataAborted = false
	p.mu.Unlock()

	if aborted {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	// Official polling.ts:177-186: respond 200 "ok" with Content-Type text/html.
	h := w.Header()
	h.Set("Content-Type", "text/html")
	h.Set("Content-Length", "2")
	p.applyCommonHeaders(h, r)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (p *pollingTransport) emitErrorAfterFlush(err error) {
	time.Sleep(15 * time.Millisecond)
	p.mu.Lock()
	closed := p.readyState == TransportReadyClosed
	p.mu.Unlock()
	if !closed {
		p.emitError(err)
	}
}

// onData translates official Polling.onData (polling.ts:200-217).
func (p *pollingTransport) onData(data string) {
	packets, _ := DecodePayload(data)
	for _, pkt := range packets {
		if pkt.Type == PacketClose {
			p.handleClientClose()
			return
		}
		p.emitPacket(pkt)
	}
}

func (p *pollingTransport) handleClientClose() {
	// Guard against loopback scheduling where a concurrent GET poll (e.g. Promise.all([GET, POST "1"]))
	// arrives microseconds after POST "1": give a brief window for an in-flight GET to attach so it
	// receives the "6" noop response before the session is removed.
	p.mu.Lock()
	var waitCh chan struct{}
	if !p.writable && p.readyState == TransportReadyOpen {
		waitCh = make(chan struct{})
		p.pollWaitCh = waitCh
	}
	p.mu.Unlock()
	if waitCh != nil {
		select {
		case <-waitCh:
		case <-time.After(10 * time.Millisecond):
		}
		p.mu.Lock()
		if p.pollWaitCh == waitCh {
			p.pollWaitCh = nil
		}
		p.mu.Unlock()
	}
	p.onClose()
}

// onClose translates official Polling.onClose (polling.ts:224-230).
func (p *pollingTransport) onClose() {
	p.mu.Lock()
	writable := p.writable
	var pendingClose func()
	if p.closeTimer != nil {
		p.closeTimer.Stop()
		p.closeTimer = nil
	}
	p.closeGen++
	if p.shouldClose != nil {
		pendingClose = p.shouldClose
		p.shouldClose = nil
	}
	if p.pollWaitCh != nil {
		close(p.pollWaitCh)
		p.pollWaitCh = nil
	}
	p.mu.Unlock()

	if writable {
		p.Send([]Packet{{Type: PacketNoop}})
	}
	if pendingClose != nil {
		pendingClose()
	}

	if fn, ok := p.markClosedAndTakeCallback(); ok && fn != nil {
		fn()
	}
}

// Send translates official Polling.send (polling.ts:232-258).
func (p *pollingTransport) Send(packets []Packet) {
	_ = p.sendChecked(packets)
}

// sendChecked serializes writes against concurrent Send/doClose calls and reports whether
// a live pollSlot actually consumed and wrote the payload (emitting drain only when written).
func (p *pollingTransport) sendChecked(packets []Packet) bool {
	wrote, closeCb, err := p.sendCheckedInner(packets, false)
	if closeCb != nil {
		closeCb()
	}
	if err != nil {
		p.emitError(err)
		return true
	}
	if !wrote {
		return false
	}
	p.emitDrain()
	return true
}

func (p *pollingTransport) sendCheckedInner(packets []Packet, allowDiscarded bool) (wrote bool, closeCb func(), err error) {
	p.writeMu.Lock()
	wrote, closeCb, err = p.sendCheckedLocked(packets, allowDiscarded)
	p.writeMu.Unlock()
	return wrote, closeCb, err
}

func (p *pollingTransport) sendCheckedLocked(packets []Packet, allowDiscarded bool) (wrote bool, closeCb func(), err error) {
	p.mu.Lock()
	if p.discarded && !allowDiscarded {
		p.mu.Unlock()
		return false, nil, nil
	}
	slot := p.pollSlot
	if slot != nil && slot.written {
		slot = nil
	}
	pendingClose := p.shouldClose
	p.mu.Unlock()

	// Encode before consuming slot so invalid packets always report ErrInvalidPacket even without an attached pollSlot.
	encodePkts := packets
	if pendingClose != nil && (len(packets) == 0 || packets[len(packets)-1].Type != PacketClose) {
		copied := make([]Packet, len(packets), len(packets)+1)
		copy(copied, packets)
		copied = append(copied, Packet{Type: PacketClose})
		encodePkts = copied
	}
	data, encErr := EncodePayload(encodePkts)
	if encErr != nil {
		return true, nil, encErr
	}

	if slot == nil {
		return false, nil, nil
	}

	p.mu.Lock()
	if (p.discarded && !allowDiscarded) || p.pollSlot != slot || slot.written {
		p.mu.Unlock()
		return false, nil, nil
	}
	p.writable = false
	slot.written = true
	p.pollSlot = nil
	if p.shouldClose != nil {
		closeCb = p.shouldClose
		p.shouldClose = nil
	}
	p.mu.Unlock()

	compress := false
	for _, pkt := range encodePkts {
		if pkt.ShouldCompress() {
			compress = true
			break
		}
	}

	p.doWriteSlot(slot, data, compress)
	return true, closeCb, nil
}

func (p *pollingTransport) doWriteSlot(slot *pollSlot, data string, compress bool) {
	req := slot.req
	w := slot.w
	h := w.Header()
	h.Set("Content-Type", "text/plain; charset=UTF-8")
	p.applyCommonHeaders(h, req)

	rawBytes := []byte(data)
	threshold := p.opts.HTTPCompressionThreshold

	useCompression := !p.opts.DisableHTTPCompression && compress && len(rawBytes) >= threshold
	if useCompression {
		if enc := negotiateEncoding(req.Header.Get("Accept-Encoding"), []string{"gzip", "deflate"}); enc != "" {
			level := gzip.DefaultCompression
			if p.opts.HTTPCompressionLevel != nil {
				level = *p.opts.HTTPCompressionLevel
			}
			if level == gzip.NoCompression {
				// Explicit Z_NO_COMPRESSION (0): serve uncompressed.
				useCompression = false
			}
		}
	}
	if useCompression {
		if enc := negotiateEncoding(req.Header.Get("Accept-Encoding"), []string{"gzip", "deflate"}); enc != "" {
			level := gzip.DefaultCompression
			if p.opts.HTTPCompressionLevel != nil {
				level = *p.opts.HTTPCompressionLevel
			}
			var compBuf bytes.Buffer
			var compErr error
			switch enc {
			case "gzip":
				gw, err := gzip.NewWriterLevel(&compBuf, level)
				if err != nil {
					compErr = err
				} else {
					_, compErr = gw.Write(rawBytes)
					if closeErr := gw.Close(); compErr == nil {
						compErr = closeErr
					}
				}
			case "deflate":
				zw, err := zlib.NewWriterLevel(&compBuf, level)
				if err != nil {
					compErr = err
				} else {
					_, compErr = zw.Write(rawBytes)
					if closeErr := zw.Close(); compErr == nil {
						compErr = closeErr
					}
				}
			}
			if compErr == nil {
				h.Set("Content-Encoding", enc)
				h.Set("Content-Length", strconv.Itoa(compBuf.Len()))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(compBuf.Bytes())
				close(slot.done)
				return
			}
		}
	}

	h.Set("Content-Length", strconv.Itoa(len(rawBytes)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(rawBytes)
	close(slot.done)
}

// Discard flags the polling transport as discarded; if an orderly close timer is already armed
// (TransportReadyClosing), immediately abort the 30s wait and tear down the transport.
func (p *pollingTransport) Discard() {
	var pendingClose func()
	p.mu.Lock()
	p.discarded = true
	if p.readyState == TransportReadyClosing {
		if p.closeTimer != nil {
			p.closeTimer.Stop()
			p.closeTimer = nil
		}
		p.closeGen++
		if p.dataReq != nil {
			p.dataAborted = true
		}
		if p.pollSlot != nil && !p.pollSlot.written {
			slot := p.pollSlot
			slot.written = true
			p.pollSlot = nil
			p.writable = false
			close(slot.done)
		}
		pendingClose = p.shouldClose
		p.shouldClose = nil
	}
	p.mu.Unlock()
	if pendingClose != nil {
		pendingClose()
	}
}

// Close translates official Transport.close (transport.ts:134-139).
func (p *pollingTransport) Close(fn func()) {
	p.mu.Lock()
	if p.readyState == TransportReadyClosed {
		p.mu.Unlock()
		if fn != nil {
			fn()
		}
		return
	}
	if p.readyState == TransportReadyClosing {
		if p.discarded {
			// Forced close / Shutdown during an armed 30s orderly close: abort immediately.
			if p.closeTimer != nil {
				p.closeTimer.Stop()
				p.closeTimer = nil
			}
			p.closeGen++
			if p.dataReq != nil {
				p.dataAborted = true
			}
			if p.pollSlot != nil && !p.pollSlot.written {
				slot := p.pollSlot
				slot.written = true
				p.pollSlot = nil
				p.writable = false
				close(slot.done)
			}
			pendingClose := p.shouldClose
			p.shouldClose = nil
			p.readyState = TransportReadyClosed
			p.writable = false
			p.mu.Unlock()
			if pendingClose != nil {
				pendingClose()
			}
			if fn != nil {
				fn()
			}
			return
		}
		if fn != nil {
			prev := p.shouldClose
			p.shouldClose = func() {
				if prev != nil {
					prev()
				}
				fn()
			}
		}
		p.mu.Unlock()
		return
	}
	p.readyState = TransportReadyClosing
	p.mu.Unlock()

	p.doClose(fn)
}

// doClose translates official Polling.doClose (polling.ts:355-383).
func (p *pollingTransport) doClose(fn func()) {
	p.mu.Lock()
	if p.dataReq != nil {
		p.dataAborted = true
	}

	var closeTimer *time.Timer
	p.closeGen++
	gen := p.closeGen
	if p.closeTimer != nil {
		p.closeTimer.Stop()
		p.closeTimer = nil
	}

	var closeOnce sync.Once
	onClose := func() {
		closeOnce.Do(func() {
			p.mu.Lock()
			if p.closeGen == gen && p.closeTimer != nil {
				p.closeTimer.Stop()
				p.closeTimer = nil
			}
			// If a GET poll is still waiting while discarded, unblock ServeHTTP cleanly.
			if p.discarded && p.pollSlot != nil && !p.pollSlot.written {
				slot := p.pollSlot
				slot.written = true
				p.pollSlot = nil
				p.writable = false
				close(slot.done)
			}
			p.mu.Unlock()
			if fn != nil {
				fn()
			}
			p.onClose()
		})
	}

	writable := p.writable
	discarded := p.discarded
	if writable {
		p.shouldClose = onClose
		p.mu.Unlock()
		p.writeMu.Lock()
		p.mu.Lock()
		stillPending := p.shouldClose != nil && p.writable && p.pollSlot != nil && !p.pollSlot.written
		p.mu.Unlock()
		if !stillPending {
			p.writeMu.Unlock()
			p.mu.Lock()
			leftover := p.shouldClose
			p.shouldClose = nil
			p.mu.Unlock()
			if leftover != nil {
				leftover()
			} else {
				onClose()
			}
			return
		}
		wrote, closeCb, err := p.sendCheckedLocked([]Packet{{Type: PacketClose}}, true)
		p.writeMu.Unlock()
		if closeCb != nil {
			closeCb()
		} else if !wrote {
			p.mu.Lock()
			leftover := p.shouldClose
			p.shouldClose = nil
			p.mu.Unlock()
			if leftover != nil {
				leftover()
			} else {
				onClose()
			}
		}
		if err != nil {
			p.emitError(err)
			return
		}
		if wrote {
			p.emitDrain()
		}
		return
	}
	if discarded {
		p.mu.Unlock()
		onClose()
		return
	}

	// Buffer orderly close until next poll GET arrives or 30s timeout expires (polling.ts:378-382).
	p.shouldClose = onClose
	closeTimer = time.AfterFunc(pollingCloseTimeout, onClose)
	p.closeTimer = closeTimer
	p.mu.Unlock()
}

// applyCommonHeaders translates official Polling.headers (polling.ts:392-404).
func (p *pollingTransport) applyCommonHeaders(h http.Header, r *http.Request) {
	if r != nil {
		ua := r.Header.Get("User-Agent")
		if strings.Contains(ua, ";MSIE") || strings.Contains(ua, "Trident/") {
			h.Set("X-XSS-Protection", "0")
		}
	}
	h.Set("Cache-Control", "no-store")
	p.emitHeaders(h, r)
}

// negotiateEncoding translates accepts(req).encodings(candidates) (used at polling.ts:310).
func negotiateEncoding(header string, candidates []string) string {
	header = strings.TrimSpace(header)
	if header == "" {
		return ""
	}

	type encQ struct {
		name string
		q    float64
	}
	var parsed []encQ
	hasStar := false
	starQ := 0.0

	for part := range strings.SplitSeq(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		segs := strings.Split(part, ";")
		name := strings.ToLower(strings.TrimSpace(segs[0]))
		q := 1.0
		for _, param := range segs[1:] {
			param = strings.TrimSpace(param)
			if strings.HasPrefix(strings.ToLower(param), "q=") {
				if v, err := strconv.ParseFloat(strings.TrimSpace(param[2:]), 64); err == nil {
					q = v
				}
			}
		}
		if name == "*" {
			hasStar = true
			starQ = q
		} else {
			parsed = append(parsed, encQ{name: name, q: q})
		}
	}

	best := ""
	bestQ := 0.0
	for _, cand := range candidates {
		allowed := false
		qVal := 0.0
		found := false
		for _, p := range parsed {
			if p.name == cand {
				found = true
				allowed = p.q > 0
				qVal = p.q
				break
			}
		}
		if !found && hasStar && starQ > 0 {
			allowed = true
			qVal = starQ
		}
		if allowed && qVal > bestQ {
			best = cand
			bestQ = qVal
		}
	}
	return best
}
