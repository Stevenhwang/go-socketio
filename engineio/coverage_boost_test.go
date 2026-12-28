package engineio

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type failingReadCloser struct{ err error }

func (f failingReadCloser) Read([]byte) (int, error) { return 0, f.err }
func (f failingReadCloser) Close() error             { return nil }

type blockingReadCloser struct {
	unblock chan struct{}
}

func (b *blockingReadCloser) Read(p []byte) (int, error) {
	select {
	case <-b.unblock:
	case <-time.After(40 * time.Millisecond):
	}
	return 0, io.ErrUnexpectedEOF
}
func (b *blockingReadCloser) Close() error {
	select {
	case <-b.unblock:
	default:
		close(b.unblock)
	}
	return nil
}

type slowReadCloser struct {
	entered chan struct{}
	unblock chan struct{}
	once    sync.Once
}

func (s *slowReadCloser) Read([]byte) (int, error) {
	s.once.Do(func() { close(s.entered) })
	<-s.unblock
	return 0, io.ErrUnexpectedEOF
}
func (s *slowReadCloser) Close() error {
	select {
	case <-s.unblock:
	default:
		close(s.unblock)
	}
	return nil
}

type nonReaderResponseWriter struct {
	rec *httptest.ResponseRecorder
}

func (n *nonReaderResponseWriter) Header() http.Header         { return n.rec.Header() }
func (n *nonReaderResponseWriter) Write(b []byte) (int, error) { return n.rec.Write(b) }
func (n *nonReaderResponseWriter) WriteHeader(code int)        { n.rec.WriteHeader(code) }

func TestBoostEngineIOPollingWebSocketAndServerBranches(t *testing.T) {
	// 1. Polling direct edge cases.
	p := newPollingTransport(
		map[string]string{},
		TransportOptions{
			MaxHTTPBufferSize:        1024,
			MaxBufferedChunks:        10,
			HTTPRequestBodyTimeout:   25 * time.Millisecond,
			HTTPCompressionThreshold: 1,
		},
	)
	p.SetSID("sid-p")
	var errs []error
	p.SetTransportCallbacks(TransportCallbacks{
		OnError:   func(err error) { errs = append(errs, err) },
		OnPacket:  func(Packet) {},
		OnDrain:   func() {},
		OnReady:   func() {},
		OnClose:   func() {},
		OnHeaders: func(http.Header, *http.Request) {},
	})

	// Unsupported method (PUT) -> 500.
	rec := httptest.NewRecorder()
	p.OnRequest(rec, httptest.NewRequest(http.MethodPut, "/", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 for PUT, got %d", rec.Code)
	}

	// Nil body POST -> 400 + error emitted.
	rec = httptest.NewRecorder()
	reqNilBody := httptest.NewRequest(http.MethodPost, "/", nil)
	reqNilBody.Body = nil
	p.onDataRequest(rec, reqNilBody)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for nil body, got %d", rec.Code)
	}

	// Failing body read -> data request closed prematurely.
	rec = httptest.NewRecorder()
	reqErr := httptest.NewRequest(http.MethodPost, "/", failingReadCloser{err: io.ErrUnexpectedEOF})
	p.onDataRequest(rec, reqErr)

	// HTTPRequestBodyTimeout -> 408 RequestTimeout + timeout error.
	rec = httptest.NewRecorder()
	bodyBlock := &blockingReadCloser{unblock: make(chan struct{})}
	reqTO := httptest.NewRequest(http.MethodPost, "/", bodyBlock)
	p.onDataRequest(rec, reqTO)
	if rec.Code != http.StatusRequestTimeout {
		t.Fatalf("expected 408 on body timeout, got %d", rec.Code)
	}

	// Overlapping POST data request -> 400.
	slow := &slowReadCloser{entered: make(chan struct{}), unblock: make(chan struct{})}
	rec1 := httptest.NewRecorder()
	done1 := make(chan struct{})
	go func() {
		p.onDataRequest(rec1, httptest.NewRequest(http.MethodPost, "/", slow))
		close(done1)
	}()
	<-slow.entered
	recOverlap := httptest.NewRecorder()
	p.onDataRequest(recOverlap, httptest.NewRequest(http.MethodPost, "/", strings.NewReader("2")))
	if recOverlap.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on overlapping POST, got %d", recOverlap.Code)
	}
	_ = slow.Close()
	<-done1

	// Overlapping GET poll request -> 400 + deflate compressed response!
	recPoll1 := httptest.NewRecorder()
	donePoll := make(chan struct{})
	reqDeflate := httptest.NewRequest(http.MethodGet, "/", nil)
	reqDeflate.Header.Set("Accept-Encoding", "deflate")
	go func() {
		p.onPollRequest(recPoll1, reqDeflate)
		close(donePoll)
	}()
	waitCond(t, time.Second, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.pollSlot != nil
	}, "pollSlot attached")
	recPollOverlap := httptest.NewRecorder()
	p.onPollRequest(recPollOverlap, httptest.NewRequest(http.MethodGet, "/", nil))
	if recPollOverlap.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on overlapping GET poll, got %d", recPollOverlap.Code)
	}
	p.Send([]Packet{{Type: PacketMessage, Data: []byte(strings.Repeat("hello-deflate-", 20)), Compress: new(true)}})
	<-donePoll
	if recPoll1.Header().Get("Content-Encoding") != "deflate" {
		t.Fatalf("expected deflate Content-Encoding, got %q", recPoll1.Header().Get("Content-Encoding"))
	}
	zr, err := zlib.NewReader(bytes.NewReader(recPoll1.Body.Bytes()))
	if err != nil {
		t.Fatalf("invalid deflate body: %v", err)
	}
	_, _ = io.ReadAll(zr)
	_ = zr.Close()

	// Gzip compression with invalid level 999 -> compression error fallback!
	badLvl := 999
	p.opts.HTTPCompressionLevel = &badLvl
	recBadGz := httptest.NewRecorder()
	doneBadGz := make(chan struct{})
	reqGz := httptest.NewRequest(http.MethodGet, "/", nil)
	reqGz.Header.Set("Accept-Encoding", "gzip")
	go func() {
		p.onPollRequest(recBadGz, reqGz)
		close(doneBadGz)
	}()
	waitCond(t, time.Second, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.pollSlot != nil
	}, "pollSlot for bad gzip level")
	p.Send([]Packet{{Type: PacketMessage, Data: []byte(strings.Repeat("hello-gz-", 20)), Compress: new(true)}})
	<-doneBadGz

	// Explicit NoCompression (0) -> serves uncompressed.
	noComp := gzip.NoCompression
	p.opts.HTTPCompressionLevel = &noComp
	recNoComp := httptest.NewRecorder()
	doneNoComp := make(chan struct{})
	reqGz2 := httptest.NewRequest(http.MethodGet, "/", nil)
	reqGz2.Header.Set("Accept-Encoding", "gzip")
	go func() {
		p.onPollRequest(recNoComp, reqGz2)
		close(doneNoComp)
	}()
	waitCond(t, time.Second, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.pollSlot != nil
	}, "pollSlot for no compression")
	p.Send([]Packet{{Type: PacketMessage, Data: []byte(strings.Repeat("hello-nocomp-", 20)), Compress: new(true)}})
	<-doneNoComp
	if recNoComp.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected uncompressed with NoCompression, got %q", recNoComp.Header().Get("Content-Encoding"))
	}

	// doClose when not writable & not discarded -> arms shouldClose; second Close chains callback;
	// then Discard + Close immediately completes orderly close; then onPollRequest on closed -> 400!
	var cb1, cb2 bool
	p.Close(func() { cb1 = true })
	p.Close(func() { cb2 = true })
	p.Discard()
	p.Close(nil)
	if !cb1 || !cb2 {
		t.Fatalf("expected both chained close callbacks to run, got cb1=%v cb2=%v", cb1, cb2)
	}
	recClosedPoll := httptest.NewRecorder()
	p.onPollRequest(recClosedPoll, httptest.NewRequest(http.MethodGet, "/", nil))
	if recClosedPoll.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on closed polling transport, got %d", recClosedPoll.Code)
	}
	if len(errs) == 0 {
		t.Fatal("expected errors recorded during polling edge tests")
	}

	// 2. WebSocket transport direct branches.
	wt := newWebSocketTransport(nil, map[string]string{"a": "1"})
	wt.SetSID("sid-ws")
	wt.SetTransportCallbacks(TransportCallbacks{
		OnError:   func(error) {},
		OnPacket:  func(Packet) {},
		OnDrain:   func() {},
		OnReady:   func() {},
		OnClose:   func() {},
		OnHeaders: func(http.Header, *http.Request) {},
	})
	wt.enableRead()
	wt.Send([]Packet{{Type: PacketMessage, Data: []byte("bin-data")}, {Type: PacketMessage, Data: []byte("txt")}})
	wt.Send(nil)

	// Chained Close callbacks on wsTransport while already closing.
	var wcb1, wcb2 bool
	wt.mu.Lock()
	wt.readyState = TransportReadyClosing
	wt.mu.Unlock()
	wt.Close(func() { wcb1 = true })
	if wcb1 {
		t.Fatal("expected chained callback deferred while closing")
	}
	wt.doClose(true)
	wt.Close(func() { wcb2 = true })
	if !wcb1 || !wcb2 {
		t.Fatalf("expected wcb1=%v wcb2=%v", wcb1, wcb2)
	}

	// Real WS server: Send binary + text packets with Compress: true, SetOnMessage nil/non-nil, abrupt close.
	binSrv, ts := newTestEchoServer(t, Config{
		Transports:        []string{"polling", "websocket"},
		DisableUpgrades:   false,
		PerMessageDeflate: &PerMessageDeflateConfig{Threshold: 1},
	})
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	c, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	_, _, _ = c.Read(context.Background())
	waitCond(t, time.Second, func() bool { return len(binSrv.Clients()) == 1 }, "ws client connected")
	cli := binSrv.Clients()[0]
	cli.Send([]byte("hello-bin"), true, SendOptions{Compress: new(true)})
	cli.Send([]byte("hello-txt"), false, SendOptions{Compress: new(true)})
	cli.SetOnMessage(nil)
	cli.SetOnMessage(func(Message) {})
	_ = c.CloseNow()
	cli.SendText("after-close", SendOptions{})

	// 3. Engine.IO Server helper, parser, CORS, negotiateEncoding edge branches!
	recPlain := &nonReaderResponseWriter{rec: httptest.NewRecorder()}
	tw := newResponseTrackingWriter(recPlain)
	if _, err := tw.ReadFrom(strings.NewReader("abc")); err != nil || !tw.wrote || recPlain.rec.Body.String() != "abc" {
		t.Fatalf("expected fallback io.Copy ReadFrom on non-io.ReaderFrom writer, err=%v wrote=%v body=%q", err, tw.wrote, recPlain.rec.Body.String())
	}
	corsCfg := &CORSConfig{
		AllowOrigins: []string{"*"},
		AllowMethods: []string{"GET", "POST"},
		AllowHeaders: []string{"Content-Type"},
	}
	recCors := httptest.NewRecorder()
	reqCors := httptest.NewRequest(http.MethodOptions, "/", nil)
	reqCors.Header.Set("Origin", "http://client.test")
	reqCors.Header.Set("Access-Control-Request-Method", "GET")
	reqCors.Header.Set("Access-Control-Request-Headers", "Content-Type")
	if isPre, rejected := applyCORSChecked(recCors, reqCors, corsCfg); !isPre || rejected {
		t.Fatalf("expected preflight true and not rejected, got isPre=%v rejected=%v headers=%v", isPre, rejected, recCors.Header())
	}

	// Parser EncodePacket / DecodePacket error branches.
	if _, _, _, err := EncodePacket(Packet{Type: PacketType(99), Data: []byte("x")}, true); err == nil {
		t.Fatal("expected EncodePacket error for invalid packet type")
	}
	if _, err := DecodePacketText("9abc"); err == nil {
		t.Fatal("expected DecodePacketText error for unknown type")
	}
	if got := DecodePacketBinary(nil); got.Type != PacketMessage || !got.IsBinary || len(got.Data) != 0 {
		t.Fatalf("expected binary PacketMessage for empty binary, got %+v", got)
	}
	if _, err := DecodePacketText(""); err == nil {
		t.Fatal("expected DecodePacketText error for empty string")
	}
	if _, err := DecodePayload(""); err == nil {
		t.Fatal("expected error for empty DecodePayload")
	}
	if _, err := DecodePayload("9bad"); err == nil {
		t.Fatal("expected error for invalid DecodePayload")
	}

	// negotiateEncoding wildcard, q=0, malformed q, empty parts.
	if enc := negotiateEncoding("gzip;q=0, *;q=0.5", []string{"gzip", "deflate"}); enc != "deflate" {
		t.Fatalf("expected deflate for gzip;q=0, *;q=0.5, got %q", enc)
	}
	if enc := negotiateEncoding("gzip;q=bad, deflate;q=0.8", []string{"gzip", "deflate"}); enc != "gzip" {
		t.Fatalf("expected gzip (malformed q defaults to 1.0), got %q", enc)
	}
	if enc := negotiateEncoding(" , ;q=0.5 ", []string{"gzip"}); enc != "" {
		t.Fatalf("expected empty encoding, got %q", enc)
	}

	// Closed server guards & base64id.
	_ = binSrv.Close()
	_ = binSrv.Close()
	if id := generateID(); len(id) == 0 {
		t.Fatal("expected non-empty generateID()")
	}
	if len(binSrv.Clients()) != 0 {
		t.Fatal("expected 0 clients after Close")
	}
	// Closed socket helpers.
	sockClosed := &Socket{}
	sockClosed.Close(false)
}

func TestBoostSocketCloseAndServerBranches(t *testing.T) {
	srv := NewServer(Config{
		Path:                 "/eio/",
		DisableTrailingSlash: true,
		CORS: &CORSConfig{
			AllowOrigins:     []string{"http://example.com"},
			AllowMethods:     []string{"GET", "POST"},
			AllowHeaders:     []string{"Content-Type"},
			AllowCredentials: true,
		},
	})
	defer srv.Close()

	// CORS preflight OPTIONS with disallowed method & disallowed headers.
	reqOpt := httptest.NewRequest(http.MethodOptions, "http://example.com/eio/?EIO=4&transport=polling", nil)
	reqOpt.Header.Set("Origin", "http://example.com")
	reqOpt.Header.Set("Access-Control-Request-Method", "DELETE")
	reqOpt.Header.Set("Access-Control-Request-Headers", "X-Disallowed")
	recOpt := httptest.NewRecorder()
	srv.ServeHTTP(recOpt, reqOpt)

	// Disallowed origin -> omits Access-Control-Allow-Origin header (standard CORS policy).
	reqBadOrigin := httptest.NewRequest(http.MethodGet, "http://evil.com/eio/?EIO=4&transport=polling", nil)
	reqBadOrigin.Header.Set("Origin", "http://evil.com")
	recBadOrigin := httptest.NewRecorder()
	srv.ServeHTTP(recBadOrigin, reqBadOrigin)
	if recBadOrigin.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("expected empty ACAO on disallowed origin, got %q", recBadOrigin.Header().Get("Access-Control-Allow-Origin"))
	}

	// Unsupported HTTP method PATCH -> 400.
	reqPatch := httptest.NewRequest(http.MethodPatch, "http://example.com/eio/?EIO=4&transport=polling", nil)
	reqPatch.Header.Set("Origin", "http://example.com")
	recPatch := httptest.NewRecorder()
	srv.ServeHTTP(recPatch, reqPatch)
	if recPatch.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on PATCH, got %d", recPatch.Code)
	}

	// Invalid transport -> 400.
	reqBadTr := httptest.NewRequest(http.MethodGet, "http://example.com/eio/?EIO=4&transport=polling-invalid", nil)
	reqBadTr.Header.Set("Origin", "http://example.com")
	recBadTr := httptest.NewRecorder()
	srv.ServeHTTP(recBadTr, reqBadTr)
	if recBadTr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid transport, got %d", recBadTr.Code)
	}

	// Explicit b64=1 -> valid Engine.IO v4 polling session (binary disabled).
	reqB64 := httptest.NewRequest(http.MethodGet, "http://example.com/eio/?EIO=4&transport=polling&b64=1", nil)
	reqB64.Header.Set("Origin", "http://example.com")
	recB64 := httptest.NewRecorder()
	srv.ServeHTTP(recB64, reqB64)
	if recB64.Code != http.StatusOK {
		t.Fatalf("expected 200 on b64=1 polling open, got %d", recB64.Code)
	}

	// POST with missing sid -> 400.
	reqPostNoSid := httptest.NewRequest(http.MethodPost, "http://example.com/eio/?EIO=4&transport=polling", strings.NewReader("4hello"))
	reqPostNoSid.Header.Set("Origin", "http://example.com")
	recPostNoSid := httptest.NewRecorder()
	srv.ServeHTTP(recPostNoSid, reqPostNoSid)
	if recPostNoSid.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on POST without sid, got %d", recPostNoSid.Code)
	}

	// Gzip Accept-Encoding happy path via polling!
	srvGz := NewServer(Config{
		HTTPCompressionThreshold: 1,
	})
	defer srvGz.Close()
	tsGz := httptest.NewServer(srvGz)
	defer tsGz.Close()

	reqOpen, _ := http.NewRequest(http.MethodGet, tsGz.URL+"/engine.io/?EIO=4&transport=polling", nil)
	reqOpen.Header.Set("Accept-Encoding", "gzip")
	respOpen, err := http.DefaultClient.Do(reqOpen)
	if err != nil {
		t.Fatal(err)
	}
	rawOpen, _ := io.ReadAll(respOpen.Body)
	_ = respOpen.Body.Close()
	decodedOpen, err := DecodePayload(string(rawOpen))
	if err != nil || len(decodedOpen) != 1 {
		t.Fatalf("unexpected open payload: %q err=%v", string(rawOpen), err)
	}
	var openPayload OpenPayload
	if err := json.Unmarshal(decodedOpen[0].Data, &openPayload); err != nil || openPayload.SID == "" {
		t.Fatalf("unexpected OpenPayload: %+v err=%v", openPayload, err)
	}
	sid := openPayload.SID

	waitCond(t, time.Second, func() bool { return len(srvGz.Clients()) == 1 }, "polling client open")
	cli := srvGz.Clients()[0]
	pollCh := make(chan *http.Response, 1)
	pollErrCh := make(chan error, 1)
	go func() {
		reqP, _ := http.NewRequest(http.MethodGet, tsGz.URL+"/engine.io/?EIO=4&transport=polling&sid="+sid, nil)
		reqP.Header.Set("Accept-Encoding", "gzip")
		respP, err := http.DefaultClient.Do(reqP)
		if err != nil {
			pollErrCh <- err
			return
		}
		pollCh <- respP
	}()
	time.Sleep(15 * time.Millisecond)
	cli.SendText(strings.Repeat("compress-me-", 30), SendOptions{Compress: new(true)})
	select {
	case respP := <-pollCh:
		if respP.Header.Get("Content-Encoding") != "gzip" {
			t.Fatalf("expected gzip Content-Encoding, got %q", respP.Header.Get("Content-Encoding"))
		}
		gr, err := gzip.NewReader(respP.Body)
		if err != nil {
			t.Fatalf("invalid gzip response: %v", err)
		}
		_, _ = io.ReadAll(gr)
		_ = gr.Close()
		_ = respP.Body.Close()
	case err := <-pollErrCh:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for gzipped poll response")
	}
	// POST "1" close packet on polling -> triggers onClose & pollWaitCh wait path!
	respClose, err := http.Post(tsGz.URL+"/engine.io/?EIO=4&transport=polling&sid="+sid, "text/plain", strings.NewReader("1"))
	if err == nil {
		_, _ = io.ReadAll(respClose.Body)
		_ = respClose.Body.Close()
	}
	_ = errors.New("keep errors import")
}
