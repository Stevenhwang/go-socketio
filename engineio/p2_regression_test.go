package engineio

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestP2PerMessageDeflateNegotiatedOnWebSocket(t *testing.T) {
	// 1. Default (nil PerMessageDeflate): compression disabled, no Sec-WebSocket-Extensions.
	srvOff, tsOff := newTestEchoServer(t, Config{})
	_ = srvOff
	wsURLOff := "ws" + strings.TrimPrefix(tsOff.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	cOff, respOff, err := websocket.Dial(context.Background(), wsURLOff, &websocket.DialOptions{
		CompressionMode: websocket.CompressionContextTakeover,
	})
	if err != nil {
		t.Fatal(err)
	}
	if respOff.Header.Get("Sec-WebSocket-Extensions") != "" {
		t.Fatalf("expected no Sec-WebSocket-Extensions when PerMessageDeflate is nil, got %q", respOff.Header.Get("Sec-WebSocket-Extensions"))
	}
	cOff.CloseNow()

	// 2. Enabled PerMessageDeflate: negotiates permessage-deflate and echoes large payload intact.
	srvOn, tsOn := newTestEchoServer(t, Config{
		PerMessageDeflate: &PerMessageDeflateConfig{
			Threshold: 32,
		},
	})
	_ = srvOn
	wsURLOn := "ws" + strings.TrimPrefix(tsOn.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	ctx := context.Background()
	cOn, respOn, err := websocket.Dial(ctx, wsURLOn, &websocket.DialOptions{
		CompressionMode:      websocket.CompressionContextTakeover,
		CompressionThreshold: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cOn.CloseNow()
	if ext := respOn.Header.Get("Sec-WebSocket-Extensions"); !strings.Contains(ext, "permessage-deflate") {
		t.Fatalf("expected permessage-deflate negotiated, got Sec-WebSocket-Extensions=%q", ext)
	}
	if _, _, err := cOn.Read(ctx); err != nil {
		t.Fatal(err)
	}
	big := strings.Repeat("compressible-payload-", 20)
	if err := cOn.Write(ctx, websocket.MessageText, []byte("4"+big)); err != nil {
		t.Fatal(err)
	}
	_, got, err := cOn.Read(ctx)
	if err != nil || string(got) != "4"+big {
		t.Fatalf("unexpected compressed echo: got=%q err=%v", string(got), err)
	}
}

func TestP2InitialPacketAndConfigOnOpen(t *testing.T) {
	initMsg := TextMessage("hello-initial")
	openOrder := make(chan string, 2)

	srv := NewServer(Config{
		InitialPacket: &initMsg,
		OnOpen: func(s *Socket) {
			openOrder <- "open:" + s.ID()
		},
	})
	srv.OnConnection = func(s *Socket) {
		openOrder <- "conn:" + s.ID()
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer srv.Close()

	// Polling handshake returns open packet + RS + initial message packet.
	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "\x1e4hello-initial") {
		t.Fatalf("expected open + initial packet in polling response, got %q", string(body))
	}
	ev1, ev2 := <-openOrder, <-openOrder
	if !strings.HasPrefix(ev1, "open:") || !strings.HasPrefix(ev2, "conn:") || ev1[5:] != ev2[5:] {
		t.Fatalf("expected OnOpen before OnConnection for same sid, got %q then %q", ev1, ev2)
	}

	// Direct WS handshake receives open packet then initial packet.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	_, p1, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(p1), "0{") {
		t.Fatalf("expected open packet, got %q err=%v", string(p1), err)
	}
	_, p2, err := conn.Read(ctx)
	if err != nil || string(p2) != "4hello-initial" {
		t.Fatalf("expected initial packet '4hello-initial', got %q err=%v", string(p2), err)
	}
}

func TestP2HTTPCompressionLevelZeroThresholdAndUnlimitedBuffers(t *testing.T) {
	noComp := gzip.NoCompression
	srvNoComp := NewServer(Config{
		HTTPCompressionThreshold: -1, // clamped to 0 -> compress all
		HTTPCompressionLevel:     &noComp,
		MaxHTTPBufferSize:        -1, // clamped to 0 -> unlimited
		MaxBufferedChunks:        -1, // clamped to 0 -> unlimited
	})
	defer srvNoComp.Close()
	if srvNoComp.opts.HTTPCompressionThreshold != 0 || srvNoComp.opts.MaxHTTPBufferSize != 0 || srvNoComp.opts.MaxBufferedChunks != 0 {
		t.Fatalf("expected negative limits clamped to 0, got thresh=%d maxBuf=%d maxChunks=%d",
			srvNoComp.opts.HTTPCompressionThreshold, srvNoComp.opts.MaxHTTPBufferSize, srvNoComp.opts.MaxBufferedChunks)
	}

	srvNoComp.OnConnection = func(sock *Socket) {
		sock.OnMessage = func(m Message) {
			sock.Send(m.Data, m.IsBinary)
		}
	}
	tsNoComp := httptest.NewServer(srvNoComp)
	defer tsNoComp.Close()

	resp, err := http.Get(tsNoComp.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	var open OpenPayload
	_ = json.Unmarshal(mustReadBody(t, resp)[1:], &open)

	_, err = http.Post(tsNoComp.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain", strings.NewReader("4tiny"))
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodGet, tsNoComp.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rawClient := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	gResp, err := rawClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = mustReadBody(t, gResp)
	if gResp.Header.Get("Content-Encoding") != "" {
		t.Fatalf("expected no Content-Encoding with gzip.NoCompression level, got %q", gResp.Header.Get("Content-Encoding"))
	}

	// BestSpeed level + threshold 0 -> compresses even a 4-byte message in both gzip and deflate!
	bestSpeed := gzip.BestSpeed
	srvFast := NewServer(Config{
		HTTPCompressionThreshold: -1,
		HTTPCompressionLevel:     &bestSpeed,
	})
	defer srvFast.Close()
	srvFast.OnConnection = func(sock *Socket) {
		sock.OnMessage = func(m Message) {
			sock.Send(m.Data, m.IsBinary)
		}
	}
	tsFast := httptest.NewServer(srvFast)
	defer tsFast.Close()

	resp2, err := http.Get(tsFast.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	var open2 OpenPayload
	_ = json.Unmarshal(mustReadBody(t, resp2)[1:], &open2)

	_, err = http.Post(tsFast.URL+"/engine.io/?EIO=4&transport=polling&sid="+open2.SID, "text/plain", strings.NewReader("4abcd"))
	if err != nil {
		t.Fatal(err)
	}
	req2, _ := http.NewRequest(http.MethodGet, tsFast.URL+"/engine.io/?EIO=4&transport=polling&sid="+open2.SID, nil)
	req2.Header.Set("Accept-Encoding", "deflate")
	gResp2, err := rawClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	if gResp2.Header.Get("Content-Encoding") != "deflate" {
		t.Fatalf("expected Content-Encoding: deflate with threshold 0, got %q", gResp2.Header.Get("Content-Encoding"))
	}
	zr, err := zlib.NewReader(gResp2.Body)
	if err != nil {
		t.Fatal(err)
	}
	dec, _ := io.ReadAll(zr)
	_ = zr.Close()
	gResp2.Body.Close()
	if string(dec) != "4abcd" {
		t.Fatalf("expected decompressed '4abcd', got %q", string(dec))
	}
}

func mustReadBody(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestP2Base64StrictURLSafePacketErrorAndShouldCompress(t *testing.T) {
	// Valid standard, unpadded, empty, and URL-safe base64.
	pkt, err := DecodePacketText("bAQIDBA==")
	if err != nil || !pkt.IsBinary || !bytes.Equal(pkt.Data, []byte{1, 2, 3, 4}) {
		t.Fatalf("std padded base64 failed: %+v err=%v", pkt, err)
	}
	pkt, err = DecodePacketText("bAQIDBA")
	if err != nil || !pkt.IsBinary || !bytes.Equal(pkt.Data, []byte{1, 2, 3, 4}) {
		t.Fatalf("std unpadded base64 failed: %+v err=%v", pkt, err)
	}
	pkt, err = DecodePacketText("b-_8")
	if err != nil || !pkt.IsBinary || !bytes.Equal(pkt.Data, []byte{0xfb, 0xff}) {
		t.Fatalf("url-safe unpadded base64 failed: %+v err=%v", pkt, err)
	}
	pkt, err = DecodePacketText("b-_8=")
	if err != nil || !pkt.IsBinary || !bytes.Equal(pkt.Data, []byte{0xfb, 0xff}) {
		t.Fatalf("url-safe padded base64 failed: %+v err=%v", pkt, err)
	}

	// Reject malformed/excess padding and mixed alphabets.
	for _, bad := range []string{"b=", "bAQ====", "bA===", "bA==", "bAQ==_", "b!!!", "b+-_"} {
		if _, err := DecodePacketText(bad); err == nil {
			t.Fatalf("expected error decoding malformed base64 %q", bad)
		}
	}

	// PacketError must be distinct from zero-value Packet{}.
	if PacketError == PacketType(0) {
		t.Fatal("PacketError must not collide with zero value Packet{}.Type")
	}
	if _, _, isBin, err := EncodePacket(Packet{IsBinary: true, Data: []byte{1}}, true); err != nil || !isBin {
		t.Fatalf("expected zero-value binary Packet to encode cleanly, got isBin=%v err=%v", isBin, err)
	}
	if _, _, _, err := EncodePacket(Packet{Type: PacketError, IsBinary: true, Data: []byte{1}}, true); err == nil {
		t.Fatal("expected PacketError binary encode to fail")
	}

	// ShouldCompress matches official polling.ts:243-245.
	if (Packet{Type: PacketMessage, Data: []byte("hi")}).ShouldCompress() {
		t.Fatal("expected ShouldCompress() == false when Compress == nil")
	}
	tt := true
	ff := false
	if !(Packet{Type: PacketMessage, Compress: &tt}).ShouldCompress() || (Packet{Type: PacketMessage, Compress: &ff}).ShouldCompress() {
		t.Fatal("explicit Compress pointer mismatch")
	}
}

func TestP2WebSocketDrainWritableOrderOnDataAndEmptyCloseFrame(t *testing.T) {
	srv := NewServer(Config{OnOpen: func(*Socket) {}})
	defer srv.Close()

	var dataCh = make(chan string, 4)
	var writableInOnSent atomic.Bool
	writableInOnSent.Store(true)
	sentCh := make(chan struct{}, 4)
	var sockCh = make(chan *Socket, 1)

	srv.OnConnection = func(sock *Socket) {
		sock.SetOnData(func(m Message) {
			dataCh <- m.Text()
		})
		sockCh <- sock
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if _, _, err := conn.Read(ctx); err != nil {
		t.Fatal(err)
	}

	sock := <-sockCh
	// Verify IsWritable() is false inside OnSent for WebSocket (matching official websocket.ts:101-103).
	sock.SendText("hello-sent", SendOptions{
		OnSent: func(tr Transport) {
			writableInOnSent.Store(tr.IsWritable())
			sentCh <- struct{}{}
		},
	})
	_, gotSent, err := conn.Read(ctx)
	if err != nil || string(gotSent) != "4hello-sent" {
		t.Fatalf("unexpected sent msg: %q err=%v", string(gotSent), err)
	}
	<-sentCh
	if writableInOnSent.Load() {
		t.Fatal("expected ws transport IsWritable() == false inside OnSent (matching official websocket.ts:101-103)")
	}

	// Verify OnData fires alongside OnMessage.
	if err := conn.Write(ctx, websocket.MessageText, []byte("4ping-data")); err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-dataCh:
		if d != "ping-data" {
			t.Fatalf("expected OnData 'ping-data', got %q", d)
		}
	case <-time.After(time.Second):
		t.Fatal("OnData did not fire")
	}

	// Verify graceful close sends empty close frame (StatusNoStatusRcvd = 1005, matching official ws.close()).
	closeErrCh := make(chan error, 1)
	go func() {
		_, _, e := conn.Read(ctx)
		closeErrCh <- e
	}()
	sock.Close(false)
	select {
	case closeErr := <-closeErrCh:
		var ce websocket.CloseError
		if !errorAsCloseError(closeErr, &ce) || ce.Code != websocket.StatusNoStatusRcvd {
			t.Fatalf("expected close frame with StatusNoStatusRcvd (1005), got err=%v (%T)", closeErr, closeErr)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for WS close frame")
	}
}

func errorAsCloseError(err error, out *websocket.CloseError) bool {
	if err == nil {
		return false
	}
	return errors.As(err, out)
}

type customMockTransport struct {
	mu       sync.Mutex
	sid      string
	cbs      TransportCallbacks
	sent     []Packet
	writable bool
}

func (m *customMockTransport) Name() string { return "custom" }
func (m *customMockTransport) SID() string  { m.mu.Lock(); defer m.mu.Unlock(); return m.sid }
func (m *customMockTransport) SetSID(sid string) {
	m.mu.Lock()
	m.sid = sid
	m.mu.Unlock()
}
func (m *customMockTransport) Protocol() int                                    { return Protocol }
func (m *customMockTransport) IsWritable() bool                                 { m.mu.Lock(); defer m.mu.Unlock(); return m.writable }
func (m *customMockTransport) ReadyState() TransportReadyState                  { return TransportReadyOpen }
func (m *customMockTransport) SupportsBinary() bool                             { return true }
func (m *customMockTransport) Discard()                                         {}
func (m *customMockTransport) OnRequest(w http.ResponseWriter, r *http.Request) {}
func (m *customMockTransport) SetTransportCallbacks(cb TransportCallbacks) {
	m.mu.Lock()
	m.cbs = cb
	m.mu.Unlock()
}
func (m *customMockTransport) Send(packets []Packet) {
	m.mu.Lock()
	m.sent = append(m.sent, packets...)
	cb := m.cbs
	m.mu.Unlock()
	if cb.OnDrain != nil {
		cb.OnDrain()
	}
}
func (m *customMockTransport) Close(fn func()) {
	if fn != nil {
		fn()
	}
}

func TestP2CustomTransportCallbackSetterAndLogger(t *testing.T) {
	var logBuf bytes.Buffer
	var logMu sync.Mutex
	logger := slog.New(slog.NewTextHandler(&syncWriter{mu: &logMu, w: &logBuf}, &slog.HandlerOptions{Level: slog.LevelDebug}))

	srv := NewServer(Config{Logger: logger})
	defer srv.Close()

	mock := &customMockTransport{writable: true}
	sock := newSocket("custom-sid-1", srv, mock, nil, Protocol)

	// Verify open packet was sent to custom transport and callbacks were wired via TransportCallbackSetter.
	mock.mu.Lock()
	gotSid := mock.sid
	sentCount := len(mock.sent)
	cbs := mock.cbs
	mock.mu.Unlock()
	if gotSid != "custom-sid-1" || sentCount != 1 || cbs.OnPacket == nil || cbs.OnClose == nil {
		t.Fatalf("custom transport not wired properly: sid=%q sent=%d cbs=%+v", gotSid, sentCount, cbs)
	}

	gotMsg := make(chan string, 1)
	sock.SetOnMessage(func(m Message) { gotMsg <- m.Text() })
	cbs.OnPacket(TextPacket(PacketMessage, "from-custom"))
	if got := <-gotMsg; got != "from-custom" {
		t.Fatalf("expected 'from-custom', got %q", got)
	}
	sock.Close(true)

	logMu.Lock()
	logs := logBuf.String()
	logMu.Unlock()
	if !strings.Contains(logs, "engineio socket opened") || !strings.Contains(logs, "engineio socket closed") {
		t.Fatalf("expected debug lifecycle logs in Logger output, got %q", logs)
	}
}

type syncWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (sw *syncWriter) Write(p []byte) (int, error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return sw.w.Write(p)
}

func TestP2WsTransportCloseQueuesCallbacksWhileClosing(t *testing.T) {
	// Verify that calling Close(fn2) while wsTransport is already TransportReadyClosing
	// still invokes fn2 once close completes, instead of silently dropping it.
	accepted := make(chan *wsTransport, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		wt := newWebSocketTransport(conn, objectFromEntries(r.URL.Query()))
		wt.enableRead()
		accepted <- wt
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	ctx := context.Background()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(ts.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()

	wt := <-accepted
	var n atomic.Int32
	wt.Close(func() { n.Add(1) })
	// Immediately call Close with a second callback; both callbacks must execute.
	wt.Close(func() { n.Add(1) })
	// Calling Close after already closed must also invoke the callback.
	wt.Close(func() { n.Add(1) })

	if got := n.Load(); got != 3 {
		t.Fatalf("expected all 3 wsTransport.Close callbacks to execute, got %d", got)
	}
}

func TestP2OversizedPayloads413And1009(t *testing.T) {
	// 1. WebSocket oversized frame must deliver RFC 6455 StatusMessageTooBig (1009) to the client
	//    while still reporting CloseReasonTransportError on the server.
	srv, ts := newTestEchoServer(t, Config{MaxHTTPBufferSize: 64})
	errCh := make(chan struct {
		reason CloseReason
		err    error
	}, 1)
	srv.OnConnection = func(sock *Socket) {
		sock.SetOnClose(func(reason CloseReason, err error) {
			errCh <- struct {
				reason CloseReason
				err    error
			}{reason, err}
		})
	}

	ctx := context.Background()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if _, _, err := conn.Read(ctx); err != nil {
		t.Fatal(err)
	}

	_ = conn.Write(ctx, websocket.MessageText, []byte("4"+strings.Repeat("a", 128)))
	_, _, readErr := conn.Read(ctx)
	if status := websocket.CloseStatus(readErr); status != websocket.StatusMessageTooBig {
		t.Fatalf("expected client WS close status 1009 (StatusMessageTooBig), got %d (err=%v)", status, readErr)
	}
	select {
	case got := <-errCh:
		if got.reason != CloseReasonTransportError || got.err == nil {
			t.Fatalf("expected server CloseReasonTransportError with non-nil err, got %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for server OnClose on oversized WS frame")
	}

	// 2. Polling oversized POST must flush HTTP 413 cleanly before closing the session.
	srvPoll, tsPoll := newTestEchoServer(t, Config{MaxHTTPBufferSize: 64, DisableUpgrades: true})
	_ = srvPoll
	resp, err := http.Get(tsPoll.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	if err := json.Unmarshal(body[1:], &open); err != nil {
		t.Fatal(err)
	}

	postResp, err := http.Post(
		tsPoll.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID,
		"text/plain; charset=UTF-8",
		strings.NewReader("4"+strings.Repeat("b", 128)),
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(postResp.Body)
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected HTTP 413 on oversized polling POST, got %d", postResp.StatusCode)
	}
}
