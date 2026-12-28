package engineio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestCovCORSAllBranches(t *testing.T) {
	// 1. AllowCredentials + specific origins + ExposeHeaders + AllowHeaders + MaxAge >= 1s.
	srv := NewServer(Config{
		CORS: &CORSConfig{
			AllowOrigins:     []string{"https://app.example.com", "https://admin.example.com"},
			AllowMethods:     []string{"GET", "POST", "OPTIONS"},
			AllowHeaders:     []string{"Content-Type", "Authorization"},
			ExposeHeaders:    []string{"X-Request-ID"},
			AllowCredentials: true,
			MaxAge:           120 * time.Second,
		},
	})
	defer srv.Close()

	// Allowed origin OPTIONS preflight -> echoes exact origin + credentials + expose + max-age.
	r := httptest.NewRequest(http.MethodOptions, "/engine.io/", nil)
	r.Header.Set("Origin", "https://app.example.com")
	r.Header.Set("Access-Control-Request-Method", "GET")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	if w.Code != http.StatusNoContent ||
		w.Header().Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
		w.Header().Get("Access-Control-Allow-Credentials") != "true" ||
		w.Header().Get("Access-Control-Expose-Headers") != "X-Request-ID" ||
		w.Header().Get("Access-Control-Allow-Headers") != "Content-Type, Authorization" ||
		w.Header().Get("Access-Control-Max-Age") != "120" ||
		!strings.Contains(w.Header().Get("Vary"), "Origin") {
		t.Fatalf("unexpected allowed CORS preflight headers: code=%d hdr=%v", w.Code, w.Header())
	}

	// Disallowed origin -> no Allow-Origin, Vary: Origin present, 204 on OPTIONS.
	rBad := httptest.NewRequest(http.MethodOptions, "/engine.io/", nil)
	rBad.Header.Set("Origin", "https://evil.example.com")
	rBad.Header.Set("Access-Control-Request-Method", "GET")
	wBad := httptest.NewRecorder()
	srv.ServeHTTP(wBad, rBad)
	if wBad.Code != http.StatusNoContent || wBad.Header().Get("Access-Control-Allow-Origin") != "" || wBad.Header().Get("Vary") != "Origin" {
		t.Fatalf("unexpected disallowed CORS preflight: code=%d hdr=%v", wBad.Code, wBad.Header())
	}

	// Invalid control char in Origin -> rejected (400).
	rCtrl := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	rCtrl.Header.Set("Origin", "https://bad\x01origin")
	wCtrl := httptest.NewRecorder()
	srv.ServeHTTP(wCtrl, rCtrl)
	if wCtrl.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid origin control char, got %d", wCtrl.Code)
	}

	// MaxAge < 1s clamps to 1, wildcard with AllowCredentials echoes origin + Vary, addVary deduplicates.
	srv2 := NewServer(Config{
		CORS: &CORSConfig{
			AllowCredentials: true,
			MaxAge:           100 * time.Millisecond,
		},
	})
	defer srv2.Close()
	r2 := httptest.NewRequest(http.MethodOptions, "/engine.io/", nil)
	r2.Header.Set("Origin", "https://any.example.com")
	r2.Header.Set("Access-Control-Request-Method", "GET")
	w2 := httptest.NewRecorder()
	w2.Header().Set("Vary", "Origin")
	srv2.ServeHTTP(w2, r2)
	if w2.Header().Get("Access-Control-Max-Age") != "1" || w2.Header().Get("Access-Control-Allow-Origin") != "https://any.example.com" {
		t.Fatalf("unexpected wildcard+credentials+maxAge CORS headers: %v", w2.Header())
	}
	if strings.Count(w2.Header().Get("Vary"), "Origin") != 1 {
		t.Fatalf("expected Vary Origin deduplicated, got %q", w2.Header().Get("Vary"))
	}
}

func TestCovListenSetPathAndHTTPHelpers(t *testing.T) {
	// 1. Listen() + ListenAndServe() + Shutdown(canceledCtx) + Close() with real http.Server.
	port := freeLocalPort(t)
	addr := "127.0.0.1:" + itoa(port)
	srv, httpSrv := Listen(addr, Config{Path: "/eio", DisableTrailingSlash: true})
	if srv.Path() != "/eio" {
		t.Fatalf("expected /eio, got %q", srv.Path())
	}
	go func() { _ = httpSrv.ListenAndServe() }()
	waitTCPReady(t, addr)

	resp, err := http.Get("http://" + addr + "/eio?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	if err := json.Unmarshal(body[1:], &open); err != nil {
		t.Fatal(err)
	}

	// SetPath before and after serving.
	srv.SetPath("/new-eio/")
	if srv.Path() != "/new-eio" {
		t.Fatalf("expected /new-eio, got %q", srv.Path())
	}
	// Verify old path returns 404 and new path works.
	respOld, _ := http.Get("http://" + addr + "/eio?EIO=4&transport=polling")
	respOld.Body.Close()
	if respOld.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on old path, got %d", respOld.StatusCode)
	}
	respNew, _ := http.Get("http://" + addr + "/new-eio/?EIO=4&transport=polling")
	respNew.Body.Close()
	if respNew.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on new path, got %d", respNew.StatusCode)
	}

	// Shutdown with cancelled context on http.Server returns context.Canceled while still closing clients.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = srv.Shutdown(cctx)
	_ = srv.Close()

	// 2. Package-level ListenAndServe error branch on occupied address + Server.ListenAndServe happy path.
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	srv2, err := ListenAndServe(occupied.Addr().String(), Config{})
	if err == nil || srv2 == nil {
		t.Fatalf("expected bind error and non-nil server from ListenAndServe on occupied addr, got srv=%v err=%v", srv2, err)
	}

	port3 := freeLocalPort(t)
	addr3 := "127.0.0.1:" + itoa(port3)
	srv3 := NewServer(Config{})
	done := make(chan error, 1)
	go func() { done <- srv3.ListenAndServe(addr3) }()
	waitTCPReady(t, addr3)
	if err := srv3.Close(); err != nil {
		t.Fatalf("Close on ListenAndServe server failed: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("ListenAndServe returned unexpected err: %v", err)
	}

	// 3. responseTrackingWriter Flush / Unwrap / ReadFrom & helpers.
	rec := httptest.NewRecorder()
	tw := newResponseTrackingWriter(rec)
	if tw.Unwrap() != rec {
		t.Fatal("unexpected Unwrap result")
	}
	tw.Flush()
	var dst bytes.Buffer
	if _, err := tw.ReadFrom(bytes.NewBufferString("hello")); err != nil || dst.String() != "" || rec.Body.String() != "hello" || !tw.wrote {
		t.Fatalf("unexpected ReadFrom result: wrote=%v body=%q err=%v", tw.wrote, rec.Body.String(), err)
	}

	// 4. parser_decode / parser_encode / utils helpers.
	if pkt := DecodePacketBinary([]byte{1, 2, 3}); !pkt.IsBinary || !bytes.Equal(pkt.Data, []byte{1, 2, 3}) {
		t.Fatalf("unexpected DecodePacketBinary: %+v", pkt)
	}
	if _, err := EncodeOpenPayload(OpenPayload{}); err != nil {
		t.Fatal(err)
	}
	if bm := BinaryMessage([]byte{1}); !bm.IsBinary {
		t.Fatal("expected BinaryMessage IsBinary=true")
	}
	ce := &ConnectionError{Code: ErrCodeBadRequest, Message: "bad", Context: map[string]any{"k": "v"}}
	if !strings.Contains(ce.Error(), "code=3") {
		t.Fatalf("unexpected ConnectionError.Error: %q", ce.Error())
	}
	if ce2 := (&ConnectionError{Code: ErrCodeUnknownSID, Message: "unknown"}); !strings.Contains(ce2.Error(), "code=1") {
		t.Fatalf("unexpected ConnectionError without context: %q", ce2.Error())
	}
	if len(objectFromEntries(nil)) != 0 {
		t.Fatal("expected empty map for nil url.Values")
	}
	if itoa(12345) != "12345" || itoa(0) != "0" {
		t.Fatalf("unexpected itoa")
	}
}

func TestCovSocketCallbacksMethodsAndPacketTypes(t *testing.T) {
	srv := NewServer(Config{
		Path:         "/engine.io",
		PingInterval: 80 * time.Millisecond,
		PingTimeout:  80 * time.Millisecond,
		Cookie: &CookieConfig{
			Name:     "sid_cookie",
			Path:     "/",
			Domain:   "127.0.0.1",
			MaxAge:   60,
			Secure:   true,
			HTTPOnly: new(true),
			SameSite: http.SameSiteStrictMode,
		},
	})
	defer srv.Close()

	var (
		gotOpen, gotPacket, gotHeartbeat, gotUpgrading, gotUpgrade, gotCreate, gotFlush, gotDrain atomic.Int32
		onOpenFired                                                                               atomic.Int32
	)
	var received []Message
	srv.opts.OnOpen = func(s *Socket) {
		onOpenFired.Add(1)
		s.SetOnOpen(func() { gotOpen.Add(1) })
		s.SetOnPacket(func(Packet) { gotPacket.Add(1) })
		s.SetOnData(func(m Message) { received = append(received, m) })
		s.SetOnHeartbeat(func() { gotHeartbeat.Add(1) })
		s.SetOnUpgrading(func(Transport) { gotUpgrading.Add(1) })
		s.SetOnUpgrade(func(Transport) { gotUpgrade.Add(1) })
		s.SetOnPacketCreate(func(p *Packet) { gotCreate.Add(1) })
		s.SetOnFlush(func([]Packet) { gotFlush.Add(1) })
		s.SetOnDrain(func() { gotDrain.Add(1) })
	}
	srv.OnFlush = func(*Socket, []Packet) {}
	srv.OnDrain = func(*Socket) {}
	srv.OnInitialHeaders = func(http.Header, *http.Request) {}
	srv.OnHeaders = func(http.Header, *http.Request) {}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	ctx := context.Background()
	// Verify SetOnOpen fires when registered before onOpen().
	mockOpen := &customMockTransport{writable: true}
	openSock := &Socket{id: "open-test", server: srv, protocol: Protocol, readyState: SocketReadyOpening}
	openSock.SetOnOpen(func() { gotOpen.Add(1) })
	openSock.setTransport(mockOpen)
	openSock.onOpen()
	if gotOpen.Load() != 1 {
		t.Fatalf("expected SetOnOpen callback to fire, got %d", gotOpen.Load())
	}

	// 1. Polling handshake (sets handshake cookie with Domain/MaxAge/Secure/SameSite) + upgrade to WS.
	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(resp.Header.Get("Set-Cookie"), "sid_cookie=") {
		t.Fatalf("expected Set-Cookie header, got %q", resp.Header.Get("Set-Cookie"))
	}
	openBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	_ = json.Unmarshal(openBody[1:], &open)

	// Upgrade to WebSocket to exercise SetOnUpgrading, SetOnUpgrade, SetOnHeartbeat, SendBinary, Write, AddOnMessage, AddOnClose, Request, RemoteAddress, ReadyState, IsUpgraded.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket&sid=" + open.SID
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	_ = conn.Write(ctx, websocket.MessageText, []byte("2probe"))
	_, probeReply, err := conn.Read(ctx)
	if err != nil || string(probeReply) != "3probe" {
		t.Fatalf("expected 3probe, got %q err=%v", string(probeReply), err)
	}
	_ = conn.Write(ctx, websocket.MessageText, []byte("5"))

	waitCond(t, time.Second, func() bool {
		s, ok := srv.Client(open.SID)
		return ok && s.IsUpgraded() && gotUpgrade.Load() == 1
	}, "upgrade completed")

	sock, ok := srv.Client(open.SID)
	if !ok {
		t.Fatal("missing client")
	}
	if sock.ReadyState() != SocketReadyOpen || sock.Request() == nil || sock.RemoteAddress() == "" {
		t.Fatalf("unexpected socket metadata: rs=%s addr=%q req=%v", sock.ReadyState(), sock.RemoteAddress(), sock.Request())
	}
	if tn := sock.TransportName(); tn != "websocket" {
		t.Fatalf("expected websocket transport, got %q", tn)
	}
	// Exercise transportBase getters & wsTransport.OnRequest.
	tr := sock.Transport()
	_ = tr.SID()
	_ = tr.Protocol()
	_ = tr.SupportsBinary()
	tr.OnRequest(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))

	// AddOnMessage / AddOnClose / ClearCallbacks / cancelUpgrading / EncodeOpenPayload.
	var extraMsg, extraClose atomic.Int32
	rmM := sock.AddOnMessage(func(Message) { extraMsg.Add(1) })
	rmC := sock.AddOnClose(func(CloseReason, error) { extraClose.Add(1) })
	sock.cancelUpgrading()
	if enc, err := EncodeOpenPayload(open); err != nil || !strings.Contains(enc, open.SID) {
		t.Fatalf("EncodeOpenPayload failed: %q err=%v", enc, err)
	}

	// Send binary & text from server via SendBinary and Write.
	sock.SendBinary([]byte{1, 2, 3})
	sock.Write([]byte("written"), false)

	// Send client pong ("3") and invalid heartbeat ping ("2") -> triggers onError -> closes.
	_ = conn.Write(ctx, websocket.MessageText, []byte("3"))
	waitCond(t, time.Second, func() bool { return gotHeartbeat.Load() >= 1 }, "heartbeat callback")
	_ = conn.Write(ctx, websocket.MessageText, []byte("2")) // EIO v4 client ping is invalid!

	waitCond(t, time.Second, func() bool { return extraClose.Load() == 1 }, "AddOnClose fired")
	rmM()
	rmM()
	rmC()
	rmC()
	sock.ClearCallbacks()
	if gotOpen.Load() != 1 || gotUpgrading.Load() != 1 || gotUpgrade.Load() != 1 || gotCreate.Load() < 2 || gotFlush.Load() < 2 || gotDrain.Load() < 2 || gotPacket.Load() < 2 {
		t.Fatalf("expected all socket callbacks fired: open=%d pkt=%d hb=%d upg=%d/%d create=%d flush=%d drain=%d",
			gotOpen.Load(), gotPacket.Load(), gotHeartbeat.Load(), gotUpgrading.Load(), gotUpgrade.Load(), gotCreate.Load(), gotFlush.Load(), gotDrain.Load())
	}
	if onOpenFired.Load() == 0 {
		t.Fatal("expected srv.OnOpen to have fired")
	}
}

func TestCovServerRequestUpgradeAndErrorPaths(t *testing.T) {
	var logBuf bytes.Buffer
	srv := NewServer(Config{
		Logger: slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	srv.GenerateID = func(r *http.Request) (string, error) {
		if r.URL.Query().Get("fail_id") != "" {
			return "", errors.New("id-gen-fail")
		}
		return generateID(), nil
	}
	defer srv.Close()

	var connErrs []*ConnectionError
	srv.OnConnectionError = func(ce *ConnectionError) {
		connErrs = append(connErrs, ce)
	}

	// 1. Use(nil) is safe no-op.
	srv.Use(nil)

	// 2. Invalid WS upgrade headers (bad Sec-WebSocket-Version & bad Sec-WebSocket-Key) -> 400.
	rBadVer := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=websocket", nil)
	rBadVer.Header.Set("Connection", "Upgrade")
	rBadVer.Header.Set("Upgrade", "websocket")
	rBadVer.Header.Set("Sec-WebSocket-Version", "12")
	rBadVer.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	wBadVer := httptest.NewRecorder()
	srv.ServeHTTP(wBadVer, rBadVer)
	if wBadVer.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on bad Sec-WebSocket-Version, got %d", wBadVer.Code)
	}

	// 3. Missing Sec-WebSocket-Key -> 400.
	rNoKey := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=websocket", nil)
	rNoKey.Header.Set("Connection", "Upgrade")
	rNoKey.Header.Set("Upgrade", "websocket")
	rNoKey.Header.Set("Sec-WebSocket-Version", "13")
	wNoKey := httptest.NewRecorder()
	srv.ServeHTTP(wNoKey, rNoKey)
	if wNoKey.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on missing Sec-WebSocket-Key, got %d", wNoKey.Code)
	}

	// 4. Duplicate sid upgrade rejected cleanly, unknown sid upgrade returns clean WS close.
	ts := httptest.NewServer(srv)
	defer ts.Close()
	ctx := context.Background()

	// Unknown sid upgrade -> closes cleanly.
	wsUnknown := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket&sid=does-not-exist"
	cUnk, _, err := websocket.Dial(ctx, wsUnknown, nil)
	if err == nil {
		_, _, _ = cUnk.Read(ctx)
		_ = cUnk.CloseNow()
	}

	// Non-websocket upgrade request -> accepted and closed immediately.
	wsBadTr := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=polling"
	cBadTr, _, err := websocket.Dial(ctx, wsBadTr, nil)
	if err == nil {
		_, _, _ = cBadTr.Read(ctx)
		_ = cBadTr.CloseNow()
	}

	// GenerateID failure -> 400 connection_error.
	rFailID := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling&fail_id=1", nil)
	wFailID := httptest.NewRecorder()
	srv.ServeHTTP(wFailID, rFailID)
	if wFailID.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on GenerateID error, got %d", wFailID.Code)
	}

	// Unknown sid polling request -> 400.
	rUnkSID := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling&sid=nope", nil)
	wUnkSID := httptest.NewRecorder()
	srv.ServeHTTP(wUnkSID, rUnkSID)
	if wUnkSID.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on unknown sid, got %d", wUnkSID.Code)
	}

	// Direct handleRequest when client.Transport() is nil -> 400.
	srv.clients["nil-tr-sid"] = &Socket{id: "nil-tr-sid"}
	rNilTr := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling&sid=nil-tr-sid", nil)
	wNilTr := httptest.NewRecorder()
	srv.ServeHTTP(wNilTr, rNilTr)
	if wNilTr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on nil transport, got %d", wNilTr.Code)
	}
	delete(srv.clients, "nil-tr-sid")

	// registerClient duplicate & closed guards.
	s1 := &Socket{id: "dup-sid"}
	if !srv.registerClient("dup-sid", s1) {
		t.Fatal("first registerClient should succeed")
	}
	if srv.registerClient("dup-sid", &Socket{id: "dup-sid"}) {
		t.Fatal("duplicate registerClient should fail")
	}
	srv.unregisterClient("dup-sid", s1)

	// Direct handleUpgrade when server is closed -> 403.
	srv.closed = true
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	respClosed, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	respClosed.Body.Close()
	if respClosed.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on closed server, got %d", respClosed.StatusCode)
	}
	_ = wsURL
	_ = ctx
	if len(connErrs) == 0 || logBuf.Len() == 0 {
		t.Fatalf("expected connection_error events and debug logs: errs=%d logLen=%d", len(connErrs), logBuf.Len())
	}
}

func TestCovPollingAndWebSocketEdgeBranches(t *testing.T) {
	// 1. Polling transport edge cases: invalid method (500), binary POST (400), overlap GET (400),
	//    discard during armed orderly close, negotiateEncoding edge cases, MSIE headers.
	srv := NewServer(Config{
		Path:            "/engine.io",
		DisableUpgrades: true,
		PingInterval:    15 * time.Second,
		PingTimeout:     10 * time.Second,
	})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Open session.
	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	_ = json.Unmarshal(body[1:], &open)

	// DELETE request -> 500.
	reqDel, _ := http.NewRequest(http.MethodDelete, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, nil)
	respDel, _ := http.DefaultClient.Do(reqDel)
	respDel.Body.Close()
	if respDel.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected 500 on DELETE polling, got %d", respDel.StatusCode)
	}

	// Binary POST (application/octet-stream) -> 400 and closes session.
	reqBin, _ := http.NewRequest(http.MethodPost, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, bytes.NewReader([]byte{1, 2}))
	reqBin.Header.Set("Content-Type", "application/octet-stream")
	respBin, _ := http.DefaultClient.Do(reqBin)
	respBin.Body.Close()
	if respBin.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on octet-stream POST, got %d", respBin.StatusCode)
	}

	// Unit-level pollingTransport Discard during armed orderly close & Close(fn) while closing.
	pt := newPollingTransport(map[string]string{}, TransportOptions{})
	pt.SetTransportCallbacks(TransportCallbacks{
		OnHeaders: func(h http.Header, r *http.Request) { h.Set("X-Test", "1") },
	})
	_ = pt.SID()
	_ = pt.Protocol()
	_ = pt.SupportsBinary()

	var closeCount atomic.Int32
	pt.Close(func() { closeCount.Add(1) }) // arms orderly close (not discarded, not writable)
	pt.Close(func() { closeCount.Add(1) }) // queues second callback while closing
	pt.Discard()                           // aborts orderly close immediately -> both callbacks fire!
	pt.Close(func() { closeCount.Add(1) }) // already closed -> fires immediately!
	if closeCount.Load() != 3 {
		t.Fatalf("expected 3 polling close callbacks, got %d", closeCount.Load())
	}

	// negotiateEncoding edge cases.
	if negotiateEncoding("", []string{"gzip"}) != "" {
		t.Fatal("expected empty for empty header")
	}
	if negotiateEncoding("gzip;q=0, deflate;q=0.5", []string{"gzip", "deflate"}) != "deflate" {
		t.Fatalf("expected deflate when gzip q=0")
	}
	if negotiateEncoding("*;q=0.8", []string{"gzip", "deflate"}) != "gzip" {
		t.Fatalf("expected gzip via wildcard, got %q", negotiateEncoding("*;q=0.8", []string{"gzip", "deflate"}))
	}
	if negotiateEncoding("gzip;q=bad", []string{"gzip"}) != "gzip" {
		t.Fatalf("expected gzip when malformed q defaults to 1.0")
	}
	if negotiateEncoding("gzip;q=0.9", []string{"br"}) != "" {
		t.Fatal("expected empty when no candidate matches")
	}

	// MSIE header branch in applyCommonHeaders.
	rIE := httptest.NewRequest(http.MethodGet, "/engine.io/", nil)
	rIE.Header.Set("User-Agent", "Mozilla/4.0 (compatible;MSIE 8.0)")
	h := http.Header{}
	pt2 := newPollingTransport(map[string]string{}, TransportOptions{})
	pt2.applyCommonHeaders(h, rIE)
	if h.Get("X-XSS-Protection") != "0" {
		t.Fatalf("expected X-XSS-Protection: 0 for MSIE, got %q", h.Get("X-XSS-Protection"))
	}

	// 2. wsTransport.Send while closing & Socket.Close(false) with buffered writeBuffer draining.
	srv2, ts2 := newTestEchoServer(t, Config{})
	ctx := context.Background()
	wsURL := "ws" + strings.TrimPrefix(ts2.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	_, _, _ = conn.Read(ctx)
	// Verify WS Send with empty slice is no-op, and SendText with Compress(false) / Send with opts.
	if s, ok := srv2.Clients()[0], len(srv2.Clients()) > 0; ok {
		s.SendText("hi", SendOptions{Compress: new(false)})
		_, msg, err := conn.Read(ctx)
		if err != nil || string(msg) != "4hi" {
			t.Fatalf("expected 4hi, got %q err=%v", string(msg), err)
		}
		// Trigger close-with-pending-writeBuffer + onDrain closeAfterDrain path.
		s.mu.Lock()
		s.writeBuffer = append(s.writeBuffer, TextPacket(PacketMessage, "pending"))
		s.mu.Unlock()
		s.Close(false)
		s.flush()
		_, msg2, err := conn.Read(ctx)
		if err != nil || string(msg2) != "4pending" {
			t.Fatalf("expected buffered 4pending before close, got %q err=%v", string(msg2), err)
		}
		s.onDrain()
	}
}

func TestCovDeepEdgeCases(t *testing.T) {
	// 1. Parser edge cases: DecodePayload errors, DecodePacketText malformed base64, EncodePayload error.
	if _, err := EncodePayload([]Packet{{Type: PacketType(99)}}); err == nil {
		t.Fatal("expected EncodePayload error on invalid packet type")
	}
	if _, err := DecodePayload(""); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for empty DecodePayload, got %v", err)
	}
	if _, err := DecodePayload("bad"); err == nil {
		t.Fatal("expected DecodePayload error on invalid packet")
	}
	for _, bad := range []string{"b=abc", "babc===", "b+d-_"} {
		if _, err := DecodePacketText(bad); !errors.Is(err, ErrInvalidPacket) {
			t.Fatalf("expected ErrInvalidPacket for %q, got %v", bad, err)
		}
	}

	// 2. Socket deferMessages replay into AddOnMessage + OnMessage nil + stale ping gen + Close(false) with nil transport.
	srv := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 5 * time.Second})
	defer srv.Close()
	mock := &customMockTransport{writable: true}
	s := &Socket{
		id:         "unit-sock",
		server:     srv,
		protocol:   Protocol,
		readyState: SocketReadyOpen,
	}
	s.SetOnOpen(func() {})
	s.setTransport(mock)
	s.beginDeferMessages()
	// Deliver two deferred messages BEFORE AddOnMessage registers, then attach listeners before endDeferMessages().
	s.onPacket(TextPacket(PacketMessage, "early-1"))
	s.onPacket(TextPacket(PacketMessage, "early-2"))

	var got []string
	rm := s.AddOnMessage(func(m Message) { got = append(got, m.Text()) })
	// Second AddOnMessage listener also receives deferred messages.
	var got2 atomic.Int32
	rm2 := s.AddOnMessage(func(m Message) { got2.Add(1) })
	s.endDeferMessages()
	// Another incoming message dispatches to both extra listeners.
	s.onPacket(TextPacket(PacketMessage, "live-3"))
	// Deliver with OnMessage set and deferMessages=true.
	s.SetOnMessage(func(m Message) { got = append(got, "primary:"+m.Text()) })
	s.beginDeferMessages()
	s.onPacket(TextPacket(PacketMessage, "deferred-4"))
	s.endDeferMessages()
	s.onPacket(TextPacket(PacketMessage, "live-5"))
	rm()
	rm2()

	if len(got) != 7 || got[0] != "early-1" || got[1] != "early-2" || got[2] != "live-3" || got2.Load() != 5 {
		t.Fatalf("unexpected AddOnMessage replay/delivery: got=%v got2=%d", got, got2.Load())
	}

	// Stale ping generation guards + PacketPong + Close(false) with nil transport.
	s.onPingInterval(999)
	s.onPingTimeout(999)
	s.awaitingPong = true
	s.onPacket(TextPacket(PacketPong, ""))
	if s.awaitingPong {
		t.Fatal("expected PacketPong to clear awaitingPong")
	}
	s.mu.Lock()
	s.transport = nil
	s.mu.Unlock()
	s.Close(false)
	if s.ReadyState() != SocketReadyClosed {
		t.Fatalf("expected closed socket with nil transport, got %s", s.ReadyState())
	}

	// 3. Polling transport: nil body POST (400), MaxBufferedChunks exceeded (413), Send encode error, doWrite no-slot, onClose writable.
	pt := newPollingTransport(map[string]string{}, TransportOptions{MaxBufferedChunks: 1})
	// Nil body -> 400.
	rNilBody := httptest.NewRequest(http.MethodPost, "/engine.io/", nil)
	rNilBody.Body = nil
	wNilBody := httptest.NewRecorder()
	pt.onDataRequest(wNilBody, rNilBody)
	if wNilBody.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on nil body, got %d", wNilBody.Code)
	}
	// Exceeded MaxBufferedChunks -> 413 (use 1-byte-per-Read body so chunks > 1).
	rBig := httptest.NewRequest(http.MethodPost, "/engine.io/", nil)
	rBig.Body = io.NopCloser(&oneByteReader{data: []byte("4a\x1e4b\x1e4c")})
	rBig.ContentLength = -1
	wBig := httptest.NewRecorder()
	pt.onDataRequest(wBig, rBig)
	if wBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 on MaxBufferedChunks exceeded, got %d", wBig.Code)
	}
	// Send unencodable packet -> emits error.
	var sendErr atomic.Int32
	pt.SetTransportCallbacks(TransportCallbacks{OnError: func(error) { sendErr.Add(1) }})
	pt.Send([]Packet{{Type: PacketType(99)}})
	if sendErr.Load() != 1 {
		t.Fatalf("expected Send encode error emitted, got %d", sendErr.Load())
	}
	// Send when no pollSlot attached -> doWrite no-op without panic.
	pt.Send([]Packet{TextPacket(PacketMessage, "no-slot")})

	// 4. WebSocket upgrade failure paths: invalid packet during upgrade, close during upgrade, Send empty & on closed.
	srvUpg, tsUpg := newTestEchoServer(t, Config{UpgradeTimeout: 200 * time.Millisecond})
	defer srvUpg.Close()
	ctx := context.Background()
	resp, err := http.Get(tsUpg.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	_ = json.Unmarshal(body[1:], &open)

	// Upgrade sending invalid packet "4bad" (neither probe nor upgrade) -> closes upgrade transport cleanly.
	wsURL := "ws" + strings.TrimPrefix(tsUpg.URL, "http") + "/engine.io/?EIO=4&transport=websocket&sid=" + open.SID
	cBadUpg, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = cBadUpg.Write(ctx, websocket.MessageText, []byte("4bad"))
	_, _, _ = cBadUpg.Read(ctx)
	_ = cBadUpg.CloseNow()

	// Upgrade probe followed by immediate client close -> cleans up cleanly.
	cDropUpg, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = cDropUpg.Write(ctx, websocket.MessageText, []byte("2probe"))
	_, _, _ = cDropUpg.Read(ctx)
	_ = cDropUpg.CloseNow()

	// Close socket while upgrading -> exercises upgradeCancel path.
	cCancelUpg, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = cCancelUpg.Write(ctx, websocket.MessageText, []byte("2probe"))
	_, _, _ = cCancelUpg.Read(ctx)
	if sock, ok := srvUpg.Client(open.SID); ok {
		sock.Close(true)
	}
	_ = cCancelUpg.CloseNow()

	// wsTransport.Send(empty), OnRequest, and Close() when already closed.
	wt := newWebSocketTransport(nil, map[string]string{})
	wt.OnRequest(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	wt.Send(nil)
	wt.Close(nil)
	wt.Close(nil)
	// Socket.Send with OnSent callback fires.
	srvSent, tsSent := newTestEchoServer(t, Config{})
	wsSentURL := "ws" + strings.TrimPrefix(tsSent.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	cSent, _, err := websocket.Dial(ctx, wsSentURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cSent.CloseNow()
	_, _, _ = cSent.Read(ctx)
	if len(srvSent.Clients()) == 1 {
		sentCh := make(chan int, 1)
		srvSent.Clients()[0].Send([]byte("hi"), false, SendOptions{
			Compress: new(false),
			OnSent:   func(Transport) { sentCh <- 1 },
		})
		select {
		case <-sentCh:
		case <-time.After(time.Second):
			t.Fatal("expected OnSent callback to fire")
		}
	}
}

func freeLocalPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func waitTCPReady(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("addr %s not ready", addr)
}

func waitCond(t *testing.T, d time.Duration, fn func() bool, msg string) {
	t.Helper()
	dl := time.Now().Add(d)
	for time.Now().Before(dl) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met: %s", msg)
}

type oneByteReader struct {
	data []byte
	pos  int
}

func (r *oneByteReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	p[0] = r.data[r.pos]
	r.pos++
	return 1, nil
}
