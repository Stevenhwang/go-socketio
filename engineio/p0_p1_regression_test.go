package engineio

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestEngineIOP0DestroyUpgradeAndCheckOriginAndVerifyOrder(t *testing.T) {
	// 1. DestroyUpgrade hijacks and closes non-matching Upgrade connections after DestroyUpgradeTimeout.
	destroyOn := true
	srv := NewServer(Config{
		PingInterval:          5 * time.Second,
		PingTimeout:           2 * time.Second,
		DestroyUpgrade:        &destroyOn,
		DestroyUpgradeTimeout: 60 * time.Millisecond,
		CheckOrigin: func(r *http.Request) bool {
			return r.Header.Get("Origin") != "https://evil.example"
		},
		GenerateID: func(r *http.Request) (string, error) { return "gen-" + time.Now().Format("150405.000000000"), nil },
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// Non-matching path with Upgrade: h2c -> hijacked & closed after ~60ms (does not hang!)
	conn, err := (&http.Transport{}).RoundTrip(mustNewReq(t, http.MethodGet, ts.URL+"/other-path", func(r *http.Request) {
		r.Header.Set("Connection", "Upgrade")
		r.Header.Set("Upgrade", "h2c")
	}))
	if err == nil {
		_ = conn.Body.Close()
		t.Fatalf("expected hijacked h2c upgrade to fail EOF, got status %d", conn.StatusCode)
	}

	// 2. CheckOrigin enforced on HTTP long-polling AND OPTIONS preflight AND WS upgrade!
	badPoll, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	badPoll.Header.Set("Origin", "https://evil.example")
	respBadPoll, err := http.DefaultClient.Do(badPoll)
	if err != nil {
		t.Fatalf("bad origin poll: %v", err)
	}
	bodyBadPoll, _ := io.ReadAll(respBadPoll.Body)
	respBadPoll.Body.Close()
	var pe ProtocolError
	if respBadPoll.StatusCode != http.StatusForbidden || json.Unmarshal(bodyBadPoll, &pe) != nil || pe.Code != ErrCodeForbidden {
		t.Fatalf("expected 403 code 4 on polling CheckOrigin failure, got (%d, %q)", respBadPoll.StatusCode, string(bodyBadPoll))
	}

	badOpt, _ := http.NewRequest(http.MethodOptions, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	badOpt.Header.Set("Origin", "https://evil.example")
	badOpt.Header.Set("Access-Control-Request-Method", "GET")
	respBadOpt, err := http.DefaultClient.Do(badOpt)
	if err != nil {
		t.Fatalf("bad origin options: %v", err)
	}
	_ = respBadOpt.Body.Close()
	if respBadOpt.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on OPTIONS CheckOrigin failure, got %d", respBadOpt.StatusCode)
	}

	// 3. Request validation order matching official verify():
	// 3a. POST handshake missing EIO -> code 2 (Bad handshake method), NOT code 5!
	respMethod, _ := http.Post(ts.URL+"/engine.io/?transport=polling", "text/plain", nil)
	bodyMethod, _ := io.ReadAll(respMethod.Body)
	respMethod.Body.Close()
	_ = json.Unmarshal(bodyMethod, &pe)
	if pe.Code != ErrCodeBadHandshakeMethod {
		t.Fatalf("POST missing EIO got code=%d (%q), want ErrCodeBadHandshakeMethod(2)", pe.Code, string(bodyMethod))
	}

	// 3b. Unknown sid with EIO=3 -> code 1 (Unknown sid), NOT code 3!
	respSID, _ := http.Get(ts.URL + "/engine.io/?EIO=3&transport=polling&sid=does-not-exist")
	bodySID, _ := io.ReadAll(respSID.Body)
	respSID.Body.Close()
	_ = json.Unmarshal(bodySID, &pe)
	if pe.Code != ErrCodeUnknownSID {
		t.Fatalf("unknown sid + EIO=3 got code=%d (%q), want ErrCodeUnknownSID(1)", pe.Code, string(bodySID))
	}

	// 3c. OPTIONS with control char in Origin -> 400 INVALID_ORIGIN, NOT 204! (via httptest.NewRecorder because http.Client rejects control chars on send)
	rec := httptest.NewRecorder()
	ctrlReq := httptest.NewRequest(http.MethodOptions, "/engine.io/?EIO=4&transport=polling", nil)
	ctrlReq.Header["Origin"] = []string{"http://bad\x01origin"}
	ctrlReq.Header.Set("Access-Control-Request-Method", "GET")
	srv.ServeHTTP(rec, ctrlReq)
	bodyCtrlOpt := rec.Body.Bytes()
	_ = json.Unmarshal(bodyCtrlOpt, &pe)
	if rec.Code != http.StatusBadRequest || pe.Context["name"] != "INVALID_ORIGIN" {
		t.Fatalf("OPTIONS control-char Origin = (%d, %q), want 400 INVALID_ORIGIN", rec.Code, string(bodyCtrlOpt))
	}

	// 4. Empty GenerateID returning ("", nil) must be rejected with 400 (never registered as "").
	emptyIDSrv := NewServer(Config{
		GenerateID: func(r *http.Request) (string, error) { return "", nil },
	})
	tsEmpty := httptest.NewServer(emptyIDSrv)
	defer func() {
		_ = emptyIDSrv.Close()
		tsEmpty.Close()
	}()
	respEmpty, _ := http.Get(tsEmpty.URL + "/engine.io/?EIO=4&transport=polling")
	_ = respEmpty.Body.Close()
	if respEmpty.StatusCode != http.StatusBadRequest || emptyIDSrv.ClientsCount() != 0 {
		t.Fatalf("empty GenerateID must fail 400 without registering, status=%d clients=%d", respEmpty.StatusCode, emptyIDSrv.ClientsCount())
	}
}

func mustNewReq(t *testing.T, method, url string, mod func(*http.Request)) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if mod != nil {
		mod(req)
	}
	return req
}

func TestEngineIOP0UpgradeTimeoutUnlimitedBufferDeflateAndWriteBuffer(t *testing.T) {
	// 1. UpgradeTimeout < 0 must NOT abort WS upgrades immediately; MaxHTTPBufferSize < 0 allows >64KiB WS frames!
	unlimitedSrv := NewServer(Config{
		PingInterval:      5 * time.Second,
		PingTimeout:       2 * time.Second,
		UpgradeTimeout:    -1,
		MaxHTTPBufferSize: -1,
	})
	unlimitedSrv.OnConnection(func(sock *Socket) {
		sock.OnMessage(func(msg Message) {
			_ = sock.SendMessage(msg)
		})
	})
	ts := httptest.NewServer(unlimitedSrv)
	defer func() {
		_ = unlimitedSrv.Close()
		ts.Close()
	}()

	// Polling -> WS upgrade with UpgradeTimeout: -1 must succeed!
	open := initPolling(t, ts.URL)
	if open.MaxPayload <= 0 {
		t.Fatalf("MaxHTTPBufferSize < 0 handshake maxPayload=%d, want > 0", open.MaxPayload)
	}
	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket&sid="+open.SID, nil)
	if err != nil {
		t.Fatalf("WS dial: %v", err)
	}
	defer ws.CloseNow()
	ws.SetReadLimit(-1)
	_ = ws.Write(ctx, websocket.MessageText, []byte("2probe"))
	_, probeResp, err := ws.Read(ctx)
	if err != nil || string(probeResp) != "3probe" {
		t.Fatalf("probe with UpgradeTimeout=-1 failed: (%q, %v)", string(probeResp), err)
	}
	_ = ws.Write(ctx, websocket.MessageText, []byte("5"))
	time.Sleep(25 * time.Millisecond)

	// Send 64 KiB binary frame (double coder/websocket's default 32 KiB read limit!)
	bigPayload := make([]byte, 64*1024)
	for i := range bigPayload {
		bigPayload[i] = byte(i % 251)
	}
	if err := ws.Write(ctx, websocket.MessageBinary, bigPayload); err != nil {
		t.Fatalf("write 64KiB binary: %v", err)
	}
	mt, echoed, err := ws.Read(ctx)
	if err != nil || mt != websocket.MessageBinary || len(echoed) != len(bigPayload) {
		t.Fatalf("64KiB binary echo failed: mt=%v len=%d err=%v", mt, len(echoed), err)
	}

	// 2. WriteBuffer() readable inside OnClose callback + abrupt WS close -> CloseReasonTransportClose
	var closedReason CloseReason
	var bufInClose []Packet
	bufDone := make(chan struct{}, 1)
	srv2 := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second})
	srv2.OnConnection(func(sock *Socket) {
		// Buffer a packet on polling (no poll GET active) then trigger close!
		_ = sock.SendText("buffered-before-close")
		sock.OnClose(func(reason CloseReason, err error) {
			closedReason = reason
			bufInClose = sock.WriteBuffer()
			select {
			case bufDone <- struct{}{}:
			default:
			}
		})
	})
	ts2 := httptest.NewServer(srv2)
	defer func() {
		_ = srv2.Close()
		ts2.Close()
	}()
	open2 := initPolling(t, ts2.URL)
	s2, _ := srv2.GetClient(open2.SID)
	_ = s2.Disconnect(true)
	<-bufDone
	if closedReason != CloseReasonForcedClose || len(bufInClose) == 0 || string(bufInClose[0].Data) != "buffered-before-close" {
		t.Fatalf("WriteBuffer in OnClose = (reason=%q, buf=%v)", closedReason, bufInClose)
	}

	// 3. Abrupt WS disconnect -> CloseReasonTransportClose (not TransportError)
	var wsCloseReason CloseReason
	wsCloseDone := make(chan struct{}, 1)
	srv3 := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second})
	srv3.OnConnection(func(sock *Socket) {
		sock.OnClose(func(reason CloseReason, err error) {
			wsCloseReason = reason
			select {
			case wsCloseDone <- struct{}{}:
			default:
			}
		})
	})
	ts3 := httptest.NewServer(srv3)
	defer func() {
		_ = srv3.Close()
		ts3.Close()
	}()
	ws3, _, err := websocket.Dial(ctx, wsURL(ts3.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatalf("ws3 dial: %v", err)
	}
	_, _, _ = ws3.Read(ctx)
	_ = ws3.CloseNow()
	<-wsCloseDone
	if wsCloseReason != CloseReasonTransportClose {
		t.Fatalf("abrupt WS close reason = %q, want %q", wsCloseReason, CloseReasonTransportClose)
	}
}

func TestEngineIOP1InitialPacketCORSMiddlewareAndHooks(t *testing.T) {
	srv := NewServer(Config{
		PingInterval:  5 * time.Second,
		PingTimeout:   2 * time.Second,
		InitialPacket: "welcome-init",
		CORS: &CORSConfig{
			AllowOriginFunc: func(origin string) (bool, error) {
				return strings.HasSuffix(origin, ".trusted.dev"), nil
			},
			OptionsSuccessStatus: http.StatusOK,
			AllowPrivateNetwork:  true,
		},
		Cookie: &CookieConfig{
			Name:     "io",
			Priority: "High",
		},
	})

	var openCount, errHookCount, connErrCount atomic.Int32
	var gotProto int
	var mu = make(chan struct{}, 1)

	srv.Use(func(r *http.Request) error {
		if r.URL.Query().Get("deny") == "1" {
			return errors.New("middleware denied")
		}
		return nil
	})
	srv.OnConnectionError(func(r *http.Request, err *ProtocolError) {
		connErrCount.Add(1)
	})
	srv.OnConnection(func(sock *Socket) {
		sock.OnOpen(func() {
			openCount.Add(1)
			mu <- struct{}{}
		})
		sock.OnError(func(err error) {
			if err != nil {
				errHookCount.Add(1)
			}
		})
		gotProto = sock.Protocol()
	})

	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// 1. Server.Use rejects polling request with 400 Bad Request (code 3, MIDDLEWARE_FAILURE) + OnConnectionError!
	denyResp, _ := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&deny=1")
	denyBody, _ := io.ReadAll(denyResp.Body)
	denyResp.Body.Close()
	var pe ProtocolError
	if denyResp.StatusCode != http.StatusBadRequest || json.Unmarshal(denyBody, &pe) != nil || pe.Code != ErrCodeBadRequest || pe.Context["name"] != "MIDDLEWARE_FAILURE" || connErrCount.Load() != 1 {
		t.Fatalf("middleware reject = (%d, %q, connErr=%d)", denyResp.StatusCode, string(denyBody), connErrCount.Load())
	}

	// 2. Dynamic CORS AllowOriginFunc + OptionsSuccessStatus 200 + AllowPrivateNetwork!
	optReq, _ := http.NewRequest(http.MethodOptions, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	optReq.Header.Set("Origin", "app.trusted.dev")
	optReq.Header.Set("Access-Control-Request-Method", "GET")
	optReq.Header.Set("Access-Control-Request-Private-Network", "true")
	optResp, _ := http.DefaultClient.Do(optReq)
	_ = optResp.Body.Close()
	if optResp.StatusCode != http.StatusOK || optResp.Header.Get("Access-Control-Allow-Origin") != "app.trusted.dev" ||
		optResp.Header.Get("Access-Control-Allow-Private-Network") != "true" {
		t.Fatalf("CORS options = (%d, acao=%q, apn=%q)", optResp.StatusCode, optResp.Header.Get("Access-Control-Allow-Origin"), optResp.Header.Get("Access-Control-Allow-Private-Network"))
	}

	// 3. Polling handshake receives open + \x1e + 4welcome-init, Cookie Priority=High, OnOpen fired, Protocol()==4!
	pollReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	pollResp, err := http.DefaultClient.Do(pollReq)
	if err != nil {
		t.Fatalf("poll init: %v", err)
	}
	pollBody, _ := io.ReadAll(pollResp.Body)
	pollResp.Body.Close()
	if !strings.Contains(string(pollBody), "\x1e4welcome-init") {
		t.Fatalf("expected initialPacket in polling open payload, got %q", string(pollBody))
	}
	if sc := pollResp.Header.Get("Set-Cookie"); !strings.Contains(sc, "Priority=High") {
		t.Fatalf("expected Cookie Priority=High, got %q", sc)
	}
	<-mu
	if openCount.Load() != 1 || gotProto != 4 {
		t.Fatalf("openCount=%d proto=%d, want 1/4", openCount.Load(), gotProto)
	}

	// 4. Direct WS handshake receives open frame followed by 4welcome-init frame!
	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer ws.CloseNow()
	_, f1, err := ws.Read(ctx)
	if err != nil || !strings.HasPrefix(string(f1), "0{") {
		t.Fatalf("ws open frame = (%q, %v)", string(f1), err)
	}
	_, f2, err := ws.Read(ctx)
	if err != nil || string(f2) != "4welcome-init" {
		t.Fatalf("ws initialPacket frame = (%q, %v), want 4welcome-init", string(f2), err)
	}
	<-mu

	// 5. Server.Reset() allows reuse after Shutdown!
	_ = srv.Shutdown(ctx)
	srv.Reset()
	if srv.ClientsCount() != 0 {
		t.Fatalf("expected 0 clients after reset")
	}
}
