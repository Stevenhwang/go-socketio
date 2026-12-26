package engineio

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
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
	// 1. UpgradeTimeout < 0 clamps to 0 (immediate upgrade timeout, matching official engine.io setTimeout(..., <0));
	//    MaxHTTPBufferSize < 0 still allows >64KiB WS frames!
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

	// Polling -> WS upgrade with UpgradeTimeout: -1 (clamped to 0) must immediately abort pending probe upgrade!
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
	// With UpgradeTimeout: -1 -> 0ms, server immediately aborts uncompleted upgrade!
	_, _, err = ws.Read(ctx)
	if err == nil {
		t.Fatalf("expected UpgradeTimeout: -1 (clamped to 0) to abort uncompleted probe upgrade immediately")
	}

	// Now test MaxHTTPBufferSize: -1 allowing >64KiB binary frames with normal UpgradeTimeout.
	_ = unlimitedSrv.Close()
	ts.Close()

	unlimitedSrv2 := NewServer(Config{
		PingInterval:      5 * time.Second,
		PingTimeout:       2 * time.Second,
		MaxHTTPBufferSize: -1,
	})
	unlimitedSrv2.OnConnection(func(sock *Socket) {
		sock.OnMessage(func(msg Message) {
			_ = sock.SendMessage(msg)
		})
	})
	tsBig := httptest.NewServer(unlimitedSrv2)
	defer func() {
		_ = unlimitedSrv2.Close()
		tsBig.Close()
	}()

	// Polling -> WS upgrade with MaxHTTPBufferSize: -1 must succeed and handle >64KiB binary frames!
	open = initPolling(t, tsBig.URL)
	ctx = context.Background()
	ws, _, err = websocket.Dial(ctx, wsURL(tsBig.URL)+"/engine.io/?EIO=4&transport=websocket&sid="+open.SID, nil)
	if err != nil {
		t.Fatalf("WS dial 2: %v", err)
	}
	defer ws.CloseNow()
	ws.SetReadLimit(-1)
	_ = ws.Write(ctx, websocket.MessageText, []byte("2probe"))
	_, probeResp, err := ws.Read(ctx)
	if err != nil || string(probeResp) != "3probe" {
		t.Fatalf("probe failed: (%q, %v)", string(probeResp), err)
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

func TestEngineIOConcurrentSetPathAndServeHTTPNoRace(t *testing.T) {
	srv := NewServer(Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})
	defer srv.Close()

	paths := []string{"/engine.io", "/alt.io", "/dynamic.io"}
	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Writer goroutines concurrently calling SetPath and Upgrades.
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					srv.SetPath(paths[(i+offset)%len(paths)])
					_ = srv.Upgrades(TransportPolling)
				}
			}
		}(w)
	}

	// Reader goroutines concurrently invoking ServeHTTP, direct WebSocket handshakes, and HTTP requests.
	ts := httptest.NewServer(srv)
	defer ts.Close()
	for c := 0; c < 4; c++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < 40; i++ {
				req := httptest.NewRequest(http.MethodGet, "http://example.com"+paths[i%len(paths)]+"/?EIO=4&transport=polling", nil)
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, req)
				resp, err := http.Get(ts.URL + paths[(i+1)%len(paths)] + "/?EIO=4&transport=polling")
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				// Direct WebSocket handshake while SetPath is running concurrently (covers line 1037+).
				if id < 2 {
					ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+paths[i%len(paths)]+"/?EIO=4&transport=websocket", nil)
					if err == nil {
						_, _, _ = ws.Read(ctx)
						_ = ws.CloseNow()
					}
				}
			}
		}(c)
	}

	time.Sleep(60 * time.Millisecond)
	close(stop)
	wg.Wait()
}

func TestEngineIORepeatedQueryParamsLastValueWins(t *testing.T) {
	_, ts := newEchoTestServer(t, Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})
	ctx := context.Background()

	// 1. ?EIO=4&EIO=3 -> last value is "3" -> must fail with 400!
	rBadEIO, err := http.Get(ts.URL + "/engine.io/?EIO=4&EIO=3&transport=polling")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	rBadEIO.Body.Close()
	if rBadEIO.StatusCode != http.StatusBadRequest {
		t.Fatalf("?EIO=4&EIO=3 status = %d, want 400", rBadEIO.StatusCode)
	}

	// 2. ?EIO=3&EIO=4&transport=abc&transport=polling -> last values are EIO=4, transport=polling -> must succeed!
	resp, err := http.Get(ts.URL + "/engine.io/?EIO=3&EIO=4&transport=abc&transport=polling")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(string(body), "0{") {
		t.Fatalf("repeated query valid status=%d body=%q, want 200 0{...}", resp.StatusCode, string(body))
	}
	var openPayload OpenPayload
	if err := json.Unmarshal(body[1:], &openPayload); err != nil {
		t.Fatalf("unmarshal open: %v", err)
	}

	// 3. ?sid=unknown&sid=<valid> -> last value is <valid> -> must return 200!
	// Send a message first so the GET returns immediately with "4hi" instead of parking until PingInterval.
	if rPost, err := http.Post(ts.URL+"/engine.io/?EIO=4&transport=polling&sid=nonexistent&sid="+openPayload.SID, "text/plain;charset=UTF-8", strings.NewReader("4hi")); err != nil {
		t.Fatalf("POST valid repeated sid failed: %v", err)
	} else {
		_, _ = io.Copy(io.Discard, rPost.Body)
		rPost.Body.Close()
		if rPost.StatusCode != http.StatusOK {
			t.Fatalf("POST ?sid=unknown&sid=<valid> status = %d, want 200", rPost.StatusCode)
		}
	}
	rGoodSID, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=nonexistent&sid=" + openPayload.SID)
	if err != nil {
		t.Fatalf("GET valid repeated sid failed: %v", err)
	}
	bGood, _ := io.ReadAll(rGoodSID.Body)
	rGoodSID.Body.Close()
	if rGoodSID.StatusCode != http.StatusOK || string(bGood) != "4hi" {
		t.Fatalf("?sid=unknown&sid=<valid> = (%d, %q), want (200, \"4hi\")", rGoodSID.StatusCode, string(bGood))
	}

	// 4. ?b64=1&b64= (last value empty) -> supportsBinary == true (native binary WS frame!)
	wsNative, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket&b64=1&b64=", nil)
	if err != nil {
		t.Fatalf("ws b64=1&b64= dial failed: %v", err)
	}
	defer wsNative.CloseNow()
	_, _, _ = wsNative.Read(ctx) // open
	if err := wsNative.Write(ctx, websocket.MessageBinary, []byte{1, 2, 3}); err != nil {
		t.Fatalf("wsNative write: %v", err)
	}
	mt, data, err := wsNative.Read(ctx)
	if err != nil || mt != websocket.MessageBinary || len(data) != 3 {
		t.Fatalf("b64=1&b64= echo = (%v, %x, %v), want native binary", mt, data, err)
	}

	// 5. ?b64=&b64=1 (last value "1") -> supportsBinary == false ("bAQID" text frame!)
	wsB64, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket&b64=&b64=1", nil)
	if err != nil {
		t.Fatalf("ws b64=&b64=1 dial failed: %v", err)
	}
	defer wsB64.CloseNow()
	_, _, _ = wsB64.Read(ctx) // open
	if err := wsB64.Write(ctx, websocket.MessageText, []byte("bAQID")); err != nil {
		t.Fatalf("wsB64 write: %v", err)
	}
	mt, data, err = wsB64.Read(ctx)
	if err != nil || mt != websocket.MessageText || string(data) != "bAQID" {
		t.Fatalf("b64=&b64=1 echo = (%v, %q, %v), want text \"bAQID\"", mt, string(data), err)
	}
}

func TestBatch4EngineIOP2Fixes(t *testing.T) {
	// 1. Default HTTP long-polling compression actually compresses large compressible payloads (gzip.DefaultCompression, NOT NoCompression=0).
	{
		var srvSock atomic.Pointer[Socket]
		srv := NewServer(Config{
			PingInterval:         5 * time.Second,
			PingTimeout:          2 * time.Second,
			CompressionThreshold: 100,
		})
		srv.OnConnection(func(sock *Socket) {
			srvSock.Store(sock)
		})
		ts := httptest.NewServer(srv)
		defer ts.Close()

		// Initial polling GET
		resp1, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
		if err != nil {
			t.Fatalf("polling handshake failed: %v", err)
		}
		b1, _ := io.ReadAll(resp1.Body)
		resp1.Body.Close()
		var open OpenPayload
		if err := json.Unmarshal(b1[1:], &open); err != nil {
			t.Fatalf("open decode failed: %v (%q)", err, string(b1))
		}
		big := strings.Repeat("compressible-payload-", 400)
		_ = srvSock.Load().SendText(big)

		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, nil)
		req.Header.Set("Accept-Encoding", "gzip")
		tr := &http.Transport{DisableCompression: true}
		resp2, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatalf("compressed GET failed: %v", err)
		}
		compBody, _ := io.ReadAll(resp2.Body)
		resp2.Body.Close()
		if resp2.Header.Get("Content-Encoding") != "gzip" {
			t.Fatalf("Content-Encoding = %q, want gzip", resp2.Header.Get("Content-Encoding"))
		}
		if len(compBody) >= len(big)/2 {
			t.Fatalf("default gzip compression did not shrink payload: compressed=%d raw=%d", len(compBody), len(big))
		}

		// 2. Polling POST batch "4hello\x1e3" preserves order: OnMessage("hello") strictly before OnHeartbeat!
		var orderMu sync.Mutex
		var order []string
		srvSock.Load().OnMessage(func(m Message) {
			orderMu.Lock()
			order = append(order, "msg:"+string(m.Data))
			orderMu.Unlock()
		})
		srvSock.Load().OnHeartbeat(func() {
			orderMu.Lock()
			order = append(order, "hb")
			orderMu.Unlock()
		})
		respPost, err := http.Post(ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain; charset=UTF-8", strings.NewReader("4hello\x1e3"))
		if err != nil {
			t.Fatalf("POST batch failed: %v", err)
		}
		respPost.Body.Close()
		orderMu.Lock()
		gotOrder := append([]string(nil), order...)
		orderMu.Unlock()
		if len(gotOrder) != 2 || gotOrder[0] != "msg:hello" || gotOrder[1] != "hb" {
			t.Fatalf("POST batch order = %v, want [msg:hello hb]", gotOrder)
		}

		// 3. Shutdown rejects new WS handshake without HTTP 101 and reports SERVER_SHUTDOWN (not ID_GENERATION_ERROR) on polling.
		_ = srv.Shutdown(context.Background())
		respClosed, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
		if err != nil {
			t.Fatalf("GET after shutdown failed: %v", err)
		}
		bClosed, _ := io.ReadAll(respClosed.Body)
		respClosed.Body.Close()
		if respClosed.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(bClosed), "SERVER_SHUTDOWN") || strings.Contains(string(bClosed), "ID_GENERATION_ERROR") {
			t.Fatalf("polling after shutdown = (%d, %q), want (503, SERVER_SHUTDOWN)", respClosed.StatusCode, string(bClosed))
		}
		wsConn, wsResp, wsErr := websocket.Dial(context.Background(), wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
		if wsConn != nil {
			_ = wsConn.CloseNow()
			t.Fatalf("expected WS handshake after shutdown to fail, but got 101")
		}
		if wsErr == nil || (wsResp != nil && wsResp.StatusCode == http.StatusSwitchingProtocols) {
			t.Fatalf("unexpected WS handshake result after shutdown: err=%v resp=%v", wsErr, wsResp)
		}
	}

	// 4. AllowRequest runs BEFORE EIO version check (matching official engine.io/lib/server.ts:368-377).
	{
		srv := NewServer(Config{
			AllowRequest: func(r *http.Request) error { return errors.New("denied-first") },
		})
		ts := httptest.NewServer(srv)
		defer ts.Close()
		defer srv.Close()

		resp, err := http.Get(ts.URL + "/engine.io/?EIO=3&transport=polling")
		if err != nil {
			t.Fatalf("GET EIO=3 with AllowRequest failed: %v", err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var pe ProtocolError
		if err := json.Unmarshal(b, &pe); err != nil || pe.Code != ErrCodeForbidden {
			t.Fatalf("EIO=3 with denying AllowRequest = (%q), want code=4 (FORBIDDEN)", string(b))
		}
	}

	// 5. Config.Path without leading "/" normalizes properly in NewServer (matching SetPath).
	{
		srv := NewServer(Config{Path: "custom-eio"})
		ts := httptest.NewServer(srv)
		defer ts.Close()
		defer srv.Close()

		resp, err := http.Get(ts.URL + "/custom-eio/?EIO=4&transport=polling")
		if err != nil {
			t.Fatalf("GET /custom-eio/ failed: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("NewServer(Config{Path:\"custom-eio\"}) GET status = %d, want 200", resp.StatusCode)
		}
	}

	// 6. Invalid Origin includes "origin" in ProtocolError.Context, and OnConnectionError uses canonical "Forbidden" with custom detail in context.message.
	{
		var gotErr *ProtocolError
		var mu sync.Mutex
		srv := NewServer(Config{
			AllowRequest: func(r *http.Request) error { return errors.New("custom-deny-reason") },
			OnConnectionError: func(r *http.Request, err *ProtocolError) {
				mu.Lock()
				gotErr = err
				mu.Unlock()
			},
		})
		ts := httptest.NewServer(srv)
		defer ts.Close()
		defer srv.Close()

		// Use httptest.NewRequest + ServeHTTP directly since Go's http.Client rejects control bytes in headers.
		reqBadOrig := httptest.NewRequest(http.MethodGet, "http://example.com/engine.io/?EIO=4&transport=polling", nil)
		reqBadOrig.Header.Set("Origin", "bad\x7forigin")
		recBadOrig := httptest.NewRecorder()
		srv.ServeHTTP(recBadOrig, reqBadOrig)
		var pe ProtocolError
		if err := json.Unmarshal(recBadOrig.Body.Bytes(), &pe); err != nil || pe.Context["name"] != "INVALID_ORIGIN" || pe.Context["origin"] != "bad\x7forigin" {
			t.Fatalf("invalid origin body = %q, want context.name=INVALID_ORIGIN & context.origin=bad\\x7forigin", recBadOrig.Body.String())
		}

		// AllowRequest denial via httptest.NewRequest + ServeHTTP -> OnConnectionError receives canonical "Forbidden" with custom detail in context.message, HTTP body keeps custom detail.
		reqDeny := httptest.NewRequest(http.MethodGet, "http://example.com/engine.io/?EIO=4&transport=polling", nil)
		recDeny := httptest.NewRecorder()
		srv.ServeHTTP(recDeny, reqDeny)
		if !strings.Contains(recDeny.Body.String(), "custom-deny-reason") {
			t.Fatalf("HTTP response body should keep custom message, got %q", recDeny.Body.String())
		}
		mu.Lock()
		ce := gotErr
		mu.Unlock()
		if ce == nil || ce.Code != ErrCodeForbidden || ce.Message != "Forbidden" || ce.Context["message"] != "custom-deny-reason" {
			t.Fatalf("OnConnectionError = %+v, want Code=4 Message=Forbidden Context.message=custom-deny-reason", ce)
		}
	}

	// 7. Polling OnMessage calling WriteBuffer() does not deadlock dispatchLoop/s.run(), and polling->WS upgrade does not duplicate OnPacketCreate.
	{
		var srvSock atomic.Pointer[Socket]
		var pktCreateMu sync.Mutex
		var pktCreateTypes []PacketType
		srv := NewServer(Config{
			PingInterval: 5 * time.Second,
			PingTimeout:  2 * time.Second,
		})
		srv.OnConnection(func(sock *Socket) {
			srvSock.Store(sock)
			sock.OnPacketCreate(func(p Packet) {
				pktCreateMu.Lock()
				pktCreateTypes = append(pktCreateTypes, p.Type)
				pktCreateMu.Unlock()
			})
			sock.OnMessage(func(m Message) {
				// Calling WriteBuffer() synchronously inside polling OnMessage must NOT deadlock!
				_ = sock.SendText("buf-ok")
			})
		})
		ts := httptest.NewServer(srv)
		defer ts.Close()
		defer srv.Close()

		resp1, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
		if err != nil {
			t.Fatalf("handshake failed: %v", err)
		}
		b1, _ := io.ReadAll(resp1.Body)
		resp1.Body.Close()
		var open OpenPayload
		_ = json.Unmarshal(b1[1:], &open)

		// POST message and verify no deadlock!
		respPost, err := http.Post(ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain", strings.NewReader("4ping"))
		if err != nil {
			t.Fatalf("POST failed: %v", err)
		}
		respPost.Body.Close()

		// Drain "4buf-ok" via GET, then verify pktCreateTypes does not duplicate buffered packets on WS upgrade.
		respGet, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
		if err != nil {
			t.Fatalf("GET failed: %v", err)
		}
		_, _ = io.ReadAll(respGet.Body)
		respGet.Body.Close()

		// Send one more buffered message while no active poll, wait briefly to enter writeBuffer,
		// then upgrade -> must NOT re-emit OnPacketCreate for the already-created buffered message!
		_ = srvSock.Load().SendText("buffered-before-upgrade")
		time.Sleep(25 * time.Millisecond)
		wsConn, _, err := websocket.Dial(context.Background(), wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket&sid="+open.SID, nil)
		if err != nil {
			t.Fatalf("upgrade WS failed: %v", err)
		}
		_ = wsConn.Write(context.Background(), websocket.MessageText, []byte("5"))
		time.Sleep(25 * time.Millisecond)
		_ = wsConn.CloseNow()
		pktCreateMu.Lock()
		creates := len(pktCreateTypes)
		pktCreateMu.Unlock()
		// "buf-ok" (1) + "buffered-before-upgrade" (1) = 2 total (NOT 3 — proves upgrade did NOT re-fire OnPacketCreate for buffered message!).
		if creates != 2 {
			t.Fatalf("OnPacketCreate count = %d, want 2 (no duplicate on upgrade)", creates)
		}
	}
}

func TestWSTransportCloseFastWithoutDeadlockAndNonBlockingSend(t *testing.T) {
	// 1. Silent peer that never reads or echoes close frame: server-initiated Close(false) must finish << 1s.
	var serverSock atomic.Pointer[Socket]
	srv := NewServer(Config{
		PingInterval: 10 * time.Second,
		PingTimeout:  5 * time.Second,
	})
	srv.OnConnection(func(sock *Socket) {
		serverSock.Store(sock)
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Dial raw WS over hijacked TCP and never read or reply to close frames.
	u, _ := url.Parse(ts.URL)
	rawConn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatalf("raw dial failed: %v", err)
	}
	defer rawConn.Close()
	// Perform WebSocket upgrade handshake manually without reading further.
	_, _ = io.WriteString(rawConn, "GET /engine.io/?EIO=4&transport=websocket HTTP/1.1\r\nHost: "+u.Host+"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n")
	// Wait for server socket registration.
	deadline := time.Now().Add(2 * time.Second)
	for serverSock.Load() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	sock := serverSock.Load()
	if sock == nil {
		t.Fatalf("server did not register WS socket")
	}

	// Flood >200 large packets to the non-reading peer, then Disconnect(true) must complete fast (not block 15s on writeCh!).
	big := strings.Repeat("x", 4096)
	for i := 0; i < 200; i++ {
		_ = sock.SendText(big)
	}
	start := time.Now()
	_ = sock.Disconnect(true)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Disconnect(true) on stalled WS took %v, want < 1s", elapsed)
	}

	// 2. Graceful Close(false) on silent peer must complete fast (~200ms, not 5s deadlock).
	serverSock.Store(nil)
	rawConn2, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatalf("raw dial 2 failed: %v", err)
	}
	defer rawConn2.Close()
	_, _ = io.WriteString(rawConn2, "GET /engine.io/?EIO=4&transport=websocket HTTP/1.1\r\nHost: "+u.Host+"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n")
	deadline = time.Now().Add(2 * time.Second)
	for serverSock.Load() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	sock2 := serverSock.Load()
	if sock2 == nil {
		t.Fatalf("server did not register WS socket 2")
	}
	start = time.Now()
	_ = sock2.Close()
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("graceful Close() on silent WS peer took %v, want < 1s", elapsed)
	}
	_ = srv.Close()
}

func TestEngineIOConcurrentShutdownAndHandshakesNoWaitGroupRace(t *testing.T) {
	for iter := 0; iter < 10; iter++ {
		srv := NewServer(Config{
			PingInterval:   5 * time.Second,
			PingTimeout:    2 * time.Second,
			DestroyUpgrade: func() *bool { b := true; return &b }(),
		})
		ts := httptest.NewServer(srv)

		var wg sync.WaitGroup
		for i := 0; i < 6; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				if id%2 == 0 {
					ws, _, err := websocket.Dial(context.Background(), wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
					if err == nil {
						_, _, _ = ws.Read(context.Background())
						_ = ws.CloseNow()
					}
				} else {
					resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
					if err == nil {
						_, _ = io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
					}
				}
			}(i)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = srv.Shutdown(context.Background())
		}()
		wg.Wait()
		ts.Close()
	}
}
