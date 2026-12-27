package engineio

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestP1CORSPathOrderDefaultsAndPreflightEdges(t *testing.T) {
	cfg := &CORSConfig{} // empty AllowOrigins -> defaults to "*" per Express cors v2.8.5
	origins := []string{"https://trusted.example.com"}
	restrictedCfg := &CORSConfig{AllowOrigins: origins}

	srv := NewServer(Config{CORS: restrictedCfg})
	// Mutate caller slice after NewServer to verify deep copy (no race).
	origins[0] = "https://mutated.example.com"

	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer srv.Close()

	// 1. Unrelated path must return 404 WITHOUT CORS headers (CORS runs AFTER path check).
	rUnrel, _ := http.NewRequest(http.MethodOptions, ts.URL+"/unrelated", nil)
	rUnrel.Header.Set("Origin", "https://trusted.example.com")
	rUnrel.Header.Set("Access-Control-Request-Method", "GET")
	resp, err := http.DefaultClient.Do(rUnrel)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound || resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("expected 404 without CORS on unrelated path, got status=%d ACAO=%q",
			resp.StatusCode, resp.Header.Get("Access-Control-Allow-Origin"))
	}

	// 2. OPTIONS with Access-Control-Request-Method but NO Origin must NOT emit Allow-Methods / Allow-Headers.
	rNoOrig, _ := http.NewRequest(http.MethodOptions, ts.URL+"/engine.io/", nil)
	rNoOrig.Header.Set("Access-Control-Request-Method", "GET")
	resp2, err := http.DefaultClient.Do(rNoOrig)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.Header.Get("Access-Control-Allow-Methods") != "" || resp2.Header.Get("Access-Control-Allow-Headers") != "" {
		t.Fatalf("expected no Allow-Methods/Headers on origin-less OPTIONS, got methods=%q headers=%q",
			resp2.Header.Get("Access-Control-Allow-Methods"), resp2.Header.Get("Access-Control-Allow-Headers"))
	}

	// 3. Default &CORSConfig{} -> Allow-Origin "*" and Express cors default methods, omitting Allow-Headers when none requested.
	srvWild := NewServer(Config{CORS: cfg})
	defer srvWild.Close()
	rPre := httptest.NewRequest(http.MethodOptions, "/engine.io/", nil)
	rPre.Header.Set("Origin", "https://any.example.com")
	rPre.Header.Set("Access-Control-Request-Method", "PATCH")
	wPre := httptest.NewRecorder()
	srvWild.ServeHTTP(wPre, rPre)
	if wPre.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", wPre.Code)
	}
	if got := wPre.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("expected '*', got %q", got)
	}
	if got := wPre.Header().Get("Access-Control-Allow-Methods"); got != "GET, HEAD, PUT, PATCH, POST, DELETE" {
		t.Fatalf("unexpected default Allow-Methods: %q", got)
	}
	if got := wPre.Header().Get("Access-Control-Allow-Headers"); got != "" {
		t.Fatalf("expected empty Allow-Headers when Access-Control-Request-Headers absent, got %q", got)
	}
}

func TestP1ServerClosedRejectsNewRequests(t *testing.T) {
	var onOpenCalled atomic.Int32
	srv := New()
	srv.OnConnection = func(*Socket) { onOpenCalled.Add(1) }
	ts := httptest.NewServer(srv)
	defer ts.Close()

	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}

	// New polling handshake must be rejected with 403 Forbidden without firing OnConnection.
	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	var body abortRequestResponse
	_ = json.NewDecoder(resp.Body).Decode(&body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || body.Code != ErrCodeForbidden {
		t.Fatalf("expected 403 Forbidden after Close, got status=%d body=%+v", resp.StatusCode, body)
	}
	if onOpenCalled.Load() != 0 {
		t.Fatalf("expected 0 OnConnection calls after Close, got %d", onOpenCalled.Load())
	}

	// Direct WS handshake must also be rejected without upgrading to 101.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	_, wsResp, err := websocket.Dial(context.Background(), wsURL, nil)
	if err == nil || wsResp == nil || wsResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on WS dial after Close, err=%v resp=%v", err, wsResp)
	}
	if onOpenCalled.Load() != 0 {
		t.Fatalf("expected 0 OnConnection calls after Close WS dial, got %d", onOpenCalled.Load())
	}
}

func TestP1MiddlewareCommittedResponseNotClobberedAndShortCircuits(t *testing.T) {
	// Case A: middleware writes 503 "maintenance" and returns nil -> must NOT proceed to handshake.
	srvA := New()
	var connCalledA atomic.Int32
	srvA.OnConnection = func(*Socket) { connCalledA.Add(1) }
	srvA.Use(func(w http.ResponseWriter, r *http.Request) error {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("maintenance"))
		return nil
	})
	rA := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	wA := httptest.NewRecorder()
	srvA.ServeHTTP(wA, rA)
	if wA.Code != http.StatusServiceUnavailable || wA.Body.String() != "maintenance" || connCalledA.Load() != 0 {
		t.Fatalf("middleware nil-after-write failed: code=%d body=%q conn=%d", wA.Code, wA.Body.String(), connCalledA.Load())
	}

	// Case B: middleware writes 503 "nope" and returns error -> must NOT clobber with 400 JSON abortRequest.
	srvB := New()
	srvB.Use(func(w http.ResponseWriter, r *http.Request) error {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("nope"))
		return context.Canceled
	})
	rB := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	wB := httptest.NewRecorder()
	srvB.ServeHTTP(wB, rB)
	if wB.Code != http.StatusServiceUnavailable || wB.Body.String() != "nope" {
		t.Fatalf("middleware error-after-write clobbered response: code=%d body=%q", wB.Code, wB.Body.String())
	}
}

func TestP1DuplicateSIDDoesNotLeakClientsCountAndBadWSAcceptDoesNotLeakHeaders(t *testing.T) {
	// 1. Duplicate custom GenerateID must not leak ClientsCount.
	srv := New()
	srv.GenerateID = func(*http.Request) (string, error) { return "fixed-duplicate-sid-00", nil }
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer srv.Close()

	r1 := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	w1 := httptest.NewRecorder()
	srv.ServeHTTP(w1, r1)
	if w1.Code != http.StatusOK || srv.ClientsCount() != 1 {
		t.Fatalf("expected first handshake 200 and count=1, got code=%d count=%d", w1.Code, srv.ClientsCount())
	}

	// Second handshake returns same SID -> rejected, and closing first returns ClientsCount to 0 (no leak!).
	r2 := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	w2 := httptest.NewRecorder()
	srv.ServeHTTP(w2, r2)
	if w2.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on duplicate SID, got %d", w2.Code)
	}
	if sock, ok := srv.Client("fixed-duplicate-sid-00"); ok {
		sock.Close(true)
	}
	if srv.ClientsCount() != 0 {
		t.Fatalf("expected ClientsCount=0 after closing client, got %d", srv.ClientsCount())
	}

	// 2. Malformed WS upgrade (bad Sec-WebSocket-Key) must NOT fire OnInitialHeaders/OnHeaders or emit Set-Cookie.
	var initH, regH atomic.Int32
	srv2 := NewServer(Config{Cookie: &CookieConfig{}})
	srv2.OnInitialHeaders = func(h http.Header, r *http.Request) { initH.Add(1) }
	srv2.OnHeaders = func(h http.Header, r *http.Request) { regH.Add(1) }
	defer srv2.Close()

	rBad := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=websocket", nil)
	rBad.Header.Set("Connection", "Upgrade")
	rBad.Header.Set("Upgrade", "websocket")
	rBad.Header.Set("Sec-WebSocket-Version", "13")
	rBad.Header.Set("Sec-WebSocket-Key", "not-valid-base64!!!")
	wBad := httptest.NewRecorder()
	srv2.ServeHTTP(wBad, rBad)
	if wBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on malformed WS upgrade, got %d", wBad.Code)
	}
	if initH.Load() != 0 || regH.Load() != 0 || wBad.Header().Get("Set-Cookie") != "" {
		t.Fatalf("malformed WS upgrade leaked headers/callbacks: initH=%d regH=%d cookie=%q",
			initH.Load(), regH.Load(), wBad.Header().Get("Set-Cookie"))
	}
}

func TestP1WebSocketOversizedFrameReportsTransportError(t *testing.T) {
	srv, ts := newTestEchoServer(t, Config{MaxHTTPBufferSize: 16})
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

	// Send 64-byte payload exceeding MaxHTTPBufferSize (16).
	_ = conn.Write(ctx, websocket.MessageText, []byte("4"+strings.Repeat("x", 64)))

	select {
	case got := <-errCh:
		if got.reason != CloseReasonTransportError || got.err == nil {
			t.Fatalf("expected CloseReasonTransportError with non-nil err, got reason=%q err=%v", got.reason, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for transport error on oversized WS frame")
	}
}

func TestP1NegativeHTTPRequestBodyTimeoutAndCaseInsensitiveContentType(t *testing.T) {
	srv := NewServer(Config{HTTPRequestBodyTimeout: -1})
	defer srv.Close()
	if srv.opts.HTTPRequestBodyTimeout != 0 {
		t.Fatalf("expected negative HTTPRequestBodyTimeout clamped to 0 (disabled), got %v", srv.opts.HTTPRequestBodyTimeout)
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	openBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	_ = json.Unmarshal(openBytes[1:], &open)

	// Mixed-case Content-Type with charset parameter must still be rejected as invalid binary polling POST.
	postReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, strings.NewReader("4hi"))
	postReq.Header.Set("Content-Type", "Application/Octet-Stream; charset=utf-8")
	postResp, err := http.DefaultClient.Do(postReq)
	if err != nil {
		t.Fatal(err)
	}
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for mixed-case application/octet-stream polling POST, got %d", postResp.StatusCode)
	}
}
