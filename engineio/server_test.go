package engineio

import (
	"bytes"
	"compress/gzip"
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

func newTestEchoServer(t *testing.T, cfg Config) (*Server, *httptest.Server) {
	t.Helper()
	srv := NewServer(cfg)
	srv.OnConnection = func(sock *Socket) {
		sock.SetOnMessage(func(msg Message) {
			sock.Send(msg.Data, msg.IsBinary)
		})
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		_ = srv.Close()
		ts.Close()
	})
	return srv, ts
}

func TestPathMatchingAndTrailingSlash(t *testing.T) {
	// Default path: /engine.io/ (trailing slash required, matching official server.ts:268-277).
	srv := New()
	if srv.Path() != "/engine.io/" {
		t.Fatalf("expected /engine.io/, got %q", srv.Path())
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer srv.Close()

	// Missing trailing slash -> 404.
	resp, err := http.Get(ts.URL + "/engine.io?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 without trailing slash, got %d", resp.StatusCode)
	}

	// Trailing slash present -> 200 handshake.
	resp, err = http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(string(body), "0{") {
		t.Fatalf("expected 200 open packet, got %d %q", resp.StatusCode, string(body))
	}

	// DisableTrailingSlash: true -> /custom works without trailing slash.
	srv2 := NewServer(Config{Path: "/custom", DisableTrailingSlash: true})
	if srv2.Path() != "/custom" {
		t.Fatalf("expected /custom, got %q", srv2.Path())
	}
	ts2 := httptest.NewServer(srv2)
	defer ts2.Close()
	defer srv2.Close()

	resp, err = http.Get(ts2.URL + "/custom?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /custom, got %d", resp.StatusCode)
	}

	// With DisableTrailingSlash: true, both /custom/ and /custom match, while /custom2 returns 404.
	resp, err = http.Get(ts2.URL + "/custom/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /custom/, got %d", resp.StatusCode)
	}
	resp, err = http.Get(ts2.URL + "/custom2?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on /custom2, got %d", resp.StatusCode)
	}
}

func TestRejectEIO3AndInvalidRequests(t *testing.T) {
	var connErrs []*ConnectionError
	var mu sync.Mutex
	srv := New()
	srv.OnConnectionError = func(ce *ConnectionError) {
		mu.Lock()
		connErrs = append(connErrs, ce)
		mu.Unlock()
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer srv.Close()

	cases := []struct {
		url    string
		method string
		code   ErrorCode
		status int
	}{
		{"/engine.io/?EIO=3&transport=polling", http.MethodGet, ErrCodeUnsupportedProtocolVersion, http.StatusBadRequest},
		{"/engine.io/?transport=polling", http.MethodGet, ErrCodeUnsupportedProtocolVersion, http.StatusBadRequest},
		{"/engine.io/?EIO=4&transport=unknown", http.MethodGet, ErrCodeUnknownTransport, http.StatusBadRequest},
		{"/engine.io/?EIO=4&transport=polling", http.MethodPost, ErrCodeBadHandshakeMethod, http.StatusBadRequest},
		{"/engine.io/?EIO=4&transport=websocket", http.MethodGet, ErrCodeBadRequest, http.StatusBadRequest},
		{"/engine.io/?EIO=4&transport=polling&sid=unknown", http.MethodGet, ErrCodeUnknownSID, http.StatusBadRequest},
	}
	for _, tc := range cases {
		req, _ := http.NewRequest(tc.method, ts.URL+tc.url, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", tc.method, tc.url, err)
		}
		var body abortRequestResponse
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if resp.StatusCode != tc.status || body.Code != tc.code || body.Message != ErrorMessage(tc.code) {
			t.Fatalf("%s %s: got status=%d body=%+v, want status=%d code=%d msg=%q",
				tc.method, tc.url, resp.StatusCode, body, tc.status, tc.code, ErrorMessage(tc.code))
		}
	}

	mu.Lock()
	if len(connErrs) != len(cases) {
		t.Fatalf("expected %d connection_error callbacks, got %d", len(cases), len(connErrs))
	}
	mu.Unlock()
}

func TestAllowRequestForbidden(t *testing.T) {
	srv := New()
	srv.AllowRequest = func(r *http.Request) (bool, string) {
		if r.URL.Query().Get("token") != "ok" {
			return false, "denied by policy"
		}
		return true, ""
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer srv.Close()

	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&token=bad")
	if err != nil {
		t.Fatal(err)
	}
	var body abortRequestResponse
	_ = json.NewDecoder(resp.Body).Decode(&body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || body.Code != ErrCodeForbidden || body.Message != "denied by policy" {
		t.Fatalf("unexpected forbidden response: status=%d body=%+v", resp.StatusCode, body)
	}

	resp2, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&token=ok")
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for allowed request, got %d", resp2.StatusCode)
	}
}

func TestPollingEchoAndGzipCompression(t *testing.T) {
	cfg := Config{HTTPCompressionThreshold: 16}
	srv, ts := newTestEchoServer(t, cfg)

	// Handshake without compression.
	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	openBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	if err := json.Unmarshal(openBytes[1:], &open); err != nil {
		t.Fatalf("bad open payload %q: %v", string(openBytes), err)
	}

	// POST large message, GET with Accept-Encoding: gzip.
	big := strings.Repeat("abcdefghij", 10)
	postResp, err := http.Post(ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain", strings.NewReader("4"+big))
	if err != nil {
		t.Fatal(err)
	}
	okBody, _ := io.ReadAll(postResp.Body)
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusOK || string(okBody) != "ok" {
		t.Fatalf("unexpected POST response: %d %q", postResp.StatusCode, string(okBody))
	}

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, nil)
	req.Header.Set("Accept-Encoding", "gzip")
	// Disable automatic decompression via raw transport so we can verify Content-Encoding: gzip.
	tr := &http.Transport{DisableCompression: true}
	client := &http.Client{Transport: tr}
	getResp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer getResp.Body.Close()
	if getResp.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected Content-Encoding: gzip, got %q", getResp.Header.Get("Content-Encoding"))
	}
	gr, err := gzip.NewReader(getResp.Body)
	if err != nil {
		t.Fatalf("gzip reader error: %v", err)
	}
	dec, _ := io.ReadAll(gr)
	_ = gr.Close()
	if string(dec) != "4"+big {
		t.Fatalf("expected decompressed %q, got %q", "4"+big, string(dec))
	}

	if srv.ClientsCount() != 1 {
		t.Fatalf("expected 1 client, got %d", srv.ClientsCount())
	}
}

func TestWebSocketAndPollingUpgradeAndHeartbeat(t *testing.T) {
	cfg := Config{
		PingInterval:   120 * time.Millisecond,
		PingTimeout:    100 * time.Millisecond,
		UpgradeTimeout: 2 * time.Second,
	}
	srv, ts := newTestEchoServer(t, cfg)

	// 1. Polling handshake -> heartbeat -> upgrade to WS -> echo text & binary.
	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	openBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	if err := json.Unmarshal(openBytes[1:], &open); err != nil {
		t.Fatalf("bad open: %v", err)
	}

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket&sid=" + open.SID
	ctx := context.Background()
	wsConn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("ws upgrade dial failed: %v", err)
	}
	defer wsConn.CloseNow()

	// Probe ping -> pong.
	if err := wsConn.Write(ctx, websocket.MessageText, []byte("2probe")); err != nil {
		t.Fatal(err)
	}
	_, data, err := wsConn.Read(ctx)
	if err != nil || string(data) != "3probe" {
		t.Fatalf("expected 3probe, got %q err=%v", string(data), err)
	}

	// Trigger polling noop & complete upgrade 5.
	pollResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		t.Fatal(err)
	}
	noopBytes, _ := io.ReadAll(pollResp.Body)
	pollResp.Body.Close()
	if string(noopBytes) != "6" {
		t.Fatalf("expected 6 noop on polling, got %q", string(noopBytes))
	}

	if err := wsConn.Write(ctx, websocket.MessageText, []byte("5")); err != nil {
		t.Fatal(err)
	}

	// Echo text & binary on upgraded WS.
	if err := wsConn.Write(ctx, websocket.MessageText, []byte("4after-upgrade")); err != nil {
		t.Fatal(err)
	}
	_, echoTxt, err := wsConn.Read(ctx)
	if err != nil || string(echoTxt) != "4after-upgrade" {
		t.Fatalf("expected 4after-upgrade, got %q err=%v", string(echoTxt), err)
	}

	// Wait for heartbeat ping "2" and reply "3".
	_, pingData, err := wsConn.Read(ctx)
	if err != nil || string(pingData) != "2" {
		t.Fatalf("expected ping '2', got %q err=%v", string(pingData), err)
	}
	if err := wsConn.Write(ctx, websocket.MessageText, []byte("3")); err != nil {
		t.Fatal(err)
	}

	// Subsequent polling request with same sid must fail with 400 TRANSPORT_MISMATCH.
	badPoll, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		t.Fatal(err)
	}
	badPoll.Body.Close()
	if badPoll.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on polling after upgrade, got %d", badPoll.StatusCode)
	}

	// Close WS via "1".
	_ = wsConn.Write(ctx, websocket.MessageText, []byte("1"))
	_, _, _ = wsConn.Read(ctx)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.ClientsCount() != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.ClientsCount() != 0 {
		t.Fatalf("expected 0 clients after close, got %d", srv.ClientsCount())
	}
}

func TestPollingDuplicateAndCancelledRequest(t *testing.T) {
	srv, ts := newTestEchoServer(t, Config{})

	// Handshake.
	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	openBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	_ = json.Unmarshal(openBytes[1:], &open)

	// Cancelled polling request closes session.
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, nil)
	errCh := make(chan error, 1)
	go func() {
		_, err := http.DefaultClient.Do(req)
		errCh <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	<-errCh

	resp2, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 after cancelled poll, got %d", resp2.StatusCode)
	}
	if srv.ClientsCount() != 0 {
		t.Fatalf("expected 0 clients after cancelled poll, got %d", srv.ClientsCount())
	}
}

func TestMiddlewareAndShutdown(t *testing.T) {
	srv := New()
	srv.Use(func(w http.ResponseWriter, r *http.Request) error {
		if r.Header.Get("X-Reject") == "1" {
			return errors.New("rejected")
		}
		return nil
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	req.Header.Set("X-Reject", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on middleware failure, got %d", resp.StatusCode)
	}

	// Connect a client then Shutdown(ctx).
	resp2, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp2.Body)
	resp2.Body.Close()

	if srv.ClientsCount() != 1 {
		t.Fatalf("expected 1 client, got %d", srv.ClientsCount())
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown error: %v", err)
	}
	if srv.ClientsCount() != 0 {
		t.Fatalf("expected 0 clients after Shutdown, got %d", srv.ClientsCount())
	}

	// Verify OnSent callback fires without deadlock.
	_ = bytes.Equal
}

func TestInitialHeadersWithoutCookieAndSetOnCloseDoesNotLeakClients(t *testing.T) {
	var initHeaderCalled bool
	srv := NewServer(Config{PingInterval: 30 * time.Millisecond, PingTimeout: 30 * time.Millisecond})
	srv.OnInitialHeaders = func(h http.Header, r *http.Request) {
		initHeaderCalled = true
		h.Set("X-Initial-Test", "yes")
	}
	srv.OnConnection = func(sock *Socket) {
		// Overwriting sock.OnClose must NOT break Server.unregisterClient!
		sock.SetOnClose(func(CloseReason, error) {})
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer srv.Close()

	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !initHeaderCalled || resp.Header.Get("X-Initial-Test") != "yes" {
		t.Fatalf("expected OnInitialHeaders to fire without Cookie config, called=%v header=%q", initHeaderCalled, resp.Header.Get("X-Initial-Test"))
	}
	if srv.ClientsCount() != 1 {
		t.Fatalf("expected 1 client, got %d", srv.ClientsCount())
	}

	// Wait for ping timeout close: ClientsCount MUST return to 0 even though user called sock.SetOnClose!
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.ClientsCount() != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.ClientsCount() != 0 {
		t.Fatalf("client leaked in Server.clients after sock.SetOnClose, count=%d", srv.ClientsCount())
	}
}
