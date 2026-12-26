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
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestEngineIOCORSAppliedBeforeMiddlewareRejection(t *testing.T) {
	srv := NewServer(Config{
		CORS: &CORSConfig{
			AllowOrigins: []string{"https://app.example.com"},
		},
	})
	srv.Use(func(r *http.Request) error {
		return errors.New("denied by policy")
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	req.Header.Set("Origin", "https://app.example.com")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "https://app.example.com" {
		t.Fatalf("middleware rejection must still include Access-Control-Allow-Origin, got %q (body=%s)", got, string(body))
	}
}

func TestEngineIOPostOverlapBeforeOctetStreamAndMultiPacketPrefixDispatch(t *testing.T) {
	srv := NewServer(Config{
		PingInterval:           5 * time.Second,
		PingTimeout:            2 * time.Second,
		HTTPRequestBodyTimeout: -1,
	})
	var received []string
	var closeReason atomic.Value
	var sockRef atomic.Pointer[Socket]
	srv.OnConnection(func(sock *Socket) {
		sockRef.Store(sock)
		sock.OnMessage(func(msg Message) {
			received = append(received, string(msg.Data))
		})
		sock.OnClose(func(reason CloseReason, err error) {
			closeReason.Store(reason)
		})
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// 1. Multi-packet POST "4ok-prefix\x1exbad" must dispatch "ok-prefix" BEFORE closing with CloseReasonParseError!
	open := initPolling(t, ts.URL)
	resp, err := http.Post(ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain", strings.NewReader("4ok-prefix\x1exbad"))
	if err != nil {
		t.Fatalf("POST multi-packet: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on trailing invalid packet, got %d", resp.StatusCode)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && closeReason.Load() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	if len(received) != 1 || received[0] != "ok-prefix" {
		t.Fatalf("expected preceding valid packet dispatched before parse error, got %v", received)
	}
	if r, _ := closeReason.Load().(CloseReason); r != CloseReasonParseError {
		t.Fatalf("close reason = %q, want %q", r, CloseReasonParseError)
	}

	// 2. Overlap POST with Content-Type: application/octet-stream checks overlap FIRST (closes as overlap, NOT invalid content)!
	closeReason.Store(CloseReason(""))
	open2 := initPolling(t, ts.URL)
	pr, pw := io.Pipe()
	defer pw.Close()
	done1 := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open2.SID, pr)
		req.Header.Set("Content-Type", "text/plain")
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			done1 <- 0
			return
		}
		_, _ = io.ReadAll(r.Body)
		_ = r.Body.Close()
		done1 <- r.StatusCode
	}()
	_, _ = pw.Write([]byte("4part"))
	time.Sleep(25 * time.Millisecond)

	// Second POST arrives while first POST is active AND carries application/octet-stream -> overlap wins!
	req2, _ := http.NewRequest(http.MethodPost, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open2.SID, strings.NewReader("x"))
	req2.Header.Set("Content-Type", "application/octet-stream")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("overlap octet-stream POST: %v", err)
	}
	_ = resp2.Body.Close()
	_ = pw.Close()
	<-done1

	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && closeReason.Load() != CloseReasonTransportError {
		time.Sleep(5 * time.Millisecond)
	}
	if r, _ := closeReason.Load().(CloseReason); r != CloseReasonTransportError {
		t.Fatalf("overlap POST close reason = %q, want %q", r, CloseReasonTransportError)
	}
}

func TestEngineIOMatchedPathNonWSUpgradeRunsVerify(t *testing.T) {
	destroyOn := true
	srv := NewServer(Config{
		DestroyUpgrade: &destroyOn,
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// Matched path with non-WS Upgrade: h2c and unknown transport must run verify() and return 400 UNKNOWN_TRANSPORT!
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=bogus", nil)
	req.Header.Set("Upgrade", "h2c")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("non-WS Upgrade request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var pe ProtocolError
	if resp.StatusCode != http.StatusBadRequest || json.Unmarshal(body, &pe) != nil || pe.Code != ErrCodeUnknownTransport {
		t.Fatalf("matched-path non-WS Upgrade = (%d, %q), want 400 UNKNOWN_TRANSPORT", resp.StatusCode, string(body))
	}
}

func TestEngineIODirectWSInitialPacketLifecycleFiresHooks(t *testing.T) {
	srv := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second})
	var created, flushed, drained atomic.Int32
	srv.OnConnection(func(sock *Socket) {
		sock.OnPacketCreate(func(pkt Packet) {
			if pkt.Type == PacketOpen {
				created.Add(1)
			}
		})
		sock.OnFlush(func(pkts []Packet) {
			for _, p := range pkts {
				if p.Type == PacketOpen {
					flushed.Add(1)
				}
			}
		})
		sock.OnDrain(func() {
			drained.Add(1)
		})
		// Sending inside OnConnection must still arrive strictly AFTER the initial open packet!
		_ = sock.SendText("hello-after-open")
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatalf("direct WS dial: %v", err)
	}
	defer ws.CloseNow()

	_, f1, err := ws.Read(ctx)
	if err != nil || !strings.HasPrefix(string(f1), "0{") {
		t.Fatalf("first frame must be open 0{...}, got (%q, %v)", string(f1), err)
	}
	_, f2, err := ws.Read(ctx)
	if err != nil || string(f2) != "4hello-after-open" {
		t.Fatalf("second frame must be 4hello-after-open, got (%q, %v)", string(f2), err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && (created.Load() == 0 || flushed.Load() == 0 || drained.Load() == 0) {
		time.Sleep(5 * time.Millisecond)
	}
	if created.Load() == 0 || flushed.Load() == 0 || drained.Load() == 0 {
		t.Fatalf("direct WS initial open packet hooks: created=%d flushed=%d drained=%d, want all > 0", created.Load(), flushed.Load(), drained.Load())
	}
}

func TestEngineIOHTTPMiddlewareWithResponseWriter(t *testing.T) {
	srv := NewServer(Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
		CORS: &CORSConfig{
			AllowOrigins: []string{"https://app.test"},
		},
		HTTPMiddlewares: []HTTPMiddleware{
			func(w http.ResponseWriter, r *http.Request) bool {
				w.Header().Set("X-Trace-ID", "mw-123")
				if r.URL.Query().Get("auth") != "ok" {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
					return true
				}
				return false
			},
		},
	})
	var runtimeMWCalled atomic.Int32
	srv.UseHTTP(func(w http.ResponseWriter, r *http.Request) bool {
		runtimeMWCalled.Add(1)
		w.Header().Set("X-Runtime-MW", "yes")
		return false
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// 1. Rejected by HTTPMiddleware -> 401 custom JSON + CORS header + X-Trace-ID, runtimeMW NOT called!
	req1, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	req1.Header.Set("Origin", "https://app.test")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("GET1: %v", err)
	}
	b1, _ := io.ReadAll(resp1.Body)
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusUnauthorized || string(b1) != `{"error":"unauthorized"}` ||
		resp1.Header.Get("X-Trace-ID") != "mw-123" || resp1.Header.Get("Access-Control-Allow-Origin") != "https://app.test" {
		t.Fatalf("HTTPMiddleware reject = (%d, %q, trace=%q, acao=%q)", resp1.StatusCode, string(b1), resp1.Header.Get("X-Trace-ID"), resp1.Header.Get("Access-Control-Allow-Origin"))
	}
	if runtimeMWCalled.Load() != 0 {
		t.Fatalf("runtime HTTPMiddleware should not run after earlier middleware handled request")
	}

	// 2. Allowed through both HTTPMiddlewares -> 200 + both X-Trace-ID & X-Runtime-MW headers!
	req2, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling&auth=ok", nil)
	req2.Header.Set("Origin", "https://app.test")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("GET2: %v", err)
	}
	_, _ = io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || resp2.Header.Get("X-Trace-ID") != "mw-123" || resp2.Header.Get("X-Runtime-MW") != "yes" {
		t.Fatalf("HTTPMiddleware allow = (%d, trace=%q, runtime=%q)", resp2.StatusCode, resp2.Header.Get("X-Trace-ID"), resp2.Header.Get("X-Runtime-MW"))
	}
	if runtimeMWCalled.Load() != 1 {
		t.Fatalf("runtimeMWCalled = %d, want 1", runtimeMWCalled.Load())
	}
}

func TestEngineIOAllowRequestWithContextAndGenerateIDWithContext(t *testing.T) {
	var seenCtxCanceled atomic.Bool
	srv := NewServer(Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
		AllowRequestWithContext: func(ctx context.Context, r *http.Request) error {
			if ctx == nil {
				return errors.New("nil context")
			}
			tok := r.URL.Query().Get("token")
			if tok == "slow" {
				<-ctx.Done()
				seenCtxCanceled.Store(true)
				return ctx.Err()
			}
			if tok != "secret" {
				return errors.New("bad token")
			}
			return nil
		},
		GenerateIDWithContext: func(ctx context.Context, r *http.Request) (string, error) {
			if r.URL.Query().Get("failid") == "1" {
				return "", errors.New("id generator boom")
			}
			return "ctx-sid-" + r.URL.Query().Get("tag"), nil
		},
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// 1. Rejected by AllowRequestWithContext -> 403!
	rDeny, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&token=wrong")
	if err != nil {
		t.Fatalf("deny GET: %v", err)
	}
	_, _ = io.ReadAll(rDeny.Body)
	rDeny.Body.Close()
	if rDeny.StatusCode != http.StatusForbidden {
		t.Fatalf("AllowRequestWithContext deny status = %d, want 403", rDeny.StatusCode)
	}

	// 2. GenerateIDWithContext error -> 400 ID_GENERATION_ERROR!
	rBadID, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&token=secret&failid=1")
	if err != nil {
		t.Fatalf("badID GET: %v", err)
	}
	bBadID, _ := io.ReadAll(rBadID.Body)
	rBadID.Body.Close()
	var pe ProtocolError
	if rBadID.StatusCode != http.StatusBadRequest || json.Unmarshal(bBadID, &pe) != nil || pe.Context["name"] != "ID_GENERATION_ERROR" {
		t.Fatalf("GenerateIDWithContext err = (%d, %q), want 400 ID_GENERATION_ERROR", rBadID.StatusCode, string(bBadID))
	}

	// 3. Polling handshake uses GenerateIDWithContext ("ctx-sid-poll1")!
	rOK, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&token=secret&tag=poll1")
	if err != nil {
		t.Fatalf("ok poll GET: %v", err)
	}
	bOK, _ := io.ReadAll(rOK.Body)
	rOK.Body.Close()
	if rOK.StatusCode != http.StatusOK || !strings.Contains(string(bOK), `"sid":"ctx-sid-poll1"`) {
		t.Fatalf("GenerateIDWithContext poll = (%d, %q), want sid ctx-sid-poll1", rOK.StatusCode, string(bOK))
	}

	// 4. Direct WS handshake ALSO uses AllowRequestWithContext & GenerateIDWithContext!
	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket&token=secret&tag=ws1", nil)
	if err != nil {
		t.Fatalf("direct WS with ctx hooks failed: %v", err)
	}
	_, openWS, err := ws.Read(ctx)
	_ = ws.CloseNow()
	if err != nil || !strings.Contains(string(openWS), `"sid":"ctx-sid-ws1"`) {
		t.Fatalf("GenerateIDWithContext WS open = (%q, %v), want sid ctx-sid-ws1", string(openWS), err)
	}

	// 5. Server.Shutdown() cancels in-flight AllowRequestWithContext ctx!
	slowDone := make(chan struct{})
	go func() {
		defer close(slowDone)
		resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&token=slow")
		if err == nil {
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}
	}()
	time.Sleep(25 * time.Millisecond)
	_ = srv.Shutdown(context.Background())
	<-slowDone
	if !seenCtxCanceled.Load() {
		t.Fatalf("expected Server.Shutdown to cancel in-flight AllowRequestWithContext")
	}
}

func TestEngineIOPerMessageCompressAndXGzip(t *testing.T) {
	srv := NewServer(Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
		HTTPCompression: &HTTPCompressionConfig{
			Threshold: 0, // always compress unless per-message Compress=false!
		},
	})
	var sockRef atomic.Pointer[Socket]
	srv.OnConnection(func(sock *Socket) {
		sockRef.Store(sock)
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// 1. Accept-Encoding: x-gzip must compress HTTP polling open response!
	reqInit, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	reqInit.Header.Set("Accept-Encoding", "x-gzip")
	respInit, err := http.DefaultClient.Do(reqInit)
	if err != nil {
		t.Fatalf("init x-gzip GET: %v", err)
	}
	if respInit.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected Content-Encoding: gzip for Accept-Encoding: x-gzip, got %q", respInit.Header.Get("Content-Encoding"))
	}
	// Note: http.DefaultClient auto-decompresses when TransportDisableCompression is false; use raw Transport to inspect raw bytes.
	_, _ = io.ReadAll(respInit.Body)
	respInit.Body.Close()

	// Re-read manually with DisableCompression to verify per-message Compress=false vs true!
	tr := &http.Transport{DisableCompression: true}
	defer tr.CloseIdleConnections()
	rawClient := &http.Client{Transport: tr}

	reqInit2, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	reqInit2.Header.Set("Accept-Encoding", "x-gzip")
	respInit2, err := rawClient.Do(reqInit2)
	if err != nil {
		t.Fatalf("raw init x-gzip GET: %v", err)
	}
	gzBody, _ := io.ReadAll(respInit2.Body)
	respInit2.Body.Close()
	gzReader, err := gzip.NewReader(bytes.NewReader(gzBody))
	if err != nil {
		t.Fatalf("expected valid gzip bytes on x-gzip, err=%v (raw=%x)", err, gzBody)
	}
	unzipped, _ := io.ReadAll(gzReader)
	_ = gzReader.Close()
	openPkt, err := DecodePacketText(strings.Split(string(unzipped), "\x1e")[0])
	if err != nil {
		t.Fatalf("decode unzipped open: %v", err)
	}
	var op OpenPayload
	_ = json.Unmarshal([]byte(openPkt.Data), &op)

	// Wait for sockRef for op.SID
	sock := sockRef.Load()
	if sock == nil {
		t.Fatalf("sockRef nil")
	}

	// Consume initial pollDoneCh state by opening a fresh poll AFTER sending Compress=false!
	noCompress := false
	compressTrue := true
	bigPayload := strings.Repeat("A", 2000)

	// Send message with explicit Compress: false -> MUST be uncompressed despite Threshold: 0!
	_ = sock.SendMessage(Message{Data: []byte(bigPayload)}, SendOptions{Compress: &noCompress})
	req1, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+op.SID, nil)
	req1.Header.Set("Accept-Encoding", "gzip, x-gzip")
	r1, err := rawClient.Do(req1)
	if err != nil {
		t.Fatalf("poll1: %v", err)
	}
	b1, _ := io.ReadAll(r1.Body)
	r1.Body.Close()
	if r1.Header.Get("Content-Encoding") != "" {
		t.Fatalf("per-message Compress=false must NOT gzip-compress, got Content-Encoding=%q", r1.Header.Get("Content-Encoding"))
	}
	if !strings.Contains(string(b1), bigPayload) {
		t.Fatalf("expected uncompressed payload, got len=%d", len(b1))
	}

	// Wait for pollDoneCh flush to clear pollFlushing, then send with Compress: true -> MUST gzip-compress!
	time.Sleep(15 * time.Millisecond)
	_ = sock.SendPacket(TextPacket(PacketMessage, bigPayload), SendOptions{Compress: &compressTrue})
	req2, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+op.SID, nil)
	req2.Header.Set("Accept-Encoding", "x-gzip")
	r2, err := rawClient.Do(req2)
	if err != nil {
		t.Fatalf("poll2: %v", err)
	}
	b2, _ := io.ReadAll(r2.Body)
	r2.Body.Close()
	if r2.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("per-message Compress=true with x-gzip must compress, got Content-Encoding=%q", r2.Header.Get("Content-Encoding"))
	}
	gr2, err := gzip.NewReader(bytes.NewReader(b2))
	if err != nil {
		t.Fatalf("invalid gzip on Compress=true: %v", err)
	}
	u2, _ := io.ReadAll(gr2)
	_ = gr2.Close()
	if !strings.Contains(string(u2), bigPayload) {
		t.Fatalf("decompressed Compress=true payload mismatch (len=%d)", len(u2))
	}
}
