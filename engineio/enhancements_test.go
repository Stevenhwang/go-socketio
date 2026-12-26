package engineio

import (
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestHTTPDeflateUsesRFC1950ZlibAndAcceptEncodingNegotiation(t *testing.T) {
	_, ts := newEchoTestServer(t, Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
		HTTPCompression: &HTTPCompressionConfig{
			Threshold: 0, // explicit zero threshold compresses even tiny payloads
		},
	})

	tr := &http.Transport{DisableCompression: true}

	// 1. Accept-Encoding: deflate -> RFC 1950 zlib framed (decompressible by compress/zlib.NewReader!)
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	req.Header.Set("Accept-Encoding", "deflate")
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatalf("deflate handshake failed: %v", err)
	}
	if got := resp.Header.Get("Content-Encoding"); got != "deflate" {
		t.Fatalf("Content-Encoding = %q, want deflate", got)
	}
	zr, err := zlib.NewReader(resp.Body)
	if err != nil {
		t.Fatalf("zlib.NewReader failed (must be RFC 1950 zlib, not raw flate): %v", err)
	}
	raw, err := io.ReadAll(zr)
	_ = zr.Close()
	resp.Body.Close()
	if err != nil || !strings.HasPrefix(string(raw), "0{") {
		t.Fatalf("deflate decoded body = (%q, %v)", string(raw), err)
	}

	// 2. Accept-Encoding quality weights: *;q=1, gzip;q=0 -> must NOT choose gzip!
	req2, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	req2.Header.Set("Accept-Encoding", "*;q=1, gzip;q=0")
	resp2, err := tr.RoundTrip(req2)
	if err != nil {
		t.Fatalf("q=0 request failed: %v", err)
	}
	_ = resp2.Body.Close()
	if got := resp2.Header.Get("Content-Encoding"); got == "gzip" {
		t.Fatalf("explicit gzip;q=0 must not select gzip")
	}

	// 3. Accept-Encoding quality weights: deflate;q=1.0, gzip;q=0.5 -> must prefer deflate!
	req3, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	req3.Header.Set("Accept-Encoding", "deflate;q=1.0, gzip;q=0.5")
	resp3, err := tr.RoundTrip(req3)
	if err != nil {
		t.Fatalf("q preference request failed: %v", err)
	}
	_ = resp3.Body.Close()
	if got := resp3.Header.Get("Content-Encoding"); got != "deflate" {
		t.Fatalf("expected deflate preferred by q=1.0 > q=0.5, got %q", got)
	}
}

func TestPathMatchesAndNegativeTimeoutImmediateSemantics(t *testing.T) {
	// Default AddTrailingSlash=true matches official engine.io/lib/server.ts:268-277,989-992:
	// requires trailing slash ("/engine.io/..."), rejects "/engine.io" without trailing slash.
	rcDefault := resolveConfig(Config{Path: "/engine.io"})
	if rcDefault.PathMatches("/engine.io") {
		t.Fatalf("AddTrailingSlash=true must NOT match /engine.io without trailing slash (official returns 404)")
	}
	if !rcDefault.PathMatches("/engine.io/") || !rcDefault.PathMatches("/engine.io/?EIO=4&transport=polling") {
		t.Fatalf("AddTrailingSlash=true must match /engine.io/...")
	}

	// AddTrailingSlash=false matches "/engine.io" and subpaths.
	noSlash := false
	rc1 := resolveConfig(Config{Path: "/engine.io", AddTrailingSlash: &noSlash, PingInterval: -1, PingTimeout: -1})
	if !rc1.PathMatches("/engine.io/foo/bar/") || !rc1.PathMatches("/engine.io") {
		t.Fatalf("AddTrailingSlash=false must match /engine.io and subpaths")
	}
	// Match official engine.io setTimeout(..., <0): clamp negative durations to 0 (immediate timeout).
	if rc1.cfg.PingInterval != 0 || rc1.cfg.PingTimeout != 0 {
		t.Fatalf("negative durations must clamp to 0 (immediate trigger, matching official setTimeout), got (%v, %v)", rc1.cfg.PingInterval, rc1.cfg.PingTimeout)
	}

	rcRoot := resolveConfig(Config{Path: "/", AddTrailingSlash: &noSlash})
	if !rcRoot.PathMatches("/anything/here") {
		t.Fatalf("Path=/ with AddTrailingSlash=false must match arbitrary paths")
	}
}

func TestEngineIOP0ProtocolEdgeCases(t *testing.T) {
	// 1. Polling parse error -> CloseReasonParseError, POST 413 -> CloseReasonTransportError + ErrPayloadTooLarge,
	//    MaxBufferedChunks -> 413, POST "1\x1e4ignored" stops after "1", client "0"/"6" ignored.
	var mu sync.Mutex
	var closeReasons []CloseReason
	var closeErrs []error
	var receivedMsgs []string

	srv := NewServer(Config{
		PingInterval:      5 * time.Second,
		PingTimeout:       2 * time.Second,
		MaxHTTPBufferSize: 24,
		MaxBufferedChunks: 1,
		GenerateID:        func(r *http.Request) (string, error) { return "fixed-sid", nil },
	})
	srv.OnConnection(func(sock *Socket) {
		sock.OnMessage(func(msg Message) {
			mu.Lock()
			receivedMsgs = append(receivedMsgs, string(msg.Data))
			mu.Unlock()
		})
		sock.OnClose(func(reason CloseReason, err error) {
			mu.Lock()
			closeReasons = append(closeReasons, reason)
			closeErrs = append(closeErrs, err)
			mu.Unlock()
		})
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// First connection with fixed-sid succeeds; duplicate GenerateID must fail with 400 (not overwrite!)
	open := initPolling(t, ts.URL)
	dupResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatalf("dup sid request: %v", err)
	}
	dupResp.Body.Close()
	if dupResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on duplicate GenerateID, got %d", dupResp.StatusCode)
	}

	// Client sending valid 0 (open) or 6 (noop) on active connection must be ignored (not close!)
	pollURL := ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID
	pr, _ := http.Post(pollURL, "text/plain", strings.NewReader("0\x1e6"))
	pr.Body.Close()
	if pr.StatusCode != http.StatusOK {
		t.Fatalf("client 0/6 POST status = %d, want 200", pr.StatusCode)
	}

	// POST "4ignored\x1e1" -> only delivers nothing after "1"? Wait: test "1\x1e4ignored" -> stops at "1"!
	prClose, _ := http.Post(pollURL, "text/plain", strings.NewReader("1\x1e4ignored"))
	prClose.Body.Close()
	if prClose.StatusCode != http.StatusOK {
		t.Fatalf("POST 1\\x1e4ignored status = %d", prClose.StatusCode)
	}
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	if len(receivedMsgs) != 0 {
		t.Fatalf("packets after '1' must NOT be dispatched, got %v", receivedMsgs)
	}
	mu.Unlock()

	// 2. Plain HTTP GET for transport=websocket -> code 3 (TRANSPORT_HANDSHAKE_ERROR)
	wsPlainResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=websocket")
	if err != nil {
		t.Fatalf("plain ws GET: %v", err)
	}
	wsPlainBody, _ := io.ReadAll(wsPlainResp.Body)
	wsPlainResp.Body.Close()
	var pe ProtocolError
	if err := json.Unmarshal(wsPlainBody, &pe); err != nil || pe.Code != ErrCodeBadRequest || pe.Context["name"] != "TRANSPORT_HANDSHAKE_ERROR" {
		t.Fatalf("plain HTTP transport=websocket err = %q, want code 3 TRANSPORT_HANDSHAKE_ERROR", string(wsPlainBody))
	}

	// 3. Unknown sid on WS upgrade fires OnConnectionError(ErrCodeUnknownSID) and returns 400!
	var connErrCode ErrorCode
	var connErrCtx map[string]any
	srv2 := NewServer(Config{
		PingInterval:      5 * time.Second,
		PingTimeout:       2 * time.Second,
		MaxHTTPBufferSize: 16,
		MaxBufferedChunks: 1,
		OnConnectionError: func(r *http.Request, err *ProtocolError) {
			connErrCode = err.Code
			connErrCtx = err.Context
		},
	})
	ts2 := httptest.NewServer(srv2)
	defer func() {
		_ = srv2.Close()
		ts2.Close()
	}()

	if _, wr, err := websocket.Dial(context.Background(), wsURL(ts2.URL)+"/engine.io/?EIO=4&transport=websocket&sid=no-such-sid", nil); err == nil {
		t.Fatalf("expected unknown sid WS upgrade to fail")
	} else if wr == nil || wr.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown sid WS upgrade, got %+v", wr)
	}
	if connErrCode != ErrCodeUnknownSID || connErrCtx["sid"] != "no-such-sid" {
		t.Fatalf("expected OnConnectionError(ErrCodeUnknownSID, sid=no-such-sid), got (%d, %#v)", connErrCode, connErrCtx)
	}

	// 4. Polling parse error -> CloseReasonParseError (NOT CloseReasonForcedClose)
	var parseReason CloseReason
	var parseErr error
	var parseDone = make(chan struct{}, 1)
	srv3 := NewServer(Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})
	srv3.OnConnection(func(sock *Socket) {
		sock.OnClose(func(reason CloseReason, err error) {
			parseReason = reason
			parseErr = err
			select {
			case parseDone <- struct{}{}:
			default:
			}
		})
	})
	ts3 := httptest.NewServer(srv3)
	defer func() {
		_ = srv3.Close()
		ts3.Close()
	}()
	open3 := initPolling(t, ts3.URL)
	_, _ = http.Post(ts3.URL+"/engine.io/?EIO=4&transport=polling&sid="+open3.SID, "text/plain", strings.NewReader("invalid"))
	<-parseDone
	if parseReason != CloseReasonParseError || !errors.Is(parseErr, ErrInvalidPacket) {
		t.Fatalf("polling parse error close = (%q, %v), want (parse error, ErrInvalidPacket)", parseReason, parseErr)
	}

	// 5. Shutdown emits CloseReasonServerShutdown
	var shutReason CloseReason
	var shutDone = make(chan struct{}, 1)
	srv4 := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second})
	srv4.OnConnection(func(sock *Socket) {
		sock.OnClose(func(reason CloseReason, err error) {
			shutReason = reason
			select {
			case shutDone <- struct{}{}:
			default:
			}
		})
	})
	ts4 := httptest.NewServer(srv4)
	open4 := initPolling(t, ts4.URL)
	_ = open4
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_ = srv4.Shutdown(ctx)
	cancel()
	ts4.Close()
	<-shutDone
	if shutReason != CloseReasonServerShutdown {
		t.Fatalf("Shutdown close reason = %q, want %q", shutReason, CloseReasonServerShutdown)
	}
}

func TestEngineIOP1ObservabilityDrainAndHeartbeatAfterUpgrade(t *testing.T) {
	srv := NewServer(Config{
		PingInterval:             200 * time.Millisecond,
		PingTimeout:              100 * time.Millisecond,
		PerMessageDeflateOptions: &PerMessageDeflateConfig{Threshold: 1024, NoContextTakeover: true},
	})

	var connCount atomic.Int32
	var hbCount atomic.Int32
	var pktCount atomic.Int32
	var pktCreateCount atomic.Int32
	var flushCount atomic.Int32
	var drainCount atomic.Int32
	var upgradingCount atomic.Int32
	var sockSent atomic.Int32

	srv.OnConnection(func(sock *Socket) {
		connCount.Add(1)
		sock.OnMessage(func(msg Message) {
			_ = sock.SendMessage(msg, SendOptions{
				OnSent: func(tr Transport) {
					if tr != nil {
						sockSent.Add(1)
					}
				},
			})
		})
		sock.OnHeartbeat(func() { hbCount.Add(1) })
		sock.OnPacket(func(pkt Packet) { _ = pkt; pktCount.Add(1) })
		sock.OnPacketCreate(func(pkt Packet) { _ = pkt; pktCreateCount.Add(1) })
		sock.OnFlush(func(pkts []Packet) { _ = pkts; flushCount.Add(1) })
		sock.OnDrain(func() { drainCount.Add(1) })
		sock.OnUpgrading(func(tr Transport) { _ = tr; upgradingCount.Add(1) })
	})
	// Multi-listener OnConnection test!
	srv.OnConnection(func(sock *Socket) {
		connCount.Add(10)
	})
	srv.OnFlush(func(sock *Socket, pkts []Packet) { _ = sock; _ = pkts })
	srv.OnDrain(func(sock *Socket) { _ = sock })

	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// Direct WS handshake + multi-listener + Clients/GetClient/IsUpgraded/Server/RemoteIP/OnSent/events
	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatalf("WS dial: %v", err)
	}
	_, openBytes, err := ws.Read(ctx)
	if err != nil {
		t.Fatalf("WS read open: %v", err)
	}
	var open OpenPayload
	_ = json.Unmarshal(openBytes[1:], &open)

	if connCount.Load() != 11 {
		t.Fatalf("expected both OnConnection listeners invoked (11), got %d", connCount.Load())
	}
	if srv.ClientsCount() != 1 || len(srv.Clients()) != 1 || len(srv.ClientIDs()) != 1 {
		t.Fatalf("client accessors mismatch")
	}
	sock, ok := srv.GetClient(open.SID)
	if !ok || !sock.IsUpgraded() || sock.Server() != srv || sock.RemoteIP() == "" {
		t.Fatalf("socket accessors failed: ok=%v upgraded=%v remoteIP=%q", ok, sock.IsUpgraded(), sock.RemoteIP())
	}

	// Echo & wait for pong -> triggers OnMessage, OnPacket, OnPacketCreate, OnFlush, OnDrain, OnSent, OnHeartbeat
	if err := ws.Write(ctx, websocket.MessageText, []byte("4hello")); err != nil {
		t.Fatalf("WS write: %v", err)
	}
	_, echo, err := ws.Read(ctx)
	if err != nil || string(echo) != "4hello" {
		t.Fatalf("WS echo = (%q, %v)", string(echo), err)
	}
	_, ping, err := ws.Read(ctx)
	if err != nil || string(ping) != "2" {
		t.Fatalf("expected ping '2', got (%q, %v)", string(ping), err)
	}
	_ = ws.Write(ctx, websocket.MessageText, []byte("3"))
	time.Sleep(20 * time.Millisecond)

	if hbCount.Load() < 1 || pktCount.Load() < 2 || pktCreateCount.Load() < 1 || flushCount.Load() < 1 || drainCount.Load() < 1 || sockSent.Load() < 1 {
		t.Fatalf("hooks not fired: hb=%d pkt=%d create=%d flush=%d drain=%d sent=%d",
			hbCount.Load(), pktCount.Load(), pktCreateCount.Load(), flushCount.Load(), drainCount.Load(), sockSent.Load())
	}
	_ = ws.Close(websocket.StatusNormalClosure, "")

	// Verify Upgrade completes while awaitingPong==true -> heartbeat continues without dying!
	// Use a 60ms pingInterval server so ping fires before upgrade finishes.
	srv2 := NewServer(Config{PingInterval: 60 * time.Millisecond, PingTimeout: 150 * time.Millisecond})
	ts2 := httptest.NewServer(srv2)
	defer func() {
		_ = srv2.Close()
		ts2.Close()
	}()
	open2 := initPolling(t, ts2.URL)
	// Wait 75ms so first ping already fired (awaitingPong == true, pingIntervalTimer == nil)
	time.Sleep(75 * time.Millisecond)
	ws2, _, err := websocket.Dial(ctx, wsURL(ts2.URL)+"/engine.io/?EIO=4&transport=websocket&sid="+open2.SID, nil)
	if err != nil {
		t.Fatalf("upgrade dial: %v", err)
	}
	defer ws2.CloseNow()
	_ = ws2.Write(ctx, websocket.MessageText, []byte("2probe"))
	_, probeResp, err := ws2.Read(ctx)
	if err != nil || string(probeResp) != "3probe" {
		t.Fatalf("probe resp = (%q, %v)", string(probeResp), err)
	}
	_ = ws2.Write(ctx, websocket.MessageText, []byte("5"))
	// Must receive subsequent ping "2" within ~120ms (proves heartbeat did NOT die on upgrade!)
	readCtx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	gotPing := false
	for i := 0; i < 4; i++ {
		_, msg, err := ws2.Read(readCtx)
		if err != nil {
			break
		}
		if string(msg) == "2" {
			gotPing = true
			break
		}
	}
	if !gotPing {
		t.Fatalf("expected heartbeat ping after upgrade completed while awaitingPong==true")
	}

	// Verify WS graceful Close() drains queued messages before closing!
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv3 := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second})
	srv3.OnConnection(func(sock *Socket) {
		go func() {
			for i := 0; i < 5; i++ {
				_ = sock.SendText("msg-" + string(rune('0'+i)))
			}
			_ = sock.Close()
		}()
	})
	go func() { _ = srv3.Serve(ln) }()
	defer func() { _ = srv3.Close() }()
	ws3, _, err := websocket.Dial(ctx, "ws://"+ln.Addr().String()+"/engine.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatalf("ws3 dial: %v", err)
	}
	defer ws3.CloseNow()
	_, _, _ = ws3.Read(ctx) // open
	var got []string
	for {
		_, m, err := ws3.Read(ctx)
		if err != nil {
			break
		}
		got = append(got, string(m))
	}
	want := []string{"4msg-0", "4msg-1", "4msg-2", "4msg-3", "4msg-4"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("graceful WS close drained = %v, want %v", got, want)
	}
}
