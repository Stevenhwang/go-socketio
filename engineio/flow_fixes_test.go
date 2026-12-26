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

func TestEngineIOPollingRuntimeHeaderHooksAndOverlapNoSpuriousConnErr(t *testing.T) {
	srv := NewServer(Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})
	var initHdrCount, hdrCount, connErrCount atomic.Int32
	srv.OnInitialHeaders(func(h http.Header, r *http.Request) {
		initHdrCount.Add(1)
		h.Set("X-Init-Hook", "yes")
	})
	srv.OnHeaders(func(h http.Header, r *http.Request) {
		hdrCount.Add(1)
		h.Set("X-Hdr-Hook", "yes")
	})
	srv.OnConnectionError(func(r *http.Request, err *ProtocolError) {
		connErrCount.Add(1)
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// 1. Initial polling GET triggers BOTH runtime OnInitialHeaders and OnHeaders!
	respInit, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatalf("init GET: %v", err)
	}
	bodyInit, _ := io.ReadAll(respInit.Body)
	respInit.Body.Close()
	if respInit.StatusCode != http.StatusOK || respInit.Header.Get("X-Init-Hook") != "yes" || respInit.Header.Get("X-Hdr-Hook") != "yes" {
		t.Fatalf("initial poll headers = (%d, init=%q, hdr=%q)", respInit.StatusCode, respInit.Header.Get("X-Init-Hook"), respInit.Header.Get("X-Hdr-Hook"))
	}
	open, err := DecodePacketText(strings.Split(string(bodyInit), "\x1e")[0])
	_ = open
	_ = err
	sid := srv.ClientIDs()[0]

	// 2. Polling POST triggers runtime OnHeaders!
	respPost, err := http.Post(ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+sid, "text/plain", strings.NewReader("5"))
	if err != nil {
		t.Fatalf("POST 5: %v", err)
	}
	_ = respPost.Body.Close()
	if respPost.StatusCode != http.StatusOK || respPost.Header.Get("X-Hdr-Hook") != "yes" {
		t.Fatalf("POST response = (%d, hdr=%q)", respPost.StatusCode, respPost.Header.Get("X-Hdr-Hook"))
	}
	if initHdrCount.Load() != 1 || hdrCount.Load() < 2 {
		t.Fatalf("runtime header hooks counts: init=%d hdr=%d, want 1 and >=2", initHdrCount.Load(), hdrCount.Load())
	}

	// 3. Polling GET overlap must return 400 WITHOUT spuriously firing Server.OnConnectionError!
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		r1, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + sid)
		if err == nil {
			_, _ = io.ReadAll(r1.Body)
			_ = r1.Body.Close()
		}
	}()
	time.Sleep(25 * time.Millisecond)
	r2, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + sid)
	if err != nil {
		t.Fatalf("overlap GET: %v", err)
	}
	_ = r2.Body.Close()
	<-pollDone
	if r2.StatusCode != http.StatusBadRequest {
		t.Fatalf("overlap GET status = %d, want 400", r2.StatusCode)
	}
	if connErrCount.Load() != 0 {
		t.Fatalf("established session overlap must NOT fire Server.OnConnectionError, got %d", connErrCount.Load())
	}
}

func TestEngineIOUpgrade2ProbeRaceClient5IgnoreAndStateClosingDrop(t *testing.T) {
	// 1. Rapid 2probe immediately after WS upgrade must never be dropped (readerLoop starts only after attachWSCh).
	srv := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second})
	srv.OnConnection(func(sock *Socket) {
		sock.OnMessage(func(msg Message) {
			_ = sock.SendMessage(msg)
		})
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	ctx := context.Background()
	for i := 0; i < 15; i++ {
		open := initPolling(t, ts.URL)
		ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket&sid="+open.SID, nil)
		if err != nil {
			t.Fatalf("iter %d WS dial: %v", i, err)
		}
		// Send 2probe IMMEDIATELY without sleeping!
		_ = ws.Write(ctx, websocket.MessageText, []byte("2probe"))
		_, resp, err := ws.Read(ctx)
		if err != nil || string(resp) != "3probe" {
			t.Fatalf("iter %d immediate 2probe failed: (%q, %v)", i, string(resp), err)
		}
		_ = ws.Write(ctx, websocket.MessageText, []byte("5"))
		// Wait briefly then verify echo works and client-sent 5 is silently ignored on active WS!
		_ = ws.Write(ctx, websocket.MessageText, []byte("5"))
		_ = ws.Write(ctx, websocket.MessageText, []byte("4ping-check"))
		_, echo, err := ws.Read(ctx)
		if err != nil || string(echo) != "4ping-check" {
			t.Fatalf("iter %d after client 5 ignore, echo = (%q, %v)", i, string(echo), err)
		}
		_ = ws.Close(websocket.StatusNormalClosure, "")
	}

	// 2. StateClosing drops incoming POST packets (matching official socket.ts:166) and preserves OnSent on WS close.
	var sentOnClose atomic.Int32
	srv2 := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second})
	var s2Ptr atomic.Pointer[Socket]
	srv2.OnConnection(func(sock *Socket) {
		s2Ptr.Store(sock)
	})
	ts2 := httptest.NewServer(srv2)
	defer func() {
		_ = srv2.Close()
		ts2.Close()
	}()
	ws2, _, err := websocket.Dial(ctx, wsURL(ts2.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatalf("ws2 dial: %v", err)
	}
	defer ws2.CloseNow()
	_, openRaw, _ := ws2.Read(ctx)
	s2 := s2Ptr.Load()
	sid2 := s2.ID()

	// Queue a message with OnSent and gracefully close -> OnSent must still fire!
	_ = s2.SendMessage(Message{Data: []byte("last-msg")}, SendOptions{
		OnSent: func(tr Transport) {
			if tr != nil {
				sentOnClose.Add(1)
			}
		},
	})
	_ = s2.Close()
	_, lastFrame, rerr := ws2.Read(ctx)
	if string(lastFrame) != "4last-msg" {
		t.Fatalf("expected 4last-msg before close, got (%q, err=%v)", string(lastFrame), rerr)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && sentOnClose.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if sentOnClose.Load() != 1 {
		t.Fatalf("expected OnSent to fire during WS graceful close, got %d", sentOnClose.Load())
	}

	// 3. Incoming polling POST on already-closed/closing session rejected with 400
	pr, _ := http.Post(ts2.URL+"/engine.io/?EIO=4&transport=polling&sid="+sid2, "text/plain", strings.NewReader("4after-close"))
	_ = pr.Body.Close()
	if pr.StatusCode != http.StatusBadRequest {
		t.Fatalf("POST on closed session = %d, want 400", pr.StatusCode)
	}
	_ = openRaw
}

func TestEngineIOPingTimeoutActivePollReturns200ClosePacketAndUpgradeAbortsPost(t *testing.T) {
	// 1. Active polling GET waiting when pingTimeout fires receives 200 OK with body "1" (official polling.ts:371-374)!
	srv := NewServer(Config{
		PingInterval: 80 * time.Millisecond,
		PingTimeout:  200 * time.Millisecond,
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// Manual init so heartbeat hasn't started until we send the next GET!
	respInit, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatalf("init GET: %v", err)
	}
	bOpen, _ := io.ReadAll(respInit.Body)
	respInit.Body.Close()
	openPkt, _ := DecodePacketText(strings.Split(string(bOpen), "\x1e")[0])
	var open2 OpenPayload
	_ = json.Unmarshal([]byte(openPkt.Data), &open2)

	// Open a long-polling GET, wait for ping "2", do NOT answer "3" -> must receive 200 OK with "1"!
	pollResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open2.SID)
	if err != nil {
		t.Fatalf("poll GET 1: %v", err)
	}
	b1, _ := io.ReadAll(pollResp.Body)
	pollResp.Body.Close()
	if pollResp.StatusCode != http.StatusOK || string(b1) != "2" {
		t.Fatalf("expected ping '2', got (%d, %q)", pollResp.StatusCode, string(b1))
	}

	// Immediately open second long-polling GET -> wait for pingTimeout -> must get 200 "1"!
	pollResp2, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open2.SID)
	if err != nil {
		t.Fatalf("poll GET 2: %v", err)
	}
	b2, _ := io.ReadAll(pollResp2.Body)
	pollResp2.Body.Close()
	if pollResp2.StatusCode != http.StatusOK || string(b2) != "1" {
		t.Fatalf("pingTimeout active poll = (%d, %q), want (200, \"1\")", pollResp2.StatusCode, string(b2))
	}

	// 2. Upgrading to WebSocket aborts an in-flight slow POST body read immediately!
	srv2 := NewServer(Config{
		PingInterval:           5 * time.Second,
		PingTimeout:            2 * time.Second,
		HTTPRequestBodyTimeout: -1,
	})
	ts2 := httptest.NewServer(srv2)
	defer func() {
		_ = srv2.Close()
		ts2.Close()
	}()
	open3 := initPolling(t, ts2.URL)
	pr, pw := io.Pipe()
	defer pw.Close()
	postDone := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, ts2.URL+"/engine.io/?EIO=4&transport=polling&sid="+open3.SID, pr)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			postDone <- 0
			return
		}
		_ = resp.Body.Close()
		postDone <- resp.StatusCode
	}()
	_, _ = pw.Write([]byte("4partial"))
	time.Sleep(25 * time.Millisecond)

	// Complete WS upgrade (2probe -> 3probe -> 5) -> must abort the hanging POST!
	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, wsURL(ts2.URL)+"/engine.io/?EIO=4&transport=websocket&sid="+open3.SID, nil)
	if err != nil {
		t.Fatalf("upgrade dial: %v", err)
	}
	defer ws.CloseNow()
	_ = ws.Write(ctx, websocket.MessageText, []byte("2probe"))
	_, _, _ = ws.Read(ctx)
	_ = ws.Write(ctx, websocket.MessageText, []byte("5"))
	// Close client pipe end so net/http.Client's writeLoop unblocks and delivers the server's immediate 400 response!
	time.Sleep(30 * time.Millisecond)
	_ = pw.Close()

	select {
	case status := <-postDone:
		if status == http.StatusOK {
			t.Fatalf("expected aborted in-flight POST to fail, got 200")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("in-flight POST was NOT aborted on WS upgrade")
	}
}

func TestEngineIOOnSentPreservedOnUpgradeFlushAndPollCloseAndDestroyUpgradeRespectsAllowWS(t *testing.T) {
	// 1. OnSent preserved during upgrade writeBuffer flush AND polling graceful close (closingPending -> pollDoneCh).
	srv := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second})
	var srvSock *Socket
	srv.OnConnection(func(sock *Socket) {
		srvSock = sock
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// Test polling graceful close delivers buffered messages + close "1" AND fires OnSent!
	open := initPolling(t, ts.URL)
	// Wait until srvSock registered
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srvSock == nil {
		time.Sleep(5 * time.Millisecond)
	}
	var pollCloseSent atomic.Int32
	_ = srvSock.SendMessage(Message{Data: []byte("bye-poll")}, SendOptions{
		OnSent: func(tr Transport) {
			if tr != nil {
				pollCloseSent.Add(1)
			}
		},
	})
	// Open poll GET to receive buffered message (and mark pollFlushing), then immediately close!
	resp1, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		t.Fatalf("poll get 1: %v", err)
	}
	b1, _ := io.ReadAll(resp1.Body)
	resp1.Body.Close()
	_ = b1
	// Wait for initial pollDoneCh, then send + close while no active poll -> closingPending flushes message + "1" + fires OnSent!
	time.Sleep(15 * time.Millisecond)
	_ = srvSock.SendMessage(Message{Data: []byte("final-buf")}, SendOptions{
		OnSent: func(tr Transport) {
			if tr != nil {
				pollCloseSent.Add(1)
			}
		},
	})
	_ = srvSock.Close()
	resp2, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		t.Fatalf("poll get 2: %v", err)
	}
	b2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(b2), "4final-buf") || !strings.Contains(string(b2), "1") {
		t.Fatalf("closingPending poll batch = (%d, %q), want 4final-buf + 1", resp2.StatusCode, string(b2))
	}
	if pollCloseSent.Load() != 2 {
		t.Fatalf("expected OnSent to fire for both buffered polling packets, got %d/2", pollCloseSent.Load())
	}

	// 2. Unmatched path Upgrade header must NOT hijack connection when WebSocket transport is disabled (AllowTransports: polling only)!
	destroyTrue := true
	srvNoWS := NewServer(Config{
		Transports:     []TransportName{TransportPolling},
		DestroyUpgrade: &destroyTrue,
	})
	tsNoWS := httptest.NewServer(srvNoWS)
	defer func() {
		_ = srvNoWS.Close()
		tsNoWS.Close()
	}()
	req, _ := http.NewRequest(http.MethodGet, tsNoWS.URL+"/wrong-path", nil)
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	respNoWS, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("expected normal HTTP 404 when allowWebSocket=false, got hijack/error: %v", err)
	}
	_ = respNoWS.Body.Close()
	if respNoWS.StatusCode != http.StatusNotFound {
		t.Fatalf("unmatched path with Upgrade and allowWebSocket=false returned %d, want 404", respNoWS.StatusCode)
	}
}
