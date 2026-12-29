package engineio

import (
	"context"
	"encoding/json"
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

func TestAuditSocketCloseTrueDuringOpeningAndNilServer(t *testing.T) {
	// 1. Close(true) while readyState == SocketReadyOpening must close cleanly instead of silently no-oping.
	srv := NewServer(Config{})
	var closeCount atomic.Int32
	sock := initSocket("sid-opening", srv, newPollingTransport(map[string]string{}, TransportOptions{}), nil, Protocol)
	sock.SetOnClose(func(reason CloseReason, _ error) {
		if reason == CloseReasonForcedClose {
			closeCount.Add(1)
		}
	})
	if sock.ReadyState() != SocketReadyOpening {
		t.Fatalf("expected SocketReadyOpening, got %s", sock.ReadyState())
	}
	sock.Close(true)
	if sock.ReadyState() != SocketReadyClosed {
		t.Fatalf("expected SocketReadyClosed after Close(true) during opening, got %s", sock.ReadyState())
	}
	if closeCount.Load() != 1 {
		t.Fatalf("expected OnClose(ForcedClose) once, got %d", closeCount.Load())
	}

	// onOpen() after already closed must return false and stay closed without starting ping timers.
	if sock.onOpen() {
		t.Fatal("expected onOpen() on closed socket to return false")
	}

	// 2. Nil server safety in onOpen / schedulePing / onPacket.
	nilSrvSock := initSocket("sid-nil-srv", nil, newPollingTransport(map[string]string{}, TransportOptions{}), nil, Protocol)
	if !nilSrvSock.onOpen() {
		t.Fatal("expected onOpen() with nil server to succeed without panic")
	}
	nilSrvSock.onPacket(TextPacket(PacketMessage, "hello"))
	nilSrvSock.Close(true)
	if nilSrvSock.ReadyState() != SocketReadyClosed {
		t.Fatalf("expected closed, got %s", nilSrvSock.ReadyState())
	}

	// 3. Concurrent direct WS handshakes racing with Server.Close() must never leak open sockets.
	for range 20 {
		s := NewServer(Config{PingInterval: time.Second, PingTimeout: time.Second})
		ts := httptest.NewServer(s)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
			c, _, err := websocket.Dial(context.Background(), wsURL, nil)
			if err == nil {
				_, _, _ = c.Read(context.Background())
				_ = c.CloseNow()
			}
		}()
		go func() {
			defer wg.Done()
			_ = s.Close()
		}()
		wg.Wait()
		ts.Close()
		if s.ClientsCount() != 0 {
			t.Fatalf("expected 0 clients after concurrent Close, got %d", s.ClientsCount())
		}
	}
}

func TestAuditSocketFlushConcurrentSendsAndUpgradeNoLostPackets(t *testing.T) {
	// 1. Concurrent WebSocket SendText burst: every single message arrives, zero races, zero loss.
	srvWS, tsWS := newTestEchoServer(t, Config{PingInterval: 5 * time.Second, PingTimeout: 5 * time.Second})
	defer srvWS.Close()
	ctx := context.Background()
	wsURL := "ws" + strings.TrimPrefix(tsWS.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if _, _, err := conn.Read(ctx); err != nil { // open packet
		t.Fatal(err)
	}

	const nWS = 40
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range nWS {
			if err := conn.Write(ctx, websocket.MessageText, []byte("4"+strings.Repeat("x", i+1))); err != nil {
				t.Errorf("ws write %d failed: %v", i, err)
				return
			}
		}
	}()
	seenWS := make(map[string]bool, nWS)
	for len(seenWS) < nWS {
		_, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("ws read failed after %d/%d: %v", len(seenWS), nWS, err)
		}
		seenWS[string(data)] = true
	}
	wg.Wait()

	// 2. Polling-to-WebSocket upgrade racing with server sends: no packet lost during transport swap.
	srvUpg := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 5 * time.Second})
	defer srvUpg.Close()
	const totalMsgs = 20
	srvUpg.OnConnection = func(sock *Socket) {
		sock.SetOnMessage(func(m Message) {
			if m.Text() == "burst" {
				for i := range totalMsgs {
					sock.SendText("msg-" + itoa(i))
				}
			}
		})
	}
	tsUpg := httptest.NewServer(srvUpg)
	defer tsUpg.Close()

	resp, err := http.Get(tsUpg.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	var open OpenPayload
	_ = json.Unmarshal(mustReadBody(t, resp)[1:], &open)

	// Attach a polling GET BEFORE triggering burst + upgrade so oldTrans can race with upgrade.
	pollDone := make(chan string, 1)
	go func() {
		r, err := http.Get(tsUpg.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
		if err != nil {
			pollDone <- ""
			return
		}
		pollDone <- string(mustReadBody(t, r))
	}()
	time.Sleep(15 * time.Millisecond)

	// Trigger server burst via POST and simultaneously upgrade to WebSocket.
	go func() {
		pr, err := http.Post(tsUpg.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain", strings.NewReader("4burst"))
		if err == nil {
			_, _ = io.ReadAll(pr.Body)
			pr.Body.Close()
		}
	}()

	upgURL := "ws" + strings.TrimPrefix(tsUpg.URL, "http") + "/engine.io/?EIO=4&transport=websocket&sid=" + open.SID
	wsConn, _, err := websocket.Dial(ctx, upgURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer wsConn.CloseNow()

	// Complete upgrade protocol (2probe -> 3probe -> 5).
	if err := wsConn.Write(ctx, websocket.MessageText, []byte("2probe")); err != nil {
		t.Fatal(err)
	}
	_, probeResp, err := wsConn.Read(ctx)
	if err != nil || string(probeResp) != "3probe" {
		t.Fatalf("expected 3probe, got %q err=%v", string(probeResp), err)
	}
	if err := wsConn.Write(ctx, websocket.MessageText, []byte("5")); err != nil {
		t.Fatal(err)
	}

	received := make(map[string]bool, totalMsgs)
	collect := func(payload string) {
		for _, seg := range strings.Split(payload, "\x1e") {
			if strings.HasPrefix(seg, "4msg-") {
				received[strings.TrimPrefix(seg, "4")] = true
			}
		}
	}

	// Drain polling response if it carried any messages before upgrade.
	select {
	case pbody := <-pollDone:
		collect(pbody)
	case <-time.After(200 * time.Millisecond):
	}

	// Drain remaining messages from upgraded WebSocket.
	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for len(received) < totalMsgs {
		_, data, err := wsConn.Read(readCtx)
		if err != nil {
			t.Fatalf("ws read stopped at %d/%d messages: %v", len(received), totalMsgs, err)
		}
		collect(string(data))
	}
	if len(received) != totalMsgs {
		t.Fatalf("expected all %d messages without loss during upgrade, got %d (%v)", totalMsgs, len(received), received)
	}

	// 3. Polling transport: Send without live pollSlot must NOT emit drain.
	pt := newPollingTransport(map[string]string{}, TransportOptions{})
	var drains atomic.Int32
	pt.SetTransportCallbacks(TransportCallbacks{
		OnDrain: func() { drains.Add(1) },
	})
	pt.Send([]Packet{TextPacket(PacketMessage, "dropped-no-slot")})
	if drains.Load() != 0 {
		t.Fatalf("expected 0 OnDrain calls when pollSlot was nil, got %d", drains.Load())
	}
}

func TestAuditPollingPostClosingRejectsDataAndBodyTimeoutSafe(t *testing.T) {
	// 1. While polling transport is TransportReadyClosing, POST "4secret" must NOT deliver a message packet.
	pt := newPollingTransport(map[string]string{}, TransportOptions{})
	var gotMsg atomic.Int32
	pt.SetTransportCallbacks(TransportCallbacks{
		OnPacket: func(pkt Packet) {
			if pkt.Type == PacketMessage {
				gotMsg.Add(1)
			}
		},
	})
	// Arm orderly close (writable == false -> enters TransportReadyClosing).
	pt.Close(nil)
	if pt.ReadyState() != TransportReadyClosing {
		t.Fatalf("expected TransportReadyClosing, got %s", pt.ReadyState())
	}

	// POST "4should-not-deliver" must NOT invoke OnPacket.
	reqData := httptest.NewRequest(http.MethodPost, "/engine.io/?EIO=4&transport=polling&sid=s1", strings.NewReader("4should-not-deliver"))
	recData := httptest.NewRecorder()
	pt.OnRequest(recData, reqData)
	if gotMsg.Load() != 0 {
		t.Fatalf("expected 0 message deliveries on closing transport, got %d", gotMsg.Load())
	}

	// POST "1" close packet IS still accepted during orderly close and invokes Close(fn) cleanly.
	var closed atomic.Int32
	pt.Close(func() { closed.Add(1) })
	reqClose := httptest.NewRequest(http.MethodPost, "/engine.io/?EIO=4&transport=polling&sid=s1", strings.NewReader("1"))
	recClose := httptest.NewRecorder()
	pt.OnRequest(recClose, reqClose)
	if closed.Load() != 1 || pt.ReadyState() != TransportReadyClosed {
		t.Fatalf("expected POST '1' to complete orderly close, closed=%d state=%s", closed.Load(), pt.ReadyState())
	}

	// 2. HTTPRequestBodyTimeout callback must be race-free when body finishes quickly.
	srvTO := NewServer(Config{HTTPRequestBodyTimeout: 30 * time.Millisecond})
	defer srvTO.Close()
	tsTO := httptest.NewServer(srvTO)
	defer tsTO.Close()
	resp, err := http.Get(tsTO.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	var open OpenPayload
	_ = json.Unmarshal(mustReadBody(t, resp)[1:], &open)
	for range 5 {
		pr, err := http.Post(tsTO.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain", strings.NewReader("4fast"))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(pr.Body)
		pr.Body.Close()
	}
	time.Sleep(50 * time.Millisecond)
}

func TestAuditServerListenAndServeCleanupCallbackSettersAndAcceptError(t *testing.T) {
	// 1. ListenAndServe on already-bound port returns error and closes server cleanly.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	srv := NewServer(Config{})
	if err := srv.ListenAndServe(ln.Addr().String()); err == nil {
		t.Fatal("expected bind error from ListenAndServe on occupied port")
	}
	if !srv.isClosed() {
		t.Fatal("expected server to be marked closed after ListenAndServe bind failure")
	}

	// 2. Thread-safe callback setters under concurrent ServeHTTP.
	srv2 := NewServer(Config{})
	defer srv2.Close()
	ts2 := httptest.NewServer(srv2)
	defer ts2.Close()

	var acceptErr atomic.Int32
	srv2.SetOnConnectionError(func(ce *ConnectionError) {
		if ce.Context["name"] == "TRANSPORT_HANDSHAKE_ERROR" {
			acceptErr.Add(1)
		}
	})
	srv2.SetAllowRequest(func(*http.Request) (bool, string) { return true, "" })
	srv2.SetOnHeaders(func(http.Header, *http.Request) {})
	srv2.SetOnInitialHeaders(func(http.Header, *http.Request) {})
	srv2.SetOnFlush(func(*Socket, []Packet) {})
	srv2.SetOnDrain(func(*Socket) {})
	srv2.SetOnConnection(func(*Socket) {})

	// 3. Non-hijackable ResponseRecorder on WS upgrade triggers OnConnectionError(TRANSPORT_HANDSHAKE_ERROR).
	rWS := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=websocket", nil)
	rWS.Header.Set("Upgrade", "websocket")
	rWS.Header.Set("Connection", "Upgrade")
	rWS.Header.Set("Sec-WebSocket-Version", "13")
	rWS.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	wRec := httptest.NewRecorder()
	srv2.ServeHTTP(wRec, rWS)
	if acceptErr.Load() != 1 {
		t.Fatalf("expected OnConnectionError(TRANSPORT_HANDSHAKE_ERROR) on Accept failure, got %d code=%d", acceptErr.Load(), wRec.Code)
	}

	// Exercise SetGenerateID error path cleanly.
	srv2.SetGenerateID(func(*http.Request) (string, error) { return "", io.EOF })
	resp, err := http.Get(ts2.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 when GenerateID returns error, got %d", resp.StatusCode)
	}

	// 4. transportBase.Discard() suppresses onClose in markClosedAndTakeCallback().
	tb := initTransportBase(map[string]string{})
	var onCloseCalled atomic.Int32
	tb.setCallbacks(nil, nil, nil, func() { onCloseCalled.Add(1) }, nil, nil)
	tb.Discard()
	if fn, ok := tb.markClosedAndTakeCallback(); ok || fn != nil {
		t.Fatal("expected markClosedAndTakeCallback() to suppress onClose after Discard()")
	}

	// 5. Package-level ListenAndServe cleans up server on exit (ErrServerClosed).
	srvPkg, httpPkg := Listen("127.0.0.1:0", Config{})
	donePkg := make(chan error, 1)
	go func() {
		// Trigger ListenAndServe on an ephemeral listener by closing immediately after start.
		donePkg <- srvPkg.ListenAndServe("127.0.0.1:0")
		_ = httpPkg
	}()
	// Give listener a moment then close server cleanly.
	time.Sleep(20 * time.Millisecond)
	_ = srvPkg.Close()
	select {
	case err := <-donePkg:
		if err != nil {
			t.Fatalf("expected nil on ErrServerClosed, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ListenAndServe exit")
	}
}

func TestAuditPollingDoCloseWritableAndConcurrency(t *testing.T) {
	// Exercise pollingTransport.doClose racing with Send() over an active GET pollSlot.
	for range 20 {
		pt := newPollingTransport(map[string]string{}, TransportOptions{})
		var closed atomic.Int32
		closeDone := make(chan struct{})
		pt.SetTransportCallbacks(TransportCallbacks{
			OnClose: func() {},
		})
		pollDone := make(chan string, 1)
		go func() {
			req := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling&sid=s1", nil)
			rec := httptest.NewRecorder()
			pt.OnRequest(rec, req)
			pollDone <- rec.Body.String()
		}()
		deadline := time.Now().Add(200 * time.Millisecond)
		for time.Now().Before(deadline) && !pt.IsWritable() {
			time.Sleep(time.Millisecond)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			pt.Send([]Packet{TextPacket(PacketMessage, "race-msg")})
		}()
		go func() {
			defer wg.Done()
			pt.Close(func() {
				closed.Add(1)
				close(closeDone)
			})
		}()
		body := <-pollDone
		wg.Wait()
		if body == "" {
			t.Fatal("expected non-empty response on poll GET during Send/Close race")
		}
		// If Send consumed the pollSlot just before Close observed writable==false,
		// a follow-up poll GET completes the buffered orderly close immediately.
		select {
		case <-closeDone:
		default:
			req2 := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling&sid=s1", nil)
			rec2 := httptest.NewRecorder()
			pt.OnRequest(rec2, req2)
			if got := rec2.Body.String(); got != "6\x1e1" && got != "1" {
				t.Fatalf("expected '6\\x1e1' or '1' on follow-up orderly close poll, got %q", got)
			}
		}
		select {
		case <-closeDone:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for Close(fn)")
		}
		if closed.Load() != 1 {
			t.Fatalf("expected Close(fn) invoked once, got %d", closed.Load())
		}
	}
}
