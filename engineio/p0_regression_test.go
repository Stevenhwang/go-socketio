package engineio

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestP0WebSocketGracefulCloseReasonIsForcedClose(t *testing.T) {
	srv, ts := newTestEchoServer(t, Config{})

	var closeReason atomic.Value
	done := make(chan struct{})
	srv.OnConnection = func(sock *Socket) {
		sock.SetOnClose(func(reason CloseReason, _ error) {
			closeReason.Store(reason)
			close(done)
		})
	}

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	// Read open packet.
	if _, _, err := conn.Read(ctx); err != nil {
		t.Fatal(err)
	}

	clients := srv.Clients()
	if len(clients) != 1 {
		t.Fatalf("expected 1 client, got %d", len(clients))
	}
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		_, _, _ = conn.Read(ctx)
	}()
	clients[0].Close(false)
	<-readDone

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for OnClose")
	}
	got, _ := closeReason.Load().(CloseReason)
	if got != CloseReasonForcedClose {
		t.Fatalf("expected CloseReasonForcedClose (%q) on graceful WS close, got %q", CloseReasonForcedClose, got)
	}
}

func TestP0PollingOrderlyCloseThenShutdownDoesNotHang(t *testing.T) {
	srv, ts := newTestEchoServer(t, Config{})

	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	openBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	if err := json.Unmarshal(openBytes[1:], &open); err != nil {
		t.Fatal(err)
	}

	sock, ok := srv.Client(open.SID)
	if !ok {
		t.Fatal("expected client to exist")
	}
	// Arm 30s orderly polling close (no active GET poll).
	sock.Close(false)

	// Shutdown must abort the 30s orderly close immediately instead of blocking until ctx expires.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
		t.Fatalf("Shutdown hung during orderly polling close: elapsed=%v", elapsed)
	}
	if srv.ClientsCount() != 0 {
		t.Fatalf("expected 0 clients after Shutdown, got %d", srv.ClientsCount())
	}
}

func TestP0PollingOrderlyCloseAbortedByClientPostClose(t *testing.T) {
	srv, ts := newTestEchoServer(t, Config{})

	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	openBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	if err := json.Unmarshal(openBytes[1:], &open); err != nil {
		t.Fatal(err)
	}

	sock, ok := srv.Client(open.SID)
	if !ok {
		t.Fatal("expected client to exist")
	}
	// Arm 30s orderly close.
	sock.Close(false)

	// Client sends POST "1": session must close immediately (not leak in Server.clients or keep 30s timer).
	postResp, err := http.Post(ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain", strings.NewReader("1"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(postResp.Body)
	postResp.Body.Close()

	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) && srv.ClientsCount() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if srv.ClientsCount() != 0 {
		t.Fatalf("client leaked in Server.clients after POST 1 during orderly close, count=%d", srv.ClientsCount())
	}
}

func TestP0SocketOnDrainFiresOncePerFlush(t *testing.T) {
	srv, ts := newTestEchoServer(t, Config{})

	var drains atomic.Int32
	srv.OnConnection = func(sock *Socket) {
		sock.SetOnMessage(func(msg Message) {
			sock.Send(msg.Data, msg.IsBinary)
		})
		sock.OnDrain = func() {
			drains.Add(1)
		}
	}

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	// Open packet.
	if _, _, err := conn.Read(ctx); err != nil {
		t.Fatal(err)
	}

	// Send 2 messages (echoed back -> 2 flushes after OnDrain was registered, must fire exactly twice, NOT 4 times!).
	for i := 0; i < 2; i++ {
		if err := conn.Write(ctx, websocket.MessageText, []byte("4ping")); err != nil {
			t.Fatal(err)
		}
		if _, data, err := conn.Read(ctx); err != nil || string(data) != "4ping" {
			t.Fatalf("unexpected echo: %q err=%v", string(data), err)
		}
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && drains.Load() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	if got := drains.Load(); got != 2 {
		t.Fatalf("expected exactly 2 OnDrain calls (1 per flush after OnDrain registered), got %d", got)
	}
}

func TestP0DirectWebSocketOnConnectionCanReceiveMessageWithoutDeadlock(t *testing.T) {
	srv, ts := newTestEchoServer(t, Config{})

	gotCh := make(chan string, 1)
	srv.OnConnection = func(sock *Socket) {
		// Block inside OnConnection waiting for a client WS message (previously deadlocked because enableRead ran after OnConnection).
		msgCh := make(chan string, 1)
		sock.SetOnMessage(func(m Message) {
			msgCh <- m.Text()
		})
		select {
		case s := <-msgCh:
			gotCh <- s
		case <-time.After(2 * time.Second):
			gotCh <- "TIMEOUT"
		}
	}

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	// Read open packet and immediately send message before OnConnection finishes.
	if _, _, err := conn.Read(ctx); err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte("4immediate-hello")); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-gotCh:
		if got != "immediate-hello" {
			t.Fatalf("expected 'immediate-hello', got %q", got)
		}
	case <-ctx.Done():
		t.Fatal("deadlocked waiting for OnConnection to receive immediate WS message")
	}
}

func TestP0ConcurrentUpgradeAndCloseRace(t *testing.T) {
	srv, ts := newTestEchoServer(t, Config{UpgradeTimeout: 500 * time.Millisecond})

	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	openBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var open OpenPayload
	if err := json.Unmarshal(openBytes[1:], &open); err != nil {
		t.Fatal(err)
	}

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket&sid=" + open.SID
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, _, err := websocket.Dial(ctx, wsURL, nil)
			if err == nil {
				_ = c.Write(ctx, websocket.MessageText, []byte("2probe"))
				_, _, _ = c.Read(ctx)
				_ = c.Write(ctx, websocket.MessageText, []byte("5"))
				_ = c.CloseNow()
			}
		}()
	}
	wg.Wait()

	sock, ok := srv.Client(open.SID)
	if ok {
		sock.Close(true)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.ClientsCount() != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.ClientsCount() != 0 {
		t.Fatalf("expected 0 clients after concurrent upgrade/close, got %d", srv.ClientsCount())
	}
}
