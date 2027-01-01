package engineio

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestAuditRound2NegativePingIntervalDisablesPingsWithoutSpin(t *testing.T) {
	// PingInterval: -1 clamps to 0 -> must disable server-initiated pings (NOT spin at 0ms sending bursts!).
	// PingTimeout: -1 clamps to 0 -> must NOT immediately close connection on a 0ms ping timeout.
	srv := NewServer(Config{
		PingInterval: -1,
		PingTimeout:  -1,
	})
	defer srv.Close()

	var heartbeats atomic.Int32
	var closeCalled atomic.Int32
	srv.SetOnConnection(func(s *Socket) {
		s.SetOnHeartbeat(func() { heartbeats.Add(1) })
		s.SetOnClose(func(CloseReason, error) { closeCalled.Add(1) })
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	// Read open packet, then keep a reader goroutine watching for any unexpected ping or close frame.
	_, openMsg, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(openMsg), "0{") {
		t.Fatalf("expected open packet, got %q err=%v", string(openMsg), err)
	}

	msgCh := make(chan string, 4)
	go func() {
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			msgCh <- string(data)
		}
	}()

	// Wait 150ms: NO unsolicited "2" ping packet should arrive and connection must remain open.
	select {
	case unexpected := <-msgCh:
		t.Fatalf("expected no ping packet when PingInterval=-1, got %q", unexpected)
	case <-time.After(150 * time.Millisecond):
	}

	if closeCalled.Load() != 0 || len(srv.Clients()) != 1 || srv.Clients()[0].ReadyState() != SocketReadyOpen {
		t.Fatalf("expected client to remain open with PingInterval=-1, closeCalled=%d clients=%d", closeCalled.Load(), len(srv.Clients()))
	}

	// Client can still send messages cleanly.
	if err := conn.Write(ctx, websocket.MessageText, []byte("4still-alive")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)

	// Verify PacketPong works cleanly without closing on PingTimeout=0.
	s := srv.Clients()[0]
	s.onPacket(TextPacket(PacketPong, ""))
	if heartbeats.Load() != 1 || s.ReadyState() != SocketReadyOpen {
		t.Fatalf("expected healthy open socket after pong with PingTimeout=-1, hb=%d state=%s", heartbeats.Load(), s.ReadyState())
	}
}

func TestAuditRound3MaxConnectionsWSRejectedNoCookieOrHeaderHooks(t *testing.T) {
	var initialHookCalls atomic.Int32
	var headersHookCalls atomic.Int32
	httpOnly := true
	srv := NewServer(Config{
		PingInterval:   2 * time.Second,
		PingTimeout:    2 * time.Second,
		MaxConnections: 1,
		Cookie:         &CookieConfig{Name: "io", Path: "/", HTTPOnly: &httpOnly},
	})
	srv.SetOnInitialHeaders(func(h http.Header, _ *http.Request) {
		initialHookCalls.Add(1)
	})
	srv.SetOnHeaders(func(h http.Header, _ *http.Request) {
		headersHookCalls.Add(1)
	})
	defer srv.Close()

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Occupy the single allowed connection via polling.
	resp1, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	_ = mustReadBody(t, resp1)

	initialBefore := initialHookCalls.Load()
	headersBefore := headersHookCalls.Load()

	// Second direct WS handshake must be rejected WITHOUT Set-Cookie and WITHOUT firing OnInitialHeaders/OnHeaders.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	_, wsResp, err := websocket.Dial(context.Background(), wsURL, nil)
	if err == nil || wsResp == nil || wsResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 aborted WS upgrade, err=%v resp=%v", err, wsResp)
	}
	if got := wsResp.Header.Get("Set-Cookie"); got != "" {
		t.Fatalf("expected no Set-Cookie on rejected MaxConnections WS upgrade, got %q", got)
	}
	if initialHookCalls.Load() != initialBefore || headersHookCalls.Load() != headersBefore {
		t.Fatalf("expected no header hooks on rejected WS upgrade, initial=%d->%d headers=%d->%d",
			initialBefore, initialHookCalls.Load(), headersBefore, headersHookCalls.Load())
	}
}

func TestAuditRound3WildcardCORSDefaultPortsAndLeadingDot(t *testing.T) {
	if !matchWildcardOrigin("https://sub.example.com", "https://*.example.com:443") {
		t.Fatal("expected https default port :443 wildcard pattern to match browser Origin without :443")
	}
	if !matchWildcardOrigin("https://sub.example.com:443", "https://*.example.com") {
		t.Fatal("expected browser Origin with explicit :443 to match portless wildcard pattern")
	}
	if !matchWildcardOrigin("http://sub.example.com", "http://*.example.com:80") {
		t.Fatal("expected http default port :80 wildcard pattern to match browser Origin without :80")
	}
	if matchWildcardOrigin("https://sub.example.com:8443", "https://*.example.com") {
		t.Fatal("expected non-default port :8443 not to match portless wildcard pattern")
	}
	if matchWildcardOrigin("https://.example.com", "https://*.example.com") ||
		matchWildcardOrigin("https://.a.example.com", "https://*.example.com") {
		t.Fatal("expected leading-dot hostnames to be rejected by wildcard origin matcher")
	}
	if matchWildcardOrigin("https://a.example.com", "https://*.example.com/bad") ||
		matchWildcardOrigin("https://a.example.com", "https://user@*.example.com") {
		t.Fatal("expected wildcard patterns with path or userinfo to be rejected")
	}
}
