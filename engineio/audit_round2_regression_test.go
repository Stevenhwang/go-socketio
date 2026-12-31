package engineio

import (
	"context"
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
