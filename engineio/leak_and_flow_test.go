package engineio

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func pktTypeName(t PacketType) string {
	switch t {
	case PacketOpen:
		return "open"
	case PacketClose:
		return "close"
	case PacketPing:
		return "ping"
	case PacketPong:
		return "pong"
	case PacketMessage:
		return "message"
	case PacketUpgrade:
		return "upgrade"
	case PacketNoop:
		return "noop"
	default:
		return "unknown"
	}
}

func waitForGoroutinesToSettle(t *testing.T, baseline, tolerance int) int {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var cur int
	for time.Now().Before(deadline) {
		runtime.GC()
		time.Sleep(25 * time.Millisecond)
		cur = runtime.NumGoroutine()
		if cur <= baseline+tolerance {
			return cur
		}
	}
	runtime.GC()
	time.Sleep(25 * time.Millisecond)
	return runtime.NumGoroutine()
}

func TestEngineIOFlowOrderHeadersConnectionPacketLifecycle(t *testing.T) {
	var (
		mu             sync.Mutex
		order          []string
		initHeadersCnt atomic.Int32
		headersCnt     atomic.Int32
		errHookCnt     atomic.Int32
		gotCloseReason CloseReason
		gotCloseErr    error
		closeDone      = make(chan struct{}, 4)
	)

	record := func(ev string) {
		mu.Lock()
		order = append(order, ev)
		mu.Unlock()
	}

	destroyUpg := true
	srv := NewServer(Config{
		PingInterval:   5 * time.Second,
		PingTimeout:    2 * time.Second,
		DestroyUpgrade: &destroyUpg,
		OnInitialHeaders: func(h http.Header, r *http.Request) {
			initHeadersCnt.Add(1)
			record("initial_headers_cfg")
		},
		OnHeaders: func(h http.Header, r *http.Request) {
			headersCnt.Add(1)
			record("headers_cfg")
		},
	})

	// Verify ServeHTTP does NOT double-invoke Config.OnInitialHeaders / Config.OnHeaders.
	srv.OnInitialHeaders(func(h http.Header, r *http.Request) {
		initHeadersCnt.Add(1)
		record("initial_headers_hook")
	})
	srv.OnHeaders(func(h http.Header, r *http.Request) {
		headersCnt.Add(1)
		record("headers_hook")
	})

	var sentInConnOnce sync.Once
	srv.OnConnection(func(sock *Socket) {
		record("connection")
		sock.OnPacketCreate(func(pkt Packet) {
			record("pkt_create:" + pktTypeName(pkt.Type))
		})
		sock.OnFlush(func(pkts []Packet) {
			for _, pkt := range pkts {
				record("flush:" + pktTypeName(pkt.Type))
			}
		})
		sock.OnDrain(func() {
			record("drain")
		})
		sock.OnError(func(err error) {
			if err != nil {
				errHookCnt.Add(1)
			}
		})
		sock.OnClose(func(reason CloseReason, err error) {
			mu.Lock()
			gotCloseReason = reason
			gotCloseErr = err
			mu.Unlock()
			closeDone <- struct{}{}
		})
		sock.OnMessage(func(msg Message) {
			if !msg.IsBinary && string(msg.Data) == "ping-app" {
				_ = sock.SendPacket(TextPacket(PacketMessage, "pong-app"), SendOptions{
					OnSent: func(_ Transport) {
						record("sent:message")
					},
				})
			}
		})
		// Sending inside OnConnection while initialWSPending == true must go strictly after openPkt
		// and must NOT fire duplicate OnPacketCreate for openPkt.
		sentInConnOnce.Do(func() {
			_ = sock.SendPacket(TextPacket(PacketMessage, "greeting-from-conn"), SendOptions{
				OnSent: func(_ Transport) {
					record("sent:message")
				},
			})
		})
	})

	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// 1. Unmatched path with Connection: Upgrade and destroyUpgrade=true gets destroyed cleanly.
	reqUpg, _ := http.NewRequest(http.MethodGet, ts.URL+"/other-path", nil)
	reqUpg.Header.Set("Connection", "Upgrade")
	reqUpg.Header.Set("Upgrade", "h2c")
	if resp, err := http.DefaultClient.Do(reqUpg); err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}

	// 2. Direct WebSocket connection: verify headers once, openPkt first, greeting second, no duplicate OnPacketCreate.
	ctx := context.Background()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}

	_, msg1, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(msg1), "0{") {
		t.Fatalf("first WS frame = (%q, %v), want EIO open packet", string(msg1), err)
	}
	_, msg2, err := conn.Read(ctx)
	if err != nil || string(msg2) != "4greeting-from-conn" {
		t.Fatalf("second WS frame = (%q, %v), want 4greeting-from-conn", string(msg2), err)
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte("4ping-app")); err != nil {
		t.Fatalf("ws write failed: %v", err)
	}
	_, msg3, err := conn.Read(ctx)
	if err != nil || string(msg3) != "4pong-app" {
		t.Fatalf("third WS frame = (%q, %v), want 4pong-app", string(msg3), err)
	}

	// Normal WS close frame -> CloseReasonTransportClose with nil err and zero OnError calls.
	_ = conn.Close(websocket.StatusNormalClosure, "bye")
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for OnClose after normal WS close")
	}

	if initHeadersCnt.Load() != 2 {
		// 1 from Config.OnInitialHeaders + 1 from srv.OnInitialHeaders (never doubled!).
		t.Fatalf("OnInitialHeaders count = %d, want 2 (1 cfg + 1 hook)", initHeadersCnt.Load())
	}
	if headersCnt.Load() != 2 {
		t.Fatalf("OnHeaders count = %d, want 2 (1 cfg + 1 hook)", headersCnt.Load())
	}
	if errHookCnt.Load() != 0 {
		t.Fatalf("OnError count on normal WS close = %d, want 0", errHookCnt.Load())
	}

	mu.Lock()
	defer mu.Unlock()
	if gotCloseReason != CloseReasonTransportClose || gotCloseErr != nil {
		t.Fatalf("OnClose = (%v, %v), want (transport close, nil)", gotCloseReason, gotCloseErr)
	}

	// Verify connection -> open pkt created once -> flushed -> message sent -> drain ordering.
	var connIdx, openCreateIdx, openFlushIdx, sentMsgIdx, drainIdx = -1, -1, -1, -1, -1
	openCreateCount := 0
	for i, ev := range order {
		switch ev {
		case "connection":
			if connIdx == -1 {
				connIdx = i
			}
		case "pkt_create:open":
			openCreateCount++
			if openCreateIdx == -1 {
				openCreateIdx = i
			}
		case "flush:open":
			if openFlushIdx == -1 {
				openFlushIdx = i
			}
		case "sent:message":
			if sentMsgIdx == -1 {
				sentMsgIdx = i
			}
		case "drain":
			if drainIdx == -1 {
				drainIdx = i
			}
		}
	}
	if openCreateCount != 1 {
		t.Fatalf("pkt_create:open fired %d times (order=%v), want strictly 1", openCreateCount, order)
	}
	if !(connIdx >= 0 && connIdx < openCreateIdx && openCreateIdx <= openFlushIdx && openFlushIdx < sentMsgIdx && sentMsgIdx <= drainIdx) {
		t.Fatalf("unexpected execution flow order (conn=%d create=%d flush=%d sent=%d drain=%d): %v",
			connIdx, openCreateIdx, openFlushIdx, sentMsgIdx, drainIdx, order)
	}
}

func TestEngineIOGoroutineLeakStability(t *testing.T) {
	// Settle initial runtime goroutines before measuring baseline.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	for cycle := 0; cycle < 5; cycle++ {
		srv := NewServer(Config{
			PingInterval: 5 * time.Second,
			PingTimeout:  2 * time.Second,
			AllowRequestWithContext: func(ctx context.Context, r *http.Request) error {
				if r.URL.Query().Get("slow") == "1" {
					select {
					case <-time.After(25 * time.Millisecond):
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			},
		})
		srv.OnConnection(func(sock *Socket) {
			sock.OnMessage(func(msg Message) {
				_ = sock.Send(msg.Data)
			})
		})
		ts := httptest.NewServer(srv)
		ctx := context.Background()

		// 1. Direct WS connect -> send/recv echo -> normal close + abrupt CloseNow.
		for j := 0; j < 3; j++ {
			wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
			c, _, err := websocket.Dial(ctx, wsURL, nil)
			if err != nil {
				t.Fatalf("cycle %d ws dial failed: %v", cycle, err)
			}
			_, _, _ = c.Read(ctx) // open
			_ = c.Write(ctx, websocket.MessageText, []byte("4hello"))
			_, echo, err := c.Read(ctx)
			if err != nil || string(echo) != "4hello" {
				t.Fatalf("cycle %d echo = (%q, %v), want 4hello", cycle, string(echo), err)
			}
			if j%2 == 0 {
				_ = c.Close(websocket.StatusNormalClosure, "")
			} else {
				_ = c.CloseNow()
			}
		}

		// 2. Aborted initial polling GET mid-AllowRequestWithContext (deterministically exercises B1!).
		for j := 0; j < 3; j++ {
			reqCtx, reqCancel := context.WithTimeout(ctx, 5*time.Millisecond)
			req, _ := http.NewRequestWithContext(reqCtx, http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling&slow=1", nil)
			if resp, err := http.DefaultClient.Do(req); err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			reqCancel()
		}

		// 3. Polling handshake -> immediate Shutdown while GET long-poll is parked (tests B2!).
		resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
		if err != nil {
			t.Fatalf("cycle %d poll open failed: %v", cycle, err)
		}
		openBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		// Extract sid from 0{"sid":"..."}.
		openStr := string(openBody)
		sidStart := strings.Index(openStr, `"sid":"`)
		if sidStart >= 0 {
			rest := openStr[sidStart+7:]
			sidEnd := strings.IndexByte(rest, '"')
			if sidEnd > 0 {
				sid := rest[:sidEnd]
				pollDone := make(chan struct{})
				go func() {
					defer close(pollDone)
					if r2, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + sid); err == nil {
						_, _ = io.Copy(io.Discard, r2.Body)
						r2.Body.Close()
					}
				}()
				time.Sleep(15 * time.Millisecond)
				shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = srv.Shutdown(shutCtx)
				shutCancel()
				select {
				case <-pollDone:
				case <-time.After(time.Second):
					t.Fatalf("cycle %d parked poll GET hung on Server.Shutdown", cycle)
				}
			}
		}

		ts.Close()
	}

	after := waitForGoroutinesToSettle(t, baseline, 3)
	if after > baseline+3 {
		t.Fatalf("goroutine leak detected in engineio: baseline=%d after=%d", baseline, after)
	}
}
