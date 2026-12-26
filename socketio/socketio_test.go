package socketio

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func TestHandshakeAuthOrderingAndConnectError(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})

	srv.Use(func(s *Socket) error {
		var auth struct {
			Token string `json:"token"`
		}
		_ = s.Handshake().DecodeAuth(&auth)
		if auth.Token != "secret" {
			return NewConnectError("Not authorized", map[string]any{"code": 401})
		}
		return nil
	})

	var gotAuth json.RawMessage
	var gotQuery string
	var gotHeader string
	var gotSockID string

	srv.OnConnection(func(s *Socket) {
		gotAuth = s.Handshake().Auth
		gotQuery = s.Handshake().Query.Get("room")
		gotHeader = s.Handshake().Headers.Get("X-Client")
		gotSockID = s.ID()
		// Emitting immediately inside OnConnection MUST arrive strictly AFTER 0{"sid":...}!
		_ = s.Emit("welcome", "ok")
	})

	// Rejected connection -> CONNECT_ERROR with {message, data}
	cBad, eioSID := dialSocketIOWS(t, ts.URL, "room=42")
	cBad.sendText("40" + `{"token":"wrong"}`)
	_, errPkt := cBad.readNonPing()
	if errPkt != `44{"message":"Not authorized","data":{"code":401}}` {
		t.Fatalf("CONNECT_ERROR = %q", errPkt)
	}
	_ = eioSID

	// Accepted connection with valid auth -> CONNECT ack BEFORE welcome event
	cGood, eioSID2 := dialSocketIOWS(t, ts.URL, "room=42")
	_ = eioSID2
	_ = cGood.conn.Close(websocket.StatusNormalClosure, "")

	// Re-dial with custom header
	header := http.Header{"X-Client": []string{"alpha"}}
	ctx := context.Background()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/socket.io/?EIO=4&transport=websocket&room=42"
	wsConn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{HTTPHeader: header})
	if err != nil {
		t.Fatalf("dial with header: %v", err)
	}
	defer wsConn.CloseNow()
	_, _, _ = wsConn.Read(ctx) // EIO open
	if err := wsConn.Write(ctx, websocket.MessageText, []byte(`40{"token":"secret"}`)); err != nil {
		t.Fatalf("write 40: %v", err)
	}
	_, p1, _ := wsConn.Read(ctx) // CONNECT ack
	_, p2, _ := wsConn.Read(ctx) // welcome event
	if !strings.HasPrefix(string(p1), `40{"sid":`) {
		t.Fatalf("first packet after CONNECT = %q, want CONNECT ack", string(p1))
	}
	if string(p2) != `42["welcome","ok"]` {
		t.Fatalf("second packet after CONNECT = %q, want welcome event", string(p2))
	}
	if gotSockID == "" || string(gotAuth) != `{"token":"secret"}` || gotQuery != "42" || gotHeader != "alpha" {
		t.Fatalf("handshake metadata mismatch: id=%q auth=%s query=%q header=%q", gotSockID, string(gotAuth), gotQuery, gotHeader)
	}
}

func TestMultiplexingAckZeroBinaryAndProtocolViolations(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})

	srv.OnConnection(func(s *Socket) {
		s.On("echo-ack", func(ev Event) {
			var v1 int
			var v2 string
			_ = ev.Decode(&v1, &v2)
			if ev.HasAck {
				_ = ev.Ack(v1, v2)
			}
		})
		s.On("empty-ack", func(ev Event) {
			_ = ev.Ack()
		})
		s.On("bin-event", func(ev Event) {
			args, err := ev.ReconstructedArgs()
			if err != nil {
				t.Errorf("ReconstructedArgs err: %v", err)
				return
			}
			// args[0] is []byte{1,2,3}, args[1] is []byte{4,5,6}
			_ = s.Emit("bin-back", args...)
		})
		s.On("bin-ack", func(ev Event) {
			args, err := ev.ReconstructedArgs()
			if err != nil {
				t.Errorf("ReconstructedArgs bin-ack err: %v", err)
				return
			}
			_ = ev.Ack(args...)
		})
	})

	srv.Of("/custom").OnConnection(func(s *Socket) {
		_ = s.Emit("auth", json.RawMessage(s.Handshake().Auth))
	})

	// 1. Multiplexing + distinct SIDs + unknown namespace + ack ID 0 + empty ack + binary event & ack
	c, eioSID := dialSocketIOWS(t, ts.URL, "")
	mainSID := c.connectMain("")
	if mainSID == eioSID {
		t.Fatalf("Socket.IO sid %q must differ from Engine.IO sid %q", mainSID, eioSID)
	}

	// Unknown namespace without comma -> 44/random,{"message":"Invalid namespace"}
	c.sendText("40/random")
	_, unknownResp := c.readNonPing()
	if unknownResp != `44/random,{"message":"Invalid namespace"}` {
		t.Fatalf("unknown nsp resp = %q", unknownResp)
	}

	// Custom namespace without trailing comma accepted on decode, encoded with comma
	customSID := c.connectNsp("/custom", `{"k":"v"}`)
	_, customAuth := c.readNonPing()
	if customSID == "" || customAuth != `42/custom,["auth",{"k":"v"}]` {
		t.Fatalf("custom nsp = (%q, %q)", customSID, customAuth)
	}

	// Ack ID 0
	c.sendText(`420["echo-ack",7,"hi"]`)
	_, ackResp := c.readNonPing()
	if ackResp != `430[7,"hi"]` {
		t.Fatalf("ack id 0 resp = %q, want 430[7,\"hi\"]", ackResp)
	}

	// Empty ack
	c.sendText(`425["empty-ack"]`)
	_, emptyAck := c.readNonPing()
	if emptyAck != `435[]` {
		t.Fatalf("empty ack = %q, want 435[]", emptyAck)
	}

	// Binary event
	c.sendText(`452-["bin-event",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]`)
	c.sendBinary([]byte{1, 2, 3})
	c.sendBinary([]byte{4, 5, 6})
	_, bHdr := c.readNonPing()
	mt1, b1 := c.readPacket()
	mt2, b2 := c.readPacket()
	if bHdr != `452-["bin-back",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]` ||
		mt1 != websocket.MessageBinary || !bytes.Equal([]byte(b1), []byte{1, 2, 3}) ||
		mt2 != websocket.MessageBinary || !bytes.Equal([]byte(b2), []byte{4, 5, 6}) {
		t.Fatalf("binary event echo failed: hdr=%q b1=%v b2=%v", bHdr, []byte(b1), []byte(b2))
	}

	// Binary ack (451-12[...]: BINARY_EVENT, 1 attachment, ack id 12)
	c.sendText(`451-12["bin-ack",{"_placeholder":true,"num":0}]`)
	c.sendBinary([]byte{9, 8})
	_, baHdr := c.readNonPing()
	mtb, ba1 := c.readPacket()
	if baHdr != `461-12[{"_placeholder":true,"num":0}]` || mtb != websocket.MessageBinary || !bytes.Equal([]byte(ba1), []byte{9, 8}) {
		t.Fatalf("binary ack echo failed: hdr=%q ba1=%v", baHdr, []byte(ba1))
	}

	// Disconnect /custom without trailing comma -> main namespace stays usable!
	c.sendText("41/custom")
	c.sendText(`429["echo-ack",9,"still-here"]`)
	_, stillResp := c.readNonPing()
	if stillResp != `439[9,"still-here"]` {
		t.Fatalf("main nsp after /custom disconnect = %q", stillResp)
	}

	// 2. Protocol violations close the Engine.IO transport
	violations := []string{"4abc", "42{}", "42[]", `42abc["x"]`, `42["connect"]`, `44{"message":"client-error"}`}
	for _, bad := range violations {
		cv, _ := dialSocketIOWS(t, ts.URL, "")
		_ = cv.connectMain("")
		cv.sendText(bad)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, _, err := cv.conn.Read(ctx)
		cancel()
		if err == nil {
			t.Fatalf("expected server to close WS on protocol violation %q", bad)
		}
	}
}

func TestConnectTimeout(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		ConnectTimeout: 150 * time.Millisecond,
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
	})

	// ConnectTimeout closes WS if no Socket.IO CONNECT packet sent
	cIdle, _ := dialSocketIOWS(t, ts.URL, "")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _, err := cIdle.conn.Read(ctx)
	cancel()
	if err == nil {
		t.Fatalf("expected connectTimeout to close idle WS")
	}
	_ = srv
}

func TestNumericEventDispatchAndNullEventRejection(t *testing.T) {
	gotCh := make(chan string, 4)
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})

	srv.OnConnection(func(s *Socket) {
		s.On("1000", func(ev Event) {
			var v string
			_ = ev.Decode(&v)
			gotCh <- "1000:" + v
		})
		s.On("0", func(ev Event) {
			var v string
			_ = ev.Decode(&v)
			gotCh <- "0:" + v
		})
		s.OnError(func(err error) {
			gotCh <- "ERR:" + err.Error()
		})
	})

	// 1. Numeric events 1e3 and -0 must normalize to "1000" and "0" (matching JS Number::toString).
	c1, _ := dialSocketIOWS(t, ts.URL, "")
	_ = c1.connectMain("")
	c1.sendText(`42[1e3,"hello"]`)
	select {
	case v := <-gotCh:
		if v != "1000:hello" {
			t.Fatalf("event 1e3 got %q, want 1000:hello", v)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for numeric event 1e3 -> \"1000\"")
	}
	c1.sendText(`42[-0,"zero"]`)
	select {
	case v := <-gotCh:
		if v != "0:zero" {
			t.Fatalf("event -0 got %q, want 0:zero", v)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for numeric event -0 -> \"0\"")
	}

	// 2. [null] event name must be rejected as protocol violation and close connection.
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	_ = c2.connectMain("")
	c2.sendText(`42[null]`)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, _, err := c2.conn.Read(ctx); err == nil {
		t.Fatalf("expected server to close connection on 42[null]")
	}
}
