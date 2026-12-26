package socketio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func TestDynamicNamespacesCleanupAndOnNewNamespace(t *testing.T) {
	var createdNS atomic.Int32
	var connectedCount atomic.Int32

	srv, ts := newTestSocketIOServer(t, Config{
		CleanupEmptyChildNamespaces: true,
		Engine:                      engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})

	srv.OnNewNamespace(func(nsp *Namespace) {
		if strings.HasPrefix(nsp.Name(), "/tenant-") {
			createdNS.Add(1)
		}
	})

	parent := srv.OfRegExp(regexp.MustCompile(`^/tenant-\d+$`))
	parent.Use(func(s *Socket) error {
		var auth struct {
			OK bool `json:"ok"`
		}
		_ = s.Handshake().DecodeAuth(&auth)
		if !auth.OK {
			return NewConnectError("bad tenant auth", nil)
		}
		// Verify socket.Join works inside connect middleware!
		_ = s.Join("pre-joined")
		return nil
	})
	parent.OnConnection(func(s *Socket) {
		connectedCount.Add(1)
		_ = s.Emit("tenant-rooms", s.Rooms())
	})

	// Also test auth-based OfMatch parent namespace
	srv.OfMatch(func(name string, auth json.RawMessage) bool {
		if name != "/vip" {
			return false
		}
		var a struct {
			VIP bool `json:"vip"`
		}
		_ = json.Unmarshal(auth, &a)
		return a.VIP
	}).OnConnection(func(s *Socket) {
		_ = s.Emit("vip-ok", true)
	})

	c, _ := dialSocketIOWS(t, ts.URL, "")
	// Reject bad auth on dynamic namespace -> empty dynamic child namespace must be cleaned up!
	c.sendText(`40/tenant-7,{"ok":false}`)
	_, errResp := c.readNonPing()
	if errResp != `44/tenant-7,{"message":"bad tenant auth"}` {
		t.Fatalf("expected middleware rejection on dynamic nsp, got %q", errResp)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.getNamespace("/tenant-7") != nil {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.getNamespace("/tenant-7") != nil {
		t.Fatalf("expected empty dynamic child /tenant-7 to be cleaned up after middleware rejection")
	}

	// Accept valid auth on dynamic namespace -> auto-created & pre-joined room preserved!
	_ = c.connectNsp("/tenant-7", `{"ok":true}`)
	_, roomsEvt := c.readNonPing()
	if !strings.Contains(roomsEvt, "pre-joined") || createdNS.Load() != 2 || connectedCount.Load() != 1 {
		t.Fatalf("dynamic nsp event=%q created=%d connected=%d", roomsEvt, createdNS.Load(), connectedCount.Load())
	}
	if len(parent.Children()) != 1 {
		t.Fatalf("expected 1 dynamic child, got %d", len(parent.Children()))
	}

	// Auth-based dynamic namespace /vip
	_ = c.connectNsp("/vip", `{"vip":true}`)
	_, vipEvt := c.readNonPing()
	if vipEvt != `42/vip,["vip-ok",true]` {
		t.Fatalf("expected vip-ok, got %q", vipEvt)
	}

	// Disconnect /tenant-7 -> CleanupEmptyChildNamespaces removes it!
	c.sendText("41/tenant-7")
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if len(parent.Children()) == 0 && srv.getNamespace("/tenant-7") == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(parent.Children()) != 0 || srv.getNamespace("/tenant-7") != nil {
		t.Fatalf("expected empty dynamic child /tenant-7 to be cleaned up")
	}
}

func TestSocketMiddlewareAnyOrderLocalTimeoutAndBroadcastDisconnect(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})

	var eventErr atomic.Int32
	srv.OnConnection(func(s *Socket) {
		if s.Handshake().Request == nil || s.Conn() == nil {
			t.Errorf("expected Handshake.Request and Socket.Conn() to be non-nil")
		}

		// Verify OnAny executes BEFORE named On listener (matching official JS)
		s.OnAny(func(ev Event) {
			if ev.Name == "ordered" {
				_ = s.Emit("order", "any")
			}
		})
		s.On("ordered", func(ev Event) {
			_ = s.Emit("order", "named")
		})

		// Per-packet socket.Use middleware blocks "blocked" events and fires OnError
		s.Use(func(ev Event) error {
			if ev.Name == "blocked" {
				return errors.New("event blocked by middleware")
			}
			return nil
		})
		s.OnError(func(err error) {
			eventErr.Add(1)
			_ = s.Emit("mw-error", err.Error())
		})
		s.On("blocked", func(ev Event) {
			t.Errorf("blocked event must not reach On handler")
		})

		// Outgoing catch-all hook
		s.On("audit", func(ev Event) {
			_ = s.Emit("audit")
		})
		s.OnAnyOutgoing(func(event string, args []any) {
			if event == "audit" {
				_ = s.Emit("audited", event)
			}
		})

		// Local().Emit & Local().EmitWithAck must target this socket itself (matching official socket.ts:235-274,777-779)!
		s.On("local-ping", func(ev Event) {
			var msg string
			_ = ev.Decode(&msg)
			if ev.HasAck {
				_ = ev.Ack("self-ack:" + msg)
			}
		})
		s.On("test-local-ack", func(ev Event) {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				res, err := s.Local().EmitWithAck(ctx, "local-ping", "hi")
				if err != nil {
					_ = s.Emit("local-ack-res", "err:"+err.Error())
					return
				}
				vals := make([]string, len(res))
				for i, r := range res {
					_ = r.Decode(&vals[i])
				}
				_ = s.Emit("local-ack-res", vals)
			}()
		})

		// Timeout(d).EmitWithAck -> must return ErrAckTimeout (not context.DeadlineExceeded)
		s.On("test-timeout-ack", func(ev Event) {
			go func() {
				ctx := context.Background()
				_, err := s.Timeout(40*time.Millisecond).EmitWithAck(ctx, "never-answered")
				_ = s.Emit("timeout-ack-err", err.Error())
			}()
		})

		// Broadcast EmitWithAck unblocks immediately when target disconnects mid-flight (NO hang!)
		s.On("test-disconnect-hang", func(ev Event) {
			go func() {
				start := time.Now()
				ctx := context.Background() // no timeout! would hang forever before our fix
				// Target ONLY c2 (other clients excluding sender c1)
				res, err := s.Except().EmitWithAck(ctx, "never-answer-then-leave")
				_ = s.Emit("disconnect-ack-res", err == nil, len(res), time.Since(start) < 500*time.Millisecond)
			}()
		})
	})

	c1, _ := dialSocketIOWS(t, ts.URL, "")
	sid1 := c1.connectMain("")
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	_ = c2.connectMain("")
	_ = sid1

	// 1. OnAny runs BEFORE named On
	c1.sendText(`42["ordered"]`)
	_, o1 := c1.readNonPing()
	_, o2 := c1.readNonPing()
	if o1 != `42["order","any"]` || o2 != `42["order","named"]` {
		t.Fatalf("listener order = (%q, %q), want any before named", o1, o2)
	}

	// 2. socket.Use blocks event and calls OnError
	c1.sendText(`42["blocked"]`)
	_, mwErr := c1.readNonPing()
	if mwErr != `42["mw-error","event blocked by middleware"]` || eventErr.Load() != 1 {
		t.Fatalf("socket.Use block = (%q, errCount=%d)", mwErr, eventErr.Load())
	}

	// 3. OnAnyOutgoing fires on Emit
	c1.sendText(`42["audit"]`)
	_, a1 := c1.readNonPing()
	_, a2 := c1.readNonPing()
	if !((a1 == `42["audit"]` && a2 == `42["audited","audit"]`) || (a1 == `42["audited","audit"]` && a2 == `42["audit"]`)) {
		t.Fatalf("OnAnyOutgoing responses = (%q, %q)", a1, a2)
	}

	// 4. sock.Local().EmitWithAck targets the socket itself (c1 receives local-ping & replies self-ack:hi, NOT c2)
	c2.sendText(`42["join","pair"]`)
	time.Sleep(15 * time.Millisecond)
	c1.sendText(`42["join","pair"]`)
	time.Sleep(15 * time.Millisecond)

	c1Done := make(chan struct{})
	go func() {
		defer close(c1Done)
		_, m := c1.readNonPing()
		if strings.HasPrefix(m, "42") && strings.Contains(m, "local-ping") {
			idx := strings.Index(m, "[")
			ackID := m[2:idx]
			c1.sendText(`43` + ackID + `["self-ack:hi"]`)
		}
	}()
	c1.sendText(`42["test-local-ack"]`)
	<-c1Done
	_, locRes := c1.readNonPing()
	if locRes != `42["local-ack-res",["self-ack:hi"]]` {
		t.Fatalf("Local().EmitWithAck = %q", locRes)
	}

	// 4b. sock.Local().EmitWithAck still targets c1 itself when no other clients are connected!
	c2.sendText("41")
	time.Sleep(20 * time.Millisecond)
	c1Done2 := make(chan struct{})
	go func() {
		defer close(c1Done2)
		_, m := c1.readNonPing()
		if strings.HasPrefix(m, "42") && strings.Contains(m, "local-ping") {
			idx := strings.Index(m, "[")
			ackID := m[2:idx]
			c1.sendText(`43` + ackID + `["self-ack:hi"]`)
		}
	}()
	c1.sendText(`42["test-local-ack"]`)
	<-c1Done2
	_, locSelf := c1.readNonPing()
	if locSelf != `42["local-ack-res",["self-ack:hi"]]` {
		t.Fatalf("Local().EmitWithAck alone = %q, want [self-ack:hi]", locSelf)
	}

	// Reconnect c2 for step 5 & 6
	c2b, _ := dialSocketIOWS(t, ts.URL, "")
	_ = c2b.connectMain("")

	// 5. Timeout(d).EmitWithAck returns ErrAckTimeout (read both the emitted event and the timeout result!)
	c1.sendText(`42["test-timeout-ack"]`)
	_, tout1 := c1.readNonPing()
	_, tout2 := c1.readNonPing()
	if !(strings.HasSuffix(tout1, `["never-answered"]`) && tout2 == `42["timeout-ack-err","socketio: acknowledgement timed out"]`) {
		t.Fatalf("Timeout.EmitWithAck = (%q, %q)", tout1, tout2)
	}

	// 6. Broadcast EmitWithAck unblocks immediately when target disconnects mid-flight!
	c1.sendText(`42["test-disconnect-hang"]`)
	_, ping2 := c2b.readNonPing()
	_ = ping2
	// c2b disconnects without answering!
	c2b.sendText("41")
	_, discRes := c1.readNonPing()
	if discRes != `42["disconnect-ack-res",true,0,true]` {
		t.Fatalf("Broadcast EmitWithAck after disconnect = %q", discRes)
	}
}

type linkedNode struct {
	Name string      `json:"name"`
	Next *linkedNode `json:"next,omitempty"`
}

type customJSONWithBytes struct {
	Data []byte
}

func (c customJSONWithBytes) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"wrapped": fmt.Sprintf("len=%d", len(c.Data))})
}

type embeddedBase struct {
	ID   int    `json:"id"`
	Blob []byte `json:"blob"`
}

type embeddedChild struct {
	embeddedBase
	Title string `json:"title"`
}

func TestBinaryEdgeCasesAndWrappedConnectError(t *testing.T) {
	// 1. Self-referential struct must NOT stack overflow (returns clean JSON cycle error),
	//    and non-cyclic nested recursive struct with []byte succeeds cleanly!
	n := &linkedNode{Name: "root"}
	n.Next = n
	if _, err := EncodeEventPacket("/", false, 0, "cycle", []any{n}, ParserConfig{}); err == nil {
		t.Fatalf("expected cycle error on self-referential struct, got nil")
	}
	tree := &linkedNode{
		Name: "root",
		Next: &linkedNode{Name: "leaf"},
	}
	if _, err := EncodeEventPacket("/", false, 0, "tree", []any{tree}, ParserConfig{}); err != nil {
		t.Fatalf("nested linkedNode encode failed: %v", err)
	}

	// 2. []byte(nil) encodes as null (NOT 0-byte binary attachment)
	encNil, err := EncodeEventPacket("/", false, 0, "nil-bytes", []any{[]byte(nil)}, ParserConfig{})
	if err != nil {
		t.Fatalf("nil []byte encode: %v", err)
	}
	if len(encNil.Binaries) != 0 || !strings.Contains(encNil.Header, "null") {
		t.Fatalf("nil []byte header=%q binaries=%d, want null & 0 binaries", encNil.Header, len(encNil.Binaries))
	}

	// 3. json.Marshaler on struct with []byte is respected (not bypassed!)
	encCustom, err := EncodeEventPacket("/", false, 0, "custom", []any{customJSONWithBytes{Data: []byte{1, 2, 3}}}, ParserConfig{})
	if err != nil {
		t.Fatalf("custom marshaler: %v", err)
	}
	if len(encCustom.Binaries) != 0 || !strings.Contains(encCustom.Header, "len=3") {
		t.Fatalf("custom marshaler header=%q binaries=%d", encCustom.Header, len(encCustom.Binaries))
	}

	// 4. Embedded anonymous struct with []byte flattens cleanly
	child := embeddedChild{embeddedBase: embeddedBase{ID: 7, Blob: []byte{9, 8}}, Title: "ok"}
	encEmb, err := EncodeEventPacket("/", false, 0, "emb", []any{child}, ParserConfig{})
	if err != nil {
		t.Fatalf("embedded struct: %v", err)
	}
	if len(encEmb.Binaries) != 1 || !strings.Contains(encEmb.Header, `"id":7`) || !strings.Contains(encEmb.Header, `"title":"ok"`) {
		t.Fatalf("embedded struct header=%q binaries=%d", encEmb.Header, len(encEmb.Binaries))
	}

	// 5. Plain non-binary EVENT containing literal {"_placeholder":true,"num":0} must NOT fail ReconstructedArgs!
	ev := Event{
		Name: "plain",
		Args: []json.RawMessage{json.RawMessage(`{"_placeholder":true,"num":0}`)},
	}
	args, err := ev.ReconstructedArgs()
	if err != nil || len(args) != 1 {
		t.Fatalf("plain event with literal _placeholder failed: args=%#v err=%v", args, err)
	}

	// 6. Wrapped *ConnectError preserves structured Data via errors.As!
	wrapped := fmt.Errorf("auth failed: %w", NewConnectError("denied", map[string]any{"code": 403}))
	payload, err := BuildConnectErrorPayload(wrapped)
	if err != nil || !bytes.Contains(payload, []byte(`"code":403`)) || !bytes.Contains(payload, []byte(`"message":"denied"`)) {
		t.Fatalf("wrapped ConnectError payload = %s (err=%v)", string(payload), err)
	}
}

func TestShutdownFiresReasonServerShutdown(t *testing.T) {
	var gotReason DisconnectReason
	done := make(chan struct{}, 1)
	srv := NewServer(Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	srv.OnConnection(func(s *Socket) {
		s.OnDisconnect(func(reason DisconnectReason) {
			gotReason = reason
			select {
			case done <- struct{}{}:
			default:
			}
		})
	})
	ts := httptest.NewServer(srv)
	c, _ := dialSocketIOWS(t, ts.URL, "")
	_ = c.connectMain("")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_ = srv.Shutdown(ctx)
	cancel()
	ts.Close()
	<-done
	if gotReason != ReasonServerShutdown {
		t.Fatalf("Server.Shutdown disconnect reason = %q, want %q", gotReason, ReasonServerShutdown)
	}
}
