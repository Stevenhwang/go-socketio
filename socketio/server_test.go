package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/coder/websocket"
)

type testWSClient struct {
	t    *testing.T
	conn *websocket.Conn
	sid  string
}

func dialSocketIO(t *testing.T, httpURL string, nsp string, authJSON string) (*testWSClient, string) {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(httpURL, "http") + "/socket.io/?EIO=4&transport=websocket"
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}
	// Read Engine.IO open packet.
	_, openRaw, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(openRaw), "0{") {
		conn.CloseNow()
		t.Fatalf("expected EIO open packet, got %q err=%v", string(openRaw), err)
	}

	// Send Socket.IO CONNECT packet (Engine.IO "4" + Socket.IO "0" -> "40").
	connectMsg := "40"
	if nsp != "" && nsp != "/" {
		connectMsg = "40" + nsp + ","
	}
	if authJSON != "" {
		connectMsg += authJSON
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte(connectMsg)); err != nil {
		conn.CloseNow()
		t.Fatalf("write connect failed: %v", err)
	}

	// Read Socket.IO CONNECT response (skip Engine.IO ping "2" if any).
	var connectResp string
	for {
		_, msg, err := conn.Read(ctx)
		if err != nil {
			conn.CloseNow()
			t.Fatalf("read connect response failed: %v", err)
		}
		s := string(msg)
		if s == "2" {
			_ = conn.Write(ctx, websocket.MessageText, []byte("3"))
			continue
		}
		connectResp = s
		break
	}

	tc := &testWSClient{t: t, conn: conn, sid: ""}
	t.Cleanup(func() {
		_ = conn.CloseNow()
	})
	return tc, connectResp
}

func (c *testWSClient) readNonPing() (websocket.MessageType, []byte) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for {
		mt, data, err := c.conn.Read(ctx)
		if err != nil {
			c.t.Fatalf("ws read failed: %v", err)
		}
		if mt == websocket.MessageText && string(data) == "2" {
			_ = c.conn.Write(ctx, websocket.MessageText, []byte("3"))
			continue
		}
		return mt, data
	}
}

func (c *testWSClient) sendText(s string) {
	c.t.Helper()
	if err := c.conn.Write(context.Background(), websocket.MessageText, []byte(s)); err != nil {
		c.t.Fatalf("ws write failed: %v", err)
	}
}

func TestSocketIOConnectAuthNamespacesRoomsAndAck(t *testing.T) {
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()

	chat := srv.Of("/chat")
	chat.OnConnection(func(sock *Socket) {
		_ = sock.Emit("welcome", sock.Handshake().Auth["user"])
		sock.On("join-room", func(args []any, ack AckFunc) {
			room := args[0].(string)
			_ = sock.Join(room)
			if ack != nil {
				ack("joined", room)
			}
		})
		sock.On("ping-ack", func(args []any, ack AckFunc) {
			if ack != nil {
				ack("pong:", args[0])
			}
		})
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c1, connResp1 := dialSocketIO(t, ts.URL, "/chat", `{"user":"alice"}`)
	if !strings.HasPrefix(connResp1, "40/chat,{\"sid\":\"") {
		t.Fatalf("unexpected connect response: %q", connResp1)
	}
	_, welcome1 := c1.readNonPing()
	if string(welcome1) != `42/chat,["welcome","alice"]` {
		t.Fatalf("unexpected welcome: %q", string(welcome1))
	}

	c2, _ := dialSocketIO(t, ts.URL, "/chat", `{"user":"bob"}`)
	_, welcome2 := c2.readNonPing()
	if string(welcome2) != `42/chat,["welcome","bob"]` {
		t.Fatalf("unexpected welcome2: %q", string(welcome2))
	}

	// Both join "lobby" with ACK.
	c1.sendText(`42/chat,1["join-room","lobby"]`)
	_, ack1 := c1.readNonPing()
	if string(ack1) != `43/chat,1["joined","lobby"]` {
		t.Fatalf("unexpected join ack1: %q", string(ack1))
	}
	c2.sendText(`42/chat,2["join-room","lobby"]`)
	_, ack2 := c2.readNonPing()
	if string(ack2) != `43/chat,2["joined","lobby"]` {
		t.Fatalf("unexpected join ack2: %q", string(ack2))
	}

	// Broadcast to room "lobby".
	if err := chat.To("lobby").Emit("announcement", "hello all"); err != nil {
		t.Fatal(err)
	}
	_, m1 := c1.readNonPing()
	_, m2 := c2.readNonPing()
	if string(m1) != `42/chat,["announcement","hello all"]` || string(m2) != `42/chat,["announcement","hello all"]` {
		t.Fatalf("unexpected broadcast: %q %q", string(m1), string(m2))
	}

	// Broadcast with ACK.
	ackDone := make(chan []any, 1)
	go func() {
		resps, err := chat.Timeout(time.Second).To("lobby").EmitWithAck(context.Background(), "ask", "who")
		if err != nil {
			t.Errorf("EmitWithAck error: %v", err)
			ackDone <- nil
			return
		}
		ackDone <- resps
	}()

	_, ask1 := c1.readNonPing()
	_, ask2 := c2.readNonPing()
	if strings.HasPrefix(string(ask1), `42/chat,`) && strings.Contains(string(ask1), `"ask"`) {
		c1.sendText(`43/chat,` + extractAckID(string(ask1)) + `["alice"]`)
		c2.sendText(`43/chat,` + extractAckID(string(ask2)) + `["bob"]`)
	} else {
		c2.sendText(`43/chat,` + extractAckID(string(ask2)) + `["bob"]`)
		c1.sendText(`43/chat,` + extractAckID(string(ask1)) + `["alice"]`)
	}

	resps := <-ackDone
	if len(resps) != 2 {
		t.Fatalf("expected 2 ack responses, got %#v", resps)
	}
}

func extractAckID(pkt string) string {
	// Formats: 42/chat,<id>[...] OR 42<id>[...] OR 451-<id>[...] OR 451-/chat,<id>[...]
	idx := strings.Index(pkt, "[")
	if idx == -1 {
		return ""
	}
	head := pkt[:idx]
	if comma := strings.LastIndex(head, ","); comma != -1 {
		return head[comma+1:]
	}
	// Non-binary root namespace: "42<id>"
	if len(head) >= 2 && head[1] >= '0' && head[1] <= '4' {
		return head[2:]
	}
	// Binary root namespace: "45<n>-<id>"
	if len(head) >= 1 {
		rest := head[1:]
		if dash := strings.Index(rest, "-"); dash != -1 {
			return rest[dash+1:]
		}
	}
	return ""
}

func TestDynamicParentNamespaceAndCleanup(t *testing.T) {
	srv := NewServer(Config{
		CleanupEmptyChildNamespaces: true,
		PingInterval:                2 * time.Second,
		PingTimeout:                 2 * time.Second,
	})
	defer srv.Close()

	re := regexp.MustCompile(`^/room-\d+$`)
	parent := srv.OfRegexp(re, func(sock *Socket) {
		_ = sock.Emit("joined", sock.Namespace().Name())
	})

	// FetchSockets on ParentNamespace must return ErrParentFetchUnsupported (official parent-namespace.ts:107).
	if _, err := parent.FetchSockets(); !errors.Is(err, ErrParentFetchUnsupported) {
		t.Fatalf("expected ErrParentFetchUnsupported, got %v", err)
	}
	if _, err := parent.To("r1").FetchSockets(); !errors.Is(err, ErrParentFetchUnsupported) {
		t.Fatalf("expected ErrParentFetchUnsupported on chained op, got %v", err)
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, _ := dialSocketIO(t, ts.URL, "/room-42", "")
	_, joined := c.readNonPing()
	if string(joined) != `42/room-42,["joined","/room-42"]` {
		t.Fatalf("unexpected dynamic join msg: %q", string(joined))
	}

	// Disconnect client and verify empty child namespace is cleaned up.
	c.sendText("41/room-42")
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.hasNamespace("/room-42") {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.hasNamespace("/room-42") {
		t.Fatal("expected empty child namespace /room-42 to be cleaned up")
	}
}

type failingAdapter struct {
	MemoryAdapter
	failInit bool
	closed   atomic.Int32
}

func (a *failingAdapter) Init() error {
	if a.failInit {
		return errors.New("redis unreachable")
	}
	return nil
}

func (a *failingAdapter) Close() error {
	a.closed.Add(1)
	return a.MemoryAdapter.Close()
}

func TestAdapterInitErrorRollbackAndShutdownCleanup(t *testing.T) {
	// 1. NewServerWithError surfaces adapter Init() error.
	srvErr, err := NewServerWithError(Config{
		Adapter: func(nsp *Namespace) Adapter {
			return &failingAdapter{failInit: true}
		},
	})
	if err == nil || srvErr.InitError() == nil {
		t.Fatalf("expected NewServerWithError and InitError to fail, got err=%v initErr=%v", err, srvErr.InitError())
	}

	// 2. SetAdapter rollback: failed next adapter must NOT replace working old adapter.
	var oldAdapters []*failingAdapter
	var mu sync.Mutex
	srv := NewServer(Config{
		PingInterval: 2 * time.Second,
		PingTimeout:  2 * time.Second,
		Adapter: func(nsp *Namespace) Adapter {
			fa := &failingAdapter{failInit: false}
			mu.Lock()
			oldAdapters = append(oldAdapters, fa)
			mu.Unlock()
			return fa
		},
	})
	defer srv.Close()

	ts := httptest.NewServer(srv)
	defer ts.Close()
	_ = srv.Of("/extra")

	if err := srv.SetAdapter(func(nsp *Namespace) Adapter {
		return &failingAdapter{failInit: true}
	}); err == nil {
		t.Fatal("expected SetAdapter to return error on failing adapter")
	}

	// Old adapters must still be active (not closed yet) and functional.
	mu.Lock()
	for _, a := range oldAdapters {
		if a.closed.Load() != 0 {
			t.Fatal("working old adapter should not have been closed on failed SetAdapter")
		}
	}
	mu.Unlock()

	// 3. Shutdown with already-canceled ctx MUST still close EVERY namespace adapter (all confirmed P2 fix).
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = srv.Shutdown(ctx)

	mu.Lock()
	for i, a := range oldAdapters {
		if a.closed.Load() == 0 {
			t.Fatalf("adapter %d was skipped during Shutdown with cancelled context", i)
		}
	}
	mu.Unlock()
}

func TestConnectionStateRecovery(t *testing.T) {
	srv := NewServer(Config{
		PingInterval: 2 * time.Second,
		PingTimeout:  2 * time.Second,
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
		},
	})
	defer srv.Close()

	var mu sync.Mutex
	var savedPID, savedOffset string
	connected := make(chan *Socket, 2)

	srv.OnConnection(func(sock *Socket) {
		if authOffset, ok := sock.Handshake().Auth["offset"].(string); ok {
			mu.Lock()
			savedOffset = authOffset
			mu.Unlock()
		}
		connected <- sock
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c1, resp1 := dialSocketIO(t, ts.URL, "/", "")
	if !strings.HasPrefix(resp1, `40{"sid":"`) || !strings.Contains(resp1, `"pid":"`) {
		t.Fatalf("expected sid and pid in connect response: %q", resp1)
	}
	s1 := <-connected
	mu.Lock()
	savedPID = s1.PID()
	mu.Unlock()
	if savedPID == "" {
		t.Fatal("expected non-empty pid when recovery is enabled")
	}

	// Emit a message before disconnect to establish a valid offset.
	if err := s1.Emit("msg1", "first"); err != nil {
		t.Fatal(err)
	}
	_, m1 := c1.readNonPing()
	// Format: 42["msg1","first","<offset>"]
	if !strings.Contains(string(m1), `"msg1","first","`) {
		t.Fatalf("expected yeast offset appended to CSR event, got %q", string(m1))
	}
	// Extract yeast offset from the JSON array.
	var arr []any
	if err := jsonUnmarshal(m1[2:], &arr); err != nil || len(arr) != 3 {
		t.Fatalf("unexpected CSR event array: %#v err=%v", arr, err)
	}
	offset1 := arr[2].(string)

	// Drop underlying transport (recoverable disconnect reason: "forced close", matching socket.ts:39-46).
	s1.Conn().Close(true)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && s1.Connected() {
		time.Sleep(5 * time.Millisecond)
	}

	// Emit a missed packet while client is offline.
	if err := srv.Emit("msg2", "missed-while-offline"); err != nil {
		t.Fatal(err)
	}

	// Reconnect with saved pid + offset1.
	// Per official socket.ts:172-178 & namespace.ts:402,421, missed packets are queued before the CONNECT packet.
	c2, firstPkt := dialSocketIOAllowReplay(t, ts.URL, "/", `{"pid":"`+savedPID+`","offset":"`+offset1+`"}`)
	if !strings.Contains(firstPkt, "missed-while-offline") {
		t.Fatalf("expected missed packet replayed first, got %q", firstPkt)
	}
	_, connectPkt := c2.readNonPing()
	if !strings.Contains(string(connectPkt), s1.ID()) {
		t.Fatalf("expected recovered socket to keep sid %q, got %q", s1.ID(), string(connectPkt))
	}
	s2 := <-connected
	if !s2.Recovered() {
		t.Fatal("expected s2.Recovered() == true")
	}
	_ = savedOffset
}

func dialSocketIOAllowReplay(t *testing.T, httpURL string, nsp string, authJSON string) (*testWSClient, string) {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(httpURL, "http") + "/socket.io/?EIO=4&transport=websocket"
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}
	_, openRaw, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(openRaw), "0{") {
		conn.CloseNow()
		t.Fatalf("expected EIO open packet, got %q err=%v", string(openRaw), err)
	}
	connectMsg := "40"
	if nsp != "" && nsp != "/" {
		connectMsg = "40" + nsp + ","
	}
	if authJSON != "" {
		connectMsg += authJSON
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte(connectMsg)); err != nil {
		conn.CloseNow()
		t.Fatalf("write connect failed: %v", err)
	}
	_, firstMsg, err := conn.Read(ctx)
	if err != nil {
		conn.CloseNow()
		t.Fatalf("read first msg failed: %v", err)
	}
	tc := &testWSClient{t: t, conn: conn}
	t.Cleanup(func() { _ = conn.CloseNow() })
	return tc, string(firstMsg)
}

func TestSocketMiddlewareOnAnyBinaryConnectErrorAndBind(t *testing.T) {
	srv := NewServer(Config{
		PingInterval:   2 * time.Second,
		PingTimeout:    2 * time.Second,
		ConnectTimeout: 200 * time.Millisecond,
	})
	defer srv.Close()

	// Namespace middleware rejects bad auth with structured ConnectError.
	admin := srv.Of("/admin")
	admin.Use(func(sock *Socket, next func(err error)) {
		if sock.Handshake().Auth["key"] != "secret" {
			next(&ConnectError{Message: "forbidden", Data: map[string]any{"code": 403}})
			return
		}
		next(nil)
	})

	var anyIn, anyOut []string
	var mu sync.Mutex
	srv.OnConnection(func(sock *Socket) {
		sock.OnAny(func(event string, args []any, ack AckFunc) {
			mu.Lock()
			anyIn = append(anyIn, event)
			mu.Unlock()
		})
		sock.OnAnyOutgoing(func(event string, args []any) {
			mu.Lock()
			anyOut = append(anyOut, event)
			mu.Unlock()
		})
		sock.Use(func(event string, args []any, next func(err error)) {
			if event == "blocked" {
				next(errors.New("blocked by middleware"))
				return
			}
			next(nil)
		})
		sock.On("bin-echo", func(args []any, ack AckFunc) {
			_ = sock.Emit("hello-out", "world")
			if ack != nil {
				ack(args...)
			}
		})
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. Unknown namespace -> 44/random,{"message":"Invalid namespace"}.
	cRand, randResp := dialSocketIO(t, ts.URL, "/random", "")
	if randResp != `44/random,{"message":"Invalid namespace"}` {
		t.Fatalf("unexpected unknown nsp response: %q", randResp)
	}
	cRand.conn.CloseNow()

	// 2. ConnectError from namespace middleware.
	cAdmin, adminResp := dialSocketIO(t, ts.URL, "/admin", `{"key":"wrong"}`)
	var ceObj map[string]any
	if !strings.HasPrefix(adminResp, "44/admin,") || jsonUnmarshal([]byte(adminResp[len("44/admin,"):]), &ceObj) != nil ||
		ceObj["message"] != "forbidden" {
		t.Fatalf("unexpected connect_error response: %q", adminResp)
	}
	cAdmin.conn.CloseNow()

	// 3. Binary event with ACK + OnAny / OnAnyOutgoing / socket.use.
	c1, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	c1.sendText(`451-10["bin-echo",{"_placeholder":true,"num":0}]`)
	if err := c1.conn.Write(context.Background(), websocket.MessageBinary, []byte{0xDE, 0xAD}); err != nil {
		t.Fatal(err)
	}
	mt, outEvt := c1.readNonPing()
	if mt != websocket.MessageText || string(outEvt) != `42["hello-out","world"]` {
		t.Fatalf("unexpected outgoing event: %d %q", mt, string(outEvt))
	}
	mt, hdr := c1.readNonPing()
	if mt != websocket.MessageText || string(hdr) != `461-10[{"_placeholder":true,"num":0}]` {
		t.Fatalf("unexpected binary ack header: %d %q", mt, string(hdr))
	}
	mt2, binAck := c1.readNonPing()
	if mt2 != websocket.MessageBinary || len(binAck) != 2 || binAck[0] != 0xDE || binAck[1] != 0xAD {
		t.Fatalf("unexpected binary ack payload: %d %v", mt2, binAck)
	}

	// 4. FetchSockets & RemoteSocket.
	remotes, err := srv.FetchSockets()
	if err != nil || len(remotes) != 1 {
		t.Fatalf("expected 1 fetched socket, got %v err=%v", remotes, err)
	}

	// 5. Server.Bind external engineio.Server.
	extEio := engineio.NewServer(engineio.Config{Path: "/ext"})
	srv2 := NewServer(Config{}).Bind(extEio)
	defer srv2.Close()
	if srv2.Path() != "/ext" {
		t.Fatalf("expected bound path /ext, got %q", srv2.Path())
	}
	mu.Lock()
	if len(anyIn) == 0 || anyIn[0] != "bin-echo" {
		t.Fatalf("expected OnAny to observe bin-echo with clean args (no duplicated event name), got %v", anyIn)
	}
	if len(anyOut) == 0 || anyOut[0] != "hello-out" {
		t.Fatalf("expected OnAnyOutgoing to observe hello-out, got %v", anyOut)
	}
	mu.Unlock()

	// 6. RemoteSocket.Timeout(d) on local socket must deliver to that socket (not exclude itself!).
	remAckCh := make(chan any, 1)
	go func() {
		v, err := remotes[0].Timeout(time.Second).EmitWithAck(context.Background(), "bin-echo", Binary([]byte{0x01}))
		if err != nil {
			t.Errorf("expected local RemoteSocket.Timeout().EmitWithAck to succeed, got err=%v", err)
			remAckCh <- nil
			return
		}
		remAckCh <- v
	}()
	// First, c1 receives the binary event sent by RemoteSocket.Timeout().EmitWithAck.
	_, req2 := c1.readNonPing()
	_, bin2 := c1.readNonPing()
	if !strings.HasPrefix(string(req2), "451-") || len(bin2) != 1 || bin2[0] != 0x01 {
		t.Fatalf("unexpected RemoteSocket binary emit: hdr=%q bin=%v", string(req2), bin2)
	}
	// Reply with ACK so RemoteSocket.Timeout().EmitWithAck completes.
	c1.sendText(`43` + extractAckID(string(req2)) + `["rem-ok"]`)
	gotRem := <-remAckCh
	resps, ok := gotRem.([]any)
	if !ok || len(resps) != 1 || resps[0] != "rem-ok" {
		t.Fatalf("expected RemoteSocket.Timeout().EmitWithAck to return [rem-ok], got %#v", gotRem)
	}

	// Direct remotes[0].EmitWithAck returns the scalar first ACK argument.
	directCh := make(chan any, 1)
	go func() {
		v, err := remotes[0].EmitWithAck(context.Background(), "plain-ask", "hi")
		if err != nil {
			t.Errorf("expected direct RemoteSocket.EmitWithAck to succeed, got err=%v", err)
			directCh <- nil
			return
		}
		directCh <- v
	}()
	_, req3 := c1.readNonPing()
	c1.sendText(`43` + extractAckID(string(req3)) + `["direct-ok"]`)
	if gotDirect := <-directCh; gotDirect != "direct-ok" {
		t.Fatalf("expected direct RemoteSocket.EmitWithAck 'direct-ok', got %#v", gotDirect)
	}
}

func jsonUnmarshal(b []byte, out any) error {
	return json.Unmarshal(b, out)
}
