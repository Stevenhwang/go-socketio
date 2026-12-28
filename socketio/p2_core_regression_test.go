package socketio

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestP2ParserReplacerReviverAddBase64ExplicitZeroLimitsAndIsPacketValid(t *testing.T) {
	// 1. Custom Encoder Replacer strips sensitive keys.
	enc := NewEncoder(func(key string, value any) any {
		if key == "secret" {
			return nil
		}
		return value
	})
	items, err := enc.Encode(Packet{
		Type: PacketEvent,
		NSP:  "/",
		Data: []any{"login", map[string]any{"user": "alice", "secret": "pw"}},
	})
	if err != nil || len(items) != 1 || strings.Contains(items[0].Text, "secret") || !strings.Contains(items[0].Text, `"alice"`) {
		t.Fatalf("unexpected replacer encode: items=%+v err=%v", items, err)
	}

	// 2. DecoderOptions.Reviver transforms decoded values bottom-up.
	var revived Packet
	decRev := NewDecoder(DecoderOptions{
		Reviver: func(key string, value any) any {
			if s, ok := value.(string); ok && key == "tag" {
				return "revived:" + s
			}
			return value
		},
	})
	decRev.SetOnDecoded(func(p Packet) { revived = p })
	if err := decRev.AddString(`2["ev",{"tag":"ok"}]`); err != nil {
		t.Fatalf("reviver AddString failed: %v", err)
	}
	arr := revived.Data.([]any)
	m := arr[1].(map[string]any)
	if m["tag"] != "revived:ok" {
		t.Fatalf("expected revived:ok, got %#v", m["tag"])
	}

	// 3. Decoder.AddBase64 decodes standard and URL-safe base64 attachments.
	var binPkt Packet
	decB64 := NewDecoder(DecoderOptions{})
	decB64.SetOnDecoded(func(p Packet) { binPkt = p })
	if err := decB64.AddString(`51-["up",{"_placeholder":true,"num":0}]`); err != nil {
		t.Fatal(err)
	}
	if err := decB64.AddBase64("AQIDBA=="); err != nil {
		t.Fatalf("AddBase64 std failed: %v", err)
	}
	if got := binPkt.Data.([]any)[1].([]byte); len(got) != 4 || got[0] != 1 || got[3] != 4 {
		t.Fatalf("unexpected AddBase64 decoded bytes: %v", got)
	}
	if err := decB64.AddString(`51-["up2",{"_placeholder":true,"num":0}]`); err != nil {
		t.Fatal(err)
	}
	if err := decB64.AddBase64("-_8"); err != nil {
		t.Fatalf("AddBase64 URL-safe failed: %v", err)
	}
	if got := binPkt.Data.([]any)[1].([]byte); len(got) != 2 || got[0] != 0xfb || got[1] != 0xff {
		t.Fatalf("unexpected AddBase64 URL-safe bytes: %x", got)
	}
	if err := decB64.AddBase64("not-valid!!!"); err == nil {
		t.Fatal("expected error for invalid base64 in AddBase64")
	}

	// 4. Explicit 0 limits via pointer fields override defaults (not replaced by default 10/100/100).
	zero := 0
	decZeroAtt := NewDecoder(DecoderOptions{MaxAttachmentsLimit: &zero})
	if err := decZeroAtt.AddString(`51-["ev",{"_placeholder":true,"num":0}]`); !errors.Is(err, ErrTooManyAttachments) {
		t.Fatalf("expected ErrTooManyAttachments with explicit 0 limit, got %v", err)
	}
	decZeroElems := NewDecoder(DecoderOptions{MaxPayloadElementsLimit: &zero})
	if err := decZeroElems.AddString(`2["ev"]`); err == nil {
		t.Fatal("expected error with explicit MaxPayloadElementsLimit=0")
	}
	decZeroDepth := NewDecoder(DecoderOptions{MaxBinaryDepthLimit: &zero})
	if err := decZeroDepth.AddString(`51-["ev",[{"_placeholder":true,"num":0}]]`); err != nil {
		t.Fatal(err)
	}
	if err := decZeroDepth.AddBinary([]byte{1}); err == nil {
		t.Fatal("expected error with explicit MaxBinaryDepthLimit=0 on nested array")
	}

	// 5. IsPacketValid aligned with official socket.io-parser/test/parser.js:338-449.
	validCases := []struct {
		pkt  Packet
		want bool
	}{
		{Packet{Type: PacketConnect, NSP: "/"}, true},
		{Packet{Type: PacketConnect, NSP: "/admin", Data: map[string]any{"token": "1"}}, true},
		{Packet{Type: PacketConnect, NSP: "/admin", Data: "invalid"}, false},
		{Packet{Type: PacketConnect, NSP: "/", Data: []any{}}, false},
		{Packet{Type: PacketDisconnect, NSP: "/admin"}, true},
		{Packet{Type: PacketDisconnect, NSP: "/admin", Data: map[string]any{}}, false},
		{Packet{Type: PacketEvent, NSP: "/", Data: []any{"ok", 1}}, true},
		{Packet{Type: PacketEvent, NSP: "/", Data: []any{123, "ok"}}, true},
		{Packet{Type: PacketEvent, NSP: "/", Data: []any{"connect"}}, false},
		{Packet{Type: PacketEvent, NSP: "/", Data: []any{}}, false},
		{Packet{Type: PacketEvent, NSP: "/", Data: []any{true, "foo"}}, false},
		{Packet{Type: PacketAck, NSP: "/", Data: []any{"ok"}}, true},
		{Packet{Type: PacketAck, NSP: "/"}, false},
		{Packet{Type: PacketConnectError, NSP: "/", Data: "err"}, true},
		{Packet{Type: PacketConnectError, NSP: "/", Data: map[string]any{"message": "err"}}, true},
		{Packet{Type: PacketConnectError, NSP: "/", Data: []any{}}, false},
		{Packet{Type: PacketBinaryEvent, NSP: "/", Data: []any{"ev"}}, false},
		{Packet{Type: PacketBinaryAck, NSP: "/", Data: []any{"ok"}}, false},
	}
	for i, tc := range validCases {
		if got := IsPacketValid(tc.pkt); got != tc.want {
			t.Fatalf("IsPacketValid case %d (%+v): got %v, want %v", i, tc.pkt, got, tc.want)
		}
	}
}

type countingParser struct {
	encCalls atomic.Int32
	decCalls atomic.Int32
}

func (p *countingParser) NewEncoder() PacketEncoder {
	p.encCalls.Add(1)
	return &Encoder{}
}

func (p *countingParser) NewDecoder(opts DecoderOptions) PacketDecoder {
	p.decCalls.Add(1)
	return NewDecoder(opts)
}

func TestP2CustomPluggableParserOnServer(t *testing.T) {
	cp := &countingParser{}
	srv := NewServer(Config{
		PingInterval: 2 * time.Second,
		PingTimeout:  2 * time.Second,
		Parser:       cp,
	})
	defer srv.Close()

	srv.OnConnection(func(sock *Socket) {
		sock.On("echo", func(args []any, ack AckFunc) {
			_ = sock.Emit("echoed", args...)
		})
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	c.sendText(`42["echo","hello-parser"]`)
	_, got := c.readNonPing()
	if string(got) != `42["echoed","hello-parser"]` {
		t.Fatalf("unexpected custom parser echo: %q", string(got))
	}
	if cp.encCalls.Load() == 0 || cp.decCalls.Load() == 0 {
		t.Fatalf("expected custom Parser NewEncoder/NewDecoder called, got enc=%d dec=%d", cp.encCalls.Load(), cp.decCalls.Load())
	}
	if srv.Parser() != cp {
		t.Fatalf("expected srv.Parser() to return custom parser")
	}
}

func TestP2SocketListenersManagementHandshakeTimeQueryValuesAndConcurrentEmitter(t *testing.T) {
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()

	eventsSeen := make(chan string, 4)
	anyInCount := make(chan int, 1)
	anyOutCount := make(chan int, 1)
	handshakeCh := make(chan Handshake, 1)
	sockCh := make(chan *Socket, 1)

	srv.OnConnection(func(sock *Socket) {
		handshakeCh <- sock.Handshake()
		sockCh <- sock

		// PrependListener runs before On.
		sock.On("order", func(args []any, ack AckFunc) { eventsSeen <- "on" })
		sock.PrependListener("order", func(args []any, ack AckFunc) { eventsSeen <- "prepend" })

		// Targeted Off(event, fn) removes only that specific handler.
		hKeep := EventHandler(func(args []any, ack AckFunc) { eventsSeen <- "keep" })
		hDrop := EventHandler(func(args []any, ack AckFunc) { eventsSeen <- "drop" })
		sock.On("targeted", hKeep)
		sock.On("targeted", hDrop)
		if sock.Listeners("targeted") != 2 || !sock.HasListeners("targeted") {
			t.Errorf("expected 2 listeners on 'targeted'")
		}
		sock.Off("targeted", hDrop)
		if sock.Listeners("targeted") != 1 {
			t.Errorf("expected 1 listener left after targeted Off, got %d", sock.Listeners("targeted"))
		}

		sock.OnAny(func(string, []any, AckFunc) {})
		sock.OnAnyOutgoing(func(string, []any) {})
		if len(sock.ListenersAny()) != 1 || len(sock.ListenersAnyOutgoing()) != 1 {
			t.Errorf("expected 1 any / 1 anyOutgoing listener")
		}
		anyInCount <- len(sock.ListenersAny())
		anyOutCount <- len(sock.ListenersAnyOutgoing())
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/socket.io/?EIO=4&transport=websocket&tag=alpha&tag=beta"
	ctx := context.Background()
	conn, _, err := dialWSRaw(ctx, wsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	// Send Socket.IO CONNECT.
	if err := writeWSText(ctx, conn, `40{}`); err != nil {
		t.Fatal(err)
	}
	_, _, _ = readWSNonPing(ctx, conn) // 40{sid}

	// Verify Handshake.Time has no monotonic suffix and QueryValues preserves repeated params.
	h := <-handshakeCh
	if strings.Contains(h.Time, "m=+") {
		t.Fatalf("expected Handshake.Time without Go monotonic suffix, got %q", h.Time)
	}
	if len(h.QueryValues["tag"]) != 2 || h.QueryValues["tag"][0] != "alpha" || h.QueryValues["tag"][1] != "beta" {
		t.Fatalf("expected QueryValues['tag'] == [alpha beta], got %#v", h.QueryValues["tag"])
	}
	if <-anyInCount != 1 || <-anyOutCount != 1 {
		t.Fatal("unexpected ListenersAny/ListenersAnyOutgoing counts")
	}

	// Verify PrependListener ordering and targeted Off(fn).
	_ = writeWSText(ctx, conn, `42["order"]`)
	_ = writeWSText(ctx, conn, `42["targeted"]`)
	if e1, e2, e3 := <-eventsSeen, <-eventsSeen, <-eventsSeen; e1 != "prepend" || e2 != "on" || e3 != "keep" {
		t.Fatalf("unexpected event order/targeted Off: got [%s, %s, %s], want [prepend, on, keep]", e1, e2, e3)
	}

	// Verify RemoveAllListeners and goroutine-safe Socket.Emitter() under concurrent -race stress.
	s := <-sockCh
	s.RemoveAllListeners()
	if s.HasListeners("order") || s.Listeners("targeted") != 0 || len(s.ListenersAny()) != 0 || len(s.ListenersAnyOutgoing()) != 0 {
		t.Fatal("expected all listeners cleared after RemoveAllListeners")
	}

	// Drain any messages emitted during concurrent Socket.Emitter().Compress(false).Volatile().Emit.
	go func() {
		for {
			if _, _, err := readWSNonPing(ctx, conn); err != nil {
				return
			}
		}
	}()
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			_ = s.Emitter().Compress(false).Volatile().Emit("concurrent", i)
			_ = s.Emitter().Compress(true).Emit("concurrent2", i)
		})
	}
	wg.Wait()
}

type serverCountErrAdapter struct {
	MemoryAdapter
	scErr error
}

func (a *serverCountErrAdapter) ServerCount(ctx context.Context) (int, error) {
	return 0, a.scErr
}

func TestP2BroadcastOperatorServerCountErrorPropagated(t *testing.T) {
	sentinel := errors.New("server count unavailable")
	srv := NewServer(Config{
		PingInterval: 2 * time.Second,
		PingTimeout:  2 * time.Second,
		Adapter: func(nsp *Namespace) Adapter {
			a := &serverCountErrAdapter{scErr: sentinel}
			a.MemoryAdapter = *NewMemoryAdapter(nsp)
			return a
		},
	})
	defer srv.Close()

	_, err := srv.EmitWithAck(context.Background(), "ask", "hi")
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected ServerCount error %v to be propagated by EmitWithAck, got %v", sentinel, err)
	}
}

func TestP2ServerGettersClientIDNamespaceInitErrorOnNewNamespaceAndConnectErrorValueAndOfFuncAsync(t *testing.T) {
	// 1. Per-namespace InitError() and Server.AdapterFactory() getter.
	badNspName := "/bad"
	var badAdapterClosed atomic.Int32
	srv := NewServer(Config{
		PingInterval: 2 * time.Second,
		PingTimeout:  2 * time.Second,
		Adapter: func(nsp *Namespace) Adapter {
			if nsp.Name() == badNspName {
				fa := &failingAdapter{failInit: true}
				fa.closed.Store(0)
				return &countingFailInitAdapter{failingAdapter: fa, closed: &badAdapterClosed}
			}
			return NewMemoryAdapter(nsp)
		},
	})
	defer srv.Close()

	if srv.AdapterFactory() == nil {
		t.Fatal("expected non-nil Server.AdapterFactory()")
	}
	badNsp := srv.Of(badNspName)
	if badNsp.InitError() == nil {
		t.Fatal("expected badNsp.InitError() to surface adapter init error")
	}
	if badAdapterClosed.Load() != 1 {
		t.Fatalf("expected failed dynamic namespace adapter to be closed, closed=%d", badAdapterClosed.Load())
	}

	// 2. Value ConnectError works as error AND in Namespace.Use middleware; OnNewNamespace & OnceServerSideEvent & Parser().
	var newNspSeen atomic.Value
	srv.Sockets().OnNewNamespace(func(nsp *Namespace) {
		newNspSeen.Store(nsp.Name())
	})

	var onceSSE atomic.Int32
	srv.Sockets().OnceServerSideEvent("once-ev", func(args []any, ack AckFunc) {
		onceSSE.Add(1)
	})
	if !srv.Sockets().HasServerSideListeners("once-ev") {
		t.Fatal("expected HasServerSideListeners('once-ev') == true")
	}
	srv.Sockets().onServerSideEmit([]any{"once-ev", "1"})
	srv.Sockets().onServerSideEmit([]any{"once-ev", "2"})
	if onceSSE.Load() != 1 {
		t.Fatalf("expected OnceServerSideEvent to fire exactly once, got %d", onceSSE.Load())
	}

	// Value ConnectError check.
	var valErr error = ConnectError{Message: "value-err", Data: map[string]any{"code": 401}}
	if valErr.Error() != "value-err" {
		t.Fatalf("expected value ConnectError.Error() == 'value-err', got %q", valErr.Error())
	}
	if ce, ok := errors.AsType[ConnectError](valErr); !ok || ce.Message != "value-err" {
		t.Fatalf("expected errors.AsType[ConnectError] to match value ConnectError, got ok=%v ce=%+v", ok, ce)
	}

	authNsp := srv.Of("/auth")
	if authNsp.InitError() != nil || authNsp.Parser() == nil {
		t.Fatalf("unexpected authNsp state: initErr=%v parser=%v", authNsp.InitError(), authNsp.Parser())
	}
	authNsp.Use(func(sock *Socket, next func(err error)) {
		if sock.Handshake().Auth["ok"] != true {
			next(ConnectError{Message: "denied-value", Data: map[string]any{"code": 401}})
			return
		}
		next(nil)
	})

	// 3. Async dynamic namespace matching via OfFuncAsync.
	parent := srv.OfFuncAsync(func(name string, auth map[string]any, done func(err error, allow bool)) {
		go func() {
			time.Sleep(10 * time.Millisecond)
			done(nil, strings.HasPrefix(name, "/dyn-") && auth["allow"] == "yes")
		}()
	}, func(sock *Socket) {
		_ = sock.Emit("dyn-welcome", sock.Namespace().Name())
	})
	_ = parent

	ts := httptest.NewServer(srv)
	defer ts.Close()
	if srv.HTTPServer() != nil {
		// HTTPServer is only populated by ListenAndServe/ListenAndServeTLS.
		t.Fatalf("expected nil HTTPServer before ListenAndServe, got %v", srv.HTTPServer())
	}

	// Verify value ConnectError payload is properly serialized on wire!
	_, authResp := dialSocketIO(t, ts.URL, "/auth", `{"ok":false}`)
	if !strings.Contains(authResp, "denied-value") || !strings.Contains(authResp, "401") {
		t.Fatalf("expected serialized value ConnectError, got %q", authResp)
	}
	// Verify OnNewNamespace fired when /auth was created.
	if got, _ := newNspSeen.Load().(string); got != "/auth" {
		t.Fatalf("expected OnNewNamespace to observe '/auth', got %q", got)
	}

	// Verify OfFuncAsync allows valid auth and rejects invalid auth!
	cOk, _ := dialSocketIO(t, ts.URL, "/dyn-99", `{"allow":"yes"}`)
	_, dynMsg := cOk.readNonPing()
	if string(dynMsg) != `42/dyn-99,["dyn-welcome","/dyn-99"]` {
		t.Fatalf("unexpected async dynamic namespace message: %q", string(dynMsg))
	}
	_, denyResp := dialSocketIO(t, ts.URL, "/dyn-100", `{"allow":"no"}`)
	if !strings.Contains(denyResp, "Invalid namespace") {
		t.Fatalf("expected Invalid namespace for rejected OfFuncAsync auth, got %q", denyResp)
	}

	// Verify Client.ID() matches an Engine.IO 20-char SID.
	cRoot, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	_ = cRoot
	socks := srv.Sockets().allSockets()
	if len(socks) != 1 || len(socks[0].client.ID()) != 20 {
		t.Fatalf("expected Client.ID() 20-char EIO sid, got len=%d", len(socks[0].client.ID()))
	}
}

func dialWSRaw(ctx context.Context, wsURL string) (*websocket.Conn, any, error) {
	return websocket.Dial(ctx, wsURL, nil)
}

func writeWSText(ctx context.Context, c *websocket.Conn, s string) error {
	return c.Write(ctx, websocket.MessageText, []byte(s))
}

func readWSNonPing(ctx context.Context, c *websocket.Conn) (int, []byte, error) {
	for {
		mt, data, err := c.Read(ctx)
		if err != nil {
			return 0, nil, err
		}
		if mt == websocket.MessageText && string(data) == "2" {
			_ = c.Write(ctx, websocket.MessageText, []byte("3"))
			continue
		}
		return int(mt), data, nil
	}
}

type countingFailInitAdapter struct {
	*failingAdapter
	closed *atomic.Int32
}

func (a *countingFailInitAdapter) Close() error {
	a.closed.Add(1)
	return a.failingAdapter.Close()
}

func TestP2EmitWithAckInsideOnHandlerDoesNotDeadlock(t *testing.T) {
	// Regression test for client.go onDecoded ACK dispatch: calling s.EmitWithAck synchronously
	// inside a Socket.On() handler must NOT deadlock waiting for the client's ACK response.
	srv := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 5 * time.Second})
	defer srv.Close()

	srv.OnConnection(func(s *Socket) {
		s.On("trigger-ask", func(args []any, ack AckFunc) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			res, err := s.EmitWithAck(ctx, "ask-client", args...)
			if err != nil {
				if ack != nil {
					ack("ERR:" + err.Error())
				}
				return
			}
			if ack != nil {
				ack(res)
			}
		})
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	ctx := context.Background()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/socket.io/?EIO=4&transport=websocket"
	conn, _, err := dialWSRaw(ctx, wsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	// Read EIO open, send SIO CONNECT, read SIO CONNECT.
	if _, _, err := conn.Read(ctx); err != nil {
		t.Fatal(err)
	}
	if err := writeWSText(ctx, conn, "40"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readWSNonPing(ctx, conn); err != nil {
		t.Fatal(err)
	}

	// Send trigger-ask with client ack id 5.
	if err := writeWSText(ctx, conn, `425["trigger-ask","hello"]`); err != nil {
		t.Fatal(err)
	}

	// Read server's ask-client packet with server ack id 0 -> "420[\"ask-client\",\"hello\"]".
	_, askFrame, err := readWSNonPing(ctx, conn)
	if err != nil || string(askFrame) != `420["ask-client","hello"]` {
		t.Fatalf("expected server ask frame 420[...], got %q err=%v", string(askFrame), err)
	}

	// Reply immediately with client ACK for id 0 -> "430[\"reply-from-client\"]".
	if err := writeWSText(ctx, conn, `430["reply-from-client"]`); err != nil {
		t.Fatal(err)
	}

	// Server must resolve EmitWithAck without deadlocking and invoke client's ack id 5!
	_, ackFrame, err := readWSNonPing(ctx, conn)
	if err != nil || string(ackFrame) != `435["reply-from-client"]` {
		t.Fatalf("expected ack frame 435[\"reply-from-client\"], got %q err=%v", string(ackFrame), err)
	}
}
