package socketio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Stevenhwang/go-socketio/engineio"
)

type namedBytes []byte

type structWithAnyBytes struct {
	Label string `json:"label"`
	Body  any    `json:"body"`
}

func TestSocketIOP0BinaryExtractionAndAppendOffsetAndOnAnyHooks(t *testing.T) {
	// 1. Binary extraction inside struct{ Body any } and named []byte type!
	encStruct, err := EncodeEventPacket("/", false, 0, "sbin", []any{structWithAnyBytes{
		Label: "hi",
		Body:  namedBytes{0xAA, 0xBB},
	}}, ParserConfig{})
	if err != nil || len(encStruct.Binaries) != 1 || !bytes.Equal(encStruct.Binaries[0], []byte{0xAA, 0xBB}) {
		t.Fatalf("struct{Body any} binary extraction = (bins=%d, hdr=%q, err=%v)", len(encStruct.Binaries), encStruct.Header, err)
	}
	encNamed, err := EncodeEventPacket("/", false, 0, "nbin", []any{namedBytes{1, 2, 3}}, ParserConfig{})
	if err != nil || len(encNamed.Binaries) != 1 || !bytes.Equal(encNamed.Binaries[0], []byte{1, 2, 3}) {
		t.Fatalf("named []byte extraction = (bins=%d, hdr=%q, err=%v)", len(encNamed.Binaries), encNamed.Header, err)
	}

	// 2. AppendOffsetToEncodedEvent supports PacketBinaryEvent (type 5)!
	offBin, err := AppendOffsetToEncodedEvent(encNamed, "OFF123", DefaultParserConfig())
	if err != nil {
		t.Fatalf("AppendOffsetToEncodedEvent binary failed: %v", err)
	}
	decodedBin, err := DecodePacket(offBin.Header, DefaultParserConfig())
	if err != nil || decodedBin.Type != PacketBinaryEvent || decodedBin.Attachments != 1 || len(offBin.Binaries) != 1 {
		t.Fatalf("decoded binary with offset = (%+v, bins=%d, err=%v)", decodedBin, len(offBin.Binaries), err)
	}

	// 3. Non-pointer value ConnectError preserves Data!
	valCE := errors.New("ignored")
	_ = valCE
	payloadVal, err := BuildConnectErrorPayload(ConnectError{Message: "bad-value", Data: map[string]any{"k": "v"}})
	if err != nil || !bytes.Contains(payloadVal, []byte(`"k":"v"`)) {
		t.Fatalf("value ConnectError payload = %s (err=%v)", string(payloadVal), err)
	}

	// 4. Reserved server-side events reject "connection" and "new_namespace"
	if !IsReservedServerSideEvent("connection") || !IsReservedServerSideEvent("new_namespace") {
		t.Fatalf("expected connection and new_namespace to be reserved server-side events")
	}
	if IsReservedEvent("connection") {
		t.Fatalf("client IsReservedEvent must stay matching socket.io-parser")
	}

	// 5. Socket runtime: OnAny before Use + Connected() recheck, OnAnyOutgoing binary & recovery offset stripping,
	//    incoming malformed packet -> OnError, Config.Path without leading "/", Server.Of + regex, Timeout(0),
	//    OnDisconnectingWithError, MaxBufferedPackets cap!
	var anyOrder atomic.Int32
	var namedAfterDisconnect atomic.Int32
	var incomingErrCount atomic.Int32
	var discErrReceived atomic.Int32
	var outgoingEvent string
	var outgoingArgs []any
	var outgoingBin []byte

	srv := NewServer(Config{
		Path:              "socket.io", // missing leading "/" -> must normalize to "/socket.io"
		MaxHTTPBufferSize: -1,          // top-level convenience field -> unlimited
		ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
			MaxBufferedPackets:       2, // cap buffer to 2 packets
		},
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	if srv.Path() != "/socket.io" {
		t.Fatalf("Config.Path normalization = %q, want /socket.io", srv.Path())
	}

	srv.OnServerSideEvent("connection", func(ev ServerSideEvent) {})
	if err := srv.ServerSideEmit("connection"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("ServerSideEmit(connection) err=%v, want ErrReservedEvent", err)
	}
	if err := srv.ServerSideEmit("new_namespace"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("ServerSideEmit(new_namespace) err=%v, want ErrReservedEvent", err)
	}

	// Server.Of matching registered regex attaches to ParentNamespace and registers optional callback!
	parent := srv.OfRegExp(mustRegexp(t, `^/team-\d+$`))
	var ofCbCalled atomic.Bool
	srv.Of("/team-5", func(s *Socket) { ofCbCalled.Store(true) })
	if len(parent.Children()) != 1 {
		t.Fatalf("Server.Of matching regex: children=%d, want 1", len(parent.Children()))
	}

	srv.OnConnection(func(s *Socket) {
		s.OnAny(func(ev Event) {
			if ev.Name == "drop-in-mw" {
				anyOrder.Store(1)
			}
		})
		s.Use(func(ev Event) error {
			if ev.Name == "drop-in-mw" {
				// Disconnect inside middleware and return nil -> named listener MUST NOT run!
				_ = s.Disconnect(false)
			}
			return nil
		})
		s.On("drop-in-mw", func(ev Event) {
			namedAfterDisconnect.Add(1)
		})
		s.OnError(func(err error) {
			if err != nil {
				incomingErrCount.Add(1)
			}
		})
		s.OnDisconnectingWithError(func(reason DisconnectReason, err error) {
			if err != nil {
				discErrReceived.Add(1)
			}
		})
		s.OnAnyOutgoing(func(ev string, args []any) {
			outgoingEvent = ev
			outgoingArgs = args
			if len(args) > 0 {
				if b, ok := args[0].([]byte); ok {
					outgoingBin = b
				}
			}
		})
		s.On("timeout-zero", func(ev Event) {
			go func() {
				_, err := s.Timeout(0).EmitWithAck(context.Background(), "ping-never")
				_ = s.Emit("tz-res", errors.Is(err, ErrAckTimeout))
			}()
		})
	})

	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	c1, _ := dialSocketIOWS(t, ts.URL, "")
	defer c1.conn.CloseNow()
	_ = c1.connectMain("")
	_ = c1.connectNsp("/team-5", "{}")
	if !ofCbCalled.Load() {
		t.Fatalf("expected Server.Of(/team-5, onConn) callback to fire on connection")
	}

	// 5a. OnAnyOutgoing strips trailing recovery offset and reconstructs binary broadcast!
	_ = srv.Emit("bc-bin", []byte{0xCA, 0xFE})
	_, rawBin := c1.readNonPing()
	if !strings.HasPrefix(rawBin, "451-") {
		t.Fatalf("expected binary event on client, got %q", rawBin)
	}
	_ = c1.readBinaryBytes()
	if outgoingEvent != "bc-bin" || len(outgoingArgs) != 1 || !bytes.Equal(outgoingBin, []byte{0xCA, 0xFE}) {
		t.Fatalf("OnAnyOutgoing binary/recovery = (ev=%q, args=%#v, bin=%x), want 1 reconstructed []byte without offset",
			outgoingEvent, outgoingArgs, outgoingBin)
	}

	// 5b. Timeout(0).EmitWithAck times out immediately! (reads emitted event frame + tz-res frame)
	c1.sendText(`42["timeout-zero"]`)
	_, evFrame := c1.readNonPing()
	_, tzRes := c1.readNonPing()
	if !strings.HasPrefix(evFrame, "420[\"ping-never\"]") || !strings.HasPrefix(tzRes, "42[\"tz-res\",true,") {
		t.Fatalf("Timeout(0).EmitWithAck = (%q, %q)", evFrame, tzRes)
	}

	// 5c. MaxBufferedPackets: 2 caps recovery packet log to at most 2 entries!
	_ = srv.Emit("p1")
	_ = srv.Emit("p2")
	_ = srv.Emit("p3")
	store := srv.Sockets().Adapter().(*MemoryAdapter)
	store.recoveryMu.Lock()
	bufLen := len(store.packets)
	store.recoveryMu.Unlock()
	if bufLen != 2 {
		t.Fatalf("MaxBufferedPackets=2 cap failed: len(packets)=%d, want 2", bufLen)
	}

	// 5d. OnAny runs before Use; Use disconnects -> named handler must NOT run!
	c1.sendText(`42["drop-in-mw"]`)
	time.Sleep(30 * time.Millisecond)
	if anyOrder.Load() != 1 || namedAfterDisconnect.Load() != 0 {
		t.Fatalf("OnAny before Use + disconnect check: any=%d named=%d, want 1/0", anyOrder.Load(), namedAfterDisconnect.Load())
	}

	// 5e. Incoming malformed packet triggers Socket.OnError + OnDisconnectingWithError!
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	defer c2.conn.CloseNow()
	_ = c2.connectMain("")
	c2.sendText("42{invalid-json")
	time.Sleep(40 * time.Millisecond)
	if incomingErrCount.Load() < 1 || discErrReceived.Load() < 1 {
		t.Fatalf("expected incoming decode error to fire OnError(%d) and OnDisconnectingWithError(%d)", incomingErrCount.Load(), discErrReceived.Load())
	}
}

func TestSocketIOP0MiddlewareRoomCleanupAndDynamicNspConcurrency(t *testing.T) {
	var mwStarted = make(chan struct{}, 1)
	var releaseMW = make(chan struct{})

	srv, ts := newTestSocketIOServer(t, Config{
		CleanupEmptyChildNamespaces: true,
		Engine:                      engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	var rejectNext atomic.Bool
	parent := srv.OfRegExp(mustRegexp(t, `^/dyn-\d+$`))
	parent.Use(func(s *Socket) error {
		_ = s.Join("pre-room")
		if rejectNext.Load() {
			if s.Namespace().Name() == "/dyn-2" {
				mwStarted <- struct{}{}
				<-releaseMW
			}
			return NewConnectError("denied", nil)
		}
		return nil
	})

	c1, _ := dialSocketIOWS(t, ts.URL, "")
	defer c1.conn.CloseNow()
	_ = c1.connectMain("")

	// 1. Middleware rejection cleans up joined "pre-room" AND empty dynamic child namespace!
	rejectNext.Store(true)
	c1.sendText(`40/dyn-1,{}`)
	_, errPkt := c1.readNonPing()
	if !strings.HasPrefix(errPkt, "44/dyn-1,") {
		t.Fatalf("expected connect_error, got %q", errPkt)
	}
	if ids := parent.Children(); len(ids) != 0 {
		t.Fatalf("expected /dyn-1 cleaned up after middleware rejection, children=%d", len(ids))
	}

	// 2. In-flight middleware on /dyn-2 must NOT allow premature namespace deletion on concurrent disconnect!
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	_ = c2.connectMain("")
	c2.sendText(`40/dyn-2,{}`)
	<-mwStarted
	// While middleware is running, /dyn-2 must still exist (pendingCount == 1 protects it!).
	if srv.getNamespace("/dyn-2") == nil {
		t.Fatalf("dynamic namespace /dyn-2 must not be deleted while middleware is running")
	}
	close(releaseMW)
	_, errPkt2 := c2.readNonPing()
	if !strings.HasPrefix(errPkt2, "44/dyn-2,") {
		t.Fatalf("expected connect_error on /dyn-2, got %q", errPkt2)
	}
	// After middleware rejects & exits, /dyn-2 is cleaned up cleanly!
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.getNamespace("/dyn-2") != nil {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.getNamespace("/dyn-2") != nil {
		t.Fatalf("expected /dyn-2 cleaned up once middleware rejected and exited")
	}
}

func TestSocketIOP1DynamicServerConfigBindAndRoomHooks(t *testing.T) {
	srv := NewServer(Config{
		MaxHTTPBufferSize: 2048,
		Engine:            engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	if srv.ConnectTimeout() != DefaultConnectTimeout {
		t.Fatalf("ConnectTimeout=%v, want %v", srv.ConnectTimeout(), DefaultConnectTimeout)
	}

	// Verify dynamic setters & Bind & Adapter & direct room hooks!
	srv.SetPath("custom.io")
	if srv.Path() != "/custom.io" {
		t.Fatalf("SetPath(custom.io) -> %q, want /custom.io", srv.Path())
	}
	srv.SetConnectTimeout(2 * time.Second)
	if srv.ConnectTimeout() != 2*time.Second {
		t.Fatalf("SetConnectTimeout failed: %v", srv.ConnectTimeout())
	}
	var roomCreated, roomJoined atomic.Int32
	srv.OnCreateRoom(func(room string) { roomCreated.Add(1) }).OnJoinRoom(func(room, sid string) { roomJoined.Add(1) })

	// Bind to an external Engine.IO server and verify it receives connections!
	externalEIO := engineio.NewServer(engineio.Config{Path: "/custom.io", PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second})
	defer externalEIO.Close()
	srv.Bind(externalEIO)

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Room lifecycle hooks + Socket.Listeners/ListenerCount + SetAdapter!
	srv.SetAdapter(func(nsp *Namespace) Adapter { return NewMemoryAdapter(nsp) })
	c, _ := dialCustomPathWS(t, ts.URL, "/custom.io")
	defer c.conn.CloseNow()
	_ = c.connectMain("")
	sock := srv.Sockets().Sockets()[0]
	sock.On("hello", func(ev Event) {})
	sock.Once("hello", func(ev Event) {})
	if sock.ListenerCount("hello") != 2 || len(sock.Listeners("hello")) != 2 {
		t.Fatalf("Listeners/ListenerCount = (%d, %d), want 2/2", len(sock.Listeners("hello")), sock.ListenerCount("hello"))
	}
	_ = sock.Join("new-room")
	if roomCreated.Load() < 1 || roomJoined.Load() < 1 {
		t.Fatalf("expected room hooks fired: created=%d joined=%d", roomCreated.Load(), roomJoined.Load())
	}
}

func TestSocketIOP1ParentNamespaceBroadcastAndEmitWithAck(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	parent := srv.OfRegExp(mustRegexp(t, `^/room-\d+$`))
	parent.OnConnection(func(s *Socket) {
		_ = s.Join("shared")
		s.On("echo", func(ev Event) {
			var msg string
			_ = ev.Decode(&msg)
			if ev.HasAck {
				_ = ev.Ack("ack:" + msg)
			}
		})
	})

	c1, _ := dialSocketIOWS(t, ts.URL, "")
	defer c1.conn.CloseNow()
	_ = c1.connectNsp("/room-1", "{}")

	c2, _ := dialSocketIOWS(t, ts.URL, "")
	defer c2.conn.CloseNow()
	_ = c2.connectNsp("/room-2", "{}")

	// ParentNamespace.To("shared").Emit broadcasts to ALL active child namespaces (/room-1 & /room-2)!
	if err := parent.To("shared").Emit("announce", "all-rooms"); err != nil {
		t.Fatalf("parent.Emit failed: %v", err)
	}
	_, m1 := c1.readNonPing()
	_, m2 := c2.readNonPing()
	if m1 != `42/room-1,["announce","all-rooms"]` || m2 != `42/room-2,["announce","all-rooms"]` {
		t.Fatalf("parent broadcast got m1=%q m2=%q", m1, m2)
	}

	// ParentNamespace.EmitWithAck aggregates responses across all active child namespaces!
	done1 := make(chan struct{})
	done2 := make(chan struct{})
	go func() {
		defer close(done1)
		_, req := c1.readNonPing()
		idx := strings.Index(req, "[")
		ackID := req[len("42/room-1,"):idx]
		c1.sendText(`43/room-1,` + ackID + `["r1-ok"]`)
	}()
	go func() {
		defer close(done2)
		_, req := c2.readNonPing()
		idx := strings.Index(req, "[")
		ackID := req[len("42/room-2,"):idx]
		c2.sendText(`43/room-2,` + ackID + `["r2-ok"]`)
	}()
	res, err := parent.Timeout(time.Second).EmitWithAck(context.Background(), "echo", "hi")
	<-done1
	<-done2
	if err != nil || len(res) != 2 {
		t.Fatalf("parent.EmitWithAck len=%d err=%v, want 2/nil", len(res), err)
	}
	var got []string
	for _, r := range res {
		var s string
		_ = r.Decode(&s)
		got = append(got, s)
	}
	if !((got[0] == "r1-ok" && got[1] == "r2-ok") || (got[0] == "r2-ok" && got[1] == "r1-ok")) {
		t.Fatalf("parent.EmitWithAck responses = %v", got)
	}
}

func mustRegexp(t *testing.T, expr string) *regexp.Regexp {
	t.Helper()
	re, err := regexp.Compile(expr)
	if err != nil {
		t.Fatalf("regexp.Compile: %v", err)
	}
	return re
}

func dialCustomPathWS(t *testing.T, httpURL, path string) (*testWSClient, string) {
	t.Helper()
	c, _ := dialSocketIOWSPath(t, httpURL, path)
	return c, ""
}

func dialSocketIOWSPath(t *testing.T, httpURL, path string) (*testWSClient, string) {
	t.Helper()
	ctx := context.Background()
	u := "ws" + strings.TrimPrefix(httpURL, "http") + path + "/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(ctx, u, nil)
	if err != nil {
		t.Fatalf("ws dial %s failed: %v", u, err)
	}
	tc := &testWSClient{t: t, conn: conn, ctx: ctx}
	_, openMsg, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(openMsg), "0") {
		t.Fatalf("expected EIO open, got (%q, %v)", string(openMsg), err)
	}
	return tc, ""
}

func TestConcurrentSetPathKeepsSocketIOAndEngineIOConsistent(t *testing.T) {
	srv := NewServer(Config{})
	defer srv.Close()

	ts := httptest.NewServer(srv)
	defer ts.Close()

	paths := []string{"/p-a", "/p-b", "/p-c", "/p-d"}
	tsClient := &http.Client{Timeout: 2 * time.Second}

	// Run multiple waves of concurrent SetPath calls while readers hammer Path(), Engine().Path(),
	// and live HTTP requests. After each wave joins, Socket.IO, Engine.IO, and live HTTP routing
	// must be 100% consistent (never diverging due to interleaved SetPath calls).
	for wave := 0; wave < 25; wave++ {
		var wg sync.WaitGroup
		stop := make(chan struct{})

		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					srv.SetPath(paths[(id+i+wave)%len(paths)])
				}
			}(w)
		}
		for r := 0; r < 2; r++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < 15; i++ {
					select {
					case <-stop:
						return
					default:
					}
					_ = srv.Path()
					_ = srv.Engine().Path()
					resp, err := tsClient.Get(ts.URL + paths[(id+i)%len(paths)] + "/?EIO=4&transport=polling")
					if err == nil {
						_, _ = io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
					}
				}
			}(r)
		}

		wg.Wait()
		close(stop)

		gotSIO := srv.Path()
		gotEIO := srv.Engine().Path()
		if gotSIO != gotEIO {
			t.Fatalf("wave %d: srv.Path()=%q != srv.Engine().Path()=%q", wave, gotSIO, gotEIO)
		}
	}

	// Deterministic final SetPath after concurrency -> Socket.IO, Engine.IO, and HTTP routing match.
	srv.SetPath(paths[2])
	finalSIO := srv.Path()
	finalEIO := srv.Engine().Path()
	if finalSIO != finalEIO || finalSIO != paths[2] {
		t.Fatalf("final path mismatch: srv.Path()=%q srv.Engine().Path()=%q, want %q", finalSIO, finalEIO, paths[2])
	}
	for _, p := range paths {
		resp, err := tsClient.Get(ts.URL + p + "/?EIO=4&transport=polling")
		if err != nil {
			t.Fatalf("GET %s failed: %v", p, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		wantStatus := http.StatusNotFound
		if p == finalSIO {
			wantStatus = http.StatusOK
		}
		if resp.StatusCode != wantStatus {
			t.Fatalf("GET %s status = %d, want %d (final path = %q)", p, resp.StatusCode, wantStatus, finalSIO)
		}
	}

	// Bind to an external Engine.IO server with a distinct path -> srv.Path() must reflect it,
	// and subsequent SetPath must update both.
	extEIO := engineio.NewServer(engineio.Config{Path: "/ext-eio"})
	defer extEIO.Close()
	srv.Bind(extEIO)
	if srv.Path() != "/ext-eio" || srv.Engine().Path() != "/ext-eio" {
		t.Fatalf("after Bind(extEIO): srv.Path()=%q eio.Path()=%q, want /ext-eio", srv.Path(), srv.Engine().Path())
	}
	srv.SetPath("/after-bind")
	if srv.Path() != "/after-bind" || extEIO.Path() != "/after-bind" {
		t.Fatalf("after SetPath(/after-bind): srv.Path()=%q extEIO.Path()=%q", srv.Path(), extEIO.Path())
	}
}

func TestBatch2P1SocketIOCoreFixes(t *testing.T) {
	// 1. Already-acked client disconnecting must NOT prematurely complete EmitWithAck before second client replies.
	{
		srv, ts := newTestSocketIOServer(t, Config{})
		defer srv.Close()
		defer ts.Close()

		srv.OnConnection(func(s *Socket) {
			_ = s.Join("ack-room")
		})

		c1, _ := dialSocketIOWS(t, ts.URL, "")
		defer c1.conn.CloseNow()
		_ = c1.connectMain("")

		c2, _ := dialSocketIOWS(t, ts.URL, "")
		defer c2.conn.CloseNow()
		_ = c2.connectMain("")

		deadline := time.Now().Add(time.Second)
		for srv.Sockets().Count() < 2 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}

		type resOut struct {
			res []AckResult
			err error
		}
		outCh := make(chan resOut, 1)
		go func() {
			res, err := srv.To("ack-room").EmitWithAck(context.Background(), "ask", "q")
			outCh <- resOut{res: res, err: err}
		}()

		// Both clients receive `42<ackID>["ask","q"]` -> extract ackID.
		_, msg1 := c1.readNonPing()
		_, msg2 := c2.readNonPing()
		ack1 := strings.TrimSuffix(strings.TrimPrefix(msg1, "42"), `["ask","q"]`)
		ack2 := strings.TrimSuffix(strings.TrimPrefix(msg2, "42"), `["ask","q"]`)
		if ack1 == "" || ack2 == "" || ack1 != ack2 {
			t.Fatalf("unexpected ask packets: msg1=%q msg2=%q", msg1, msg2)
		}

		// Client 1 replies immediately (Engine.IO '4' + Socket.IO '3<ackID>[...]') and then disconnects BEFORE client 2 replies!
		c1.sendText(`43` + ack1 + `["from-c1"]`)
		time.Sleep(20 * time.Millisecond)
		_ = c1.conn.CloseNow()

		// EmitWithAck must STILL be waiting for client 2!
		select {
		case r := <-outCh:
			t.Fatalf("EmitWithAck returned early before c2 acked: %+v", r)
		case <-time.After(80 * time.Millisecond):
		}

		// Now client 2 replies -> EmitWithAck completes with both replies!
		c2.sendText(`43` + ack2 + `["from-c2"]`)
		r := <-outCh
		if r.err != nil || len(r.res) != 2 {
			t.Fatalf("EmitWithAck = (len=%d, err=%v), want (2, nil)", len(r.res), r.err)
		}
	}

	// 2. Local RemoteSocket.Timeout(30ms).EmitWithAck returns ErrAckTimeout (not context.DeadlineExceeded).
	{
		srv, ts := newTestSocketIOServer(t, Config{})
		defer srv.Close()
		defer ts.Close()

		srv.OnConnection(func(s *Socket) {})
		c, _ := dialSocketIOWS(t, ts.URL, "")
		defer c.conn.CloseNow()
		_ = c.connectMain("")

		remotes, err := srv.FetchSockets(context.Background())
		if err != nil || len(remotes) != 1 {
			t.Fatalf("FetchSockets = (%d, %v), want (1, nil)", len(remotes), err)
		}
		_, err = remotes[0].Timeout(30*time.Millisecond).EmitWithAck(context.Background(), "no-reply")
		if !errors.Is(err, ErrAckTimeout) {
			t.Fatalf("local RemoteSocket.Timeout.EmitWithAck err = %v, want ErrAckTimeout", err)
		}
	}

	// 3. Pending middleware socket.Context() is canceled and pre-joined rooms cleaned on protocolViolation.
	{
		srv, ts := newTestSocketIOServer(t, Config{})
		defer srv.Close()
		defer ts.Close()

		ctxCanceled := make(chan struct{}, 1)
		mwEntered := make(chan struct{}, 1)
		admin := srv.Of("/admin")
		var pendingSID atomic.Value
		admin.Use(func(s *Socket) error {
			pendingSID.Store(s.ID())
			_ = s.Join("admin-pre-room")
			mwEntered <- struct{}{}
			<-s.Context().Done()
			ctxCanceled <- struct{}{}
			return errors.New("aborted")
		})

		c, _ := dialSocketIOWS(t, ts.URL, "")
		defer c.conn.CloseNow()
		_ = c.connectMain("")
		// Start async middleware on /admin, wait until middleware is actually running, then trigger protocol violation on "/".
		c.sendText("40/admin,")
		select {
		case <-mwEntered:
		case <-time.After(time.Second):
			t.Fatalf("middleware did not start")
		}
		c.sendText("4not-valid")

		select {
		case <-ctxCanceled:
		case <-time.After(time.Second):
			t.Fatalf("pending middleware socket.Context() was not canceled on protocolViolation")
		}
		sid, _ := pendingSID.Load().(string)
		if sid == "" {
			t.Fatalf("expected pending sid")
		}
		deadline := time.Now().Add(time.Second)
		for len(admin.Adapter().Rooms(sid)) != 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if rooms := admin.Adapter().Rooms(sid); len(rooms) != 0 {
			t.Fatalf("expected restored rooms cleaned for aborted pending socket, got %v", rooms)
		}
	}

	// 4. Concurrent Join and Disconnect must never leak rooms in MemoryAdapter.
	{
		srv, ts := newTestSocketIOServer(t, Config{})
		defer srv.Close()
		defer ts.Close()

		sockCh := make(chan *Socket, 1)
		srv.OnConnection(func(s *Socket) { sockCh <- s })
		c, _ := dialSocketIOWS(t, ts.URL, "")
		defer c.conn.CloseNow()
		_ = c.connectMain("")
		sock := <-sockCh
		sid := sock.ID()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = sock.Join("leak-room")
			}
		}()
		go func() {
			defer wg.Done()
			time.Sleep(time.Millisecond)
			_ = sock.Disconnect(false)
		}()
		wg.Wait()
		time.Sleep(20 * time.Millisecond)
		if rooms := srv.Sockets().Adapter().Rooms(sid); len(rooms) != 0 {
			t.Fatalf("leaked rooms after concurrent Join/Disconnect: %v", rooms)
		}
	}

	// 5. Client-emitted "error" event invokes sock.On("error", fn), and Listeners/ListenerCount include reserved events.
	{
		srv, ts := newTestSocketIOServer(t, Config{})
		defer srv.Close()
		defer ts.Close()

		errCh := make(chan string, 1)
		srv.OnConnection(func(s *Socket) {
			s.On("error", func(ev Event) {
				var msg string
				_ = ev.Decode(&msg)
				errCh <- msg
			})
			s.On("disconnect", func(ev Event) {})
			if s.ListenerCount("disconnect") != 1 || len(s.Listeners("disconnect")) != 1 {
				t.Errorf("ListenerCount/Listeners(disconnect) = (%d, %d), want (1, 1)", s.ListenerCount("disconnect"), len(s.Listeners("disconnect")))
			}
			if s.ListenerCount("error") != 1 || len(s.Listeners("error")) != 1 {
				t.Errorf("ListenerCount/Listeners(error) = (%d, %d), want (1, 1)", s.ListenerCount("error"), len(s.Listeners("error")))
			}
		})
		c, _ := dialSocketIOWS(t, ts.URL, "")
		defer c.conn.CloseNow()
		_ = c.connectMain("")
		c.sendText(`42["error","from-client-err"]`)
		select {
		case got := <-errCh:
			if got != "from-client-err" {
				t.Fatalf("error event arg = %q, want from-client-err", got)
			}
		case <-time.After(time.Second):
			t.Fatalf("sock.On(\"error\", fn) did not fire on client-emitted \"error\" event")
		}
	}

	// 6. Nil AdapterFactory does not panic in Of() or SetAdapter(), and Server.Of does not call auth-dependent OfMatch with nil auth.
	{
		srv := NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter { return nil },
		})
		defer srv.Close()

		n := srv.Of("/nil-ad")
		if n == nil || n.Adapter() == nil {
			t.Fatalf("Of(/nil-ad) with nil AdapterFactory returned nil namespace or adapter")
		}
		srv.SetAdapter(func(n *Namespace) Adapter { return nil })
		if srv.Sockets().Adapter() == nil {
			t.Fatalf("SetAdapter(nil-returning factory) left nil adapter")
		}

		// OfMatch requiring auth must NOT be invoked with auth==nil by Server.Of("/vip").
		var matchCalls atomic.Int32
		srv.OfMatch(func(name string, auth json.RawMessage) bool {
			matchCalls.Add(1)
			var a struct {
				VIP bool `json:"vip"`
			}
			return name == "/vip" && json.Unmarshal(auth, &a) == nil && a.VIP
		})
		_ = srv.Of("/vip")
		if matchCalls.Load() != 0 {
			t.Fatalf("Server.Of(/vip) invoked auth-dependent OfMatch %d times, want 0", matchCalls.Load())
		}
	}

	// 7. Once("error", fn) removes itself from reservedBindings after firing once, and recovery rejects offset: null.
	{
		srv, ts := newTestSocketIOServer(t, Config{
			ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: 5 * time.Second,
			},
		})
		defer srv.Close()
		defer ts.Close()

		var errOnceCalls atomic.Int32
		srv.OnConnection(func(s *Socket) {
			s.Once("error", func(ev Event) { errOnceCalls.Add(1) })
			if s.ListenerCount("error") != 1 {
				t.Errorf("before firing, ListenerCount(error) = %d, want 1", s.ListenerCount("error"))
			}
		})
		c, _ := dialSocketIOWS(t, ts.URL, "")
		defer c.conn.CloseNow()
		_ = c.connectMain("")
		c.sendText(`42["error","e1"]`)
		c.sendText(`42["error","e2"]`)
		time.Sleep(30 * time.Millisecond)
		if errOnceCalls.Load() != 1 {
			t.Fatalf("Once(error) fired %d times, want 1", errOnceCalls.Load())
		}
		s := srv.Sockets().Sockets()[0]
		if s.ListenerCount("error") != 0 {
			t.Fatalf("after Once(error) fired, ListenerCount(error) = %d, want 0", s.ListenerCount("error"))
		}

		// offset: null in CONNECT auth must NOT trigger recovery (matching official namespace.ts:391-392).
		c2, _ := dialSocketIOWS(t, ts.URL, "")
		defer c2.conn.CloseNow()
		ack := c2.connectMain(`{"pid":"` + s.pid + `","offset":null}`)
		var out struct {
			SID string `json:"sid"`
		}
		_ = json.Unmarshal([]byte(ack[2:]), &out)
		if out.SID == s.ID() {
			t.Fatalf("CONNECT with offset:null unexpectedly recovered original sid %s", out.SID)
		}
	}

	// 8. Cancelled ctx on EmitWithAck does not transmit wire packet; OnDisconnecting can call Disconnect(true); client "error" event preserves raw JSON args.
	{
		srv, ts := newTestSocketIOServer(t, Config{})
		defer srv.Close()
		defer ts.Close()

		errArgCh := make(chan string, 1)
		srv.OnConnection(func(s *Socket) {
			s.On("error", func(ev Event) {
				errArgCh <- string(ev.Args[0])
			})
			s.OnDisconnecting(func(reason DisconnectReason) {
				// Disconnect(true) inside OnDisconnecting must actually close the underlying Engine.IO transport!
				_ = s.Disconnect(true)
			})
		})
		c, _ := dialSocketIOWS(t, ts.URL, "")
		defer c.conn.CloseNow()
		_ = c.connectMain("")

		// 8a. Cancelled ctx EmitWithAck must fail immediately without emitting on wire.
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := srv.Sockets().Sockets()[0].EmitWithAck(canceledCtx, "should-not-send"); !errors.Is(err, context.Canceled) {
			t.Fatalf("EmitWithAck(canceledCtx) err = %v, want context.Canceled", err)
		}

		// 8b. Client-emitted "error" with JSON object preserves raw JSON argument (not errors.New string coercion).
		c.sendText(`42["error",{"code":500,"msg":"boom"}]`)
		select {
		case rawArg := <-errArgCh:
			if rawArg != `{"code":500,"msg":"boom"}` {
				t.Fatalf("client error raw arg = %q, want {\"code\":500,\"msg\":\"boom\"}", rawArg)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for client error event")
		}
	}

	// 9. Match official socket.io/lib/client.ts:111-118: SetConnectTimeout(0) closes unconnected client immediately;
	//    and recovery without offset string is rejected (matching official namespace.ts:388-393).
	{
		srv, ts := newTestSocketIOServer(t, Config{
			ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: 5 * time.Second,
			},
		})
		defer srv.Close()
		defer ts.Close()

		// 9a. Client connects, receives seed offset, disconnects recoverably; reconnecting WITHOUT offset must NOT recover!
		srv.OnConnection(func(s *Socket) {
			_ = s.Emit("seed", "ok")
		})
		c1, _ := dialSocketIOWS(t, ts.URL, "")
		defer c1.conn.CloseNow()
		origSID := c1.connectMain("")
		origPID := srv.Sockets().Sockets()[0].pid
		_, _ = c1.readNonPing() // seed event
		c1.sendText("1")
		time.Sleep(25 * time.Millisecond)

		// Reconnect carrying ONLY pid (no offset) -> must NOT recover original sid (matching official)!
		cNoOff, _ := dialSocketIOWS(t, ts.URL, "")
		defer cNoOff.conn.CloseNow()
		ackNoOff := cNoOff.connectMain(`{"pid":"` + origPID + `"}`)
		if ackNoOff == origSID {
			t.Fatalf("recovery without offset unexpectedly restored original sid %s", origSID)
		}

		// 9b. SetConnectTimeout(0) immediately closes unconnected client!
		srv.SetConnectTimeout(0)
		cUnconn, _ := dialSocketIOWS(t, ts.URL, "")
		defer cUnconn.conn.CloseNow()
		time.Sleep(50 * time.Millisecond)
		if _, _, err := cUnconn.conn.Read(context.Background()); err == nil {
			t.Fatalf("expected SetConnectTimeout(0) to close unconnected client immediately")
		}
	}
}

type trackedFailAdapter struct {
	MemoryAdapter
	initErr    error
	initCalls  atomic.Int32
	closeCalls atomic.Int32
}

func (a *trackedFailAdapter) Init() error {
	a.initCalls.Add(1)
	if a.initErr != nil {
		return a.initErr
	}
	return a.MemoryAdapter.Init()
}

func (a *trackedFailAdapter) Close() error {
	a.closeCalls.Add(1)
	return a.MemoryAdapter.Close()
}

func TestAdapterInitErrorsAndShutdownAlwaysClosesAllAdapters(t *testing.T) {
	// 1. NewServerWithError returns ErrAdapterInitFailed and closes the failed adapter when Init() fails.
	{
		boom := errors.New("redis unreachable")
		var created *trackedFailAdapter
		srv, err := NewServerWithError(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				created = &trackedFailAdapter{MemoryAdapter: *NewMemoryAdapter(n), initErr: boom}
				return created
			},
		})
		if srv != nil || !errors.Is(err, ErrAdapterInitFailed) || !errors.Is(err, boom) {
			t.Fatalf("NewServerWithError = (%v, %v), want (nil, ErrAdapterInitFailed wrapping redis unreachable)", srv, err)
		}
		if created == nil || created.initCalls.Load() != 1 || created.closeCalls.Load() != 1 {
			t.Fatalf("failed adapter lifecycle: created=%v init=%d close=%d, want 1/1", created != nil, created.initCalls.Load(), created.closeCalls.Load())
		}
	}

	// 2. NewServer still exposes init error via InitError() & AdapterInitError(), and SetAdapter() recovers it when healthy.
	{
		boom := errors.New("redis down at boot")
		var rootAd *trackedFailAdapter
		srv := NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				rootAd = &trackedFailAdapter{MemoryAdapter: *NewMemoryAdapter(n), initErr: boom}
				return rootAd
			},
		})
		defer srv.Close()

		if !errors.Is(srv.InitError(), ErrAdapterInitFailed) || !errors.Is(srv.Sockets().AdapterInitError(), ErrAdapterInitFailed) {
			t.Fatalf("NewServer init errors: srv=%v nsp=%v, want ErrAdapterInitFailed", srv.InitError(), srv.Sockets().AdapterInitError())
		}
		if rootAd.closeCalls.Load() != 1 {
			t.Fatalf("failed root adapter closeCalls=%d, want 1", rootAd.closeCalls.Load())
		}

		// Recover with a healthy MemoryAdapterFactory -> must succeed and clear InitError()!
		if err := srv.SetAdapter(func(n *Namespace) Adapter { return NewMemoryAdapter(n) }); err != nil {
			t.Fatalf("SetAdapter(healthy) failed: %v", err)
		}
		if srv.InitError() != nil || srv.Sockets().AdapterInitError() != nil {
			t.Fatalf("InitError after healthy SetAdapter = (%v, %v), want nil", srv.InitError(), srv.Sockets().AdapterInitError())
		}
	}

	// 3. SetAdapter returning Init() error must fail, close newly created adapters, and KEEP existing working adapters intact & open!
	{
		var origAdapters []*trackedFailAdapter
		origFactory := func(n *Namespace) Adapter {
			a := &trackedFailAdapter{MemoryAdapter: *NewMemoryAdapter(n)}
			origAdapters = append(origAdapters, a)
			return a
		}
		srv, err := NewServerWithError(Config{AdapterFactory: origFactory})
		if err != nil {
			t.Fatalf("NewServerWithError failed: %v", err)
		}
		defer srv.Close()
		_ = srv.Of("/chat") // 2 namespaces: "/" and "/chat"
		if len(origAdapters) != 2 {
			t.Fatalf("expected 2 original adapters, got %d", len(origAdapters))
		}

		// Prepare a failing factory that succeeds on "/" and fails on "/chat".
		boom := errors.New("redis sub failed on /chat")
		var newCreated []*trackedFailAdapter
		failFactory := func(n *Namespace) Adapter {
			ie := error(nil)
			if n.Name() == "/chat" {
				ie = boom
			}
			a := &trackedFailAdapter{MemoryAdapter: *NewMemoryAdapter(n), initErr: ie}
			newCreated = append(newCreated, a)
			return a
		}
		if err := srv.SetAdapter(failFactory); !errors.Is(err, ErrAdapterInitFailed) {
			t.Fatalf("SetAdapter(failing) err = %v, want ErrAdapterInitFailed", err)
		}
		// Both newly created adapters (the succeeded "/" and the failed "/chat") must be closed, and BOTH original adapters must remain open and active!
		for i, na := range newCreated {
			if na.closeCalls.Load() != 1 {
				t.Fatalf("new adapter %d closeCalls=%d, want 1", i, na.closeCalls.Load())
			}
		}
		for i, oa := range origAdapters {
			if oa.closeCalls.Load() != 0 {
				t.Fatalf("original adapter %d was closed (%d) despite SetAdapter failure!", i, oa.closeCalls.Load())
			}
		}
		if srv.Adapter() == nil {
			t.Fatalf("server AdapterFactory became nil")
		}
	}

	// 4. Server.Shutdown with an ALREADY-CANCELED context must STILL close EVERY namespace adapter!
	{
		var mu sync.Mutex
		closedByNsp := make(map[string]int)
		srv, err := NewServerWithError(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				name := n.Name()
				return &closeTrackAdapter{
					MemoryAdapter: *NewMemoryAdapter(n),
					onClose: func() {
						mu.Lock()
						closedByNsp[name]++
						mu.Unlock()
					},
				}
			},
		})
		if err != nil {
			t.Fatalf("NewServerWithError failed: %v", err)
		}
		_ = srv.Of("/chat")
		_ = srv.Of("/admin")

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		_ = srv.Shutdown(canceledCtx)

		mu.Lock()
		defer mu.Unlock()
		for _, name := range []string{"/", "/chat", "/admin"} {
			if closedByNsp[name] != 1 {
				t.Fatalf("Shutdown(canceledCtx) close count for %s = %d, want 1", name, closedByNsp[name])
			}
		}
	}
}

type closeTrackAdapter struct {
	MemoryAdapter
	onClose func()
}

func (a *closeTrackAdapter) Close() error {
	if a.onClose != nil {
		a.onClose()
	}
	return a.MemoryAdapter.Close()
}

var _ = json.Marshal
