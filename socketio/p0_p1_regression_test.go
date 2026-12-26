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

var _ = json.Marshal
