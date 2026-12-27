package socketio

import (
	"context"
	"errors"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func TestP1BindPreservesUserEngineCallbacks(t *testing.T) {
	eio := engineio.NewServer(engineio.Config{Path: "/socket.io", PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer eio.Close()

	userClosed := make(chan engineio.CloseReason, 4)
	userMsgCh := make(chan string, 8)

	eio.OnConnection = func(sock *engineio.Socket) {
		sock.SetOnMessage(func(m engineio.Message) {
			select {
			case userMsgCh <- m.Text():
			default:
			}
		})
		sock.SetOnClose(func(reason engineio.CloseReason, _ error) {
			select {
			case userClosed <- reason:
			default:
			}
		})
	}

	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second}).Bind(eio)
	defer srv.Close()

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. Verify user's SetOnClose is NOT clobbered when Socket.IO's Client attaches and detaches on WS close.
	c1, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	c1.sendText("41")
	// Abrupt TCP close (CloseNow) triggers transport error -> Client.onClose -> Client.destroy() -> removes ONLY Socket.IO's additive listener.
	_ = c1.conn.CloseNow()
	select {
	case reason := <-userClosed:
		if reason != engineio.CloseReasonTransportError && reason != engineio.CloseReasonTransportClose {
			t.Fatalf("expected user OnClose to receive transport error or close, got %q", reason)
		}
	case <-time.After(time.Second):
		t.Fatal("user SetOnClose callback on bound engineio.Socket was clobbered by Server.Bind")
	}

	// Drain any earlier Engine.IO packets ("0{}", "1") before checking c2's "2[\"hello\"]".
	for len(userMsgCh) > 0 {
		<-userMsgCh
	}

	// 2. Verify user's SetOnMessage still fires alongside Socket.IO when client sends an Engine.IO message.
	c2, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	// Drain c2's initial "0{}" and "0" (Socket.IO CONNECT) frames.
	c2.sendText(`42["hello"]`)
	deadline := time.Now().Add(time.Second)
	foundHello := false
	for time.Now().Before(deadline) {
		select {
		case msg := <-userMsgCh:
			if msg == `2["hello"]` {
				foundHello = true
			}
		case <-time.After(20 * time.Millisecond):
		}
		if foundHello {
			break
		}
	}
	if !foundHello {
		t.Fatal("expected user SetOnMessage on bound engineio.Socket to receive 2[\"hello\"]")
	}
}

func TestP1SocketFlagsResetOnReservedEventErrorNumericEventAndHandshakeClone(t *testing.T) {
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()

	numEvtCh := make(chan []any, 1)
	srv.OnConnection(func(sock *Socket) {
		sock.On("123", func(args []any, ack AckFunc) {
			numEvtCh <- args
		})
		// Handshake returned by Handshake() must be a defensive clone.
		h := sock.Handshake()
		h.Auth["injected"] = "mutated"
		if _, exists := sock.Handshake().Auth["injected"]; exists {
			t.Errorf("Handshake().Auth mutation leaked into internal socket state")
		}
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, _ := dialSocketIO(t, ts.URL, "/", `{"user":"alice"}`)
	socks := srv.Sockets().allSockets()
	if len(socks) != 1 {
		t.Fatalf("expected 1 socket, got %d", len(socks))
	}
	s := socks[0]

	// 1. Compress(false).Emit("disconnect") returns ErrReservedEvent and MUST reset s.flags.
	if err := s.Compress(false).Emit("disconnect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	s.mu.Lock()
	compressFlag := s.flags.Compress
	s.mu.Unlock()
	if compressFlag != nil {
		t.Fatalf("expected s.flags.Compress reset to nil after reserved event error, got %v", *compressFlag)
	}

	// 2. Numeric event name 42[123,"num-arg"] must match sock.On("123", ...).
	c.sendText(`42[123,"num-arg"]`)
	select {
	case args := <-numEvtCh:
		if len(args) != 1 || args[0] != "num-arg" {
			t.Fatalf("unexpected numeric event args: %#v", args)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for numeric event '123'")
	}

	// 3. ServerSideEmit uses serverReservedEvents ("connect", "connection", "new_namespace"), allowing "disconnect"!
	if err := srv.ServerSideEmit("connection"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent for ServerSideEmit('connection'), got %v", err)
	}
	if err := srv.ServerSideEmit("new_namespace"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent for ServerSideEmit('new_namespace'), got %v", err)
	}
	if err := srv.ServerSideEmit("disconnect"); errors.Is(err, ErrReservedEvent) {
		t.Fatalf("ServerSideEmit('disconnect') should be allowed (only connect/connection/new_namespace reserved), got %v", err)
	}
}

func TestP1ServerEmitWithAckParentOperatorAndMemoryAdapterAddAllEmpty(t *testing.T) {
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()

	parent := srv.OfRegexp(regexp.MustCompile(`^/team-\d+$`), func(sock *Socket) {})
	srv.OnConnection(func(sock *Socket) {})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	cRoot, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	cTeam, _ := dialSocketIO(t, ts.URL, "/team-1", `{}`)
	_ = cTeam

	// 1. ParentNamespace.Timeout returns *ParentBroadcastOperator and SocketsJoin/AllSockets work on child namespaces.
	remotes, err := parent.To().AllSockets()
	if err != nil || len(remotes) != 1 {
		t.Fatalf("expected 1 socket across parent children, got %d err=%v", len(remotes), err)
	}
	if err := parent.To().SocketsJoin("all-teams"); err != nil {
		t.Fatalf("parent.To().SocketsJoin failed: %v", err)
	}
	if rooms := srv.Of("/team-1").Adapter().(*MemoryAdapter).Rooms(); len(rooms["all-teams"]) != 1 {
		t.Fatalf("expected child namespace socket in 'all-teams' room, got %#v", rooms)
	}

	// 2. Server.EmitWithAck convenience method works directly without calling .Timeout(...).
	doneCh := make(chan []any, 1)
	go func() {
		resps, err := srv.EmitWithAck(context.Background(), "srv-ask", "hi")
		if err != nil {
			t.Errorf("srv.EmitWithAck failed: %v", err)
		}
		doneCh <- resps
	}()
	_, req := cRoot.readNonPing()
	cRoot.sendText(`43` + extractAckID(string(req)) + `["reply-1"]`)
	select {
	case resps := <-doneCh:
		if len(resps) != 1 || resps[0] != "reply-1" {
			t.Fatalf("expected ['reply-1'] from srv.EmitWithAck, got %#v", resps)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for srv.EmitWithAck")
	}

	// 3. MemoryAdapter.AddAll with empty rooms still registers SID in sids (matching in-memory-adapter.ts:88-90).
	memAd := NewMemoryAdapter(nil)
	if err := memAd.AddAll("sid-empty", nil); err != nil {
		t.Fatal(err)
	}
	memAd.mu.RLock()
	_, registered := memAd.sids["sid-empty"]
	memAd.mu.RUnlock()
	if !registered {
		t.Fatalf("expected 'sid-empty' in adapter sids after AddAll(id, nil)")
	}

	// 4. FetchSocketsContext respects cancelled context.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := srv.FetchSocketsContext(cancelledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from FetchSocketsContext, got %v", err)
	}

	// 5. ClusterEmitter.ServerSideEmit rejects trailing AckFunc, and NewClusterAdapterFactoryWithSessionStore works cleanly.
	bus := NewInMemoryClusterBus()
	em := NewClusterEmitter(bus)
	if err := em.ServerSideEmit("ev", func(args ...any) {}); err == nil {
		t.Fatal("expected error from ClusterEmitter.ServerSideEmit with AckFunc")
	}

	cSrv := NewServer(Config{
		Adapter: NewClusterAdapterFactoryWithSessionStore(bus, ClusterAdapterOptions{
			HeartbeatInterval: 100 * time.Millisecond,
			HeartbeatTimeout:  300 * time.Millisecond,
		}, newTestMemorySessionStore()),
	})
	defer cSrv.Close()
	if _, err := cSrv.FetchSocketsContext(cancelledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from cluster FetchSocketsContext, got %v", err)
	}
	_ = strings.TrimSpace
}
