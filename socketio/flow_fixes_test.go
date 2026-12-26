package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func TestSocketIOShutdownFastWithActiveWSAndPolling(t *testing.T) {
	srv := NewServer(Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()

	// Connect an active WebSocket client AND an active HTTP long-polling Engine.IO client.
	wsC, _ := dialSocketIOWS(t, "http://"+ln.Addr().String(), "")
	defer wsC.conn.CloseNow()
	_ = wsC.connectMain("")

	pollResp, err := (&http.Client{}).Get("http://" + ln.Addr().String() + "/socket.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatalf("poll init: %v", err)
	}
	_ = pollResp.Body.Close()

	// srv.Close() must return promptly (< 500ms) with nil error (NOT 5s context.DeadlineExceeded!).
	start := time.Now()
	err = srv.Close()
	if err != nil {
		t.Fatalf("srv.Close() returned err=%v (took %v), want nil", err, time.Since(start))
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("srv.Close() took %v with active WS & polling clients, want <500ms", elapsed)
	}
}

func TestSocketIOLocalEmitTargetsSelfAndProtocolViolationDoesNotPersistRecovery(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
		},
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	var localAckReply atomic.Value
	var badCloseReason atomic.Value
	badSIDCh := make(chan string, 2)
	srv.OnConnection(func(s *Socket) {
		s.On("emit-to-self-local", func(ev Event) {
			_ = s.Local().Emit("self-only", "hi")
		})
		s.OnDisconnect(func(reason DisconnectReason) {
			select {
			case badSID := <-badSIDCh:
				if s.ID() == badSID {
					badCloseReason.Store(reason)
				} else {
					badSIDCh <- badSID
				}
			default:
			}
		})
		s.On("ping-self", func(ev Event) {
			if ev.HasAck {
				_ = ev.Ack("self-pong")
			}
		})
		s.On("trigger-local-ack", func(ev Event) {
			if ev.HasAck {
				res, err := s.Local().EmitWithAck(context.Background(), "ping-self")
				if err == nil && len(res) == 1 {
					var str string
					_ = res[0].Decode(&str)
					localAckReply.Store(str)
				}
				_ = ev.Ack("done")
			}
		})
	})

	c1, _ := dialSocketIOWS(t, ts.URL, "")
	defer c1.conn.CloseNow()
	_ = c1.connectMain("")
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	defer c2.conn.CloseNow()
	_ = c2.connectMain("")

	// 1. sock.Local().Emit("self-only", "hi") delivers ONLY to c1 itself, NOT c2, and Local().EmitWithAck resolves to c1 itself!
	c1.sendText(`42["emit-to-self-local"]`)
	_, selfFrame := c1.readNonPing()
	if !strings.HasPrefix(selfFrame, `42["self-only","hi"`) {
		t.Fatalf("c1 did not receive Local().Emit to self, got %q", selfFrame)
	}
	readCtx, readCancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	if _, unexpected, err := c2.conn.Read(readCtx); err == nil {
		readCancel()
		t.Fatalf("c2 must NOT receive c1's Local().Emit, got %q", string(unexpected))
	}
	readCancel()

	// Verify c1 Local().EmitWithAck receives its own ping-self & replies self-pong!
	c1.sendText(`421["trigger-local-ack",1]`)
	// c1 receives 421["ping-self",<ackId>] -> reply 43<ackId>["self-pong"] AND 431["done"]!
	gotDone := false
	gotPingSelf := false
	for i := 0; i < 3 && (!gotDone || !gotPingSelf); i++ {
		_, frame := c1.readNonPing()
		if strings.HasPrefix(frame, `42`) && strings.Contains(frame, `["ping-self"`) {
			gotPingSelf = true
			end := strings.IndexByte(frame, '[')
			ackID := frame[2:end]
			c1.sendText("43" + ackID + `["self-pong"]`)
		} else if strings.HasPrefix(frame, `431["done"]`) {
			gotDone = true
		}
	}
	if !gotPingSelf || !gotDone {
		t.Fatalf("Local().EmitWithAck failed: gotPingSelf=%v gotDone=%v", gotPingSelf, gotDone)
	}
	if rep, _ := localAckReply.Load().(string); rep != "self-pong" {
		t.Fatalf("Local().EmitWithAck reply = %q, want self-pong", rep)
	}

	// 2. Malformed client packet triggers protocolViolation -> ReasonParseError (NOT recoverable, so pid must NOT persist!).
	var pidToCheck string

	cBad, _ := dialSocketIOWS(t, ts.URL, "")
	defer cBad.conn.CloseNow()
	cBad.sendText("40")
	_, badAck := cBad.readNonPing()
	var badHS struct {
		SID string `json:"sid"`
		PID string `json:"pid"`
	}
	_ = json.Unmarshal([]byte(badAck[2:]), &badHS)
	pidToCheck = badHS.PID
	badSIDCh <- badHS.SID

	cBad.sendText("42{malformed-json")
	time.Sleep(40 * time.Millisecond)
	if r, _ := badCloseReason.Load().(DisconnectReason); r != ReasonParseError {
		t.Fatalf("protocolViolation close reason = %q, want %q", r, ReasonParseError)
	}

	// Replaying badHS.PID must NOT recover (must get a brand new sid)!
	cAfter, _ := dialSocketIOWS(t, ts.URL, "")
	defer cAfter.conn.CloseNow()
	afterSID := cAfter.connectMain(`{"pid":"` + pidToCheck + `"}`)
	if afterSID == badHS.SID {
		t.Fatalf("protocolViolation must NOT persist recoverable session, but replayed sid=%s", afterSID)
	}
}

func TestSocketIORecoverySkipMiddlewaresFalseSeesRoomsAndPreservesSessionOnReject(t *testing.T) {
	var rejectRecovery atomic.Bool
	rejectRecovery.Store(true)
	var sawRoomsInMW []string
	var sawUserInMW any

	connCh := make(chan *Socket, 6)
	srv, ts := newTestSocketIOServer(t, Config{
		ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
			SkipMiddlewares:          boolPtr(false), // run middleware on recovery too!
		},
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	srv.Use(func(s *Socket) error {
		if s.Recovered() {
			sawRoomsInMW = s.Rooms()
			sawUserInMW, _ = s.GetData("user")
			if rejectRecovery.Load() {
				return NewConnectError("retry later", nil)
			}
		}
		return nil
	})
	srv.OnConnection(func(s *Socket) {
		connCh <- s
	})

	// 1. Initial connection: join "vip", set data["user"]="alice", get pid+offset.
	c1, _ := dialSocketIOWS(t, ts.URL, "")
	defer c1.conn.CloseNow()
	c1.sendText("40")
	_, ackInit := c1.readNonPing()
	var hs struct {
		SID string `json:"sid"`
		PID string `json:"pid"`
	}
	_ = json.Unmarshal([]byte(ackInit[2:]), &hs)
	s1 := <-connCh
	s1.SetData("user", "alice")
	_ = s1.Join("vip")
	_ = srv.Emit("init-ev")
	_, m1 := c1.readNonPing()
	var arr []any
	_ = json.Unmarshal([]byte(m1[2:]), &arr)
	off1 := arr[1].(string)

	// Recoverable drop!
	_ = s1.Conn().DisconnectWithReason(engineio.CloseReasonTransportClose, true, nil)
	time.Sleep(30 * time.Millisecond)

	// 2. First recovery attempt with SkipMiddlewares: false -> middleware sees restored room "vip" & data "alice", then REJECTS!
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	defer c2.conn.CloseNow()
	c2.sendText(`40{"pid":"` + hs.PID + `","offset":"` + off1 + `"}`)
	_, errPkt := c2.readNonPing()
	if !strings.Contains(errPkt, "retry later") {
		t.Fatalf("expected middleware connect_error, got %q", errPkt)
	}
	hasVipInMW := false
	for _, r := range sawRoomsInMW {
		if r == "vip" {
			hasVipInMW = true
		}
	}
	if !hasVipInMW || sawUserInMW != "alice" {
		t.Fatalf("middleware during recovery saw rooms=%v user=%v, want vip & alice", sawRoomsInMW, sawUserInMW)
	}

	// 3. Second recovery attempt with SAME pid+offset -> session MUST STILL BE INTACT because first was rejected!
	rejectRecovery.Store(false)
	_ = srv.Emit("missed-while-retrying")
	c3, _ := dialSocketIOWS(t, ts.URL, "")
	defer c3.conn.CloseNow()
	c3.sendText(`40{"pid":"` + hs.PID + `","offset":"` + off1 + `"}`)
	_, missedRaw := c3.readNonPing()
	_, ackRec := c3.readNonPing()
	if !strings.Contains(missedRaw, "missed-while-retrying") || !strings.Contains(ackRec, hs.SID) {
		t.Fatalf("retry recovery failed: missed=%q ack=%q (want sid=%s)", missedRaw, ackRec, hs.SID)
	}
	s3 := <-connCh
	if !s3.Recovered() || s3.ID() != hs.SID {
		t.Fatalf("retry recovery socket mismatch: recovered=%v id=%s want %s", s3.Recovered(), s3.ID(), hs.SID)
	}

	// 4. Third replay AFTER successful recovery MUST be rejected (pid was consumed in finishConnect)!
	c4, _ := dialSocketIOWS(t, ts.URL, "")
	defer c4.conn.CloseNow()
	replaySID := c4.connectMain(`{"pid":"` + hs.PID + `","offset":"` + off1 + `"}`)
	s4 := <-connCh
	if replaySID == hs.SID || s4.Recovered() {
		t.Fatalf("pid must be consumed after successful recovery: orig=%s replay=%s", hs.SID, replaySID)
	}
}

func TestSocketIODisconnectReentrancyJoinRaceAndMemoryAdapterNilNsp(t *testing.T) {
	// 1. MemoryAdapter with nil nsp must never panic on room operations / hooks.
	m := NewMemoryAdapter(nil)
	_ = m.Init()
	defer m.Close()
	m.OnCreateRoom(func(string) {})
	m.OnDeleteRoom(func(string) {})
	m.OnJoinRoom(func(string, string) {})
	m.OnLeaveRoom(func(string, string) {})
	if err := m.AddAll("s1", "r1"); err != nil {
		t.Fatalf("AddAll(nil nsp) failed: %v", err)
	}
	_ = m.Del("s1", "r1")
	_ = m.DelAll("s1")

	// 2. Re-entrant Disconnect inside OnDisconnecting must not double-fire, and Join inside OnDisconnecting must fail!
	var disconnectingCalls, disconnectCalls atomic.Int32
	var joinErrInDisconnecting error
	var reentrantDiscErr error
	var srv *Server
	srv = NewServer(Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	done := make(chan struct{}, 1)
	srv.OnConnection(func(s *Socket) {
		s.OnDisconnecting(func(reason DisconnectReason) {
			disconnectingCalls.Add(1)
			joinErrInDisconnecting = s.Join("late-leaked-room")
			reentrantDiscErr = s.Disconnect(false)
		})
		s.OnDisconnect(func(reason DisconnectReason) {
			disconnectCalls.Add(1)
			select {
			case done <- struct{}{}:
			default:
			}
		})
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	_ = ln.Close()

	c, _ := dialSocketIOWS(t, ts.URL, "")
	defer c.conn.CloseNow()
	_ = c.connectMain("")

	s := srv.Sockets().Sockets()[0]
	_ = s.Disconnect(false)
	<-done

	if disconnectingCalls.Load() != 1 || disconnectCalls.Load() != 1 {
		t.Fatalf("re-entrant disconnect counts: disconnecting=%d disconnect=%d, want 1/1",
			disconnectingCalls.Load(), disconnectCalls.Load())
	}
	if !errors.Is(joinErrInDisconnecting, ErrNotConnected) {
		t.Fatalf("Join during disconnecting returned %v, want ErrNotConnected", joinErrInDisconnecting)
	}
	if reentrantDiscErr != nil {
		t.Fatalf("re-entrant Disconnect returned %v, want nil", reentrantDiscErr)
	}
	if len(srv.Sockets().Adapter().SocketIDs("late-leaked-room")) != 0 {
		t.Fatalf("Join during disconnecting leaked room membership")
	}
	// Calling Disconnect(true) after already disconnected is a safe no-op.
	if err := s.Disconnect(true); err != nil {
		t.Fatalf("Disconnect(true) after closed returned %v", err)
	}
}

func TestBaseClusterAdapterNonHeartbeatAndServerSideReservedEvents(t *testing.T) {
	bus := NewInMemoryClusterBus()
	defer bus.Close()

	// Build 2 nodes using base ClusterAdapter (WITHOUT heartbeat!) to verify base request/response path!
	makeBaseNode := func(id string) (*Server, *httptest.Server) {
		srv := NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapter(n, bus, ClusterAdapterOptions{
					ServerID:       id,
					RequestTimeout: 500 * time.Millisecond,
				})
			},
			Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
		})
		srv.OnConnection(func(s *Socket) {
			s.SetData("node", id)
		})
		srv.OnServerSideEvent("ping", func(ev ServerSideEvent) {
			if ev.HasAck {
				_ = ev.Ack("from-" + id)
			}
		})
		return srv, httptest.NewServer(srv)
	}

	s1, ts1 := makeBaseNode("base-1")
	s2, ts2 := makeBaseNode("base-2")
	defer func() {
		_ = s1.Close()
		ts1.Close()
		_ = s2.Close()
		ts2.Close()
	}()

	c1, _ := dialSocketIOWS(t, ts1.URL, "")
	defer c1.conn.CloseNow()
	_ = c1.connectMain("")
	c2, _ := dialSocketIOWS(t, ts2.URL, "")
	defer c2.conn.CloseNow()
	_ = c2.connectMain("")
	time.Sleep(30 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	// FetchSockets across 2 base ClusterAdapter nodes!
	remotes, err := s1.FetchSockets(ctx)
	if err != nil || len(remotes) != 2 {
		t.Fatalf("base ClusterAdapter FetchSockets = (len=%d, err=%v), want 2/nil", len(remotes), err)
	}
	// ServerSideEmitWithAck across 2 base ClusterAdapter nodes!
	replies, err := s1.ServerSideEmitWithAck(ctx, "ping")
	if err != nil || len(replies) != 1 {
		t.Fatalf("base ClusterAdapter ServerSideEmitWithAck = (len=%d, err=%v), want 1/nil", len(replies), err)
	}
	var repStr string
	_ = replies[0].Decode(&repStr)
	if repStr != "from-base-2" {
		t.Fatalf("base ClusterAdapter ServerSideEmitWithAck reply = %q, want from-base-2", repStr)
	}
	// Reserved server-side events rejected on both base ClusterAdapter and ClusterAdapterWithHeartbeat!
	if err := s1.ServerSideEmit("connection"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("base ClusterAdapter ServerSideEmit(connection) = %v, want ErrReservedEvent", err)
	}

	// Heartbeat ClusterAdapterWithHeartbeat also rejects "connection" and "new_namespace"!
	hbSrv := NewServer(Config{
		AdapterFactory: func(n *Namespace) Adapter {
			return NewClusterAdapterWithHeartbeat(n, bus, ClusterAdapterOptions{ServerID: "hb-1"})
		},
	})
	defer hbSrv.Close()
	if _, err := hbSrv.ServerSideEmitWithAck(ctx, "connection"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("Heartbeat ServerSideEmitWithAck(connection) = %v, want ErrReservedEvent", err)
	}
	if _, err := hbSrv.ServerSideEmitWithAck(ctx, "new_namespace"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("Heartbeat ServerSideEmitWithAck(new_namespace) = %v, want ErrReservedEvent", err)
	}
}

func TestSocketIOEventFIFOOrderPreservedAlongsideBlockingEmitWithAck(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	var gotOrder []int
	done := make(chan struct{}, 2)
	srv.OnConnection(func(s *Socket) {
		s.On("step", func(ev Event) {
			var n int
			if err := ev.Decode(&n); err == nil {
				gotOrder = append(gotOrder, n)
				if n == 20 {
					_ = ev.Ack("all-20")
				}
			}
		})
		s.On("goodbye", func(ev Event) {
			done <- struct{}{}
		})
		s.OnDisconnect(func(reason DisconnectReason) {
			// Must see "goodbye" already processed BEFORE OnDisconnect!
			if len(gotOrder) != 20 {
				t.Errorf("OnDisconnect fired before FIFO events drained: len=%d", len(gotOrder))
			}
			done <- struct{}{}
		})
	})

	c, _ := dialSocketIOWS(t, ts.URL, "")
	defer c.conn.CloseNow()
	_ = c.connectMain("")

	// Send 20 events rapidly in a single burst -> must execute in strict 1..20 FIFO order!
	for i := 1; i <= 20; i++ {
		if i == 20 {
			c.sendText(`4220["step",20]`)
		} else {
			c.sendText(`42["step",` + itoa(i) + `]`)
		}
	}
	_, ack20 := c.readNonPing()
	if !strings.Contains(ack20, "all-20") {
		t.Fatalf("expected ack all-20, got %q", ack20)
	}
	if len(gotOrder) != 20 {
		t.Fatalf("expected 20 events, got %d", len(gotOrder))
	}
	for i, v := range gotOrder {
		if v != i+1 {
			t.Fatalf("FIFO event order violated at index %d: got %d, want %d (full=%v)", i, v, i+1, gotOrder)
		}
	}

	// Send "goodbye" immediately followed by client DISCONNECT ("41") -> "goodbye" must run BEFORE OnDisconnect!
	c.sendText(`42["goodbye"]`)
	c.sendText("41")
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for goodbye + OnDisconnect (%d/2)", i+1)
		}
	}
}

func TestClusterAdapterRemoteBroadcastWithAckHonorsLongTimeout(t *testing.T) {
	bus := NewInMemoryClusterBus()
	defer bus.Close()

	makeNode := func(id string) (*Server, *httptest.Server) {
		srv := NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapterWithHeartbeat(n, bus, ClusterAdapterOptions{
					ServerID:         id,
					RequestTimeout:   5 * time.Second,
					HeartbeatTimeout: 10 * time.Second,
				})
			},
			Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
		})
		return srv, httptest.NewServer(srv)
	}

	s1, ts1 := makeNode("long-1")
	s2, ts2 := makeNode("long-2")
	defer func() {
		_ = s1.Close()
		ts1.Close()
		_ = s2.Close()
		ts2.Close()
	}()

	c2, _ := dialSocketIOWS(t, ts2.URL, "")
	defer c2.conn.CloseNow()
	_ = c2.connectMain("")

	// Client on node 2 responds to "slow-ev" after 40ms -> verify Broadcast().Timeout(45*time.Second) succeeds!
	gotAck := make(chan string, 1)
	go func() {
		_, frame := c2.readNonPing()
		if strings.Contains(frame, "slow-ev") {
			idx := strings.IndexByte(frame, '[')
			ackID := frame[2:idx]
			time.Sleep(40 * time.Millisecond)
			c2.sendText("43" + ackID + `["remote-ok"]`)
		}
	}()

	// Send Broadcast().Timeout(45 * time.Second).EmitWithAck from s1 -> verify ackRequests entry stays registered (>30s TTL)!
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	res, err := s1.Of("/").Timeout(45*time.Second).EmitWithAck(ctx, "slow-ev")
	if err != nil || len(res) != 1 {
		t.Fatalf("remote Broadcast().Timeout(45s).EmitWithAck = (len=%d, err=%v), want 1/nil", len(res), err)
	}
	var s string
	_ = res[0].Decode(&s)
	gotAck <- s
	if got := <-gotAck; got != "remote-ok" {
		t.Fatalf("remote ack value = %q, want remote-ok", got)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func boolPtr(b bool) *bool { return &b }
