package socketio

import (
	"context"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

type spyClusterBus struct {
	inner *InMemoryClusterBus

	mu                 sync.Mutex
	heartbeatByUID     map[string]int
	initHeartbeatCount int
	broadcastCount     int
}

func newSpyClusterBus() *spyClusterBus {
	return &spyClusterBus{
		inner:          NewInMemoryClusterBus(),
		heartbeatByUID: make(map[string]int),
	}
}

func (s *spyClusterBus) Publish(ctx context.Context, msg ClusterMessage) (string, error) {
	s.mu.Lock()
	switch msg.Type {
	case MsgHeartbeat:
		s.heartbeatByUID[msg.UID]++
	case MsgInitialHeartbeat:
		s.initHeartbeatCount++
	case MsgBroadcast:
		s.broadcastCount++
	}
	s.mu.Unlock()
	return s.inner.Publish(ctx, msg)
}

func (s *spyClusterBus) PublishResponse(ctx context.Context, requesterUID string, resp ClusterResponse) error {
	return s.inner.PublishResponse(ctx, requesterUID, resp)
}

func (s *spyClusterBus) Subscribe(ctx context.Context, uid string, nsp string, onMessage func(msg ClusterMessage), onResponse func(resp ClusterResponse)) error {
	return s.inner.Subscribe(ctx, uid, nsp, onMessage, onResponse)
}

func (s *spyClusterBus) Unsubscribe(ctx context.Context, uid string, nsp string) error {
	return s.inner.Unsubscribe(ctx, uid, nsp)
}

func (s *spyClusterBus) Close() error { return s.inner.Close() }

func (s *spyClusterBus) hbCount(uid string) int {
	s.mu.Lock()
	n := s.heartbeatByUID[uid]
	s.mu.Unlock()
	return n
}

func (s *spyClusterBus) counts() (initHB, bcast int) {
	s.mu.Lock()
	initHB = s.initHeartbeatCount
	bcast = s.broadcastCount
	s.mu.Unlock()
	return
}

func TestClusterAdapterIdleDeferredHeartbeatAndInitialHeartbeatReply(t *testing.T) {
	bus := newSpyClusterBus()
	defer bus.Close()

	makeNode := func(id string) *Server {
		srv := NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapterWithHeartbeat(n, bus, ClusterAdapterOptions{
					ServerID:          id,
					HeartbeatInterval: 120 * time.Millisecond,
					HeartbeatTimeout:  500 * time.Millisecond,
				})
			},
			Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
		})
		_ = srv.Of("/")
		return srv
	}

	s1 := makeNode("hb-1")
	s2 := makeNode("hb-2")
	defer func() {
		_ = s1.Close()
		_ = s2.Close()
	}()

	// 1. Init() publishes INITIAL_HEARTBEAT and peer replies with HEARTBEAT -> both discover each other!
	a1 := s1.Of("/").Adapter().(*ClusterAdapterWithHeartbeat)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && a1.ServerCount() < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	if a1.ServerCount() != 2 {
		t.Fatalf("expected 2 peers discovered via INITIAL_HEARTBEAT/HEARTBEAT, got %d", a1.ServerCount())
	}
	initHB, _ := bus.counts()
	if initHB < 2 {
		t.Fatalf("expected >= 2 INITIAL_HEARTBEAT messages on Init, got %d", initHB)
	}

	// Wait for initial handshake reply to settle, then record hb-1's baseline heartbeat count.
	time.Sleep(25 * time.Millisecond)
	hb1Before := bus.hbCount("hb-1")

	// 2. hb-1 continuously broadcasts every 30ms for 250ms (> 2x HeartbeatInterval=120ms):
	//    Official scheduleHeartbeat() refreshes hb-1's idle timer on every DoPublish -> hb-1 sends ZERO idle HEARTBEATs!
	for i := 0; i < 8; i++ {
		_ = s1.Emit("tick", i)
		time.Sleep(30 * time.Millisecond)
	}
	hb1AfterTraffic := bus.hbCount("hb-1")
	_, bcasts := bus.counts()
	if bcasts < 8 {
		t.Fatalf("expected >= 8 broadcast publishes, got %d", bcasts)
	}
	if hb1AfterTraffic != hb1Before {
		t.Fatalf("expected ZERO idle HEARTBEAT publishes from hb-1 during active cluster traffic (before=%d after=%d), official idle-deferred heartbeat violated",
			hb1Before, hb1AfterTraffic)
	}

	// 3. hb-1 stops publishing and goes idle -> after HeartbeatInterval (~120ms), hb-1's idle HEARTBEAT fires automatically!
	deadline = time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(deadline) {
		if bus.hbCount("hb-1") > hb1AfterTraffic {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	hb1AfterIdle := bus.hbCount("hb-1")
	if hb1AfterIdle <= hb1AfterTraffic {
		t.Fatalf("expected idle HEARTBEAT from hb-1 after cluster went idle (baseline=%d now=%d)", hb1AfterTraffic, hb1AfterIdle)
	}
}

func TestOfficialListenerRemovalAlignment(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	// 1. Server.OnNewNamespace / Server.OffNewNamespace(fn) (official server.off("new_namespace", fn)).
	var nsA, nsB atomic.Int32
	fnNewA := func(*Namespace) { nsA.Add(1) }
	fnNewB := func(*Namespace) { nsB.Add(1) }
	srv.OnNewNamespace(fnNewA)
	srv.OnNewNamespace(fnNewB)
	srv.OffNewNamespace(fnNewA) // remove ONLY fnNewA!

	// 2. Namespace.OnConnection / Namespace.OffConnection(fn) (official nsp.off("connection", fn)).
	var connA, connB atomic.Int32
	fnConnA := func(*Socket) { connA.Add(1) }
	fnConnB := func(*Socket) { connB.Add(1) }
	srv.OnConnection(fnConnA)
	srv.OnConnection(fnConnB)
	srv.OffConnection(fnConnA) // remove ONLY fnConnA!

	// 3. ParentNamespace.OnConnection / ParentNamespace.OffConnection(fn).
	var pConnA, pConnB atomic.Int32
	pConnFnA := func(*Socket) { pConnA.Add(1) }
	pConnFnB := func(*Socket) { pConnB.Add(1) }
	parent := srv.OfRegExp(regexp.MustCompile(`^/dyn/[^/]+$`), pConnFnA, pConnFnB)
	parent.OffConnection(pConnFnA) // remove ONLY pConnFnA!

	// 4. Socket.Off(event, fn), OffAny(fn), OffAnyOutgoing(fn) (official StrictEventEmitter.off & socket.ts).
	var evA, evB atomic.Int32
	var anyA, anyB atomic.Int32
	var outA, outB atomic.Int32
	fnEvA := func(Event) { evA.Add(1) }
	fnEvB := func(Event) { evB.Add(1) }
	fnAnyA := func(Event) { anyA.Add(1) }
	fnAnyB := func(Event) { anyB.Add(1) }
	fnOutA := func(string, []any) { outA.Add(1) }
	fnOutB := func(string, []any) { outB.Add(1) }

	sockReady := make(chan struct{}, 1)
	var connectedSock *Socket
	srv.Of("/").OnConnection(func(s *Socket) {
		connectedSock = s
		s.On("ping", fnEvA)
		s.On("ping", fnEvB)
		s.Off("ping", fnEvA) // remove ONLY fnEvA!
		s.OnAny(fnAnyA)
		s.OnAny(fnAnyB)
		s.OffAny(fnAnyA) // remove ONLY fnAnyA!
		s.OnAnyOutgoing(fnOutA)
		s.OnAnyOutgoing(fnOutB)
		s.OffAnyOutgoing(fnOutA) // remove ONLY fnOutA!
		sockReady <- struct{}{}
	})

	// Connect to "/" and "/dyn/1".
	c1, _ := dialSocketIOWS(t, ts.URL, "")
	defer c1.conn.CloseNow()
	_ = c1.connectMain("")
	<-sockReady

	c2, _ := dialSocketIOWS(t, ts.URL, "")
	defer c2.conn.CloseNow()
	c2.sendText("40/dyn/1")
	_, r2 := c2.readNonPing()
	if len(r2) < 7 || r2[:7] != "40/dyn/" {
		t.Fatalf("connect /dyn/1 failed: %q", r2)
	}

	// Trigger event + outgoing emit on connectedSock!
	c1.sendText(`42["ping"]`)
	_ = connectedSock.Emit("reply", "ok")
	_, frame := c1.readNonPing()
	if !strings.Contains(frame, `"reply"`) {
		t.Fatalf("expected reply event on c1, got %q", frame)
	}

	time.Sleep(25 * time.Millisecond)

	if nsA.Load() != 0 || nsB.Load() != 1 {
		t.Fatalf("OffNewNamespace(fnA): nsA=%d nsB=%d, want 0/1", nsA.Load(), nsB.Load())
	}
	if connA.Load() != 0 || connB.Load() != 1 {
		t.Fatalf("OffConnection(fnA): connA=%d connB=%d, want 0/1", connA.Load(), connB.Load())
	}
	if pConnA.Load() != 0 || pConnB.Load() != 1 {
		t.Fatalf("ParentNamespace.OffConnection(fnA): pConnA=%d pConnB=%d, want 0/1", pConnA.Load(), pConnB.Load())
	}
	if evA.Load() != 0 || evB.Load() != 1 {
		t.Fatalf("Socket.Off(ev, fnA): evA=%d evB=%d, want 0/1", evA.Load(), evB.Load())
	}
	if anyA.Load() != 0 || anyB.Load() != 1 {
		t.Fatalf("Socket.OffAny(fnA): anyA=%d anyB=%d, want 0/1", anyA.Load(), anyB.Load())
	}
	if outA.Load() != 0 || outB.Load() != 1 {
		t.Fatalf("Socket.OffAnyOutgoing(fnA): outA=%d outB=%d, want 0/1", outA.Load(), outB.Load())
	}

	// Clear-all forms remain fully backward-compatible!
	connectedSock.Off("ping")
	connectedSock.OffAny()
	connectedSock.OffAnyOutgoing()
	srv.OffConnection()
	srv.OffNewNamespace()
	c1.sendText(`42["ping"]`)
	_ = connectedSock.Emit("reply2")
	_, _ = c1.readNonPing()
	time.Sleep(20 * time.Millisecond)
	if evB.Load() != 1 || anyB.Load() != 1 || outB.Load() != 1 {
		t.Fatalf("clear-all Off* failed: evB=%d anyB=%d outB=%d, want 1/1/1", evB.Load(), anyB.Load(), outB.Load())
	}
}

func TestFetchSocketsLocalLiveSocketVsRemotePeer(t *testing.T) {
	// 1. Single server: FetchSockets returns live local *Socket (IsLocal()==true, LocalSocket()==sock, live Rooms/Data)!
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	sockCh := make(chan *Socket, 1)
	srv.OnConnection(func(s *Socket) {
		s.SetData("role", "user")
		_ = s.Join("r1")
		sockCh <- s
	})

	c1, _ := dialSocketIOWS(t, ts.URL, "")
	defer c1.conn.CloseNow()
	_ = c1.connectMain("")
	liveSock := <-sockCh

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	remotes, err := srv.FetchSockets(ctx)
	if err != nil || len(remotes) != 1 {
		t.Fatalf("FetchSockets = (len=%d, err=%v), want 1/nil", len(remotes), err)
	}
	rs := remotes[0]
	if !rs.IsLocal() || rs.LocalSocket() != liveSock {
		t.Fatalf("expected IsLocal()==true and LocalSocket()==liveSock, got (%v, %v)", rs.IsLocal(), rs.LocalSocket())
	}
	// Mutate liveSock AFTER FetchSockets -> rs.Data() and rs.Rooms() MUST reflect live state (not stale snapshot)!
	liveSock.SetData("role", "admin")
	_ = liveSock.Join("r2")
	if rs.Data()["role"] != "admin" {
		t.Fatalf("local RemoteSocket.Data() must reflect live socket mutations, got %v", rs.Data())
	}
	foundR2 := false
	for _, r := range rs.Rooms() {
		if r == "r2" {
			foundR2 = true
		}
	}
	if !foundR2 {
		t.Fatalf("local RemoteSocket.Rooms() must reflect live room join, got %v", rs.Rooms())
	}
	// Targeted Join/EmitWithAck directly through local RemoteSocket acts on liveSock!
	_ = rs.Join("r-via-rs")
	if len(liveSock.Rooms()) != len(rs.Rooms()) {
		t.Fatalf("Join via local RemoteSocket did not mutate liveSock rooms")
	}

	// 2. 2-node cluster: node 1 sees its own socket as IsLocal()==true and node 2's socket as IsLocal()==false!
	bus := NewInMemoryClusterBus()
	defer bus.Close()
	makeClusterNode := func(id string) (*Server, *httptest.Server, chan *Socket) {
		ch := make(chan *Socket, 2)
		s := NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapterWithHeartbeat(n, bus, ClusterAdapterOptions{
					ServerID:          id,
					HeartbeatInterval: 5 * time.Second,
					HeartbeatTimeout:  10 * time.Second,
				})
			},
			Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
		})
		s.OnConnection(func(sk *Socket) { ch <- sk })
		return s, httptest.NewServer(s), ch
	}
	s1, ts1, ch1 := makeClusterNode("fs-1")
	s2, ts2, ch2 := makeClusterNode("fs-2")
	defer func() {
		_ = s1.Close()
		ts1.Close()
		_ = s2.Close()
		ts2.Close()
	}()

	ca, _ := dialSocketIOWS(t, ts1.URL, "")
	defer ca.conn.CloseNow()
	_ = ca.connectMain("")
	localS1 := <-ch1

	cb, _ := dialSocketIOWS(t, ts2.URL, "")
	defer cb.conn.CloseNow()
	_ = cb.connectMain("")
	remoteS2 := <-ch2

	// Wait for peer discovery
	a1 := s1.Of("/").Adapter().(*ClusterAdapterWithHeartbeat)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && a1.ServerCount() < 2 {
		time.Sleep(10 * time.Millisecond)
	}

	all, err := s1.FetchSockets(ctx)
	if err != nil || len(all) != 2 {
		t.Fatalf("cluster FetchSockets = (len=%d, err=%v), want 2/nil", len(all), err)
	}
	var foundLocal, foundRemote bool
	for _, r := range all {
		switch r.ID() {
		case localS1.ID():
			if !r.IsLocal() || r.LocalSocket() != localS1 {
				t.Fatalf("local node socket mismatch: isLocal=%v localSock=%v", r.IsLocal(), r.LocalSocket())
			}
			foundLocal = true
		case remoteS2.ID():
			if r.IsLocal() || r.LocalSocket() != nil {
				t.Fatalf("remote node socket mismatch: isLocal=%v localSock=%v", r.IsLocal(), r.LocalSocket())
			}
			foundRemote = true
		}
	}
	if !foundLocal || !foundRemote {
		t.Fatalf("expected both local and remote sockets, foundLocal=%v foundRemote=%v", foundLocal, foundRemote)
	}
}
