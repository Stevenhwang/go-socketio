package socketio

import (
	"context"
	"errors"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func TestP0EventFIFOOrderAndOnConnectionEmitWithAckNoDeadlock(t *testing.T) {
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()

	welcomeAckRes := make(chan any, 1)
	seqGot := make(chan []int, 1)
	var gotSeq []int

	srv.OnConnection(func(sock *Socket) {
		// Synchronous EmitWithAck inside OnConnection MUST NOT deadlock dispatchLoop!
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			v, err := sock.EmitWithAck(ctx, "welcome", "hello")
			if err != nil {
				welcomeAckRes <- err
				return
			}
			welcomeAckRes <- v
		}()

		sock.On("seq", func(args []any, ack AckFunc) {
			n := int(args[0].(float64))
			gotSeq = append(gotSeq, n)
		})
		sock.OnDisconnect = func(reason DisconnectReason, _ any) {
			seqGot <- append([]int(nil), gotSeq...)
		}
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	// Read welcome EmitWithAck request and reply.
	_, req := c.readNonPing()
	if !strings.HasPrefix(string(req), `42`) || !strings.Contains(string(req), `"welcome"`) {
		t.Fatalf("expected welcome EmitWithAck packet, got %q", string(req))
	}
	c.sendText(`43` + extractAckID(string(req)) + `["ack-ok"]`)

	select {
	case v := <-welcomeAckRes:
		if v != "ack-ok" {
			t.Fatalf("expected welcome ack 'ack-ok', got %#v", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnection EmitWithAck deadlocked or timed out")
	}

	// Send 20 sequential events followed immediately by DISCONNECT ("41").
	// All 20 events MUST arrive in strict 0..19 order BEFORE OnDisconnect runs!
	for i := 0; i < 20; i++ {
		c.sendText(`42["seq",` + strconv.Itoa(i) + `]`)
	}
	c.sendText("41")

	select {
	case got := <-seqGot:
		if len(got) != 20 {
			t.Fatalf("expected 20 events before disconnect, got %d (%v)", len(got), got)
		}
		for i := 0; i < 20; i++ {
			if got[i] != i {
				t.Fatalf("FIFO event order violated at %d: got %v", i, got)
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for disconnect after 20 sequential events")
	}
}

func TestP0SocketReservedEventsAndEmitWithAckLeakAndRace(t *testing.T) {
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()

	var mwErrMu sync.Mutex
	var mwErrArgs []any
	var onErrCalled atomic.Int32
	var onErrEvtCount atomic.Int32
	discEvtCh := make(chan []any, 1)
	disconnectingCh := make(chan []any, 1)

	srv.OnConnection(func(sock *Socket) {
		sock.OnError = func(err error) {
			onErrCalled.Add(1)
		}
		sock.On("error", func(args []any, ack AckFunc) {
			mwErrMu.Lock()
			mwErrArgs = append([]any(nil), args...)
			mwErrMu.Unlock()
			onErrEvtCount.Add(1)
		})
		sock.Use(func(event string, args []any, next func(err error)) {
			if event == "blocked" {
				next(errors.New("forbidden-event"))
				return
			}
			next(nil)
		})
		sock.On("disconnect", func(args []any, ack AckFunc) {
			discEvtCh <- args
		})
		sock.On("disconnecting", func(args []any, ack AckFunc) {
			disconnectingCh <- args
		})
		sock.On("trigger-ack", func(args []any, ack AckFunc) {
			_ = sock.Emit("ack-req")
		})
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)

	// 1. Blocked event triggers fireError -> sock.On("error") receives args[0] as error (NOT nil!).
	c.sendText(`42["blocked"]`)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && onErrEvtCount.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	mwErrMu.Lock()
	gotArgs1 := append([]any(nil), mwErrArgs...)
	mwErrMu.Unlock()
	if onErrCalled.Load() != 1 || onErrEvtCount.Load() != 1 || len(gotArgs1) != 1 {
		t.Fatalf("expected OnError=1 and On('error')=1 with 1 arg, got onErr=%d evtCount=%d args=%#v",
			onErrCalled.Load(), onErrEvtCount.Load(), gotArgs1)
	}
	if err, ok := gotArgs1[0].(error); !ok || err.Error() != "forbidden-event" {
		t.Fatalf("expected forbidden-event error in args[0], got %#v", gotArgs1[0])
	}

	// 2. Client emitting "error" must NOT spoof OnError, and must invoke On("error") ONCE with "from-client".
	c.sendText(`42["error","from-client"]`)
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && onErrEvtCount.Load() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	mwErrMu.Lock()
	gotArgs2 := append([]any(nil), mwErrArgs...)
	mwErrMu.Unlock()
	if onErrCalled.Load() != 1 {
		t.Fatalf("client emit('error') must not invoke OnError, got count=%d", onErrCalled.Load())
	}
	if onErrEvtCount.Load() != 2 || len(gotArgs2) != 1 || gotArgs2[0] != "from-client" {
		t.Fatalf("expected On('error') once with 'from-client', got count=%d args=%#v", onErrEvtCount.Load(), gotArgs2)
	}

	// 3. Repeated EmitWithAck calls must NOT leak s.ackAborts, and EmitWithAck after Disconnect must fail without sending packet.
	socks := srv.Sockets().allSockets()
	if len(socks) != 1 {
		t.Fatalf("expected 1 socket, got %d", len(socks))
	}
	s := socks[0]
	for i := 0; i < 10; i++ {
		go func() {
			_, req := c.readNonPing()
			c.sendText(`43` + extractAckID(string(req)) + `["ok"]`)
		}()
		v, err := s.EmitWithAck(context.Background(), "ping", i)
		if err != nil || v != "ok" {
			t.Fatalf("EmitWithAck[%d] failed: v=%#v err=%v", i, v, err)
		}
	}
	s.mu.Lock()
	leakedAborts := len(s.ackAborts)
	s.mu.Unlock()
	if leakedAborts != 0 {
		t.Fatalf("expected 0 leaked ackAborts after 10 EmitWithAck calls, got %d", leakedAborts)
	}

	// Disconnect and verify disconnecting/disconnect events have proper args.
	c.sendText("41")
	select {
	case args := <-disconnectingCh:
		if len(args) == 0 || args[0] != ReasonClientNamespaceDisconnect {
			t.Fatalf("unexpected disconnecting args: %#v", args)
		}
	case <-time.After(time.Second):
		t.Fatal("On('disconnecting') did not fire")
	}
	select {
	case args := <-discEvtCh:
		if len(args) == 0 || args[0] != ReasonClientNamespaceDisconnect {
			t.Fatalf("unexpected disconnect args: %#v", args)
		}
	case <-time.After(time.Second):
		t.Fatal("On('disconnect') did not fire")
	}

	// EmitWithAck on already-disconnected socket must fail without sending a packet.
	if _, err := s.EmitWithAck(context.Background(), "after-disc"); err == nil {
		t.Fatal("expected error calling EmitWithAck on disconnected socket")
	}
}

func TestP0BroadcastOperatorEmitWithAckIDZeroAndClusterCleanup(t *testing.T) {
	// 1. MemoryAdapter: ack ID 0 timeout must delete s.acks[0].
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()

	connected := make(chan *Socket, 1)
	srv.OnConnection(func(s *Socket) { connected <- s })
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c1, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	_ = c1
	s1 := <-connected

	_, err := srv.Timeout(40 * time.Millisecond).EmitWithAck(context.Background(), "never-reply")
	if !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("expected ErrAckTimeout, got %v", err)
	}
	s1.mu.Lock()
	leakedMem := len(s1.acks)
	s1.mu.Unlock()
	if leakedMem != 0 {
		t.Fatalf("expected ack ID 0 to be cleaned up on MemoryAdapter timeout, still have %d acks", leakedMem)
	}

	// 2. ClusterAdapterWithHeartbeat: ack ID 0 timeout must also clean up local s.acks, and FetchSockets must bind localSock!
	bus := NewInMemoryClusterBus()
	srvA, tsA := startClusterServer(t, bus, Config{})
	connectedA := make(chan *Socket, 1)
	srvA.OnConnection(func(s *Socket) {
		_ = s.Join("r1")
		connectedA <- s
	})
	cA, _ := dialSocketIO(t, tsA.URL, "/", `{}`)
	_ = cA
	sa := <-connectedA

	_, err = srvA.Timeout(40 * time.Millisecond).To("r1").EmitWithAck(context.Background(), "cluster-timeout-no-reply")
	if !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("expected ErrAckTimeout on cluster, got %v", err)
	}
	sa.mu.Lock()
	leakedCluster := len(sa.acks)
	sa.mu.Unlock()
	if leakedCluster != 0 {
		t.Fatalf("expected ack ID 0 to be cleaned up on ClusterAdapterWithHeartbeat timeout, still have %d acks", leakedCluster)
	}

	// FetchSockets on ClusterAdapterWithHeartbeat must attach live local *Socket reference!
	remotes, err := srvA.To("r1").FetchSockets()
	if err != nil || len(remotes) != 1 {
		t.Fatalf("expected 1 remote socket, got %d err=%v", len(remotes), err)
	}
	if remotes[0].local == nil {
		t.Fatal("expected FetchSockets on ClusterAdapterWithHeartbeat to bind local *Socket")
	}
}

func TestP0DynamicNamespaceConcurrentCreateAndParentSendAndSetAdapter(t *testing.T) {
	srv := NewServer(Config{
		PingInterval:                2 * time.Second,
		PingTimeout:                 2 * time.Second,
		CleanupEmptyChildNamespaces: false,
	})
	defer srv.Close()

	var newNspCount atomic.Int32
	srv.OnNewNamespace(func(nsp *Namespace) {
		if nsp.Name() == "/room-7" {
			newNspCount.Add(1)
		}
	})

	parent := srv.OfRegexp(regexp.MustCompile(`^/room-\d+$`), func(sock *Socket) {})
	_ = parent

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 10 concurrent clients connecting to the same dynamic namespace + concurrent Of("/room-7").
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, resp := dialSocketIO(t, ts.URL, "/room-7", `{}`)
			if !strings.HasPrefix(resp, `40/room-7,{"sid":"`) {
				t.Errorf("unexpected connect resp: %q", resp)
			}
			_ = c
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = srv.Of("/room-7")
	}()
	wg.Wait()

	if got := newNspCount.Load(); got != 1 {
		t.Fatalf("expected exactly 1 dynamic child namespace creation under concurrency, got %d", got)
	}

	// ParentNamespace.Send() must deliver "message" to child namespace clients (Go embedding fix).
	sent := make(chan string, 1)
	cExtra, _ := dialSocketIO(t, ts.URL, "/room-99", `{}`)
	parent2 := srv.OfRegexp(regexp.MustCompile(`^/room-99$`), func(sock *Socket) {
		sock.On("ping-p", func(args []any, ack AckFunc) {})
	})
	_ = parent2
	_ = sent
	// Re-test parent.Send on /room-7 via existing regexp parent (wait: use a fresh regexp for /p-\d+).
	parentMsgSrv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer parentMsgSrv.Close()
	p := parentMsgSrv.OfRegexp(regexp.MustCompile(`^/p-\d+$`), func(sock *Socket) {})
	tsP := httptest.NewServer(parentMsgSrv)
	defer tsP.Close()
	cp, _ := dialSocketIO(t, tsP.URL, "/p-1", `{}`)
	if err := p.Send("hello-parent"); err != nil {
		t.Fatal(err)
	}
	_, gotParentMsg := cp.readNonPing()
	if string(gotParentMsg) != `42/p-1,["message","hello-parent"]` {
		t.Fatalf("expected parent.Send to reach child namespace, got %q", string(gotParentMsg))
	}

	// SetAdapter must migrate existing socket rooms and switch sockets to the new active adapter (never closed old adapter).
	connectedCh := make(chan *Socket, 1)
	adSrv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer adSrv.Close()
	adSrv.OnConnection(func(sock *Socket) {
		_ = sock.Join("vip-room")
		connectedCh <- sock
	})
	tsAd := httptest.NewServer(adSrv)
	defer tsAd.Close()

	ca, _ := dialSocketIO(t, tsAd.URL, "/", `{}`)
	sa := <-connectedCh

	if err := adSrv.SetAdapter(func(nsp *Namespace) Adapter {
		return NewMemoryAdapter(nsp)
	}); err != nil {
		t.Fatal(err)
	}

	// Existing socket must still be in "vip-room" and able to Join/Emit via the new active adapter!
	rooms := sa.Rooms()
	foundVip := false
	for _, r := range rooms {
		if r == "vip-room" {
			foundVip = true
			break
		}
	}
	if !foundVip {
		t.Fatalf("expected 'vip-room' preserved across SetAdapter, got rooms=%v", rooms)
	}
	if err := sa.Join("after-swap"); err != nil {
		t.Fatalf("Join after SetAdapter failed: %v", err)
	}
	if err := adSrv.To("vip-room").Emit("after-swap-ev", "ok"); err != nil {
		t.Fatalf("Emit after SetAdapter failed: %v", err)
	}
	_, gotEv := ca.readNonPing()
	if string(gotEv) != `42["after-swap-ev","ok"]` {
		t.Fatalf("expected event after SetAdapter, got %q", string(gotEv))
	}
	_ = cExtra
}

// pubSubNoOffsetBus simulates a PubSub ClusterBus (like Redis PubSub) whose Publish always returns offset "".
type pubSubNoOffsetBus struct {
	mu     sync.RWMutex
	subs   []func(ClusterMessage, string)
	resps  []func(ClusterResponse)
}

func (b *pubSubNoOffsetBus) Publish(ctx context.Context, msg ClusterMessage) (string, error) {
	b.mu.RLock()
	subs := append([]func(ClusterMessage, string){}, b.subs...)
	b.mu.RUnlock()
	for _, fn := range subs {
		if fn != nil {
			fn(msg, "") // deliberately empty offset!
		}
	}
	return "", nil
}

func (b *pubSubNoOffsetBus) PublishResponse(ctx context.Context, requesterUID ServerID, resp ClusterResponse) error {
	b.mu.RLock()
	fns := append([]func(ClusterResponse){}, b.resps...)
	b.mu.RUnlock()
	for _, fn := range fns {
		if fn != nil {
			fn(resp)
		}
	}
	return nil
}

func (b *pubSubNoOffsetBus) Subscribe(onMsg func(ClusterMessage, string), onResp func(ClusterResponse)) (func(), error) {
	b.mu.Lock()
	idx := len(b.subs)
	b.subs = append(b.subs, onMsg)
	b.resps = append(b.resps, onResp)
	b.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			if idx < len(b.subs) {
				b.subs[idx] = nil
				b.resps[idx] = nil
			}
			b.mu.Unlock()
		})
	}, nil
}

func TestP0ClusterEmitterNspNormalizationAndCrossNodeCSRWithoutBusOffsetAndResponseRouting(t *testing.T) {
	bus := NewInMemoryClusterBus()
	srvA, tsA := startClusterServer(t, bus, Config{})
	chatConnected := make(chan *Socket, 1)
	srvA.Of("/chat").OnConnection(func(s *Socket) {
		_ = s.Join("lobby")
		chatConnected <- s
	})
	cChat, _ := dialSocketIO(t, tsA.URL, "/chat", `{}`)
	<-chatConnected

	// 1. ClusterEmitter with non-leading-slash namespace name ("chat") must normalize to "/chat" and deliver!
	emitter := NewClusterEmitter(bus, "chat")
	if err := emitter.To("lobby").Emit("promo", "hit"); err != nil {
		t.Fatal(err)
	}
	_, got := cChat.readNonPing()
	if !strings.HasPrefix(string(got), `42/chat,["promo","hit"`) {
		t.Fatalf("expected event on /chat from ClusterEmitter(bus, \"chat\"), got %q", string(got))
	}
	_ = emitter.Of("chat")

	// 2. Cross-node CSR on a PubSub bus whose Publish always returns "" must STILL share the exact same offset across nodes!
	noOffsetBus := &pubSubNoOffsetBus{}
	sharedStore := newTestMemorySessionStore()
	clusterOpts := ClusterAdapterOptions{
		HeartbeatInterval: 200 * time.Millisecond,
		HeartbeatTimeout:  600 * time.Millisecond,
	}
	cfg := Config{
		PingInterval: 2 * time.Second,
		PingTimeout:  2 * time.Second,
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
		},
		Adapter: func(nsp *Namespace) Adapter {
			return NewClusterAdapterWithHeartbeat(nsp, noOffsetBus, clusterOpts, sharedStore)
		},
	}
	node1 := NewServer(cfg)
	defer node1.Close()
	node2 := NewServer(cfg)
	defer node2.Close()
	ts1 := httptest.NewServer(node1)
	defer ts1.Close()
	ts2 := httptest.NewServer(node2)
	defer ts2.Close()

	waitForCondition(t, 2*time.Second, func() bool {
		c1, _ := node1.Sockets().Adapter().ServerCount(context.Background())
		c2, _ := node2.Sockets().Adapter().ServerCount(context.Background())
		return c1 == 2 && c2 == 2
	}, "no-offset CSR nodes ready")

	sockCh2 := make(chan *Socket, 1)
	node2.OnConnection(func(s *Socket) { sockCh2 <- s })

	c2, _ := dialSocketIO(t, ts2.URL, "/", `{}`)
	s2 := <-sockCh2

	// Emit initial packet on Node 2 to give client a valid offset.
	if err := node2.Emit("init", "ok"); err != nil {
		t.Fatal(err)
	}
	_, initPkt := c2.readNonPing()
	offset1 := extractTrailingOffset(string(initPkt))
	if offset1 == "" {
		t.Fatalf("expected non-empty offset on CSR event, got %q", string(initPkt))
	}

	// Disconnect client from Node 2.
	s2.Conn().Close(true)
	waitForCondition(t, time.Second, func() bool { return !s2.Connected() }, "s2 disconnected")

	// Emit while offline on Node 1 (different node than client's original connection!).
	if err := node1.Emit("missed-cross-node", "payload-42"); err != nil {
		t.Fatal(err)
	}

	// Client reconnects to Node 1 with (pid, offset1) -> MUST recover AND replay "missed-cross-node"!
	cRec, firstPkt := dialSocketIOAllowReplay(t, ts1.URL, "/", `{"pid":"`+s2.PID()+`","offset":"`+offset1+`"}`)
	if !strings.Contains(firstPkt, "missed-cross-node") || !strings.Contains(firstPkt, "payload-42") {
		t.Fatalf("expected cross-node CSR missed packet replayed on PubSub bus, got %q", firstPkt)
	}
	_, connPkt := cRec.readNonPing()
	if !strings.Contains(string(connPkt), s2.ID()) {
		t.Fatalf("expected recovered sid %s, got %q", s2.ID(), string(connPkt))
	}

	// 3. Response routing & namespace filtering on InMemoryClusterBus.
	bus2 := NewInMemoryClusterBus()
	sA, tsAA := startClusterServer(t, bus2, Config{})
	sB, tsBB := startClusterServer(t, bus2, Config{})
	sA.Of("/chat")
	sB.Of("/chat")
	waitForCondition(t, 2*time.Second, func() bool {
		c1, _ := sA.Of("/chat").Adapter().ServerCount(context.Background())
		c2, _ := sB.Of("/chat").Adapter().ServerCount(context.Background())
		return c1 == 2 && c2 == 2
	}, "multi-nsp cluster ready")

	_, _ = dialSocketIO(t, tsAA.URL, "/chat", `{}`)
	_, _ = dialSocketIO(t, tsBB.URL, "/chat", `{}`)

	// FetchSockets on "/" must return 0 sockets (no cross-namespace leak from "/chat"), and on "/chat" must return 2!
	rootRemotes, err := sA.FetchSockets()
	if err != nil || len(rootRemotes) != 0 {
		t.Fatalf("expected 0 sockets on / (no cross-nsp response leak), got %d err=%v", len(rootRemotes), err)
	}
	chatRemotes, err := sA.Of("/chat").FetchSockets()
	if err != nil || len(chatRemotes) != 2 {
		t.Fatalf("expected 2 sockets on /chat, got %d err=%v", len(chatRemotes), err)
	}
	_ = engineio.CloseReasonForcedClose
}

type testMemorySessionStore struct {
	mu       sync.Mutex
	sessions map[string]SessionToPersist
	packets  map[string][]struct {
		offset string
		data   []any
		opts   BroadcastOptions
	}
}

func newTestMemorySessionStore() *testMemorySessionStore {
	return &testMemorySessionStore{
		sessions: make(map[string]SessionToPersist),
		packets:  make(map[string][]struct {
			offset string
			data   []any
			opts   BroadcastOptions
		}),
	}
}

func (s *testMemorySessionStore) PersistSession(_ context.Context, nsp string, session SessionToPersist) error {
	s.mu.Lock()
	s.sessions[nsp+":"+session.PID] = session
	s.mu.Unlock()
	return nil
}

func (s *testMemorySessionStore) RecordPacket(_ context.Context, nsp string, offset Offset, data []any, opts BroadcastOptions, _ time.Duration) error {
	s.mu.Lock()
	s.packets[nsp] = append(s.packets[nsp], struct {
		offset string
		data   []any
		opts   BroadcastOptions
	}{offset: offset, data: append([]any(nil), data...), opts: opts})
	s.mu.Unlock()
	return nil
}

func (s *testMemorySessionStore) RestoreSession(_ context.Context, nsp string, pid PrivateSessionID, offset Offset) (*Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[nsp+":"+pid]
	if !ok {
		return nil, nil
	}
	pkts := s.packets[nsp]
	idx := -1
	for i, p := range pkts {
		if p.offset == offset {
			idx = i
			break
		}
	}
	if idx == -1 {
		return nil, nil
	}
	roomsSet := make(map[Room]struct{}, len(sess.Rooms))
	for _, r := range sess.Rooms {
		roomsSet[r] = struct{}{}
	}
	var missed [][]any
	for i := idx + 1; i < len(pkts); i++ {
		if shouldIncludePacket(sess.Rooms, pkts[i].opts) {
			missed = append(missed, append([]any(nil), pkts[i].data...))
		}
	}
	_ = roomsSet
	return &Session{
		SID:           sess.SID,
		PID:           sess.PID,
		Rooms:         append([]string(nil), sess.Rooms...),
		Data:          sess.Data,
		MissedPackets: missed,
	}, nil
}
