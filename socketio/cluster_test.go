package socketio

import (
	"context"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func startClusterServer(t *testing.T, bus *InMemoryClusterBus, cfg Config) (*Server, *httptest.Server) {
	t.Helper()
	cfg.PingInterval = 2 * time.Second
	cfg.PingTimeout = 2 * time.Second
	cfg.Adapter = NewClusterAdapterFactory(bus, ClusterAdapterOptions{
		HeartbeatInterval: 200 * time.Millisecond,
		HeartbeatTimeout:  600 * time.Millisecond,
	})
	srv := NewServer(cfg)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		_ = srv.Close()
		ts.Close()
	})
	return srv, ts
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, msg)
}

func TestClusterBroadcastRoomsLocalAndBinary(t *testing.T) {
	bus := NewInMemoryClusterBus()
	srvA, tsA := startClusterServer(t, bus, Config{})
	srvB, tsB := startClusterServer(t, bus, Config{})

	// Wait for both nodes to discover each other via INITIAL_HEARTBEAT / HEARTBEAT.
	waitForCondition(t, 2*time.Second, func() bool {
		cA, _ := srvA.Sockets().Adapter().ServerCount(context.Background())
		cB, _ := srvB.Sockets().Adapter().ServerCount(context.Background())
		return cA == 2 && cB == 2
	}, "both cluster nodes should see serverCount == 2")

	var sockA, sockB *Socket
	var mu sync.Mutex
	srvA.OnConnection(func(s *Socket) {
		mu.Lock()
		sockA = s
		mu.Unlock()
		s.On("join", func(args []any, ack AckFunc) {
			_ = s.Join(args[0].(string))
			if ack != nil {
				ack("ok")
			}
		})
	})
	srvB.OnConnection(func(s *Socket) {
		mu.Lock()
		sockB = s
		mu.Unlock()
		s.On("join", func(args []any, ack AckFunc) {
			_ = s.Join(args[0].(string))
			if ack != nil {
				ack("ok")
			}
		})
	})

	cA, _ := dialSocketIO(t, tsA.URL, "/", `{}`)
	cB, _ := dialSocketIO(t, tsB.URL, "/", `{}`)

	waitForCondition(t, time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return sockA != nil && sockB != nil
	}, "both clients connected")

	// Both join "room1" with ACK ID 0 ("420[\"join\",\"room1\"]").
	cA.sendText(`420["join","room1"]`)
	_, aAck := cA.readNonPing()
	if string(aAck) != `430["ok"]` {
		t.Fatalf("unexpected cA join ack: %q", string(aAck))
	}
	cB.sendText(`420["join","room1"]`)
	_, bAck := cB.readNonPing()
	if string(bAck) != `430["ok"]` {
		t.Fatalf("unexpected cB join ack: %q", string(bAck))
	}

	// 1. Cross-node broadcast (including binary payload).
	if err := srvA.To("room1").Emit("broadcast-msg", "hello", Binary([]byte{1, 2, 3})); err != nil {
		t.Fatal(err)
	}
	_, hdrA := cA.readNonPing()
	_, binA := cA.readNonPing()
	_, hdrB := cB.readNonPing()
	_, binB := cB.readNonPing()
	if string(hdrA) != `451-["broadcast-msg","hello",{"_placeholder":true,"num":0}]` ||
		string(hdrB) != `451-["broadcast-msg","hello",{"_placeholder":true,"num":0}]` ||
		len(binA) != 3 || len(binB) != 3 {
		t.Fatalf("unexpected cross-node binary broadcast: A=(%q,%v) B=(%q,%v)", string(hdrA), binA, string(hdrB), binB)
	}

	// 2. Local().Emit() delivers ONLY to Node A, NOT Node B.
	if err := srvA.Local().To("room1").Emit("only-node-a", "secret"); err != nil {
		t.Fatal(err)
	}
	_, localA := cA.readNonPing()
	if string(localA) != `42["only-node-a","secret"]` {
		t.Fatalf("unexpected local event on A: %q", string(localA))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	_, extraB, errB := cB.conn.Read(ctx)
	cancel()
	if errB == nil {
		t.Fatalf("node-local emit leaked to Node B: %q", string(extraB))
	}
}

func TestClusterEmitWithAckAndFetchSocketsAndServerSideEmit(t *testing.T) {
	bus := NewInMemoryClusterBus()
	srvA, tsA := startClusterServer(t, bus, Config{})
	srvB, tsB := startClusterServer(t, bus, Config{})

	waitForCondition(t, 2*time.Second, func() bool {
		cA, _ := srvA.Sockets().Adapter().ServerCount(context.Background())
		cB, _ := srvB.Sockets().Adapter().ServerCount(context.Background())
		return cA == 2 && cB == 2
	}, "cluster ready")

	var sseGot []any
	var mu sync.Mutex
	srvA.OnConnection(func(s *Socket) {
		s.SetData(map[string]any{"node": "A"})
		s.On("join", func(args []any, ack AckFunc) {
			_ = s.Join(args[0].(string))
			if ack != nil {
				ack("ok")
			}
		})
	})
	srvB.OnConnection(func(s *Socket) {
		s.SetData(map[string]any{"node": "B"})
		s.On("join", func(args []any, ack AckFunc) {
			_ = s.Join(args[0].(string))
			if ack != nil {
				ack("ok")
			}
		})
	})
	srvB.OnServerSideEvent("cluster-ping", func(args []any, ack AckFunc) {
		mu.Lock()
		sseGot = append([]any(nil), args...)
		mu.Unlock()
		if ack != nil {
			ack("pong-from-B")
		}
	})

	cA, _ := dialSocketIO(t, tsA.URL, "/", `{}`)
	cB, _ := dialSocketIO(t, tsB.URL, "/", `{}`)

	cA.sendText(`420["join","grp"]`)
	_, _ = cA.readNonPing()
	cB.sendText(`420["join","grp"]`)
	_, _ = cB.readNonPing()

	// 1. Cross-node EmitWithAck.
	ackCh := make(chan []any, 1)
	go func() {
		resps, err := srvA.Timeout(time.Second).To("grp").EmitWithAck(context.Background(), "ask", "ping")
		if err != nil {
			t.Errorf("cross-node EmitWithAck failed: %v", err)
			ackCh <- nil
			return
		}
		ackCh <- resps
	}()
	_, reqA := cA.readNonPing()
	_, reqB := cB.readNonPing()
	idA := extractAckID(string(reqA))
	idB := extractAckID(string(reqB))
	cA.sendText(`43` + idA + `["reply-A"]`)
	cB.sendText(`43` + idB + `["reply-B"]`)

	resps := <-ackCh
	if len(resps) != 2 {
		t.Fatalf("expected 2 cross-node ACK responses, got %#v", resps)
	}

	// 2. Cross-node FetchSockets + RemoteSocket + SocketsJoin / SocketsLeave.
	remotes, err := srvA.To("grp").FetchSockets()
	if err != nil || len(remotes) != 2 {
		t.Fatalf("expected 2 fetched sockets across cluster, got len=%d err=%v", len(remotes), err)
	}
	if err := srvA.To("grp").SocketsJoin("new-room"); err != nil {
		t.Fatal(err)
	}
	if err := srvB.To("new-room").SocketsLeave("grp"); err != nil {
		t.Fatal(err)
	}
	remotesAfter, err := srvB.To("new-room").FetchSockets()
	if err != nil || len(remotesAfter) != 2 {
		t.Fatalf("expected 2 sockets in new-room across cluster, got len=%d err=%v", len(remotesAfter), err)
	}

	// 3. ServerSideEmitWithAck from A -> B.
	sseResps, err := srvA.ServerSideEmitWithAck(context.Background(), "cluster-ping", time.Second, 42)
	if err != nil || len(sseResps) != 1 || sseResps[0] != "pong-from-B" {
		t.Fatalf("unexpected ServerSideEmitWithAck: resps=%#v err=%v", sseResps, err)
	}
	mu.Lock()
	if len(sseGot) != 1 || sseGot[0] != float64(42) {
		t.Fatalf("unexpected sseGot on B: %#v", sseGot)
	}
	mu.Unlock()

	// 4. Node B shutdown removes B from A's cluster immediately via ADAPTER_CLOSE.
	_ = srvB.Close()
	waitForCondition(t, time.Second, func() bool {
		cnt, _ := srvA.Sockets().Adapter().ServerCount(context.Background())
		return cnt == 1
	}, "serverCount should drop back to 1 after Node B closes")
}

func TestStandaloneClusterEmitterAndNodeExpiryAndRecoveryLocal(t *testing.T) {
	bus := NewInMemoryClusterBus()
	srvA, tsA := startClusterServer(t, bus, Config{
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
		},
	})

	var mu sync.Mutex
	var sockA *Socket
	srvA.OnConnection(func(s *Socket) {
		mu.Lock()
		sockA = s
		mu.Unlock()
	})

	cA, _ := dialSocketIO(t, tsA.URL, "/", `{}`)
	waitForCondition(t, time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return sockA != nil
	}, "sockA connected")
	mu.Lock()
	sa := sockA
	mu.Unlock()
	if err := sa.Join("vip"); err != nil {
		t.Fatal(err)
	}

	// 1. Standalone ClusterEmitter broadcasts to "vip" room on srvA.
	emitter := NewClusterEmitter(bus)
	if err := emitter.To("vip").Emit("promo", "discount-50"); err != nil {
		t.Fatal(err)
	}
	_, got := cA.readNonPing()
	if string(got) != `42["promo","discount-50","`+extractTrailingOffset(string(got))+`"]` {
		t.Fatalf("unexpected emitter event (should have offset): %q", string(got))
	}
	if extractTrailingOffset(string(got)) == "" {
		t.Fatalf("expected non-empty recovery offset appended to emitter event, got %q", string(got))
	}

	// 2. Local().Emit() on CSR-enabled server records offset locally without remote peers.
	if err := srvA.Local().Emit("local-csr", "hello"); err != nil {
		t.Fatal(err)
	}
	_, gotLocal := cA.readNonPing()
	if extractTrailingOffset(string(gotLocal)) == "" {
		t.Fatalf("expected non-empty recovery offset on Local().Emit(), got %q", string(gotLocal))
	}

	// 3. Separate ServerSideEmit from standalone emitter.
	sseCh := make(chan string, 4)
	srvA.OnServerSideEvent("from-emitter", func(args []any, ack AckFunc) {
		sseCh <- args[0].(string)
	})
	if err := emitter.ServerSideEmit("from-emitter", "hi-node"); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-sseCh:
		if v != "hi-node" {
			t.Fatalf("unexpected sse from emitter: %q", v)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for serverSideEmit from standalone emitter")
	}

	// 4. Heartbeat timeout removes silent peer node from nodesMap.
	bus2 := NewInMemoryClusterBus()
	srv2, _ := startClusterServer(t, bus2, Config{})
	// Simulate a rogue peer sending one INITIAL_HEARTBEAT and then vanishing silently.
	_, _ = bus2.Publish(context.Background(), ClusterMessage{
		UID:  "dead-node-1",
		NSP:  "/",
		Type: MessageTypeInitialHeartbeat,
	})
	waitForCondition(t, time.Second, func() bool {
		cnt, _ := srv2.Sockets().Adapter().ServerCount(context.Background())
		return cnt == 2
	}, "serverCount should temporarily include dead-node-1")
	// Wait past HeartbeatTimeout (600ms) for evictionLoop to expire dead-node-1.
	waitForCondition(t, 2*time.Second, func() bool {
		cnt, _ := srv2.Sockets().Adapter().ServerCount(context.Background())
		return cnt == 1
	}, "evictionLoop should remove silent dead-node-1 after heartbeatTimeout")

	// 5. Standalone ClusterEmitter SocketsJoin / SocketsLeave / DisconnectSockets.
	if err := emitter.To("vip").SocketsJoin("extra"); err != nil {
		t.Fatal(err)
	}
	if err := emitter.To("vip").SocketsLeave("extra"); err != nil {
		t.Fatal(err)
	}
	if err := emitter.To("vip").DisconnectSockets(true); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		return !sa.Connected()
	}, "standalone ClusterEmitter DisconnectSockets(true) should disconnect client")
}

func extractTrailingOffset(pkt string) string {
	var arr []any
	if len(pkt) < 2 {
		return ""
	}
	if err := jsonUnmarshal([]byte(pkt[2:]), &arr); err != nil || len(arr) == 0 {
		return ""
	}
	if s, ok := arr[len(arr)-1].(string); ok {
		return s
	}
	return ""
}
