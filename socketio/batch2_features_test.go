package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func TestBatch2ReverseProxyHandshakeAndHookPassthroughAndLimits(t *testing.T) {
	// 1. Config Engine.IO hook passthrough + reverse proxy Handshake().Address & Secure + MaxConnections + MaxNamespacesPerClient.
	var initHdrCalled, hdrCalled, flushCalled, drainCalled atomic.Int32
	customIDSeq := 0

	srv := NewServer(Config{
		PingInterval:           2 * time.Second,
		PingTimeout:            2 * time.Second,
		TrustedProxies:         []string{"loopback"},
		MaxConnections:         2,
		MaxNamespacesPerClient: 2,
		GenerateID: func(*http.Request) (string, error) {
			customIDSeq++
			return "custom-id-" + uitoa(uint64(customIDSeq)), nil
		},
		OnInitialHeaders: func(h http.Header, _ *http.Request) {
			initHdrCalled.Add(1)
			h.Set("X-Initial", "yes")
		},
		OnHeaders: func(h http.Header, _ *http.Request) {
			hdrCalled.Add(1)
			h.Set("X-Custom", "ok")
		},
		OnFlush: func(*engineio.Socket, []engineio.Packet) {
			flushCalled.Add(1)
		},
		OnDrain: func(*engineio.Socket) {
			drainCalled.Add(1)
		},
	})
	defer srv.Close()

	gotHandshake := make(chan Handshake, 1)
	srv.OnConnection(func(s *Socket) {
		gotHandshake <- s.Handshake()
	})
	_ = srv.Of("/ns2")
	_ = srv.Of("/ns3")

	// Simulate request coming from trusted loopback proxy forwarding HTTPS + client IP 198.51.100.88.
	r := httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil)
	r.RemoteAddr = "127.0.0.1:44444"
	r.Header.Set("X-Forwarded-For", "198.51.100.88")
	r.Header.Set("X-Forwarded-Proto", "https")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)

	if w.Code != http.StatusOK || w.Header().Get("X-Initial") != "yes" || w.Header().Get("X-Custom") != "ok" {
		t.Fatalf("expected 200 with forwarded headers from Config hooks, code=%d hdr=%v", w.Code, w.Header())
	}
	if initHdrCalled.Load() != 1 || hdrCalled.Load() < 1 || flushCalled.Load() < 1 || drainCalled.Load() < 1 {
		t.Fatalf("expected Config hooks called, initHdr=%d hdr=%d flush=%d drain=%d",
			initHdrCalled.Load(), hdrCalled.Load(), flushCalled.Load(), drainCalled.Load())
	}

	var openPayload struct {
		SID string `json:"sid"`
	}
	if err := json.Unmarshal(w.Body.Bytes()[1:], &openPayload); err != nil {
		t.Fatal(err)
	}
	if openPayload.SID != "custom-id-1" {
		t.Fatalf("expected GenerateID passthrough custom-id-1, got %q", openPayload.SID)
	}

	// Complete Socket.IO CONNECT over polling POST "40" and read CONNECT frame.
	rPost := httptest.NewRequest(http.MethodPost, "/socket.io/?EIO=4&transport=polling&sid="+openPayload.SID, strings.NewReader("40"))
	rPost.RemoteAddr = "127.0.0.1:44444"
	wPost := httptest.NewRecorder()
	srv.ServeHTTP(wPost, rPost)
	if wPost.Code != http.StatusOK {
		t.Fatalf("expected 200 on CONNECT POST, got %d", wPost.Code)
	}

	select {
	case h := <-gotHandshake:
		if h.Address != "198.51.100.88" || !h.Secure {
			t.Fatalf("expected Handshake.Address=198.51.100.88 and Secure=true behind trusted proxy, got addr=%q secure=%v", h.Address, h.Secure)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Handshake")
	}

	// 2. MaxNamespacesPerClient: connect to "/" (already connected), "/ns2" (ok, total 2), "/ns3" (rejected with "Too many namespaces"!).
	ts := httptest.NewServer(srv)
	defer ts.Close()
	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c.conn.CloseNow()
	c.sendText("40/ns2,")
	_, resp2 := c.readNonPing()
	if !strings.HasPrefix(string(resp2), "40/ns2,") {
		t.Fatalf("expected /ns2 CONNECT accepted, got %q", string(resp2))
	}
	c.sendText("40/ns3,")
	_, resp3 := c.readNonPing()
	if !strings.HasPrefix(string(resp3), "44/ns3,") || !strings.Contains(string(resp3), "Too many namespaces") {
		t.Fatalf("expected /ns3 rejected with Too many namespaces, got %q", string(resp3))
	}
}

func TestBatch2GenericsAndEmitWithAckCallbackAndSymmetricListenerAPIs(t *testing.T) {
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()

	// 1. Symmetric listener APIs on Server, Namespace, and Socket.
	var sseOnce, conn1, conn2, prependOrder []string
	var sseCount, c1Count, c2Count atomic.Int32
	srv.OnceServerSideEvent("cfg-once", func([]any, AckFunc) { sseCount.Add(1) })
	if !srv.HasServerSideListeners("cfg-once") {
		t.Fatal("expected Server.HasServerSideListeners('cfg-once') == true")
	}
	srv.Sockets().onServerSideEmit([]any{"cfg-once"})
	srv.Sockets().onServerSideEmit([]any{"cfg-once"})
	if sseCount.Load() != 1 {
		t.Fatalf("expected OnceServerSideEvent to fire once, got %d", sseCount.Load())
	}
	_ = sseOnce
	_ = conn1
	_ = conn2

	fnKeep := func(*Socket) { c1Count.Add(1) }
	fnRemove := func(*Socket) { c2Count.Add(1) }
	srv.OnConnection(fnKeep).OnConnection(fnRemove)
	if srv.ConnectionListenerCount() != 2 {
		t.Fatalf("expected 2 connection listeners, got %d", srv.ConnectionListenerCount())
	}
	srv.OffConnection(fnRemove)
	if srv.ConnectionListenerCount() != 1 {
		t.Fatalf("expected 1 connection listener after removing one, got %d", srv.ConnectionListenerCount())
	}

	var onceConnCount atomic.Int32
	srv.Sockets().OnceConnection(func(*Socket) { onceConnCount.Add(1) })

	sockCh := make(chan *Socket, 3)
	srv.OnConnection(func(s *Socket) { sockCh <- s })
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c1, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c1.conn.CloseNow()
	s1 := <-sockCh

	c2, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c2.conn.CloseNow()
	<-sockCh
	if c1Count.Load() != 2 || c2Count.Load() != 0 || onceConnCount.Load() != 1 {
		t.Fatalf("unexpected connection listener counts: keep=%d removed=%d once=%d", c1Count.Load(), c2Count.Load(), onceConnCount.Load())
	}

	// Socket.PrependOnceListener & EventNames().
	s1.On("order", func([]any, AckFunc) { prependOrder = append(prependOrder, "normal") })
	s1.PrependOnceListener("order", func([]any, AckFunc) { prependOrder = append(prependOrder, "prepended-once") })
	names := s1.EventNames()
	if len(names) != 1 || names[0] != "order" {
		t.Fatalf("expected EventNames=['order'], got %v", names)
	}
	s1.emitter.emit("order", []any{}, nil)
	s1.emitter.emit("order", []any{}, nil)
	if len(prependOrder) != 3 || prependOrder[0] != "prepended-once" || prependOrder[1] != "normal" || prependOrder[2] != "normal" {
		t.Fatalf("unexpected PrependOnceListener order: %v", prependOrder)
	}

	// 2. Non-blocking Socket.EmitWithAckCallback: success, timeout, and disconnect paths.
	cbOK := make(chan []any, 1)
	cbErr := make(chan error, 1)
	if err := s1.EmitWithAckCallback("ask-cb", func(args []any, err error) {
		if err != nil {
			cbErr <- err
			return
		}
		cbOK <- args
	}, "ping"); err != nil {
		t.Fatal(err)
	}
	_, reqFrame := c1.readNonPing()
	ackID := extractAckID(string(reqFrame))
	c1.sendText("43" + ackID + `["pong-cb"]`)
	select {
	case got := <-cbOK:
		if len(got) != 1 || got[0] != "pong-cb" {
			t.Fatalf("unexpected EmitWithAckCallback result: %#v", got)
		}
	case err := <-cbErr:
		t.Fatalf("unexpected callback error: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for EmitWithAckCallback success")
	}

	// Timeout path on EmitWithAckCallback.
	cbTimeoutErr := make(chan error, 1)
	if err := s1.Timeout(40*time.Millisecond).EmitWithAckCallback("ask-timeout", func(_ []any, err error) {
		cbTimeoutErr <- err
	}); err != nil {
		t.Fatal(err)
	}
	_, _ = c1.readNonPing() // consume frame, do not reply
	select {
	case err := <-cbTimeoutErr:
		if !errors.Is(err, ErrAckTimeout) {
			t.Fatalf("expected ErrAckTimeout from EmitWithAckCallback, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for EmitWithAckCallback timeout")
	}

	// Disconnect path on EmitWithAckCallback.
	cbDiscErr := make(chan error, 1)
	if err := s1.EmitWithAckCallback("ask-disc", func(_ []any, err error) {
		cbDiscErr <- err
	}); err != nil {
		t.Fatal(err)
	}
	_ = c1.conn.CloseNow()
	select {
	case err := <-cbDiscErr:
		if err == nil || !strings.Contains(err.Error(), "disconnected") {
			t.Fatalf("expected disconnected error from EmitWithAckCallback, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for EmitWithAckCallback disconnect error")
	}

	// 3. Generics helpers: ServerEmitWithAckAs[T], BroadcastEmitWithAckAs[T], RemoteEmitWithAckAs[T], RemoteEmitWithAckArgsAs[T].
	cbErr2 := make(chan error, 1)
	_ = cbErr2
	go func() {
		_, frame, err := readWSNonPing(context.Background(), c2.conn)
		if err != nil {
			return
		}
		c2.sendText("43" + extractAckID(string(frame)) + `["srv-ok"]`)
	}()
	srvResps, err := ServerEmitWithAckAs[string](context.Background(), srv, "srv-ask")
	if err != nil || len(srvResps) != 1 || srvResps[0] != "srv-ok" {
		t.Fatalf("unexpected ServerEmitWithAckAs: resps=%#v err=%v", srvResps, err)
	}

	go func() {
		_, frame, err := readWSNonPing(context.Background(), c2.conn)
		if err != nil {
			return
		}
		c2.sendText("43" + extractAckID(string(frame)) + `["bcast-ok"]`)
	}()
	bResps, err := BroadcastEmitWithAckAs[string](context.Background(), srv.To(), "bcast-ask")
	if err != nil || len(bResps) != 1 || bResps[0] != "bcast-ok" {
		t.Fatalf("unexpected BroadcastEmitWithAckAs: resps=%#v err=%v", bResps, err)
	}

	remotes, err := srv.FetchSockets()
	if err != nil || len(remotes) != 1 {
		t.Fatalf("expected 1 remote socket, got %d err=%v", len(remotes), err)
	}
	go func() {
		_, frame, err := readWSNonPing(context.Background(), c2.conn)
		if err != nil {
			return
		}
		c2.sendText("43" + extractAckID(string(frame)) + `["rem-str"]`)
	}()
	r1, err := RemoteEmitWithAckAs[string](context.Background(), remotes[0], "rem-ask")
	if err != nil || r1 != "rem-str" {
		t.Fatalf("unexpected RemoteEmitWithAckAs: val=%q err=%v", r1, err)
	}
	go func() {
		_, frame, err := readWSNonPing(context.Background(), c2.conn)
		if err != nil {
			return
		}
		c2.sendText("43" + extractAckID(string(frame)) + `["rem-args", 201]`)
	}()
	rArgs, err := RemoteEmitWithAckArgsAs[any](context.Background(), remotes[0], "rem-args-ask")
	if err != nil || len(rArgs) != 2 || rArgs[0] != "rem-args" || rArgs[1] != float64(201) {
		t.Fatalf("unexpected RemoteEmitWithAckArgsAs: args=%#v err=%v", rArgs, err)
	}
}

func TestBatch2ClusterEmitterEmitWithAckServerSideEmitWithAckAndFetchSockets(t *testing.T) {
	bus := NewInMemoryClusterBus()

	// Start 2 Socket.IO servers sharing bus2.
	startNode := func(label string) (*Server, *httptest.Server) {
		s, err := NewServerWithError(Config{
			PingInterval: 2 * time.Second,
			PingTimeout:  2 * time.Second,
			Adapter: NewClusterAdapterFactory(bus, ClusterAdapterOptions{
				HeartbeatInterval: 100 * time.Millisecond,
				HeartbeatTimeout:  500 * time.Millisecond,
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		s.OnServerSideEvent("reload-cfg", func(args []any, ack AckFunc) {
			if ack != nil {
				ack(label + ":" + args[0].(string))
			}
		})
		s.OnConnection(func(sock *Socket) {
			sock.On("join", func(args []any, ack AckFunc) {
				_ = sock.Join(args[0].(string))
				if ack != nil {
					ack("joined")
				}
			})
		})
		return s, httptest.NewServer(s)
	}

	srv1, ts1 := startNode("n1")
	defer srv1.Close()
	defer ts1.Close()
	srv2, ts2 := startNode("n2")
	defer srv2.Close()
	defer ts2.Close()

	waitForCondition(t, time.Second, func() bool {
		c1, _ := srv1.Sockets().Adapter().ServerCount(context.Background())
		c2, _ := srv2.Sockets().Adapter().ServerCount(context.Background())
		return c1 == 2 && c2 == 2
	}, "2-node cluster ready")

	// Connect 1 client on Node 1 and 1 client on Node 2, both joining room "vip".
	c1, _ := dialSocketIO(t, ts1.URL, "/", `{}`)
	defer c1.conn.CloseNow()
	c1.sendText(`421["join","vip"]`)
	_, _ = c1.readNonPing() // join ack

	c2, _ := dialSocketIO(t, ts2.URL, "/", `{}`)
	defer c2.conn.CloseNow()
	c2.sendText(`421["join","vip"]`)
	_, _ = c2.readNonPing() // join ack

	waitForCondition(t, time.Second, func() bool {
		r1, _ := srv1.FetchSockets()
		return len(r1) == 2
	}, "both cluster clients visible")

	// Standalone ClusterEmitter (no Server instance attached!).
	emitter := NewClusterEmitter(bus, "/")
	defer emitter.Close()

	// 1. ClusterEmitter.ServerSideEmitWithAck collects replies from BOTH nodes.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sseResps, err := emitter.ServerSideEmitWithAck(ctx, "reload-cfg", time.Second, "v9")
	if err != nil {
		t.Fatalf("ClusterEmitter.ServerSideEmitWithAck failed: %v", err)
	}
	if len(sseResps) != 2 {
		t.Fatalf("expected 2 server-side replies from 2-node cluster, got %#v", sseResps)
	}

	// 2. ClusterEmitter.To("vip").FetchSocketsContext returns sockets across BOTH nodes!
	remotes, err := emitter.To("vip").FetchSocketsContext(ctx)
	if err != nil {
		t.Fatalf("ClusterEmitter.FetchSocketsContext failed: %v", err)
	}
	if len(remotes) != 2 {
		t.Fatalf("expected 2 remote sockets across cluster in room vip, got %d", len(remotes))
	}

	// 3. ClusterEmitter.To("vip").Timeout(time.Second).EmitWithAck collects ACKs from BOTH clients!
	ackClient := func(c *testWSClient, reply string) {
		_, frame, err := readWSNonPing(context.Background(), c.conn)
		if err != nil {
			return
		}
		c.sendText("43" + extractAckID(string(frame)) + `["` + reply + `"]`)
	}
	go ackClient(c1, "ack-n1")
	go ackClient(c2, "ack-n2")

	emitResps, err := emitter.To("vip").Timeout(time.Second).EmitWithAck(ctx, "emitter-ask", "hello")
	if err != nil {
		t.Fatalf("ClusterEmitter.EmitWithAck failed: %v", err)
	}
	if len(emitResps) != 2 {
		t.Fatalf("expected 2 client ACKs from ClusterEmitter.EmitWithAck, got %#v", emitResps)
	}

	// Verify emitter UIDs never polluted server nodesMap (ServerCount remains strictly 2!).
	cnt, _ := srv1.Sockets().Adapter().ServerCount(context.Background())
	if cnt != 2 {
		t.Fatalf("expected ServerCount to remain 2 (emitter must not pollute nodesMap), got %d", cnt)
	}
}

func TestBatch2SocketIOAndEmitterEdgeBranches(t *testing.T) {
	// 1. TrustProxyHeaders=true, AllowRequest rejection, OnConnectionError passthrough, nil callback guards.
	var ceCalled atomic.Int32
	srv := NewServer(Config{
		TrustProxyHeaders: true,
		AllowRequest: func(*http.Request) (bool, string) {
			return false, "blocked-by-cfg"
		},
		OnConnectionError: func(*engineio.ConnectionError) {
			ceCalled.Add(1)
		},
	})
	defer srv.Close()

	if (&Server{}).isRequestSecure(httptest.NewRequest(http.MethodGet, "/", nil)) {
		t.Fatal("expected false on unbound server isRequestSecure")
	}
	if srv.isRequestSecure(nil) {
		t.Fatal("expected false on nil request isRequestSecure")
	}

	rDeny := httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil)
	rDeny.RemoteAddr = "203.0.113.1:1234"
	rDeny.Header.Set("X-Forwarded-Proto", "https")
	wDeny := httptest.NewRecorder()
	srv.ServeHTTP(wDeny, rDeny)
	if wDeny.Code != http.StatusForbidden || ceCalled.Load() != 1 {
		t.Fatalf("expected AllowRequest + OnConnectionError passthrough, code=%d ce=%d", wDeny.Code, ceCalled.Load())
	}

	// 2. Nil/invalid argument checks for EmitWithAckCallback, generics, and ClusterEmitter RPCs.
	if err := (&Socket{}).EmitWithAckCallback("connect", nil); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	if err := (&Socket{}).EmitWithAckCallback("ev", func([]any, error) {}); err == nil {
		t.Fatal("expected error on disconnected socket EmitWithAckCallback")
	}
	if _, err := RemoteEmitWithAckAs[string](context.Background(), nil, "ev"); err == nil {
		t.Fatal("expected error on nil RemoteSocket")
	}
	if _, err := RemoteEmitWithAckArgsAs[string](context.Background(), nil, "ev"); err == nil {
		t.Fatal("expected error on nil RemoteSocket args")
	}
	if _, err := BroadcastEmitWithAckAs[string](context.Background(), nil, "ev"); err == nil {
		t.Fatal("expected error on nil BroadcastOperator")
	}
	if _, err := ServerEmitWithAckAs[string](context.Background(), nil, "ev"); err == nil {
		t.Fatal("expected error on nil Server")
	}

	// 3. ClusterEmitter nil bus / reserved event / cancelled ctx / Of(nsp).
	nilEm := NewClusterEmitter(nil, "/")
	if _, err := nilEm.EmitWithAck(context.Background(), "ev"); err == nil {
		t.Fatal("expected error on nil bus EmitWithAck")
	}
	if _, err := nilEm.ServerSideEmitWithAck(context.Background(), "ev", time.Second); err == nil {
		t.Fatal("expected error on nil bus ServerSideEmitWithAck")
	}
	if _, err := nilEm.To().FetchSocketsContext(context.Background()); err == nil {
		t.Fatal("expected error on nil bus FetchSocketsContext")
	}
	_ = nilEm.Close()
	var zeroEm *ClusterEmitter
	_ = zeroEm.Close()

	emBus := NewInMemoryClusterBus()
	em := NewClusterEmitter(emBus, "chat")
	defer em.Close()
	if em.Of("rooms").nsp != "/rooms" {
		t.Fatalf("expected /rooms, got %q", em.Of("rooms").nsp)
	}
	if _, err := em.EmitWithAck(context.Background(), "disconnect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := em.EmitWithAck(cctx, "ev"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := em.ServerSideEmitWithAck(cctx, "ev", time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on SSE, got %v", err)
	}
	if _, err := em.To().FetchSocketsContext(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on FetchSocketsContext, got %v", err)
	}
	if err := em.To().ServerSideEmit("ev", AckFunc(nil)); err != nil {
		t.Fatalf("expected typed-nil AckFunc stripped cleanly, got %v", err)
	}
	if _, err := em.To().Timeout(-1).EmitWithAck(context.Background(), "ev"); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("expected ErrAckTimeout on empty cluster with Timeout(-1), got %v", err)
	}
}
