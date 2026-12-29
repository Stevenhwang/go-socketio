package socketio

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

type regexpType = regexp.Regexp

func compileRegexp(t *testing.T, expr string) *regexp.Regexp {
	t.Helper()
	return regexp.MustCompile(expr)
}

func TestAuditNilAdapterNoPanicAcrossAllBroadcastAPIs(t *testing.T) {
	// 1. Custom AdapterFactory returning nil must never panic on any broadcast/namespace API.
	srvNil := NewServer(Config{
		Adapter: func(*Namespace) Adapter { return nil },
	})
	defer srvNil.Close()

	checkAllOps := func(label string, nsp *Namespace) {
		t.Helper()
		if err := nsp.Emit("ev"); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s Emit: expected ErrUnsupported, got %v", label, err)
		}
		if _, err := nsp.EmitWithAck(context.Background(), "ev"); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s EmitWithAck: expected ErrUnsupported, got %v", label, err)
		}
		if _, err := nsp.AllSockets(); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s AllSockets: expected ErrUnsupported, got %v", label, err)
		}
		if _, err := nsp.FetchSockets(); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s FetchSockets: expected ErrUnsupported, got %v", label, err)
		}
		if err := nsp.SocketsJoin("r1"); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s SocketsJoin: expected ErrUnsupported, got %v", label, err)
		}
		if err := nsp.SocketsLeave("r1"); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s SocketsLeave: expected ErrUnsupported, got %v", label, err)
		}
		if err := nsp.DisconnectSockets(); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s DisconnectSockets: expected ErrUnsupported, got %v", label, err)
		}
		if err := nsp.ServerSideEmit("ev"); !errors.Is(err, ErrUnsupported) {
			t.Fatalf("%s ServerSideEmit: expected ErrUnsupported, got %v", label, err)
		}
	}
	checkAllOps("nil-adapter root", srvNil.Sockets())

	parent := srvNil.OfRegexp(mustRegexp(t, "^/nilp/.*"))
	child := parent.CreateChild("/nilp/1")
	checkAllOps("nil-adapter child", child)
	if err := parent.Emit("ev"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("nil-adapter parent Emit: expected ErrUnsupported, got %v", err)
	}
	if _, err := parent.EmitWithAck(context.Background(), "ev"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("nil-adapter parent EmitWithAck: expected ErrUnsupported, got %v", err)
	}

	// 2. Dynamic non-root namespace whose adapter Init() fails is detached to nil and must return ErrUnsupported (no panic).
	srvFailDyn := NewServer(Config{
		Adapter: func(nsp *Namespace) Adapter {
			if nsp.Name() == "/faildyn" {
				return &failingAdapter{failInit: true}
			}
			return NewMemoryAdapter(nsp)
		},
	})
	defer srvFailDyn.Close()
	bad := srvFailDyn.Of("/faildyn")
	if bad.InitError() == nil || bad.Adapter() != nil {
		t.Fatalf("expected bad.InitError() != nil and Adapter() == nil, got err=%v ad=%v", bad.InitError(), bad.Adapter())
	}
	checkAllOps("failed-dyn", bad)
}

func mustRegexp(t *testing.T, expr string) *regexpType {
	t.Helper()
	return compileRegexp(t, expr)
}

func TestAuditServerEngineNonNilInitErrorCheckedBindIdempotentSetPathEmpty(t *testing.T) {
	// 1. Engine() must be non-nil before ServeHTTP and allow attaching Engine.IO middleware immediately.
	srv := NewServer(Config{})
	defer srv.Close()
	if srv.Engine() == nil {
		t.Fatal("expected non-nil Engine() before ServeHTTP")
	}
	var eioMWCalled atomic.Int32
	srv.Engine().Use(func(w http.ResponseWriter, r *http.Request) error {
		eioMWCalled.Add(1)
		return nil
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil)
	srv.ServeHTTP(rec, req)
	if eioMWCalled.Load() != 1 || rec.Code != http.StatusOK {
		t.Fatalf("expected Engine() middleware to run before ServeHTTP: called=%d code=%d", eioMWCalled.Load(), rec.Code)
	}

	// 2. SetPath("") must default back to "/socket.io" (never "/engine.io").
	srv.SetPath("")
	if got := srv.Path(); got != "/socket.io" {
		t.Fatalf("expected SetPath(\"\") -> /socket.io, got %q", got)
	}

	// 3. Server with failed root adapter: ListenAndServe / ListenAndServeTLS return InitError, ServeHTTP returns 503.
	srvBroken := NewServer(Config{
		Adapter: func(*Namespace) Adapter { return &failingAdapter{failInit: true} },
	})
	defer srvBroken.Close()
	if err := srvBroken.ListenAndServe("127.0.0.1:0"); err == nil {
		t.Fatal("expected ListenAndServe to return InitError on broken server")
	}
	if err := srvBroken.ListenAndServeTLS("127.0.0.1:0", "c.pem", "k.pem"); err == nil {
		t.Fatal("expected ListenAndServeTLS to return InitError on broken server")
	}
	rec503 := httptest.NewRecorder()
	req503 := httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil)
	srvBroken.ServeHTTP(rec503, req503)
	if rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on broken server ServeHTTP, got %d", rec503.Code)
	}

	// 4. Bind(eio) called twice with the same engineio.Server must NOT duplicate connections.
	eio := engineio.NewServer(engineio.Config{Path: "/socket.io"})
	defer eio.Close()
	srvBind := NewServer(Config{})
	defer srvBind.Close()
	var connCount atomic.Int32
	srvBind.OnConnection(func(*Socket) { connCount.Add(1) })
	srvBind.Bind(eio).Bind(eio)

	ts := httptest.NewServer(eio)
	defer ts.Close()
	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool { return connCount.Load() >= 1 }, "first connection")
	time.Sleep(40 * time.Millisecond)
	if connCount.Load() != 1 {
		t.Fatalf("expected exactly 1 Socket.IO connection after double Bind(eio), got %d", connCount.Load())
	}
}

func TestAuditParserReplacerOnceAndStructsAndEmbeddedShadowingAndNilBytes(t *testing.T) {
	// 1. Replacer invoked ONCE per key on maps and structs (never twice!), and supports omitting keys.
	type inner struct {
		Name string `json:"name"`
		Bin  []byte `json:"bin"`
	}
	type outer struct {
		inner
		Name   string `json:"name"`
		Secret string `json:"secret"`
		Code   int    `json:"code,string"`
	}

	var nameCalls atomic.Int32
	enc := NewEncoder(func(key string, val any) any {
		if key == "name" {
			nameCalls.Add(1)
			if s, ok := val.(string); ok {
				return "x:" + s
			}
		}
		if key == "secret" {
			return nil // omit
		}
		return val
	})

	// Map test: must NOT double-prefix!
	items, err := enc.Encode(Packet{
		Type: PacketEvent,
		Data: []any{"ev", map[string]any{"name": "alice", "secret": "pw"}},
	})
	if err != nil || len(items) != 1 {
		t.Fatalf("map encode failed: items=%+v err=%v", items, err)
	}
	if nameCalls.Load() != 1 {
		t.Fatalf("expected replacer called once for map key 'name', got %d", nameCalls.Load())
	}
	if !strings.Contains(items[0].Text, `"x:alice"`) || strings.Contains(items[0].Text, `"x:x:alice"`) {
		t.Fatalf("replacer double-applied on map: %s", items[0].Text)
	}
	if strings.Contains(items[0].Text, "secret") {
		t.Fatalf("expected nil replacer result to omit key 'secret': %s", items[0].Text)
	}

	// Struct test: outer field shadows embedded field AND replacer runs once on struct fields!
	nameCalls.Store(0)
	o := outer{
		inner:  inner{Name: "inner-name", Bin: []byte{1, 2, 3}},
		Name:   "outer-name",
		Secret: "hidden",
		Code:   42,
	}
	binItems, err := enc.Encode(Packet{
		Type: PacketEvent,
		Data: []any{"ev", o},
	})
	if err != nil || len(binItems) != 2 || !binItems[1].IsBinary {
		t.Fatalf("expected binary struct packet, got items=%d err=%v", len(binItems), err)
	}
	if nameCalls.Load() != 1 {
		t.Fatalf("expected replacer called once on outer struct 'name' (not overwritten by embedded), got %d", nameCalls.Load())
	}
	if !strings.Contains(binItems[0].Text, `"x:outer-name"`) || !strings.Contains(binItems[0].Text, `"code":"42"`) || strings.Contains(binItems[0].Text, "hidden") {
		t.Fatalf("unexpected struct binary encoding header: %s", binItems[0].Text)
	}

	// 2. Non-binary packet with embedded struct: outer field shadows embedded field!
	encPlain := NewEncoder()
	plainItems, err := encPlain.Encode(Packet{
		Type: PacketEvent,
		Data: []any{"ev", struct {
			innerNoBin
			Name string `json:"name"`
		}{innerNoBin: innerNoBin{Name: "embedded"}, Name: "outer"}},
	})
	if err != nil || len(plainItems) != 1 || !strings.Contains(plainItems[0].Text, `"outer"`) || strings.Contains(plainItems[0].Text, `"embedded"`) {
		t.Fatalf("expected outer field to shadow embedded field, got items=%+v err=%v", plainItems, err)
	}

	// 3. Typed nil []byte alongside real []byte must marshal as null (NOT as a 0-byte binary attachment).
	var nilBytes []byte
	mixItems, err := encPlain.Encode(Packet{
		Type: PacketEvent,
		Data: []any{"ev", []byte{9, 8}, nilBytes},
	})
	if err != nil || len(mixItems) != 2 {
		t.Fatalf("expected 1 header + 1 real binary attachment (nil []byte must not become attachment), got len=%d err=%v", len(mixItems), err)
	}
	if !strings.Contains(mixItems[0].Text, "null") {
		t.Fatalf("expected typed nil []byte encoded as null in header %q", mixItems[0].Text)
	}

	// 4. Cluster binary codec: embedded struct shadowing + json:",string" tag!
	clusterRaw, err := EncodeClusterValue(outer{Name: "cluster-outer", Code: 7})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(clusterRaw), `"cluster-outer"`) || !strings.Contains(string(clusterRaw), `"code":"7"`) {
		t.Fatalf("expected outer field and json:,string in cluster encoded value, got %s", string(clusterRaw))
	}
}

type innerNoBin struct {
	Name string `json:"name"`
}

func TestAuditMemoryAdapterBroadcastWithAckSkipsDisconnectedAndNilPacketAndEviction(t *testing.T) {
	// 1. SessionAwareAdapter.Broadcast(nil, opts) must NOT panic.
	ad := NewSessionAwareAdapter(nil, 80*time.Millisecond)
	if err := ad.Broadcast(nil, BroadcastOptions{}); err != nil {
		t.Fatalf("expected nil error for Broadcast(nil), got %v", err)
	}

	// 2. Eviction loop prunes short-TTL disconnected sessions promptly (<500ms, not 60s).
	if err := ad.Init(); err != nil {
		t.Fatal(err)
	}
	defer ad.Close()
	if err := ad.PersistSession(SessionToPersist{SID: "s1", PID: "p1", Rooms: []Room{"r1"}}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 600*time.Millisecond, func() bool {
		ad.recMu.Lock()
		_, ok := ad.sessions["p1"]
		ad.recMu.Unlock()
		return !ok
	}, "short-TTL session pruned by evictionLoop")

	// 3. BroadcastWithAck must NOT count an already-disconnected socket in clientCount and hang EmitWithAck.
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()
	connected := make(chan *Socket, 1)
	srv.OnConnection(func(s *Socket) { connected <- s })
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c.conn.CloseNow()
	s := <-connected

	// Simulate socket marked disconnected while still transiently present in adapter map.
	s.mu.Lock()
	s.connected = false
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	resps, err := srv.EmitWithAck(ctx, "nobody-connected")
	if err != nil {
		t.Fatalf("expected BroadcastWithAck to return immediately with 0 connected clients (not hang), got err=%v", err)
	}
	if len(resps) != 0 {
		t.Fatalf("expected 0 responses, got %#v", resps)
	}
}

func TestAuditCleanupEmptyChildNamespacesConcurrentReconnectNoOrphan(t *testing.T) {
	srv := NewServer(Config{
		PingInterval:                2 * time.Second,
		PingTimeout:                 2 * time.Second,
		CleanupEmptyChildNamespaces: true,
	})
	defer srv.Close()

	parent := srv.OfRegexp(compileRegexp(t, `^/race/.*`))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 15 clients connect and disconnect rapidly on the exact same dynamic child namespace name.
	const targetNsp = "/race/shared"
	var wg sync.WaitGroup
	for i := range 15 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c, _ := dialSocketIO(t, ts.URL, targetNsp, `{}`)
			defer c.conn.CloseNow()
			time.Sleep(time.Duration(idx%4+1) * 5 * time.Millisecond)
		}(i)
	}
	wg.Wait()

	// After all disconnect, the dynamic child namespace must be cleaned up.
	waitForCondition(t, time.Second, func() bool {
		srv.mu.RLock()
		_, exists := srv.nsps[targetNsp]
		srv.mu.RUnlock()
		parent.mu.RLock()
		_, inKids := parent.children[targetNsp]
		parent.mu.RUnlock()
		return !exists && !inKids
	}, "empty dynamic child namespace cleaned up")

	// A fresh client connecting afterwards gets a brand-new healthy namespace with an active adapter.
	connCh := make(chan *Socket, 1)
	parent.OnConnection(func(s *Socket) { connCh <- s })
	c, _ := dialSocketIO(t, ts.URL, targetNsp, `{}`)
	defer c.conn.CloseNow()
	s := <-connCh
	if s.Namespace().Adapter() == nil {
		t.Fatal("expected healthy non-nil adapter on fresh dynamic child namespace")
	}
	if err := s.Namespace().Emit("hello"); err != nil {
		t.Fatalf("expected healthy Emit on fresh dynamic child namespace, got %v", err)
	}
	_ = c.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool {
		return !s.Connected()
	}, "fresh socket disconnected")
}

func TestAuditServerShutdownVsConcurrentOfNoAdapterLeak(t *testing.T) {
	var initCount, closeCount atomic.Int32
	srv := NewServer(Config{
		Adapter: func(nsp *Namespace) Adapter {
			return &countingLifecycleAdapter{
				MemoryAdapter: NewMemoryAdapter(nsp),
				inits:         &initCount,
				closes:        &closeCount,
			}
		},
	})
	parent := srv.OfRegexp(compileRegexp(t, `^/dyn/.*`))

	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	initsAtClose := initCount.Load()
	closesAtClose := closeCount.Load()
	if initsAtClose != closesAtClose {
		t.Fatalf("expected root adapter closed on Server.Close(), inits=%d closes=%d", initsAtClose, closesAtClose)
	}

	// Calling Of() after Close() must NOT create or leak a new adapter.
	if late := srv.Of("/late"); late != nil {
		t.Fatalf("expected nil from Of() after Close(), got %v", late)
	}
	// Calling CreateChild() after Close() must close any constructed adapter without registering it.
	child := parent.CreateChild("/dyn/late")
	if child != nil && child.Adapter() != nil {
		t.Fatalf("expected child adapter closed/not leaked after Close(), got %v", child.Adapter())
	}
	srv.mu.RLock()
	_, exists := srv.nsps["/late"]
	_, dynExists := srv.nsps["/dyn/late"]
	srv.mu.RUnlock()
	if exists || dynExists {
		t.Fatalf("expected no namespaces registered after Close(), /late=%v /dyn/late=%v", exists, dynExists)
	}

	// Concurrent Of() racing with Close() must remain race-free.
	srv2 := NewServer(Config{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 20 {
			_ = srv2.Of("/c/" + uitoa(uint64(i)))
		}
	}()
	go func() {
		defer wg.Done()
		_ = srv2.Close()
	}()
	wg.Wait()
}

type countingLifecycleAdapter struct {
	*MemoryAdapter
	inits  *atomic.Int32
	closes *atomic.Int32
}

func (a *countingLifecycleAdapter) Init() error {
	a.inits.Add(1)
	return a.MemoryAdapter.Init()
}

func (a *countingLifecycleAdapter) Close() error {
	a.closes.Add(1)
	return a.MemoryAdapter.Close()
}

func TestAuditCSRDisconnectingSetDataAndDisconnectedEmitAndLocalCSREmit(t *testing.T) {
	// 1. Data updated inside OnDisconnecting / On("disconnecting") MUST be persisted for CSR recovery.
	srv := NewServer(Config{
		PingInterval: 2 * time.Second,
		PingTimeout:  2 * time.Second,
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: time.Minute,
		},
	})
	defer srv.Close()

	sockCh := make(chan *Socket, 2)
	srv.OnConnection(func(s *Socket) {
		if s.Recovered() {
			sockCh <- s
			return
		}
		s.SetData("initial")
		s.On("go", func(args []any, ack AckFunc) {
			_ = s.Emit("seed-offset", "ok")
			if ack != nil {
				ack(s.PID())
			}
		})
		s.SetOnDisconnecting(func(reason DisconnectReason, _ any) {
			if reason == ReasonTransportClose || reason == ReasonTransportError {
				s.SetData("updated-in-disconnecting")
			}
		})
		sockCh <- s
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c1, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	s1 := <-sockCh
	c1.sendText(`421["go"]`)
	var offset string
	for offset == "" {
		_, frame := c1.readNonPing()
		if strings.Contains(string(frame), "seed-offset") {
			offset = extractTrailingOffset(string(frame))
		}
	}
	// Trigger recoverable transport close.
	_ = c1.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool { return !s1.Connected() }, "s1 disconnected")

	// 2. Calling s1.Emit() on a disconnected socket MUST fail and MUST NOT leak into CSR replay!
	if err := s1.Emit("leaked-after-disconnect", "secret"); err == nil {
		t.Fatal("expected error calling Emit on disconnected socket")
	}

	// Reconnect with (pid, offset) -> recovered socket must have updated data AND must NOT receive "leaked-after-disconnect".
	cRec, firstFrame := dialSocketIOAllowReplay(t, ts.URL, "/", `{"pid":"`+s1.PID()+`","offset":"`+offset+`"}`)
	defer cRec.conn.CloseNow()
	if strings.Contains(firstFrame, "leaked-after-disconnect") {
		t.Fatalf("disconnected socket Emit leaked into CSR replay: %q", firstFrame)
	}
	sRec := <-sockCh
	if !sRec.Recovered() || sRec.Data() != "updated-in-disconnecting" {
		t.Fatalf("expected recovered data 'updated-in-disconnecting', got recovered=%v data=%#v", sRec.Recovered(), sRec.Data())
	}

	// 3. Single-socket s.Emit() on CSR-enabled ClusterAdapterWithHeartbeat must NOT publish to ClusterBus.
	bus := NewInMemoryClusterBus()
	var busBcasts atomic.Int32
	_, err := bus.Subscribe(func(msg ClusterMessage, _ string) {
		if msg.Type == MessageTypeBroadcast {
			busBcasts.Add(1)
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	srvC := NewServer(Config{
		PingInterval: 2 * time.Second,
		PingTimeout:  2 * time.Second,
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: time.Minute,
		},
		Adapter: NewClusterAdapterFactory(bus, ClusterAdapterOptions{}),
	})
	defer srvC.Close()
	cSockCh := make(chan *Socket, 1)
	srvC.OnConnection(func(s *Socket) { cSockCh <- s })
	tsC := httptest.NewServer(srvC)
	defer tsC.Close()
	cc, _ := dialSocketIO(t, tsC.URL, "/", `{}`)
	defer cc.conn.CloseNow()
	cs := <-cSockCh
	if err := cs.Emit("unicast-private", "hello"); err != nil {
		t.Fatal(err)
	}
	_, got := cc.readNonPing()
	if !strings.Contains(string(got), "unicast-private") {
		t.Fatalf("expected unicast-private delivered locally, got %q", string(got))
	}
	time.Sleep(40 * time.Millisecond)
	if busBcasts.Load() != 0 {
		t.Fatalf("expected 0 cluster bus broadcasts for unicast s.Emit(), got %d", busBcasts.Load())
	}
}

func TestAuditClusterBroadcastWithAckNoHasPeersHangAndServerSideEmitNoListenerAndTimeoutOpt(t *testing.T) {
	// 1. BroadcastWithAck MUST publish to bus even when hasPeers() == false (eliminating concurrent-join hang).
	bus := NewInMemoryClusterBus()
	var seenBroadcast atomic.Int32
	_, err := bus.Subscribe(func(msg ClusterMessage, _ string) {
		if msg.Type == MessageTypeBroadcast {
			seenBroadcast.Add(1)
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	srvA := NewServer(Config{
		Adapter: NewClusterAdapterFactory(bus, ClusterAdapterOptions{
			HeartbeatInterval: 100 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
			Timeout:           200 * time.Millisecond,
		}),
	})
	defer srvA.Close()
	if err := srvA.Sockets().Adapter().Init(); err != nil {
		t.Fatal(err)
	}
	if err := srvA.Sockets().Adapter().(*ClusterAdapterWithHeartbeat).BroadcastWithAck(
		&Packet{Type: PacketEvent, Data: []any{"ev"}},
		BroadcastOptions{},
		func(int) {},
		func([]any) {},
	); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		return seenBroadcast.Load() == 1
	}, "BroadcastWithAck published to bus even with 0 known peers")
	_ = srvA.Close()

	// 2. 2-node cluster: Node B has NO listener for "reload-config", Node A listens and calls ServerSideEmitWithAck.
	// Must NOT time out with ErrClusterTimeout!
	bus2 := NewInMemoryClusterBus()
	srv1 := NewServer(Config{
		Adapter: NewClusterAdapterFactory(bus2, ClusterAdapterOptions{
			HeartbeatInterval: 100 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
			Timeout:           500 * time.Millisecond,
		}),
	})
	defer srv1.Close()
	srv2 := NewServer(Config{
		Adapter: NewClusterAdapterFactory(bus2, ClusterAdapterOptions{
			HeartbeatInterval: 100 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
			Timeout:           500 * time.Millisecond,
		}),
	})
	defer srv2.Close()
	if err := srv1.Sockets().Adapter().Init(); err != nil {
		t.Fatal(err)
	}
	if err := srv2.Sockets().Adapter().Init(); err != nil {
		t.Fatal(err)
	}

	srv1.OnServerSideEvent("reload-config", func(args []any, ack AckFunc) {
		if ack != nil {
			ack("reloaded:" + args[0].(string))
		}
	})
	// Intentionally register NO listener on srv2!

	waitForCondition(t, time.Second, func() bool {
		c1, _ := srv1.Sockets().Adapter().ServerCount(context.Background())
		c2, _ := srv2.Sockets().Adapter().ServerCount(context.Background())
		return c1 == 2 && c2 == 2
	}, "2-node cluster discovered")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	resps, err := srv1.ServerSideEmitWithAck(ctx, "reload-config", 500*time.Millisecond, "v2")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("expected ServerSideEmitWithAck to succeed when peer has no listener, got err=%v (resps=%#v)", err, resps)
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("expected immediate reply from non-listening peer, took %v", elapsed)
	}
	if len(resps) != 1 || resps[0] != nil {
		// srv2 replied nil; srv1 does not reply to itself -> [nil]
		t.Fatalf("expected [nil] response from non-listening peer srv2, got %#v", resps)
	}

	// 3. Verify custom ClusterAdapterOptions.Timeout is respected by ServerSideEmitWithAck(timeout=0).
	srvSlow := NewServer(Config{
		Adapter: NewClusterAdapterFactory(bus2, ClusterAdapterOptions{
			HeartbeatInterval: 100 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
			Timeout:           120 * time.Millisecond,
		}),
	})
	defer srvSlow.Close()
	if err := srvSlow.Sockets().Adapter().Init(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool {
		c1, _ := srvSlow.Sockets().Adapter().ServerCount(context.Background())
		return c1 == 3
	}, "3-node cluster discovered")

	// Make srv1's listener NOT invoke ack for "silent-ev" so we observe Timeout=120ms -> ErrClusterTimeout.
	srv1.OnServerSideEvent("silent-ev", func([]any, AckFunc) {})
	srv2.OnServerSideEvent("silent-ev", func([]any, AckFunc) {})
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	t0 := time.Now()
	_, err = srvSlow.ServerSideEmitWithAck(ctx2, "silent-ev", 0) // timeout=0 uses opts.Timeout (120ms)
	elapsed2 := time.Since(t0)
	if !errors.Is(err, ErrClusterTimeout) {
		t.Fatalf("expected ErrClusterTimeout using custom opts.Timeout, got %v", err)
	}
	if elapsed2 > 400*time.Millisecond {
		t.Fatalf("expected custom opts.Timeout (120ms) to fire promptly, took %v", elapsed2)
	}
}

func TestAuditAdditionalCoverageBranches(t *testing.T) {
	// 1. Disconnected Socket.Emit returns error (non-CSR) and EmitWithAckArgs returns error.
	srv := NewServer(Config{})
	defer srv.Close()
	s := &Socket{server: srv, connected: false}
	if err := s.Emit("ev", "arg"); err == nil {
		t.Fatal("expected error from Emit on disconnected socket")
	}
	if _, err := s.EmitWithAckArgs(context.Background(), "ev"); err == nil {
		t.Fatal("expected error from EmitWithAckArgs on disconnected socket")
	}

	// 2. SessionAwareAdapter evictionInterval with <=0 maxDisconnectionDuration and recordLocalBroadcast.
	adZero := NewSessionAwareAdapter(nil, -1)
	if iv := adZero.evictionInterval(); iv != time.Second {
		t.Fatalf("expected 1s evictionInterval for <=0 maxDisconnectionDuration, got %v", iv)
	}
	if err := adZero.recordLocalBroadcast(nil, BroadcastOptions{}); err != nil {
		t.Fatalf("expected nil error for recordLocalBroadcast(nil), got %v", err)
	}

	// 3. ClusterAdapterWithHeartbeat.recordLocalBroadcast(nil) and when closed.
	bus := NewInMemoryClusterBus()
	ca := NewClusterAdapterWithHeartbeat(nil, bus, ClusterAdapterOptions{}, nil)
	if err := ca.recordLocalBroadcast(nil, BroadcastOptions{}); err != nil {
		t.Fatalf("expected nil for recordLocalBroadcast(nil), got %v", err)
	}
	if err := ca.Init(); err != nil {
		t.Fatal(err)
	}
	if err := ca.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ca.recordLocalBroadcast(&Packet{Type: PacketEvent, Data: []any{"ev"}}, BroadcastOptions{}); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on closed cluster recordLocalBroadcast, got %v", err)
	}

	// 4. parentBroadcastAdapter.Broadcast propagates child adapter error.
	srvP := NewServer(Config{
		Adapter: func(nsp *Namespace) Adapter {
			if nsp.Name() == "/errchild" {
				return &errBroadcastAdapter{MemoryAdapter: NewMemoryAdapter(nsp)}
			}
			return NewMemoryAdapter(nsp)
		},
	})
	defer srvP.Close()
	parent := srvP.OfFunc(func(name string, _ map[string]any) bool {
		return strings.HasPrefix(name, "/errchild")
	})
	_ = parent.CreateChild("/errchild")
	if err := parent.Emit("ev"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected child Broadcast error propagated from parent.Emit, got %v", err)
	}
}

type errBroadcastAdapter struct {
	*MemoryAdapter
}

func (e *errBroadcastAdapter) Broadcast(*Packet, BroadcastOptions) error {
	return ErrClusterClosed
}
