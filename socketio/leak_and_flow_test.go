package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func waitSocketIOGoroutinesToSettle(t *testing.T, baseline, tolerance int) int {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var cur int
	for time.Now().Before(deadline) {
		runtime.GC()
		time.Sleep(25 * time.Millisecond)
		cur = runtime.NumGoroutine()
		if cur <= baseline+tolerance {
			return cur
		}
	}
	runtime.GC()
	time.Sleep(25 * time.Millisecond)
	return runtime.NumGoroutine()
}

func TestSocketIOExecutionFlowOrderEndToEnd(t *testing.T) {
	var (
		mu       sync.Mutex
		flow     []string
		httpCnt  atomic.Int32
		eioCnt   atomic.Int32
		denied41 = make(chan string, 4)
	)
	record := func(ev string) {
		mu.Lock()
		flow = append(flow, ev)
		mu.Unlock()
	}

	srv := NewServer(Config{
		Path: "/sio-orig",
		Engine: engineio.Config{
			PingInterval: 5 * time.Second,
			PingTimeout:  2 * time.Second,
		},
	})
	defer srv.Close()

	srv.UseHTTP(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Query().Get("block") == "1" {
			http.Error(w, "blocked", http.StatusUnauthorized)
			return true
		}
		httpCnt.Add(1)
		record("http_middleware")
		return false
	})
	srv.Engine().OnConnection(func(_ *engineio.Socket) {
		eioCnt.Add(1)
		record("engineio_connection")
	})
	srv.OnNewNamespace(func(n *Namespace) {
		record("new_namespace:" + n.Name())
	})

	mainNsp := srv.Sockets()
	mainNsp.Use(func(s *Socket) error {
		record("nsp_middleware:" + s.Namespace().Name())
		return nil
	})
	mainNsp.OnCreateRoom(func(room string) { record("create_room:" + room) })
	mainNsp.OnJoinRoom(func(room, sid string) { record("join_room:" + room) })
	mainNsp.OnLeaveRoom(func(room, sid string) { record("leave_room:" + room) })
	mainNsp.OnDeleteRoom(func(room string) { record("delete_room:" + room) })

	// Sibling namespace /chat must stay alive when client sends 41 to "/".
	chatNsp := srv.Of("/chat")
	chatNsp.OnConnection(func(s *Socket) {
		s.On("ping-chat", func(ev Event) {
			var msg string
			_ = ev.Decode(&msg)
			_ = s.Emit("pong-chat", msg+"-ok")
		})
	})
	_ = denied41

	mainNsp.OnConnection(func(s *Socket) {
		record("on_connection")
		_ = s.Join("alpha")
		_ = s.Emit("welcome", "hi")

		s.On("disconnect", func(ev Event) {
			var reason string
			_ = ev.Decode(&reason)
			record("on_disconnect_event:" + reason)
		})
		s.OnDisconnecting(func(reason DisconnectReason) {
			record("on_disconnecting:connected=" + func() string {
				if s.Connected() {
					return "true"
				}
				return "false"
			}())
			// Emitting goodbye inside OnDisconnecting must succeed (matching official socket.ts:647).
			_ = s.Emit("goodbye", reason)
		})
		s.OnDisconnect(func(reason DisconnectReason) {
			record("on_disconnect:connected=" + func() string {
				if s.Connected() {
					return "true"
				}
				return "false"
			}())
			record("on_disconnect:rooms=" + func() string {
				if len(s.Rooms()) == 0 {
					return "0"
				}
				return "nonzero"
			}())
		})
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. Verify Server.SetPath dynamically switches live HTTP/WS routing!
	srv.SetPath("/sio-new")
	if srv.Path() != "/sio-new" || srv.Engine().Path() != "/sio-new" {
		t.Fatalf("SetPath propagation failed: sio=%q eio=%q", srv.Path(), srv.Engine().Path())
	}
	// Old path must now return 404 Not Found from Engine.IO (proving live SetPath switch!).
	oldResp, err := http.Get(ts.URL + "/sio-orig/?EIO=4&transport=polling")
	if err != nil {
		t.Fatalf("old path GET failed: %v", err)
	}
	oldResp.Body.Close()
	if oldResp.StatusCode != http.StatusNotFound {
		t.Fatalf("old path status after SetPath = %d, want 404", oldResp.StatusCode)
	}
	// New path must reject blocked HTTP middleware request with 401.
	blkResp, err := http.Get(ts.URL + "/sio-new/?EIO=4&transport=polling&block=1")
	if err != nil {
		t.Fatalf("blocked GET failed: %v", err)
	}
	blkResp.Body.Close()
	if blkResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("blocked middleware status = %d, want 401", blkResp.StatusCode)
	}

	// 2. Connect over WebSocket to new path "/sio-new" on both "/" and "/chat".
	ctx := context.Background()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/sio-new/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial on new path failed: %v", err)
	}
	defer conn.CloseNow()

	readFrame := func() string {
		_, b, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("ws read failed: %v", err)
		}
		return string(b)
	}

	if open := readFrame(); !strings.HasPrefix(open, "0{") {
		t.Fatalf("expected EIO open, got %q", open)
	}
	// Connect "/" -> CONNECT ack 0{"sid":...} MUST arrive BEFORE welcome event 2["welcome","hi"]!
	_ = conn.Write(ctx, websocket.MessageText, []byte("40"))
	connectAck := readFrame()
	welcomeEvt := readFrame()
	if !strings.HasPrefix(connectAck, `40{"sid":`) || welcomeEvt != `42["welcome","hi"]` {
		t.Fatalf("expected CONNECT ack before welcome event, got (%q, %q)", connectAck, welcomeEvt)
	}

	// Connect sibling "/chat" namespace.
	_ = conn.Write(ctx, websocket.MessageText, []byte("40/chat"))
	chatAck := readFrame()
	if !strings.HasPrefix(chatAck, `40/chat,{"sid":`) {
		t.Fatalf("expected /chat CONNECT ack, got %q", chatAck)
	}

	// Disconnect "/" with 41 -> must receive goodbye from OnDisconnecting, AND /chat MUST stay alive!
	_ = conn.Write(ctx, websocket.MessageText, []byte("41"))
	goodbyeFrame := readFrame()
	if !strings.HasPrefix(goodbyeFrame, `42["goodbye","client namespace disconnect"`) {
		t.Fatalf("expected goodbye emitted inside OnDisconnecting, got %q", goodbyeFrame)
	}
	// Trailing event for just-disconnected "/" must be ignored without closing Engine.IO or killing /chat.
	_ = conn.Write(ctx, websocket.MessageText, []byte(`42["stale-after-41"]`))
	_ = conn.Write(ctx, websocket.MessageText, []byte(`42/chat,["ping-chat","alive"]`))
	pongChat := readFrame()
	if pongChat != `42/chat,["pong-chat","alive-ok"]` {
		t.Fatalf("sibling /chat broken after 41 + stale event on /: got %q", pongChat)
	}

	if httpCnt.Load() == 0 || eioCnt.Load() != 1 {
		t.Fatalf("expected httpCnt>0 & eioCnt=1, got (%d, %d)", httpCnt.Load(), eioCnt.Load())
	}

	mu.Lock()
	defer mu.Unlock()
	idxOf := func(target string) int {
		for i, ev := range flow {
			if ev == target {
				return i
			}
		}
		return -1
	}
	iHTTP := idxOf("http_middleware")
	iEIO := idxOf("engineio_connection")
	iMW := idxOf("nsp_middleware:/")
	iConn := idxOf("on_connection")
	iDiscing := idxOf("on_disconnecting:connected=true")
	iLeaveAlpha := idxOf("leave_room:alpha")
	iDeleteAlpha := idxOf("delete_room:alpha")
	iDisc := idxOf("on_disconnect:connected=false")
	iDiscEvt := idxOf("on_disconnect_event:client namespace disconnect")

	if !(iHTTP >= 0 && iEIO > iHTTP && iMW > iEIO && iConn > iMW) {
		t.Fatalf("unexpected connect flow order: %v", flow)
	}
	if !(iDiscing > iConn && iLeaveAlpha > iDiscing && iDeleteAlpha > iLeaveAlpha && iDiscEvt > iDeleteAlpha && iDisc > iDeleteAlpha) {
		t.Fatalf("unexpected disconnect flow order: %v", flow)
	}
	if idxOf("on_disconnect:rooms=0") == -1 {
		t.Fatalf("expected rooms cleared before OnDisconnect, flow=%v", flow)
	}
}

func TestSocketIOClusterEdgeCasesAndFlow(t *testing.T) {
	// 1. Base ClusterAdapter (WITHOUT heartbeat): 0 peers returns immediately (no timeout!).
	soloBus := NewInMemoryClusterBus()
	defer soloBus.Close()
	soloSrv := NewServer(Config{
		AdapterFactory: func(n *Namespace) Adapter {
			return NewClusterAdapter(n, soloBus, ClusterAdapterOptions{
				ServerID:       "solo-base",
				RequestTimeout: 500 * time.Millisecond,
			})
		},
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	soloTS := httptest.NewServer(soloSrv)
	defer func() {
		_ = soloSrv.Close()
		soloTS.Close()
	}()

	soloCtx, soloCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer soloCancel()
	start := time.Now()
	snaps, err := soloSrv.FetchSockets(soloCtx)
	if err != nil || len(snaps) != 0 || time.Since(start) > 100*time.Millisecond {
		t.Fatalf("base ClusterAdapter 0-peer FetchSockets = (len=%d, err=%v, dur=%v), want immediate empty/nil", len(snaps), err, time.Since(start))
	}
	acks, err := soloSrv.ServerSideEmitWithAck(soloCtx, "nobody-home")
	if err != nil || len(acks) != 0 || time.Since(start) > 100*time.Millisecond {
		t.Fatalf("base ClusterAdapter 0-peer ServerSideEmitWithAck = (len=%d, err=%v), want immediate empty/nil", len(acks), err)
	}

	// 2. Base ClusterAdapter with 3 peers aggregates all 3 peers!
	bus := NewInMemoryClusterBus()
	defer bus.Close()
	var srvs []*Server
	var tss []*httptest.Server
	for i := 0; i < 4; i++ {
		id := "base-node-" + string(rune('A'+i))
		s := NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapter(n, bus, ClusterAdapterOptions{
					ServerID:       id,
					RequestTimeout: 500 * time.Millisecond,
				})
			},
			Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
		})
		s.OnServerSideEvent("echo", func(ev ServerSideEvent) {
			if ev.HasAck {
				_ = ev.Ack(id)
			}
		})
		s.OnConnection(func(sock *Socket) {
			// Deliberately never answer "no-ack" to test Timeout(0) and cross-node ackID isolation.
			sock.On("local-ack-me", func(ev Event) {
				var v string
				_ = ev.Decode(&v)
				if ev.HasAck {
					_ = ev.Ack("ack:" + v)
				}
			})
		})
		hs := httptest.NewServer(s)
		srvs = append(srvs, s)
		tss = append(tss, hs)
	}
	defer func() {
		for i := range srvs {
			_ = srvs[i].Close()
			tss[i].Close()
		}
	}()

	var clients []*testWSClient
	for i := 0; i < 4; i++ {
		c, _ := dialSocketIOWS(t, tss[i].URL, "")
		_ = c.connectMain("")
		clients = append(clients, c)
	}
	time.Sleep(30 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	allRemote, err := srvs[0].FetchSockets(ctx)
	if err != nil || len(allRemote) != 4 {
		t.Fatalf("base ClusterAdapter 3-peer FetchSockets = (len=%d, err=%v), want 4/nil", len(allRemote), err)
	}
	// Timeout(0).FetchSockets across cluster must return ErrClusterTimeout immediately!
	t0 := time.Now()
	_, t0Err := srvs[0].Timeout(0).FetchSockets(context.Background())
	if !errors.Is(t0Err, ErrClusterTimeout) || time.Since(t0) > 100*time.Millisecond {
		t.Fatalf("Timeout(0).FetchSockets = (err=%v, dur=%v), want immediate ErrClusterTimeout", t0Err, time.Since(t0))
	}
	// ServerSideEmitWithAck from srvs[0] collects all 3 peers!
	replies, err := srvs[0].ServerSideEmitWithAck(ctx, "echo")
	if err != nil || len(replies) != 3 {
		t.Fatalf("base ClusterAdapter 3-peer ServerSideEmitWithAck = (len=%d, err=%v), want 3/nil", len(replies), err)
	}

	// 3. Cross-node BroadcastWithAck allocates fresh local ackID without colliding with local EmitWithAck on peer!
	peerSock := srvs[1].Sockets().Sockets()[0]
	peerAckDone := make(chan string, 1)
	go func() {
		// Concurrent local EmitWithAck on node 1 while node 0 runs BroadcastWithAck!
		res, err := peerSock.EmitWithAck(ctx, "local-ack-me", "from-node1")
		if err != nil {
			peerAckDone <- "ERR:" + err.Error()
			return
		}
		var got string
		_ = res.Decode(&got)
		peerAckDone <- got
	}()
	// Answer node 1's local-ack-me on client 1 while answering BroadcastWithAck from node 0.
	_, f1 := clients[1].readNonPing()
	// Ack whichever arrived first, then the second.
	ackFrame := func(frame string) string {
		idx := strings.IndexByte(frame, '[')
		var arr []any
		_ = json.Unmarshal([]byte(frame[idx:]), &arr)
		if len(arr) >= 2 && arr[0] == "local-ack-me" && arr[1] == "from-node1" {
			return "43" + frame[2:idx] + `["ack:from-node1"]`
		}
		return "43" + frame[2:idx] + `["bc-ack"]`
	}
	clients[1].sendText(ackFrame(f1))
	// Drain remaining clients (0, 2, 3) BroadcastWithAck requests concurrently!
	var wg sync.WaitGroup
	for _, ci := range []int{0, 2, 3} {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, fr := clients[idx].readNonPing()
			clients[idx].sendText(ackFrame(fr))
		}(ci)
	}
	// Client 1 also receives the second frame (either bc-msg or from-node1).
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, f1b := clients[1].readNonPing()
		clients[1].sendText(ackFrame(f1b))
	}()
	bcRes, bcErr := srvs[0].EmitWithAck(ctx, "local-ack-me", "bc-msg")
	wg.Wait()
	if bcErr != nil || len(bcRes) != 4 {
		t.Fatalf("cross-node EmitWithAck = (len=%d, err=%v), want 4/nil", len(bcRes), bcErr)
	}
	if got := <-peerAckDone; got != "ack:from-node1" {
		t.Fatalf("concurrent local EmitWithAck on peer collided with remote BroadcastWithAck: got %q", got)
	}

	// 4. ClusterAdapter.Init() failure cleans up cleanly and allows retry!
	faultBus := &failOnceBus{InMemoryClusterBus: NewInMemoryClusterBus(), failNext: true}
	testSrv := NewServer(Config{Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second}})
	defer testSrv.Close()
	ca := NewClusterAdapter(testSrv.Sockets(), faultBus, ClusterAdapterOptions{ServerID: "retry-node"})
	if err := ca.Init(); err == nil {
		t.Fatalf("expected Init() with failing bus.Subscribe to fail")
	}
	// Retry with fresh valid Subscribe must succeed because Init() cleaned up instead of poisoning initialized=true!
	if err := ca.Init(); err != nil {
		t.Fatalf("expected retry Init() after failure to succeed, got %v", err)
	}
	_ = ca.Close()
}

type failOnceBus struct {
	*InMemoryClusterBus
	failNext bool
}

func (f *failOnceBus) Subscribe(ctx context.Context, uid, nsp string, onMsg func(ClusterMessage), onResp func(ClusterResponse)) error {
	if f.failNext {
		f.failNext = false
		return errors.New("transient subscribe failure")
	}
	return f.InMemoryClusterBus.Subscribe(ctx, uid, nsp, onMsg, onResp)
}

func TestSocketIOGoroutineLeakStability(t *testing.T) {
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	bus := NewInMemoryClusterBus()
	defer bus.Close()

	for cycle := 0; cycle < 4; cycle++ {
		srv := NewServer(Config{
			CleanupEmptyChildNamespaces: true,
			ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: 2 * time.Second,
			},
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapterWithHeartbeat(n, bus, ClusterAdapterOptions{
					HeartbeatInterval: 50 * time.Millisecond,
					HeartbeatTimeout:  200 * time.Millisecond,
					RequestTimeout:    200 * time.Millisecond,
				})
			},
			Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
		})

		// Register middleware that rejects bad auth and slow-aborts on "abort".
		srv.Use(func(s *Socket) error {
			var a struct {
				Mode string `json:"mode"`
			}
			_ = s.Handshake().DecodeAuth(&a)
			if a.Mode == "reject" {
				return NewConnectError("denied", map[string]any{"code": 401})
			}
			if a.Mode == "abort" {
				// Client drops while middleware is running.
				time.Sleep(10 * time.Millisecond)
			}
			return nil
		})
		srv.OnConnection(func(s *Socket) {
			_ = s.Join("r1")
			s.On("echo", func(ev Event) {
				var v string
				_ = ev.Decode(&v)
				if ev.HasAck {
					_ = ev.Ack(v)
				}
			})
		})
		srv.OfRegExp(regexp.MustCompile(`^/dyn/\d+$`))

		ts := httptest.NewServer(srv)

		// 1. Normal connect + event + ack + disconnect + recovery cycle.
		c1, _ := dialSocketIOWS(t, ts.URL, "")
		_ = c1.connectMain("")
		c1.sendText(`420["echo","hi"]`)
		_, _ = c1.readNonPing()
		c1.sendText("41")
		_ = c1.conn.Close(websocket.StatusNormalClosure, "")

		// 2. Rejected middleware connect (must cancel sock.ctx -> no context.children leak!).
		cBad, _ := dialSocketIOWS(t, ts.URL, "")
		cBad.sendText(`40{"mode":"reject"}`)
		_, _ = cBad.readNonPing()
		_ = cBad.conn.CloseNow()

		// 3. Client drops mid-middleware + dynamic child namespace cleanup.
		cDyn, _ := dialSocketIOWS(t, ts.URL, "")
		cDyn.sendText(`40/dyn/1,{"mode":"abort"}`)
		time.Sleep(5 * time.Millisecond)
		_ = cDyn.conn.CloseNow()

		// 4. Timeout(0) EmitWithAck & FetchSockets + concurrent SetAdapter (must not leak cleanup loops!).
		_, _ = srv.Timeout(5*time.Millisecond).EmitWithAck(context.Background(), "no-ack")
		_, _ = srv.FetchSockets(context.Background())
		srv.SetAdapter(func(n *Namespace) Adapter {
			return NewMemoryAdapter(n)
		})

		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Shutdown(shutCtx)
		shutCancel()
		ts.Close()
	}

	after := waitSocketIOGoroutinesToSettle(t, baseline, 4)
	if after > baseline+4 {
		t.Fatalf("goroutine leak detected in socketio: baseline=%d after=%d", baseline, after)
	}
}
