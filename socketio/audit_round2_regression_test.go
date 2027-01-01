package socketio

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestAuditRound2SocketEmitReturnsMarshalErrorAndVolatileAckCallback(t *testing.T) {
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})
	defer srv.Close()

	sockCh := make(chan *Socket, 1)
	srv.OnConnection(func(s *Socket) { sockCh <- s })
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c.conn.CloseNow()
	s := <-sockCh

	// 1. Socket.Emit with unencodable payload (chan) must return a JSON marshal error instead of nil.
	err := s.Emit("bad-chan", make(chan int))
	if err == nil || !strings.Contains(err.Error(), "unsupported type") {
		t.Fatalf("expected JSON unsupported type error from Socket.Emit, got %v", err)
	}

	// EmitWithAckCallback with unencodable payload must also return error AND invoke callback with error.
	cbErrCh := make(chan error, 1)
	err = s.EmitWithAckCallback("bad-cb", func(_ []any, cbErr error) {
		cbErrCh <- cbErr
	}, make(chan int))
	if err == nil {
		t.Fatal("expected JSON marshal error from EmitWithAckCallback")
	}
	select {
	case cbErr := <-cbErrCh:
		if cbErr == nil {
			t.Fatal("expected non-nil error passed to EmitWithAckCallback cb on marshal failure")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("EmitWithAckCallback cb not invoked on marshal failure")
	}

	// 2. Volatile().EmitWithAckCallback and Volatile().EmitWithAck on a non-writable transport must return ErrVolatileDropped immediately.
	// Disconnect the client conn so transport is no longer open/writable, then restore s.connected=true in unit test
	// to deterministically test non-writable transport behavior.
	_ = c.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool { return !s.Connected() }, "socket disconnected")
	s.mu.Lock()
	s.connected = true
	s.closing = false
	s.mu.Unlock()

	volCbErr := make(chan error, 1)
	err = s.Volatile().EmitWithAckCallback("vol-ev", func(_ []any, cbErr error) {
		volCbErr <- cbErr
	})
	if !errors.Is(err, ErrVolatileDropped) {
		t.Fatalf("expected ErrVolatileDropped from Volatile().EmitWithAckCallback, got %v", err)
	}
	select {
	case cbErr := <-volCbErr:
		if !errors.Is(cbErr, ErrVolatileDropped) {
			t.Fatalf("expected ErrVolatileDropped in callback, got %v", cbErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected immediate callback invocation on Volatile().EmitWithAckCallback drop")
	}
	if len(s.acks) != 0 {
		t.Fatalf("expected 0 leaked ack entries after volatile drop, got %d", len(s.acks))
	}

	if _, err := s.Volatile().EmitWithAck(context.Background(), "vol-ask"); !errors.Is(err, ErrVolatileDropped) {
		t.Fatalf("expected ErrVolatileDropped from Volatile().EmitWithAck, got %v", err)
	}
}

func TestAuditRound2ClusterEmitterNilCtxNoLeakAndCloseRace(t *testing.T) {
	bus := NewInMemoryClusterBus()

	// Track exact active subscriber count on bus using a tiny wrapper around InMemoryClusterBus.
	var subCount int
	var subMu sync.Mutex
	trackedBus := &countingSubClusterBus{
		ClusterBus: bus,
		onSub: func() {
			subMu.Lock()
			subCount++
			subMu.Unlock()
		},
		onUnsub: func() {
			subMu.Lock()
			subCount--
			subMu.Unlock()
		},
	}

	// 1. Passing ctx == nil to EmitWithAck / ServerSideEmitWithAck / FetchSocketsContext must NEVER panic on timeout!
	var nilCtx context.Context
	em := NewClusterEmitter(trackedBus, "/")
	if _, err := em.To("r1").Timeout(30*time.Millisecond).EmitWithAck(nilCtx, "ev"); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("expected ErrAckTimeout on nil ctx EmitWithAck (no panic), got %v", err)
	}
	if _, err := em.ServerSideEmitWithAck(nilCtx, "ev", 30*time.Millisecond); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("expected ErrAckTimeout on nil ctx ServerSideEmitWithAck, got %v", err)
	}
	if _, err := em.To("r1").Timeout(30 * time.Millisecond).FetchSocketsContext(nilCtx); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("expected ErrAckTimeout on nil ctx FetchSocketsContext, got %v", err)
	}
	// Also test nil ctx without explicit timeout (defaultClusterTimeout -> ErrClusterTimeout).
	emDef := NewClusterEmitter(trackedBus, "/")
	if _, err := emDef.EmitWithAck(nilCtx, "ev"); !errors.Is(err, ErrClusterTimeout) {
		t.Fatalf("expected ErrClusterTimeout on nil ctx EmitWithAck without timeout, got %v", err)
	}

	// 2. Zero leaked subscriptions on bus after RPC calls complete (even without calling em.Close())!
	subMu.Lock()
	leaked := subCount
	subMu.Unlock()
	if leaked != 0 {
		t.Fatalf("expected 0 leaked ClusterBus subscriptions after RPC completion, got %d", leaked)
	}

	// 3. Close() concurrently with an in-flight RPC waiting on a silent client must unblock cleanly and leave 0 emitter subscriptions.
	srv := NewServer(Config{
		PingInterval: 2 * time.Second,
		PingTimeout:  2 * time.Second,
		Adapter: NewClusterAdapterFactory(bus, ClusterAdapterOptions{
			HeartbeatInterval: 100 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
		}),
	})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()
	if err := srv.Sockets().Adapter().Init(); err != nil {
		t.Fatal(err)
	}
	// Connect a client that never acknowledges events so EmitWithAck stays genuinely in-flight.
	cli, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer cli.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool { return len(srv.Sockets().Sockets()) == 1 }, "client connected")

	em2 := NewClusterEmitter(trackedBus, "/")
	errCh := make(chan error, 1)
	go func() {
		_, err := em2.EmitWithAck(context.Background(), "never-acked")
		errCh <- err
	}()
	time.Sleep(30 * time.Millisecond)
	_ = em2.Close()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrClusterClosed) {
			t.Fatalf("expected ErrClusterClosed when ClusterEmitter.Close() cancels in-flight RPC, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("in-flight ClusterEmitter RPC hung after Close()")
	}

	// Subsequent RPC after Close() returns ErrClusterClosed immediately.
	if _, err := em2.EmitWithAck(context.Background(), "after-close"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed after Close(), got %v", err)
	}

	subMu.Lock()
	leaked2 := subCount
	subMu.Unlock()
	if leaked2 != 0 {
		t.Fatalf("expected 0 leaked emitter subscriptions on trackedBus after Close(), got %d", leaked2)
	}

	// Of() shares lifecycle state: closing parent emitter cancels in-flight RPC started via em2.Of(...).
	emOf := em2.Of("/chat")
	if _, err := emOf.EmitWithAck(context.Background(), "after-parent-close"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from em2.Of(...) after parent em2.Close(), got %v", err)
	}
}

func TestAuditRound3AsyncNamespaceMiddlewareAfterShutdownNoResurrect(t *testing.T) {
	srv := NewServer(Config{PingInterval: 2 * time.Second, PingTimeout: 2 * time.Second})

	entered := make(chan struct{}, 1)
	releaseMW := make(chan struct{})
	nsp := srv.Of("/async", nil)
	nsp.Use(func(s *Socket, next func(err error)) {
		entered <- struct{}{}
		<-releaseMW
		next(nil)
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Dial Engine.IO + send Socket.IO CONNECT to /async so middleware blocks on releaseMW.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/socket.io/?EIO=4&transport=websocket"
	eioConn, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer eioConn.CloseNow()
	if _, _, err := eioConn.Read(context.Background()); err != nil { // open packet
		t.Fatal(err)
	}

	if err := eioConn.Write(context.Background(), websocket.MessageText, []byte("40/async,{}")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("async namespace middleware was not entered")
	}

	// Shut down server while async middleware is still pending.
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Unblock middleware after shutdown: socket MUST NOT be resurrected into nsp or adapter.
	close(releaseMW)
	time.Sleep(40 * time.Millisecond)

	if len(nsp.Sockets()) != 0 {
		t.Fatalf("expected 0 sockets in namespace after Shutdown + async middleware release, got %d", len(nsp.Sockets()))
	}
	if rooms := nsp.Adapter().(*MemoryAdapter).Rooms(); len(rooms) != 0 {
		t.Fatalf("expected empty adapter rooms after Shutdown + async middleware release, got %v", rooms)
	}
}

func TestAuditRound3ClusterEmitterCloseBlocksAllPublishMethods(t *testing.T) {
	bus := NewInMemoryClusterBus()
	em := NewClusterEmitter(bus, "/")
	emChat := em.Of("/chat")
	emRoom := em.To("room1")

	if err := em.Close(); err != nil {
		t.Fatal(err)
	}

	if err := em.Emit("ev"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed em.Emit, got %v", err)
	}
	if err := emChat.Emit("ev"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed emChat.Emit, got %v", err)
	}
	if err := emRoom.Emit("ev"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed emRoom.Emit, got %v", err)
	}
	if err := em.SocketsJoin("r"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed em.SocketsJoin, got %v", err)
	}
	if err := emRoom.SocketsLeave("r"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed emRoom.SocketsLeave, got %v", err)
	}
	if err := em.DisconnectSockets(true); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed em.DisconnectSockets, got %v", err)
	}
	if err := emRoom.DisconnectSockets(); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed emRoom.DisconnectSockets, got %v", err)
	}
	if err := em.ServerSideEmit("srv-ev"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed em.ServerSideEmit, got %v", err)
	}
	if err := emChat.To("r").ServerSideEmit("srv-ev"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed emChat.To().ServerSideEmit, got %v", err)
	}
	if err := emRoom.SocketsJoin("r"); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from closed emRoom.SocketsJoin, got %v", err)
	}
}

type countingSubClusterBus struct {
	ClusterBus
	onSub   func()
	onUnsub func()
}

func (b *countingSubClusterBus) Subscribe(onMsg func(ClusterMessage, string), onResp func(ClusterResponse)) (func(), error) {
	b.onSub()
	u, err := b.ClusterBus.Subscribe(onMsg, onResp)
	if err != nil {
		b.onUnsub()
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			u()
			b.onUnsub()
		})
	}, nil
}

func (b *countingSubClusterBus) SubscribeNode(uid ServerID, onMsg func(ClusterMessage, string), onResp func(ClusterResponse)) (func(), error) {
	b.onSub()
	u, err := b.ClusterBus.(*InMemoryClusterBus).SubscribeNode(uid, onMsg, onResp)
	if err != nil {
		b.onUnsub()
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			u()
			b.onUnsub()
		})
	}, nil
}
