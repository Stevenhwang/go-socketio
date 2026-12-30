package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// toggleableClusterBus wraps InMemoryClusterBus and allows injecting Publish/PublishResponse errors.
type toggleableClusterBus struct {
	*InMemoryClusterBus
	mu            sync.Mutex
	failPublish   error
	failResponse  error
	publishedMsgs []ClusterMessage
}

func newToggleableClusterBus() *toggleableClusterBus {
	return &toggleableClusterBus{InMemoryClusterBus: NewInMemoryClusterBus()}
}

func (b *toggleableClusterBus) Publish(ctx context.Context, msg ClusterMessage) (string, error) {
	b.mu.Lock()
	err := b.failPublish
	b.publishedMsgs = append(b.publishedMsgs, msg)
	b.mu.Unlock()
	if err != nil {
		return "", err
	}
	return b.InMemoryClusterBus.Publish(ctx, msg)
}

func (b *toggleableClusterBus) PublishResponse(ctx context.Context, requesterUID ServerID, resp ClusterResponse) error {
	b.mu.Lock()
	err := b.failResponse
	b.mu.Unlock()
	if err != nil {
		return err
	}
	return b.InMemoryClusterBus.PublishResponse(ctx, requesterUID, resp)
}

func (b *toggleableClusterBus) setErrors(pubErr, respErr error) {
	b.mu.Lock()
	b.failPublish = pubErr
	b.failResponse = respErr
	b.mu.Unlock()
}

type mockSessionStore struct {
	mu        sync.Mutex
	sessions  map[PrivateSessionID]*Session
	restored  int
	persisted int
	recorded  int
	err       error
}

func newMockSessionStore() *mockSessionStore {
	return &mockSessionStore{sessions: make(map[PrivateSessionID]*Session)}
}

func (m *mockSessionStore) PersistSession(_ context.Context, _ string, session SessionToPersist) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.persisted++
	m.sessions[session.PID] = &Session{
		SID:           session.SID,
		PID:           session.PID,
		Rooms:         session.Rooms,
		Data:          session.Data,
		MissedPackets: [][]any{},
	}
	return nil
}

func (m *mockSessionStore) RecordPacket(_ context.Context, _ string, _ Offset, _ []any, _ BroadcastOptions, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.recorded++
	return nil
}

func (m *mockSessionStore) RestoreSession(_ context.Context, _ string, pid PrivateSessionID, _ Offset) (*Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	m.restored++
	return m.sessions[pid], nil
}

func TestCovClusterTwoNodeRPCsAndRemoteSocketOps(t *testing.T) {
	bus := NewInMemoryClusterBus()
	clusterOpts := ClusterAdapterOptions{
		HeartbeatInterval: 5 * time.Second,
		HeartbeatTimeout:  30 * time.Second,
	}

	var ad1, ad2 *ClusterAdapterWithHeartbeat
	srv1 := NewServer(Config{
		Adapter: func(nsp *Namespace) Adapter {
			ad1 = NewClusterAdapterWithHeartbeat(nsp, bus, clusterOpts, nil)
			return ad1
		},
	})
	defer srv1.Close()

	srv2 := NewServer(Config{
		Adapter: func(nsp *Namespace) Adapter {
			ad2 = NewClusterAdapterWithHeartbeat(nsp, bus, clusterOpts, nil)
			return ad2
		},
	})
	defer srv2.Close()

	var ssePlain atomic.Int32
	srv1.OnServerSideEvent("plain-ping", func(args []any, _ AckFunc) {
		if len(args) > 0 && args[0] == "hello-cluster" {
			ssePlain.Add(1)
		}
	})
	srv2.OnServerSideEvent("plain-ping", func(args []any, _ AckFunc) {
		if len(args) > 0 && args[0] == "hello-cluster" {
			ssePlain.Add(1)
		}
	})
	srv1.OnServerSideEvent("ask-node", func(args []any, ack AckFunc) {
		if ack != nil {
			ack("from-node1")
		}
	})
	srv2.OnServerSideEvent("ask-node", func(args []any, ack AckFunc) {
		if ack != nil {
			ack("from-node2")
		}
	})

	ts1 := httptest.NewServer(srv1)
	defer ts1.Close()
	ts2 := httptest.NewServer(srv2)
	defer ts2.Close()

	c1, _ := dialSocketIO(t, ts1.URL, "/", `{"node":1}`)
	defer c1.conn.CloseNow()
	c2, _ := dialSocketIO(t, ts2.URL, "/", `{"node":2}`)
	defer c2.conn.CloseNow()

	ctx := context.Background()

	// Register handlers on both clients so they can ack server->client requests.
	clientAckLoop := func(c *testWSClient, prefix string) {
		go func() {
			for {
				_, frame, err := readWSNonPing(ctx, c.conn)
				if err != nil {
					return
				}
				s := string(frame)
				if !strings.HasPrefix(s, "42") {
					continue
				}
				rest := s[2:]
				idx := strings.IndexByte(rest, '[')
				if idx <= 0 {
					continue
				}
				ackID := rest[:idx]
				payload := rest[idx:]
				if strings.HasPrefix(payload, `["ask-client"`) {
					_ = writeWSText(ctx, c.conn, "43"+ackID+`["`+prefix+`"]`)
				} else if strings.HasPrefix(payload, `["rem-ev"`) {
					// no ack
				} else if strings.HasPrefix(payload, `["rem-ack"`) {
					_ = writeWSText(ctx, c.conn, "43"+ackID+`["acked-`+prefix+`"]`)
				} else if strings.HasPrefix(payload, `["bye"`) {
					_ = writeWSText(ctx, c.conn, "43"+ackID+`["bye-`+prefix+`"]`)
				}
			}
		}()
	}
	go clientAckLoop(c1, "c1")
	go clientAckLoop(c2, "c2")

	waitForCondition(t, time.Second, func() bool {
		return len(srv1.Sockets().allSockets()) == 1 && len(srv2.Sockets().allSockets()) == 1
	}, "both cluster clients connected")

	if ad1.UID() == "" || ad1.ServerID() != ad1.UID() {
		t.Fatalf("unexpected adapter UID/ServerID: %q / %q", ad1.UID(), ad1.ServerID())
	}

	// 1. Cross-node BroadcastWithAck (covers BroadcastWithAck, broadcastWithAckCancelable, onMessage, onResponse).
	acks, err := srv1.Timeout(2*time.Second).EmitWithAck(ctx, "ask-client")
	if err != nil {
		t.Fatalf("cross-node EmitWithAck failed: %v", err)
	}
	if len(acks) != 2 {
		t.Fatalf("expected 2 cross-node acks, got %d (%#v)", len(acks), acks)
	}

	// Direct BroadcastWithAck call with nil packet and local-only.
	if err := ad1.BroadcastWithAck(nil, BroadcastOptions{}, func(n int) {}, func([]any) {}); err != nil {
		t.Fatalf("BroadcastWithAck(nil) failed: %v", err)
	}
	if err := ad1.BroadcastWithAck(&Packet{Type: PacketEvent, Data: []any{"local-ack"}}, BroadcastOptions{Flags: BroadcastFlags{Local: true}}, func(int) {}, func([]any) {}); err != nil {
		t.Fatalf("BroadcastWithAck local failed: %v", err)
	}

	// 2. Cross-node FetchSockets -> exercise REMOTE Socket methods (Join, Leave, Emit, EmitWithAck, Disconnect).
	remotes, err := srv1.FetchSocketsContext(ctx)
	if err != nil || len(remotes) != 2 {
		t.Fatalf("expected 2 remote sockets across cluster, got %d err=%v", len(remotes), err)
	}
	var remoteOnNode2, localOnNode1 *RemoteSocket
	for _, rs := range remotes {
		if rs.local == nil {
			remoteOnNode2 = rs
		} else {
			localOnNode1 = rs
		}
	}
	if remoteOnNode2 == nil || localOnNode1 == nil {
		t.Fatalf("expected both local and remote sockets: local=%v remote=%v", localOnNode1, remoteOnNode2)
	}

	if err := remoteOnNode2.Join("r-remote"); err != nil {
		t.Fatalf("remote Join failed: %v", err)
	}
	if err := remoteOnNode2.Leave("r-remote"); err != nil {
		t.Fatalf("remote Leave failed: %v", err)
	}
	if err := remoteOnNode2.Emit("rem-ev", "hi"); err != nil {
		t.Fatalf("remote Emit failed: %v", err)
	}
	remAck, err := remoteOnNode2.EmitWithAck(ctx, "rem-ack", "ping")
	if err != nil || remAck != "acked-c2" {
		t.Fatalf("unexpected remote EmitWithAck: %v err=%v", remAck, err)
	}

	// Verify RemoteSocket.Disconnect(false) on remote socket (r.local == nil).
	if err := remoteOnNode2.Disconnect(false); err != nil {
		t.Fatalf("remote Disconnect failed: %v", err)
	}
	waitForCondition(t, time.Second, func() bool {
		return len(srv2.Sockets().allSockets()) == 0
	}, "remote socket disconnected on node2")

	// Verify RemoteSocket.Disconnect(false) on local socket (r.local != nil).
	if err := localOnNode1.Disconnect(false); err != nil {
		t.Fatalf("local Disconnect failed: %v", err)
	}
	waitForCondition(t, time.Second, func() bool {
		return len(srv1.Sockets().allSockets()) == 0
	}, "local socket disconnected on node1")

	// Reconnect a client on node2 for DisconnectSockets test.
	c2b, _ := dialSocketIO(t, ts2.URL, "/", `{"node":2,"again":true}`)
	defer c2b.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool {
		return len(srv2.Sockets().allSockets()) == 1
	}, "c2b connected")

	// 3. Cross-node ServerSideEmit (plain + ack callback + typed-nil AckFunc) & ServerSideEmitWithAck.
	if err := srv1.ServerSideEmit("plain-ping", "hello-cluster"); err != nil {
		t.Fatalf("ServerSideEmit plain failed: %v", err)
	}
	ackDone := make(chan []any, 1)
	if err := ad1.ServerSideEmit([]any{"ask-node", "hi", AckFunc(func(args ...any) {
		ackDone <- args
	})}); err != nil {
		t.Fatalf("ServerSideEmit with ackCb failed: %v", err)
	}
	select {
	case res := <-ackDone:
		if len(res) == 0 || res[0] != "from-node2" {
			t.Fatalf("unexpected ServerSideEmit ackCb result: %#v", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ServerSideEmit ackCb")
	}
	var nilAck AckFunc
	if err := ad1.ServerSideEmit([]any{"plain-ping", "hello-cluster", nilAck}); err != nil {
		t.Fatalf("ServerSideEmit typed-nil AckFunc failed: %v", err)
	}
	waitForCondition(t, time.Second, func() bool { return ssePlain.Load() >= 2 }, "plain server-side events delivered")

	resps, err := ad1.ServerSideEmitWithAck(ctx, time.Second, []any{"ask-node", "check"})
	if err != nil || len(resps) != 1 || resps[0] != "from-node2" {
		t.Fatalf("unexpected ServerSideEmitWithAck: %#v err=%v", resps, err)
	}

	// 4. Cross-node DisconnectSockets (covers ClusterAdapterWithHeartbeat.DisconnectSockets).
	if err := srv1.DisconnectSockets(true); err != nil {
		t.Fatalf("DisconnectSockets failed: %v", err)
	}
	waitForCondition(t, time.Second, func() bool {
		return len(srv2.Sockets().allSockets()) == 0
	}, "DisconnectSockets propagated to node2")
}

func TestCovClusterAdapterTimeoutsErrorsAndLifecycle(t *testing.T) {
	bus := newToggleableClusterBus()
	store := newMockSessionStore()

	srv := NewServer(Config{
		ConnectionStateRecovery: RecoveryConfig{
			Enabled: true,
		},
		Adapter: func(nsp *Namespace) Adapter {
			return NewClusterAdapterWithHeartbeat(nsp, bus, ClusterAdapterOptions{
				HeartbeatInterval: 5 * time.Second,
				HeartbeatTimeout:  30 * time.Second,
			}, store)
		},
	})
	defer srv.Close()
	nsp := srv.Of("/cluster-test")
	if err := nsp.InitError(); err != nil {
		t.Fatalf("namespace init failed: %v", err)
	}
	ad := nsp.getAdapter().(*ClusterAdapterWithHeartbeat)

	ctx := context.Background()

	// 1. RestoreSession with custom SessionStore (hit + error).
	store.sessions["pid-1"] = &Session{SID: "sid-1", PID: "pid-1", Rooms: []Room{"r1"}}
	if s, err := ad.RestoreSession(ctx, "pid-1", "off-1"); err != nil || s == nil || s.PID != "pid-1" {
		t.Fatalf("unexpected RestoreSession hit: %+v err=%v", s, err)
	}
	store.err = errors.New("redis down")
	if _, err := ad.RestoreSession(ctx, "pid-1", "off-1"); err == nil {
		t.Fatal("expected RestoreSession error from store")
	}
	store.err = nil

	// 2. FetchSockets & ServerSideEmitWithAck basic guard branches.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ad.FetchSockets(BroadcastOptions{Context: cctx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	var nilCtx context.Context
	if resps, err := ad.ServerSideEmitWithAck(nilCtx, time.Second, []any{"ev"}); err != nil || len(resps) != 0 {
		t.Fatalf("expected empty resps with 0 peers, got %#v err=%v", resps, err)
	}
	if _, err := ad.ServerSideEmitWithAck(cctx, time.Second, []any{"ev"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if err := ad.ServerSideEmit(nil); err != nil {
		t.Fatalf("expected nil for empty packet, got %v", err)
	}
	if err := ad.ServerSideEmit([]any{"connect"}); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	// Unresponsive peer -> FetchSockets local-only vs timeout vs cancel vs publish error.
	deadPeer := ServerID("dead-node-uid")
	ad.onMessage(ClusterMessage{UID: deadPeer, NSP: "/cluster-test", Type: MessageTypeHeartbeat}, "")
	if len(ad.nodesMap) != 1 {
		t.Fatalf("expected 1 tracked peer, got %d", len(ad.nodesMap))
	}
	if socks, err := ad.FetchSockets(BroadcastOptions{Flags: BroadcastFlags{Local: true}}); err != nil || len(socks) != 0 {
		t.Fatalf("unexpected local FetchSockets: %#v err=%v", socks, err)
	}

	// FetchSockets timeout when dead peer never replies.
	shortFetchTO := 30 * time.Millisecond
	_, err := ad.FetchSockets(BroadcastOptions{Flags: BroadcastFlags{Timeout: &shortFetchTO}})
	if !errors.Is(err, ErrClusterTimeout) {
		t.Fatalf("expected ErrClusterTimeout on FetchSockets, got %v", err)
	}

	// FetchSockets canceled while waiting for dead peer.
	cctx2, cancel2 := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel2()
	if _, err := ad.FetchSockets(BroadcastOptions{Context: cctx2}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on FetchSockets, got %v", err)
	}

	// ServerSideEmitWithAck timeout & cancel & publish error.
	if _, err := ad.ServerSideEmitWithAck(ctx, 30*time.Millisecond, []any{"slow"}); !errors.Is(err, ErrClusterTimeout) {
		t.Fatalf("expected ErrClusterTimeout on ServerSideEmitWithAck, got %v", err)
	}
	cctx3, cancel3 := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel3()
	if _, err := ad.ServerSideEmitWithAck(cctx3, time.Second, []any{"slow"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on ServerSideEmitWithAck, got %v", err)
	}

	// Publish error paths.
	pubTO := 200 * time.Millisecond
	bus.setErrors(errors.New("pub fail"), errors.New("resp fail"))
	if _, err := ad.FetchSockets(BroadcastOptions{Flags: BroadcastFlags{Timeout: &pubTO}}); err == nil {
		t.Fatal("expected FetchSockets publish error")
	}
	if _, err := ad.ServerSideEmitWithAck(ctx, 200*time.Millisecond, []any{"ev"}); err == nil {
		t.Fatal("expected ServerSideEmitWithAck publish error")
	}
	if err := ad.ServerSideEmit([]any{"plain"}); err == nil {
		t.Fatal("expected ServerSideEmit publish error")
	}
	if err := ad.BroadcastWithAck(&Packet{Type: PacketEvent, Data: []any{"ev"}}, BroadcastOptions{}, nil, nil); err == nil {
		t.Fatal("expected BroadcastWithAck publish error")
	}
	// ServerSideEmit with ackCb when publish fails -> callback receives error.
	errAckCh := make(chan []any, 1)
	if err := ad.ServerSideEmit([]any{"ev", AckFunc(func(args ...any) { errAckCh <- args })}); err != nil {
		t.Fatalf("ServerSideEmit ackCb launch failed: %v", err)
	}
	select {
	case args := <-errAckCh:
		if len(args) == 0 {
			t.Fatal("expected error arg in ackCb on publish failure")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for errAckCh")
	}
	bus.setErrors(nil, errors.New("resp fail"))

	// 3. removeNode completes pending FetchSockets and ServerSideEmitWithAck cleanly!
	longTO := 2 * time.Second
	fetchDone := make(chan error, 1)
	go func() {
		_, err := ad.FetchSockets(BroadcastOptions{Flags: BroadcastFlags{Timeout: &longTO}})
		fetchDone <- err
	}()
	sseDone := make(chan error, 1)
	go func() {
		_, err := ad.ServerSideEmitWithAck(ctx, 2*time.Second, []any{"ev"})
		sseDone <- err
	}()
	waitForCondition(t, time.Second, func() bool {
		ad.reqMu.Lock()
		defer ad.reqMu.Unlock()
		return len(ad.customRequests) == 2
	}, "2 pending customRequests registered")
	// Simulate ADAPTER_CLOSE from deadPeer!
	ad.onMessage(ClusterMessage{UID: deadPeer, NSP: "/cluster-test", Type: MessageTypeAdapterClose}, "")
	if err := <-fetchDone; err != nil {
		t.Fatalf("expected clean completion on removeNode for FetchSockets, got %v", err)
	}
	if err := <-sseDone; err != nil {
		t.Fatalf("expected clean completion on removeNode for ServerSideEmitWithAck, got %v", err)
	}

	// 4. Defensive onMessage / onResponse / publishResponse / cancelAllPending paths.
	// Wrong UID / wrong NSP / InitialHeartbeat / malformed JSON payloads.
	ad.onMessage(ClusterMessage{UID: ad.uid, NSP: "/cluster-test", Type: MessageTypeHeartbeat}, "")
	ad.onMessage(ClusterMessage{UID: "other", NSP: "/wrong", Type: MessageTypeHeartbeat}, "")
	ad.onMessage(ClusterMessage{UID: "other", NSP: "/cluster-test", Type: MessageTypeInitialHeartbeat}, "")
	ad.onMessage(ClusterMessage{UID: "other", NSP: "/cluster-test", Type: MessageTypeBroadcast, Data: json.RawMessage(`{bad`)}, "")
	ad.onMessage(ClusterMessage{UID: "other", NSP: "/cluster-test", Type: MessageTypeSocketsJoin, Data: json.RawMessage(`{bad`)}, "")
	ad.onMessage(ClusterMessage{UID: "other", NSP: "/cluster-test", Type: MessageTypeSocketsLeave, Data: json.RawMessage(`{bad`)}, "")
	ad.onMessage(ClusterMessage{UID: "other", NSP: "/cluster-test", Type: MessageTypeDisconnectSockets, Data: json.RawMessage(`{bad`)}, "")
	ad.onMessage(ClusterMessage{UID: "other", NSP: "/cluster-test", Type: MessageTypeFetchSockets, Data: json.RawMessage(`{bad`)}, "")
	ad.onMessage(ClusterMessage{UID: "other", NSP: "/cluster-test", Type: MessageTypeServerSideEmit, Data: json.RawMessage(`{bad`)}, "")
	ad.onMessage(ClusterMessage{UID: "other", NSP: "/cluster-test", Type: MessageTypeBroadcast, Data: json.RawMessage(`{"packet":null}`)}, "")
	// Broadcast with EmitterUID + recoveryEnabled + custom sessionStore.
	ad.onMessage(ClusterMessage{
		UID:  EmitterUID,
		NSP:  "/cluster-test",
		Type: MessageTypeBroadcast,
		Data: json.RawMessage(`{"packet":{"type":2,"data":["recover-ev","x"]},"offset":"off-emit-1"}`),
	}, "")
	// ServerSideEmit when nsp is not *Namespace (adapter created with nil nsp).
	nilNspAd := NewClusterAdapterWithHeartbeat(nil, bus, ClusterAdapterOptions{}, nil)
	nilNspAd.onMessage(ClusterMessage{
		UID:  "other",
		Type: MessageTypeServerSideEmit,
		Data: json.RawMessage(`{"packet":["ev"]}`),
	}, "")

	// Malformed onResponse & own UID / wrong RequesterUID / wrong NSP / unknown reqID / unexpected responder UID.
	ad.onResponse(ClusterResponse{UID: ad.uid})
	ad.onResponse(ClusterResponse{UID: "other", RequesterUID: "someone-else"})
	ad.onResponse(ClusterResponse{UID: "other", NSP: "/wrong"})
	ad.onResponse(ClusterResponse{UID: "other", NSP: "/cluster-test", Type: MessageTypeBroadcastClientCount, Data: json.RawMessage(`{bad`)})
	ad.onResponse(ClusterResponse{UID: "other", NSP: "/cluster-test", Type: MessageTypeBroadcastAck, Data: json.RawMessage(`{bad`)})
	ad.onResponse(ClusterResponse{UID: "other", NSP: "/cluster-test", Type: MessageTypeFetchSocketsResponse, Data: json.RawMessage(`{bad`)})
	ad.onResponse(ClusterResponse{UID: "other", NSP: "/cluster-test", Type: MessageTypeServerSideEmitResponse, Data: json.RawMessage(`{bad`)})
	ad.onResponse(ClusterResponse{UID: "other", NSP: "/cluster-test", Type: MessageTypeFetchSocketsResponse, Data: json.RawMessage(`{"requestId":"missing"}`)})
	ad.onResponse(ClusterResponse{UID: "other", NSP: "/cluster-test", Type: MessageTypeServerSideEmitResponse, Data: json.RawMessage(`{"requestId":"missing"}`)})
	// Trigger publishResponse failure log path via FetchSockets message when PublishResponse fails.
	ad.onMessage(ClusterMessage{
		UID:  "other",
		NSP:  "/cluster-test",
		Type: MessageTypeFetchSockets,
		Data: json.RawMessage(`{"requestId":"req-1"}`),
	}, "")

	// 5. cancelAllPending via adapter Close() while FetchSockets + ServerSideEmitWithAck + BroadcastWithAck are pending.
	ad.onMessage(ClusterMessage{UID: "peer-x", NSP: "/cluster-test", Type: MessageTypeHeartbeat}, "")
	pendingTO := 5 * time.Second
	pendingFetch := make(chan error, 1)
	go func() {
		_, err := ad.FetchSockets(BroadcastOptions{Flags: BroadcastFlags{Timeout: &pendingTO}})
		pendingFetch <- err
	}()
	pendingSSE := make(chan error, 1)
	go func() {
		_, err := ad.ServerSideEmitWithAck(ctx, 5*time.Second, []any{"ev"})
		pendingSSE <- err
	}()
	waitForCondition(t, time.Second, func() bool {
		ad.reqMu.Lock()
		defer ad.reqMu.Unlock()
		return len(ad.customRequests) == 2
	}, "pending RPCs registered before Close")
	_ = ad.Close()
	if err := <-pendingFetch; !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from pending FetchSockets, got %v", err)
	}
	if err := <-pendingSSE; !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed from pending ServerSideEmitWithAck, got %v", err)
	}

	// 6. Closed adapter error guards across all mutating methods!
	if err := ad.BroadcastWithAck(&Packet{Type: PacketEvent, Data: []any{"ev"}}, BroadcastOptions{}, nil, nil); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on BroadcastWithAck, got %v", err)
	}
	if err := ad.AddSockets(BroadcastOptions{}, []Room{"r"}); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on AddSockets, got %v", err)
	}
	if err := ad.DelSockets(BroadcastOptions{}, []Room{"r"}); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on DelSockets, got %v", err)
	}
	if err := ad.DisconnectSockets(BroadcastOptions{}, false); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on DisconnectSockets, got %v", err)
	}
	if _, err := ad.FetchSockets(BroadcastOptions{}); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on FetchSockets, got %v", err)
	}
	if err := ad.ServerSideEmit([]any{"ev"}); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on ServerSideEmit, got %v", err)
	}
	if _, err := ad.ServerSideEmitWithAck(ctx, time.Second, []any{"ev"}); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on ServerSideEmitWithAck, got %v", err)
	}
	// publishResponse on closed adapter.
	if err := ad.publishResponse(ctx, "peer-x", ClusterResponse{}); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on publishResponse, got %v", err)
	}
}

func TestCovRemainingSocketIOEdgeBranches(t *testing.T) {
	// 1. Root Server, Namespace, ParentNamespace, SocketEmitter fluent methods + ListenAndServe.
	srv := NewServer(Config{
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 30 * time.Millisecond,
		},
	})
	defer srv.Close()

	// Server fluent root methods.
	_ = srv.Except("r1")
	_ = srv.Compress(false)
	_ = srv.Volatile()

	// Namespace fluent methods.
	nsp := srv.Of("/edge")
	_ = nsp.Except("r1")
	_ = nsp.Compress(false)
	_ = nsp.Volatile()

	// ParentNamespace & ParentBroadcastOperator fluent methods.
	pSrv := NewServer(Config{})
	defer pSrv.Close()
	p := pSrv.OfFunc(func(name string, _ map[string]any) bool { return strings.HasPrefix(name, "/p/") })
	_ = p.CreateChild("/p/x")
	_ = p.In("r1")
	_ = p.Except("r2")
	_ = p.Local()
	_ = p.Volatile()
	_ = p.Compress(true)
	_ = p.Timeout(time.Second)
	_ = p.To("r1").To("r2")
	_ = p.In("r1").In("r2")
	// ClusterEmitter root fluent methods.
	bus := NewInMemoryClusterBus()
	ce := NewClusterEmitter(bus)
	_ = ce.In("r1")
	_ = ce.Except("r2")
	_ = ce.Compress(false)
	_ = ce.Volatile()

	// ListenAndServe on ephemeral port + graceful shutdown.
	go func() {
		_ = srv.ListenAndServe("127.0.0.1:0")
	}()
	waitForCondition(t, time.Second, func() bool { return srv.HTTPServer() != nil }, "ListenAndServe started http.Server")

	// Start httptest server for real socket tests.
	ts := httptest.NewServer(srv)
	defer ts.Close()

	var onErrCount, connCount atomic.Int32
	var removedAny, removedOut atomic.Bool
	srv.Of("/").OnConnection(func(s *Socket) {
		s.SetOnError(func(error) { onErrCount.Add(1) })
		connCount.Add(1)
		anyFn := func(string, []any, AckFunc) {}
		outFn := func(string, []any) {}
		s.OnAny(anyFn)
		s.OffAny(anyFn) // covers non-nil OffAny branch!
		removedAny.Store(true)
		s.OnAnyOutgoing(outFn)
		s.OffAnyOutgoing(outFn) // covers non-nil OffAnyOutgoing branch!
		removedOut.Store(true)

		s.On("trigger-err", func(args []any, ack AckFunc) {
			// Trigger Client.onError by emitting an unencodable channel value!
			_ = s.Emit("bad-payload", make(chan int))
			if ack != nil {
				ack("triggered")
			}
		})
		s.On("ack-here", func(args []any, ack AckFunc) {
			if ack != nil {
				ack("ok")
			}
		})
	})

	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool {
		return removedAny.Load() && removedOut.Load()
	}, "socket connected and listeners removed")

	socks := srv.Sockets().allSockets()
	if len(socks) != 1 {
		t.Fatalf("expected 1 socket, got %d", len(socks))
	}
	s := socks[0]

	// SocketEmitter.To/In/Except/Local + Socket.Conn/Request + formatEventName branches.
	em := s.Emitter()
	_ = em.To("r1")
	_ = em.In("r1")
	_ = em.Except("r1")
	_ = em.Local()
	if s.Conn() == nil || s.Request() == nil {
		t.Fatalf("expected non-nil Conn/Request on connected socket: %v %v", s.Conn(), s.Request())
	}
	// EmitWithAck on SocketEmitter (nil socket guard + connected path).
	nilEm := &SocketEmitter{}
	if _, err := nilEm.EmitWithAck(context.Background(), "ev"); err == nil {
		t.Fatal("expected error on nil SocketEmitter")
	}
	if _, err := nilEm.EmitWithAckArgs(context.Background(), "ev"); err == nil {
		t.Fatal("expected error on nil SocketEmitter EmitWithAckArgs")
	}
	// Disconnected registerAckCallback & EmitWithAck guard.
	discSock := &Socket{acks: make(map[int]ackEntry)}
	if discSock.registerAckCallback(1, func([]any) {}, nil) {
		t.Fatal("expected false for disconnected registerAckCallback")
	}
	if _, err := discSock.emitWithAckArgsWithFlags(context.Background(), "ev", nil, BroadcastFlags{}); err == nil {
		t.Fatal("expected error for disconnected emitWithAckArgsWithFlags")
	}
	// formatEventName across all types.
	for _, v := range []any{"str", 1, int8(2), int16(3), int32(4), int64(5), uint(6), uint8(7), uint16(8), uint32(9), uint64(10), float64(11.5), float64(12), float32(13.5), float32(14)} {
		if formatEventName(v) == "" {
			t.Fatalf("expected non-empty formatEventName(%T)", v)
		}
	}

	// Trigger Client.onError via malformed Socket.IO packet ("4invalid") so decoder.AddString errors.
	cErr, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer cErr.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool { return connCount.Load() == 2 }, "second client connected and OnError registered")
	if err := writeWSText(context.Background(), cErr.conn, `4invalid`); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, time.Second, func() bool { return onErrCount.Load() >= 1 }, "Client.onError fired")

	// 2. Parser binary / is_binary / cluster_protocol / adapter_memory edge branches!
	type textKey struct{ K string }
	mustTextKey := textKey{K: "tk"}
	type ptrMarshaler struct{ V string }
	// Exercise mapKeyToString, isEmptyJSONValue, formatJSONStringOption, marshalValueToAny.
	if s := mapKeyToString(reflect.ValueOf(mustTextKey)); s == "" {
		t.Fatalf("unexpected empty mapKeyToString struct: %q", s)
	}
	if s := mapKeyToString(reflect.ValueOf(int64(7))); s != "7" {
		t.Fatalf("unexpected mapKeyToString int64: %q", s)
	}
	if s := mapKeyToString(reflect.ValueOf(uint8(3))); s != "3" {
		t.Fatalf("unexpected mapKeyToString uint8: %q", s)
	}
	if !isEmptyJSONValue(reflect.ValueOf("")) || !isEmptyJSONValue(reflect.ValueOf([]int(nil))) || !isEmptyJSONValue(reflect.ValueOf(map[string]int(nil))) || isEmptyJSONValue(reflect.ValueOf(1)) {
		t.Fatal("unexpected isEmptyJSONValue results")
	}
	for _, v := range []any{"a", true, 1, int64(2), uint(3), uint64(4), float64(5.5), float32(6.5)} {
		if s, ok := formatJSONStringOption(v); !ok || s == "" {
			t.Fatalf("unexpected formatJSONStringOption(%T): %q %v", v, s, ok)
		}
	}

	// deconstructReflect: nil, cyclic pointer/slice/map, embedded struct, omitempty fields, TextMarshaler, json.Marshaler.
	type embedded struct {
		Emb string `json:"emb"`
	}
	type fullStruct struct {
		embedded
		Skip  string `json:"-"`
		unexp string
		S     string `json:"s,omitempty"`
		I     int    `json:"i,omitempty"`
		B     bool   `json:"b,omitempty"`
		P     []int  `json:"p,omitempty"`
		Data  []byte `json:"data"`
	}
	fs := &fullStruct{embedded: embedded{Emb: "e1"}, Skip: "x", unexp: "y", Data: []byte{1, 2}}
	if items, err := (&Encoder{}).Encode(Packet{Type: PacketEvent, Data: []any{"ev", fs, nil, (*int)(nil)}}); err != nil || len(items) != 2 {
		t.Fatalf("unexpected encode fullStruct: %+v err=%v", items, err)
	}
	// Cyclic slice, map, pointer, and max binary depth in deconstructValue.
	cycSlice := make([]any, 1)
	cycSlice[0] = cycSlice
	if _, err := (&Encoder{}).Encode(Packet{Type: PacketEvent, Data: []any{"ev", cycSlice}}); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue for cyclic slice, got %v", err)
	}
	cycMap := map[string]any{}
	cycMap["self"] = cycMap
	if _, err := (&Encoder{}).Encode(Packet{Type: PacketEvent, Data: []any{"ev", cycMap}}); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue for cyclic map, got %v", err)
	}
	var cycPtr any
	cycPtr = &cycPtr
	if _, err := (&Encoder{}).Encode(Packet{Type: PacketEvent, Data: []any{"ev", cycPtr}}); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue for cyclic pointer, got %v", err)
	}
	var deep any = []byte{1}
	for range maxEncodeBinaryDepth + 2 {
		deep = []any{deep}
	}
	if _, err := (&Encoder{}).Encode(Packet{Type: PacketEvent, Data: []any{"ev", deep}}); !errors.Is(err, ErrMaxBinaryDepthExceeded) {
		t.Fatalf("expected ErrMaxBinaryDepthExceeded in encoder, got %v", err)
	}

	// Custom json.Marshaler & encoding.TextMarshaler in marshalValueToAny & hasBinaryStruct.
	if has, err := hasBinaryChecked(&jsonMarshalerWithBinary{}); err != nil || has {
		t.Fatalf("unexpected hasBinaryChecked on custom marshaler: has=%v err=%v", has, err)
	}
	if has, err := hasBinaryChecked(&ptrMarshaler{V: "ok"}); err != nil || has {
		t.Fatalf("unexpected hasBinaryChecked on plain struct: has=%v err=%v", has, err)
	}
	if items, err := (&Encoder{}).Encode(Packet{Type: PacketEvent, Data: []any{"ev", jsonMarshalerWithBinary{}}}); err != nil || len(items) != 1 || !strings.Contains(items[0].Text, "AQID") {
		t.Fatalf("expected custom json.Marshaler to encode via MarshalJSON, got %+v err=%v", items, err)
	}
	if _, ok := marshalValueToAny(reflect.ValueOf(failingMarshaler{})); ok {
		t.Fatal("expected false for failing json.Marshaler")
	}
	if _, ok := marshalValueToAny(reflect.ValueOf(ptrMarshaler{V: "ok"})); !ok {
		t.Fatal("expected true for marshalValueToAny on plain struct")
	}

	// cluster_protocol encodeBinarySafeRec & UnmarshalValue edge branches.
	if err := UnmarshalValue(nil, &BroadcastMessageData{}); err != nil {
		t.Fatalf("unexpected UnmarshalValue(nil): %v", err)
	}
	if err := UnmarshalValue("not-raw", &BroadcastMessageData{}); err == nil {
		t.Fatal("expected error for unsupported UnmarshalValue source type")
	}
	if _, err := EncodeClusterValue(cycSlice); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue in EncodeClusterValue for cyclic slice, got %v", err)
	}
	if _, err := EncodeClusterValue(cycMap); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue in EncodeClusterValue for cyclic map, got %v", err)
	}
	if _, err := EncodeClusterValue(cycPtr); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue in EncodeClusterValue for cyclic ptr, got %v", err)
	}
	if _, err := EncodeClusterValue([]any{nil, ([]byte)(nil), Binary(nil), (*int)(nil)}); err != nil {
		t.Fatalf("unexpected EncodeClusterValue nils: %v", err)
	}
	if _, err := EncodeClusterValue([]RemoteSocketDetails{{ID: "s1", Data: []byte{9}}}); err != nil {
		t.Fatalf("unexpected EncodeClusterValue RemoteSocketDetails: %v", err)
	}
	if _, err := EncodeClusterValue(fullStruct{embedded: embedded{Emb: "e"}, Data: []byte{1}}); err != nil {
		t.Fatalf("unexpected EncodeClusterValue embedded struct: %v", err)
	}
	if _, err := EncodeClusterValue((*fullStruct)(nil)); err != nil {
		t.Fatalf("unexpected EncodeClusterValue nil ptr struct: %v", err)
	}

	// adapter_memory: Replacer encoder, shouldIncludePacket, evictionLoop expiration.
	encWithRep := NewEncoder(func(k string, v any) any {
		if k == "hide" {
			return nil
		}
		return v
	})
	if items, err := encWithRep.Encode(Packet{Type: PacketEvent, Data: []any{"ev", map[string]any{"hide": 1, "ok": 2}}}); err != nil || len(items) != 1 {
		t.Fatalf("unexpected Replacer encode: %+v err=%v", items, err)
	}
	if !shouldIncludePacket([]Room{"r1"}, BroadcastOptions{Rooms: map[Room]struct{}{"r1": {}}, Except: map[Room]struct{}{"r2": {}}}) {
		t.Fatal("expected shouldIncludePacket true for r1 in r1 except r2")
	}
	if shouldIncludePacket([]Room{"r1"}, BroadcastOptions{Rooms: map[Room]struct{}{"r1": {}}, Except: map[Room]struct{}{"r1": {}}}) {
		t.Fatal("expected shouldIncludePacket false when room is excluded")
	}
	if shouldIncludePacket([]Room{"r1"}, BroadcastOptions{Rooms: map[Room]struct{}{"r2": {}}}) {
		t.Fatal("expected shouldIncludePacket false when room does not match")
	}
	// Verify SessionAwareAdapter evictionLoop & pruneExpiredLocked clean up expired packets!
	sa := NewSessionAwareAdapter(nil, 20*time.Millisecond)
	_ = sa.Init()
	_ = sa.PersistSession(SessionToPersist{PID: "exp-1", SID: "sid-1"})
	sa.RecordPacketWithOffset("off-exp", []any{"ev", 1}, BroadcastOptions{})
	closedStop := make(chan struct{})
	close(closedStop)
	sa.evictionLoop(closedStop)
	sa.recMu.Lock()
	sa.pruneExpiredLocked(time.Now().Add(time.Second), true)
	pktLen := len(sa.packets)
	sa.recMu.Unlock()
	if pktLen != 0 {
		t.Fatalf("expected expired packets pruned, got %d", pktLen)
	}
	_ = sa.Close()

	// Zero-value InMemoryClusterBus, canceled ctx, and PublishResponse to non-existent subscriber.
	var zeroBus InMemoryClusterBus
	_, _ = zeroBus.Subscribe(func(ClusterMessage, string) {}, nil)
	if off, err := zeroBus.Publish(context.Background(), ClusterMessage{Type: MessageTypeBroadcast}); err != nil || off == "" {
		t.Fatalf("expected offset from zero-value InMemoryClusterBus, got %q err=%v", off, err)
	}
	cctxBus, cancelBus := context.WithCancel(context.Background())
	cancelBus()
	if _, err := zeroBus.Publish(cctxBus, ClusterMessage{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on bus Publish, got %v", err)
	}
	if err := zeroBus.PublishResponse(cctxBus, "u1", ClusterResponse{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on bus PublishResponse, got %v", err)
	}
	if err := zeroBus.PublishResponse(context.Background(), "unknown-uid", ClusterResponse{}); err != nil {
		t.Fatalf("unexpected error publishing response to missing subscriber: %v", err)
	}
}

type jsonMarshalerWithBinary struct{}

func (jsonMarshalerWithBinary) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]any{"bin": Binary{1, 2, 3}})
}

type failingMarshaler struct{}

func (failingMarshaler) MarshalJSON() ([]byte, error) {
	return nil, errors.New("marshal boom")
}
