package socketio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Stevenhwang/go-socketio/engineio"
)

type clusterNode struct {
	srv     *Server
	hs      *httptest.Server
	adapter *ClusterAdapterWithHeartbeat
}

func dialClusterClient(t *testing.T, httpURL, nsp, authJSON string) (*testWSClient, string) {
	t.Helper()
	c, _ := dialSocketIOWS(t, httpURL, "")
	var sid string
	if nsp == "" || nsp == "/" {
		sid = c.connectMain(authJSON)
	} else {
		if authJSON == "" {
			c.sendText("40" + nsp + ",")
		} else {
			c.sendText("40" + nsp + "," + authJSON)
		}
		_, resp := c.readNonPing()
		rest := strings.TrimPrefix(resp, "40"+nsp+",")
		var payload struct {
			SID string `json:"sid"`
		}
		if err := json.Unmarshal([]byte(rest), &payload); err != nil || payload.SID == "" {
			t.Fatalf("invalid CONNECT ack %q: %v", resp, err)
		}
		sid = payload.SID
	}
	return c, sid
}

func (c *testWSClient) readNonPingTimeout(timeout time.Duration) string {
	ctx, cancel := context.WithTimeout(c.ctx, timeout)
	defer cancel()
	for {
		mt, data, err := c.conn.Read(ctx)
		if err != nil {
			return ""
		}
		s := string(data)
		if mt == websocket.MessageText && s == "2" {
			c.sendText("3")
			continue
		}
		return s
	}
}

func (c *testWSClient) readBinaryBytes() []byte {
	c.t.Helper()
	for {
		mt, data := c.readPacket()
		if mt == websocket.MessageText && data == "2" {
			c.sendText("3")
			continue
		}
		if mt != websocket.MessageBinary {
			c.t.Fatalf("expected binary frame, got text %q", data)
		}
		return []byte(data)
	}
}

func startClusterNodes(t *testing.T, count int, bus *InMemoryClusterBus, nspName string) ([]*clusterNode, []*testWSClient) {
	t.Helper()
	nodes := make([]*clusterNode, count)
	clients := make([]*testWSClient, count)

	for i := 0; i < count; i++ {
		idx := i
		srv := NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapterWithHeartbeat(n, bus, ClusterAdapterOptions{
					ServerID:          "node-" + string(rune('0'+idx)),
					HeartbeatInterval: 50 * time.Millisecond,
					HeartbeatTimeout:  300 * time.Millisecond,
					RequestTimeout:    500 * time.Millisecond,
				})
			},
			Engine: engineio.Config{
				PingInterval: 5 * time.Second,
				PingTimeout:  2 * time.Second,
			},
		})
		srv.OnConnection(func(sock *Socket) {
			sock.SetData("node", idx)
			sock.On("echo-ack", func(ev Event) {
				var s string
				_ = ev.Decode(&s)
				if ev.HasAck {
					_ = ev.Ack("node-" + string(rune('0'+idx)) + ":" + s)
				}
			})
			sock.On("echo-bin-ack", func(ev Event) {
				var b []byte
				_ = ev.Decode(&b)
				if ev.HasAck {
					_ = ev.Ack(append([]byte{byte(idx + 1)}, b...))
				}
			})
			sock.On("join-me", func(ev Event) {
				var r string
				_ = ev.Decode(&r)
				_ = sock.Join(r)
			})
		})
		srv.Of(nspName).OnConnection(func(sock *Socket) {
			sock.On("nsp-ack", func(ev Event) {
				var s string
				_ = ev.Decode(&s)
				if ev.HasAck {
					_ = ev.Ack(s + "-ok")
				}
			})
		})

		hs := httptest.NewServer(srv)
		ad := srv.Of("/").Adapter().(*ClusterAdapterWithHeartbeat)
		nodes[i] = &clusterNode{srv: srv, hs: hs, adapter: ad}
	}

	// Wait for all nodes to discover each other on "/".
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		allReady := true
		for _, n := range nodes {
			if n.adapter.ServerCount() != count {
				allReady = false
				break
			}
		}
		if allReady {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for i, n := range nodes {
		if n.adapter.ServerCount() != count {
			t.Fatalf("node %d serverCount=%d, want %d", i, n.adapter.ServerCount(), count)
		}
	}

	for i, n := range nodes {
		c, _ := dialClusterClient(t, n.hs.URL, "/", "")
		clients[i] = c
	}

	t.Cleanup(func() {
		for _, c := range clients {
			if c != nil {
				_ = c.conn.CloseNow()
			}
		}
		for _, n := range nodes {
			_ = n.srv.Close()
			n.hs.Close()
		}
	})
	return nodes, clients
}

func TestServerSideEmitUnsupportedOnMemoryAdapter(t *testing.T) {
	srv := NewServer(Config{})
	defer srv.Close()

	if err := srv.ServerSideEmit("hello", "world"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported, got %v", err)
	}
	if _, err := srv.ServerSideEmitWithAck(context.Background(), "hello"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported, got %v", err)
	}
}

func TestClusterAdapterBroadcastRoomExceptLocalAndPublishFailure(t *testing.T) {
	bus := NewInMemoryClusterBus()
	defer bus.Close()

	nodes, clients := startClusterNodes(t, 3, bus, "/custom")

	// 1. Broadcast to all clients across all 3 nodes (including binary attachment!).
	if err := nodes[0].srv.Emit("all-ev", 1, "two", []byte{3, 4}); err != nil {
		t.Fatalf("Emit all-ev failed: %v", err)
	}
	for i, c := range clients {
		_, raw := c.readNonPing()
		wire := strings.TrimPrefix(raw, "4")
		pkt, err := DecodePacket(wire, ParserConfig{})
		if err != nil || pkt.Type != PacketBinaryEvent || pkt.Attachments != 1 {
			t.Fatalf("client %d expected BINARY_EVENT, got %q (err=%v)", i, raw, err)
		}
		bin := c.readBinaryBytes()
		if !bytes.Equal(bin, []byte{3, 4}) {
			t.Fatalf("client %d binary=%v, want [3 4]", i, bin)
		}
	}

	// 2. Broadcast to custom namespace across all 3 nodes.
	var customClients []*testWSClient
	for i := 0; i < 3; i++ {
		cNsp, _ := dialClusterClient(t, nodes[i].hs.URL, "/custom", "")
		customClients = append(customClients, cNsp)
		defer cNsp.conn.CloseNow()
	}
	if err := nodes[0].srv.Of("/custom").Emit("custom-hi", "ok"); err != nil {
		t.Fatalf("custom Emit failed: %v", err)
	}
	for i, c := range customClients {
		_, raw := c.readNonPing()
		if raw != `42/custom,["custom-hi","ok"]` {
			t.Fatalf("custom client %d got %q", i, raw)
		}
	}

	// 3. Broadcast to room across nodes.
	clients[1].sendText(`42["join-me","room1"]`)
	time.Sleep(30 * time.Millisecond)
	if err := nodes[0].srv.To("room1").Emit("only-room1", 42); err != nil {
		t.Fatalf("To(room1) Emit failed: %v", err)
	}
	_, raw1 := clients[1].readNonPing()
	if raw1 != `42["only-room1",42]` {
		t.Fatalf("client 1 got %q, want only-room1", raw1)
	}

	// 4. Except room1 -> clients 0 and 2 receive "not-room1" (proving they did NOT receive "only-room1"!).
	if err := nodes[0].srv.Except("room1").Emit("not-room1"); err != nil {
		t.Fatalf("Except(room1) Emit failed: %v", err)
	}
	_, raw0Next := clients[0].readNonPing()
	_, raw2Next := clients[2].readNonPing()
	if raw0Next != `42["not-room1"]` || raw2Next != `42["not-room1"]` {
		t.Fatalf("except room1 got c0=%q c2=%q", raw0Next, raw2Next)
	}

	// 5. Local broadcast -> ONLY client 0 receives next; verify by following up with broadcast-to-all!
	if err := nodes[0].srv.Local().Emit("only-local"); err != nil {
		t.Fatalf("Local Emit failed: %v", err)
	}
	_, raw0Local := clients[0].readNonPing()
	if raw0Local != `42["only-local"]` {
		t.Fatalf("local client 0 got %q", raw0Local)
	}
	// Send marker broadcast to all 3 nodes: clients 1 & 2 must receive the marker directly (proving they skipped only-local & not-room1)!
	if err := nodes[0].srv.Emit("marker"); err != nil {
		t.Fatalf("marker Emit failed: %v", err)
	}
	_, m0 := clients[0].readNonPing()
	_, m1 := clients[1].readNonPing()
	_, m2 := clients[2].readNonPing()
	if m0 != `42["marker"]` || m1 != `42["marker"]` || m2 != `42["marker"]` {
		t.Fatalf("markers=(%q,%q,%q), want all marker", m0, m1, m2)
	}

	// 6. Broadcast even when bus publish fails -> local client still receives!
	bus.SetPublishError(errors.New("bus down"))
	if err := nodes[0].srv.Emit("degraded-local", 7); err != nil {
		t.Fatalf("Emit with failing bus returned err=%v", err)
	}
	_, raw0Deg := clients[0].readNonPing()
	if raw0Deg != `42["degraded-local",7]` {
		t.Fatalf("local client 0 should still receive on bus failure, got %q", raw0Deg)
	}
	bus.SetPublishError(nil)
}

func TestClusterAdapterBroadcastWithAckAndBinaryAckAndTimeout(t *testing.T) {
	bus := NewInMemoryClusterBus()
	defer bus.Close()

	nodes, clients := startClusterNodes(t, 3, bus, "/custom")

	// 1. Multi-node EmitWithAck collects all 3 responses across all 3 servers.
	replyEventWithAck := func(c *testWSClient, replyJSON string, replyBin []byte) {
		_, raw := c.readNonPing()
		wire := strings.TrimPrefix(raw, "4")
		pkt, err := DecodePacket(wire, ParserConfig{})
		if err != nil || !pkt.HasAckID {
			t.Errorf("expected event with ack ID, got %q (err=%v)", raw, err)
			return
		}
		// Drain binary event attachments if present.
		for a := 0; a < pkt.Attachments; a++ {
			_ = c.readBinaryBytes()
		}
		if len(replyBin) > 0 {
			// Socket.IO v5 BINARY_ACK wire format: 6<attachments>-<ackID>[json]
			c.sendText("461-" + strconv.Itoa(pkt.AckID) + replyJSON)
			c.sendBinary(replyBin)
		} else {
			c.sendText("43" + strconv.Itoa(pkt.AckID) + replyJSON)
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			replyEventWithAck(clients[idx], `["node-`+string(rune('0'+idx))+`:hi"]`, nil)
		}(i)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	res, err := nodes[0].srv.Timeout(500*time.Millisecond).EmitWithAck(ctx, "echo-ack", "hi")
	wg.Wait()
	if err != nil {
		t.Fatalf("EmitWithAck failed: %v", err)
	}
	if len(res) != 3 {
		t.Fatalf("got %d acks, want 3", len(res))
	}
	var got []string
	for _, r := range res {
		var s string
		_ = r.Decode(&s)
		got = append(got, s)
	}
	sort.Strings(got)
	want := []string{"node-0:hi", "node-1:hi", "node-2:hi"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("acks=%v, want %v", got, want)
	}

	// 2. Binary ACK across cluster nodes!
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			replyEventWithAck(clients[idx], `[{"_placeholder":true,"num":0}]`, []byte{byte(idx + 1), 9, 8})
		}(i)
	}
	binRes, err := nodes[0].srv.Timeout(500*time.Millisecond).EmitWithAck(ctx, "echo-bin-ack", []byte{9, 8})
	wg.Wait()
	t.Logf("binRes len=%d err=%v", len(binRes), err)
	if err != nil {
		t.Fatalf("binary EmitWithAck failed: %v", err)
	}
	if len(binRes) != 3 {
		t.Fatalf("got %d binary acks, want 3", len(binRes))
	}
	var bins []int
	for _, r := range binRes {
		var b []byte
		if err := r.Decode(&b); err != nil || len(b) != 3 || !bytes.Equal(b[1:], []byte{9, 8}) {
			t.Fatalf("bad binary ack: b=%v err=%v", b, err)
		}
		bins = append(bins, int(b[0]))
	}
	sort.Ints(bins)
	if !reflect.DeepEqual(bins, []int{1, 2, 3}) {
		t.Fatalf("binary prefixes=%v, want [1 2 3]", bins)
	}

	// 3. EmitWithAck targeting empty room -> returns 0 responses immediately without waiting full timeout.
	start := time.Now()
	emptyRes, err := nodes[0].srv.To("no-such-room").Timeout(2*time.Second).EmitWithAck(ctx, "echo-ack", "x")
	if err != nil || len(emptyRes) != 0 {
		t.Fatalf("empty room EmitWithAck=(%v, %v), want ([], nil)", emptyRes, err)
	}
	if time.Since(start) > 400*time.Millisecond {
		t.Fatalf("empty room EmitWithAck took too long: %v", time.Since(start))
	}

	// 4. Timeout when one client on node 1 does not acknowledge.
	_ = nodes[1].srv.Local().DisconnectSockets(false)
	cSilent, _ := dialClusterClient(t, nodes[1].hs.URL, "/", "")
	_ = cSilent
	for _, idx := range []int{0, 2} {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			replyEventWithAck(clients[i], `["ok-`+string(rune('0'+i))+`"]`, nil)
		}(idx)
	}
	start = time.Now()
	partial, err := nodes[0].srv.Timeout(120*time.Millisecond).EmitWithAck(ctx, "echo-ack", "t")
	wg.Wait()
	if !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("expected ErrAckTimeout, got %v", err)
	}
	if len(partial) != 2 {
		t.Fatalf("expected 2 partial acks from nodes 0 and 2, got %d", len(partial))
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("timeout took too long: %v", time.Since(start))
	}

	// 5. RemoteSocket.EmitWithAck targeting a socket on node 2 from node 0!
	socksOn2 := nodes[2].srv.Sockets().Sockets()
	if len(socksOn2) != 1 {
		t.Fatalf("expected 1 socket on node 2, got %d", len(socksOn2))
	}
	remotes, err := nodes[0].srv.In(socksOn2[0].ID()).FetchSockets(ctx)
	if err != nil || len(remotes) != 1 {
		t.Fatalf("FetchSockets remote target failed: len=%d err=%v", len(remotes), err)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		replyEventWithAck(clients[2], `["node-2:remote!"]`, nil)
	}()
	singleAck, err := remotes[0].Timeout(500*time.Millisecond).EmitWithAck(ctx, "echo-ack", "remote!")
	wg.Wait()
	if err != nil {
		t.Fatalf("RemoteSocket.EmitWithAck failed: %v", err)
	}
	var singleStr string
	_ = singleAck.Decode(&singleStr)
	if singleStr != "node-2:remote!" {
		t.Fatalf("RemoteSocket.EmitWithAck got %q, want node-2:remote!", singleStr)
	}
}

func TestClusterAdapterSocketsJoinLeaveDisconnectAndFetchSockets(t *testing.T) {
	bus := NewInMemoryClusterBus()
	defer bus.Close()

	nodes, _ := startClusterNodes(t, 3, bus, "/custom")
	ctx := context.Background()

	// 1. Cross-node SocketsJoin -> all 3 sockets join "global-room".
	if err := nodes[0].srv.SocketsJoin("global-room"); err != nil {
		t.Fatalf("SocketsJoin failed: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	for i, n := range nodes {
		s := n.srv.Sockets().Sockets()[0]
		rooms := s.Rooms()
		found := false
		for _, r := range rooms {
			if r == "global-room" {
				found = true
			}
		}
		if !found {
			t.Fatalf("node %d socket missing global-room, rooms=%v", i, rooms)
		}
	}

	// 2. Cross-node SocketsLeave targeting a specific remote socket ID.
	targetID := nodes[1].srv.Sockets().Sockets()[0].ID()
	if err := nodes[0].srv.In(targetID).SocketsLeave("global-room"); err != nil {
		t.Fatalf("SocketsLeave failed: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	for i, n := range nodes {
		s := n.srv.Sockets().Sockets()[0]
		has := false
		for _, r := range s.Rooms() {
			if r == "global-room" {
				has = true
			}
		}
		if i == 1 && has {
			t.Fatalf("node 1 should have left global-room")
		}
		if i != 1 && !has {
			t.Fatalf("node %d should still be in global-room", i)
		}
	}

	// 3. Cross-node FetchSockets returns snapshots from all 3 nodes, and Local returns only 1.
	all, err := nodes[0].srv.FetchSockets(ctx)
	if err != nil || len(all) != 3 {
		t.Fatalf("FetchSockets got len=%d err=%v, want 3", len(all), err)
	}
	local, err := nodes[0].srv.Local().FetchSockets(ctx)
	if err != nil || len(local) != 1 {
		t.Fatalf("Local FetchSockets got len=%d err=%v, want 1", len(local), err)
	}

	// 4. RemoteSocket.Join / Leave works across nodes.
	if err := nodes[0].srv.In(targetID).To("global-room"); err != nil {
	}
	rem, err := nodes[0].srv.In(targetID).FetchSockets(ctx)
	if err != nil || len(rem) != 1 {
		t.Fatalf("FetchSockets(targetID) len=%d err=%v", len(rem), err)
	}
	if err := rem[0].Join("via-remote"); err != nil {
		t.Fatalf("RemoteSocket.Join failed: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	hasViaRemote := false
	for _, r := range nodes[1].srv.Sockets().Sockets()[0].Rooms() {
		if r == "via-remote" {
			hasViaRemote = true
		}
	}
	if !hasViaRemote {
		t.Fatalf("remote socket did not join via-remote room")
	}

	// 5. Cross-node DisconnectSockets(true) disconnects clients across all 3 nodes.
	if err := nodes[0].srv.DisconnectSockets(true); err != nil {
		t.Fatalf("DisconnectSockets(true) failed: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	for i, n := range nodes {
		if n.srv.Sockets().Count() != 0 {
			t.Fatalf("node %d still has %d sockets after DisconnectSockets(true)", i, n.srv.Sockets().Count())
		}
	}
}

func TestServerSideEmitAndServerSideEmitWithAck(t *testing.T) {
	bus := NewInMemoryClusterBus()
	defer bus.Close()

	nodes, _ := startClusterNodes(t, 3, bus, "/custom")

	// 1. Fire-and-forget ServerSideEmit: sender MUST NOT receive its own event; both peers receive it (including binary).
	var got0, got1, got2 atomic.Int32
	var gotBin []byte
	var binMu sync.Mutex

	nodes[0].srv.OnServerSideEvent("hello", func(ev ServerSideEvent) { got0.Add(1) })
	nodes[1].srv.OnServerSideEvent("hello", func(ev ServerSideEvent) {
		var s string
		var n int
		var b []byte
		_ = ev.Decode(&s, &n, &b)
		if s == "world" && n == 42 {
			binMu.Lock()
			gotBin = append([]byte(nil), b...)
			binMu.Unlock()
		}
		got1.Add(1)
	})
	nodes[2].srv.OnServerSideEvent("hello", func(ev ServerSideEvent) {
		got2.Add(1)
	})

	// Reserved event must fail.
	if err := nodes[0].srv.ServerSideEmit("connect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}

	if err := nodes[0].srv.ServerSideEmit("hello", "world", 42, []byte{7, 8}); err != nil {
		t.Fatalf("ServerSideEmit failed: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if got0.Load() != 0 || got1.Load() != 1 || got2.Load() != 1 {
		t.Fatalf("ServerSideEmit counts=(%d,%d,%d), want (0,1,1)", got0.Load(), got1.Load(), got2.Load())
	}
	binMu.Lock()
	b := append([]byte(nil), gotBin...)
	binMu.Unlock()
	if !bytes.Equal(b, []byte{7, 8}) {
		t.Fatalf("ServerSideEmit binary arg=%v, want [7 8]", b)
	}

	// 2. ServerSideEmitWithAck collects responses from all OTHER nodes (including binary ack!).
	nodes[0].srv.OnServerSideEvent("ping", func(ev ServerSideEvent) {
		t.Errorf("sender node 0 must not receive its own ServerSideEmitWithAck")
	})
	nodes[1].srv.OnServerSideEvent("ping", func(ev ServerSideEvent) {
		var arg string
		_ = ev.Decode(&arg)
		_ = ev.Ack("pong1:" + arg)
	})
	nodes[2].srv.OnServerSideEvent("ping", func(ev ServerSideEvent) {
		_ = ev.Ack([]byte{0xAA, 0xBB})
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	replies, err := nodes[0].srv.ServerSideEmitWithAck(ctx, "ping", "yo")
	if err != nil {
		t.Fatalf("ServerSideEmitWithAck failed: %v", err)
	}
	if len(replies) != 2 {
		t.Fatalf("got %d replies, want 2", len(replies))
	}
	gotStr, gotBytes := false, false
	for _, r := range replies {
		var s string
		if err := r.Decode(&s); err == nil && s == "pong1:yo" {
			gotStr = true
		}
		var bs []byte
		if err := r.Decode(&bs); err == nil && bytes.Equal(bs, []byte{0xAA, 0xBB}) {
			gotBytes = true
		}
	}
	if !gotStr || !gotBytes {
		t.Fatalf("unexpected replies: str=%v bin=%v", gotStr, gotBytes)
	}

	// 3. ServerSideEmitWithAck timeout when one peer does not call Ack().
	nodes[2].srv.OnServerSideEvent("silent", func(ev ServerSideEvent) {
		// intentionally do not call ev.Ack()
	})
	nodes[1].srv.OnServerSideEvent("silent", func(ev ServerSideEvent) {
		_ = ev.Ack(99)
	})
	tCtx, tCancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer tCancel()
	partial, err := nodes[0].srv.ServerSideEmitWithAck(tCtx, "silent")
	if !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("expected ErrAckTimeout, got %v", err)
	}
	if len(partial) != 1 {
		t.Fatalf("expected 1 partial reply, got %d", len(partial))
	}

	// 4. Peer leaves cluster mid-ServerSideEmitWithAck -> succeeds immediately without waiting for timeout!
	nodes[2].srv.OnServerSideEvent("peer-leaves", func(ev ServerSideEvent) {
		_ = nodes[2].srv.Of("/").Adapter().Close()
	})
	nodes[1].srv.OnServerSideEvent("peer-leaves", func(ev ServerSideEvent) {
		_ = ev.Ack("fast")
	})
	leaveCtx, leaveCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer leaveCancel()
	fastReplies, err := nodes[0].srv.ServerSideEmitWithAck(leaveCtx, "peer-leaves")
	if err != nil || len(fastReplies) != 1 {
		t.Fatalf("expected 1 reply and nil error when peer leaves, got len=%d err=%v", len(fastReplies), err)
	}
}

func TestClusterHeartbeatDiscoveryEvictionAndDeparture(t *testing.T) {
	bus := NewInMemoryClusterBus()
	defer bus.Close()

	makeNode := func(id string) *Server {
		return NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapterWithHeartbeat(n, bus, ClusterAdapterOptions{
					ServerID:          id,
					HeartbeatInterval: 30 * time.Millisecond,
					HeartbeatTimeout:  120 * time.Millisecond,
					RequestTimeout:    200 * time.Millisecond,
				})
			},
		})
	}

	s1 := makeNode("n1")
	s2 := makeNode("n2")
	defer s1.Close()
	defer s2.Close()

	a1 := s1.Of("/").Adapter().(*ClusterAdapterWithHeartbeat)
	a2 := s2.Of("/").Adapter().(*ClusterAdapterWithHeartbeat)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && (a1.ServerCount() != 2 || a2.ServerCount() != 2) {
		time.Sleep(10 * time.Millisecond)
	}
	if a1.ServerCount() != 2 || a2.ServerCount() != 2 {
		t.Fatalf("discovery failed: a1=%d a2=%d", a1.ServerCount(), a2.ServerCount())
	}

	// Add third node -> both existing nodes discover it immediately via INITIAL_HEARTBEAT reply.
	s3 := makeNode("n3")
	a3 := s3.Of("/").Adapter().(*ClusterAdapterWithHeartbeat)
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && (a1.ServerCount() != 3 || a2.ServerCount() != 3 || a3.ServerCount() != 3) {
		time.Sleep(10 * time.Millisecond)
	}
	if a1.ServerCount() != 3 || a2.ServerCount() != 3 || a3.ServerCount() != 3 {
		t.Fatalf("3-node discovery failed: %d, %d, %d", a1.ServerCount(), a2.ServerCount(), a3.ServerCount())
	}

	// Graceful Close() sends ADAPTER_CLOSE -> peers evict s3 immediately.
	_ = s3.Close()
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && (a1.ServerCount() != 2 || a2.ServerCount() != 2) {
		time.Sleep(10 * time.Millisecond)
	}
	if a1.ServerCount() != 2 || a2.ServerCount() != 2 {
		t.Fatalf("expected s3 removed after ADAPTER_CLOSE: a1=%d a2=%d", a1.ServerCount(), a2.ServerCount())
	}

	// Simulate silent crash (no ADAPTER_CLOSE published) -> HeartbeatTimeout evicts s2!
	_ = bus.Unsubscribe(context.Background(), a2.UID(), "/")
	// Stop s2's heartbeat without sending ADAPTER_CLOSE by closing a separate isolated bus?
	// Easier: verify eviction when a peer stops sending heartbeats via a dedicated bus wrapper.
	silentBus := NewInMemoryClusterBus()
	defer silentBus.Close()

	var dropSilent atomic.Bool
	dropBus := &droppingPublishBus{
		inner:  silentBus,
		dropFn: func(msg ClusterMessage) bool { return dropSilent.Load() && msg.UID == "crash-node" },
	}
	sA := NewServer(Config{
		AdapterFactory: func(n *Namespace) Adapter {
			return NewClusterAdapterWithHeartbeat(n, dropBus, ClusterAdapterOptions{
				ServerID:          "live-node",
				HeartbeatInterval: 30 * time.Millisecond,
				HeartbeatTimeout:  100 * time.Millisecond,
			})
		},
	})
	sB := NewServer(Config{
		AdapterFactory: func(n *Namespace) Adapter {
			return NewClusterAdapterWithHeartbeat(n, dropBus, ClusterAdapterOptions{
				ServerID:          "crash-node",
				HeartbeatInterval: 30 * time.Millisecond,
				HeartbeatTimeout:  100 * time.Millisecond,
			})
		},
	})
	defer sA.Close()
	defer sB.Close()

	aA := sA.Of("/").Adapter().(*ClusterAdapterWithHeartbeat)
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && aA.ServerCount() != 2 {
		time.Sleep(10 * time.Millisecond)
	}
	if aA.ServerCount() != 2 {
		t.Fatalf("expected 2 nodes on dropBus, got %d", aA.ServerCount())
	}
	// Now silence crash-node's heartbeats completely -> live-node must evict it after ~100ms!
	dropSilent.Store(true)
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && aA.ServerCount() != 1 {
		time.Sleep(10 * time.Millisecond)
	}
	if aA.ServerCount() != 1 {
		t.Fatalf("expected silent peer evicted after HeartbeatTimeout, serverCount=%d", aA.ServerCount())
	}
}

type droppingPublishBus struct {
	inner  *InMemoryClusterBus
	dropFn func(msg ClusterMessage) bool
}

func (d *droppingPublishBus) Subscribe(ctx context.Context, uid, nsp string, onMsg func(ClusterMessage), onResp func(ClusterResponse)) error {
	return d.inner.Subscribe(ctx, uid, nsp, onMsg, onResp)
}
func (d *droppingPublishBus) Unsubscribe(ctx context.Context, uid, nsp string) error {
	return d.inner.Unsubscribe(ctx, uid, nsp)
}
func (d *droppingPublishBus) Publish(ctx context.Context, msg ClusterMessage) (string, error) {
	if d.dropFn != nil && d.dropFn(msg) {
		return "", nil
	}
	return d.inner.Publish(ctx, msg)
}
func (d *droppingPublishBus) PublishResponse(ctx context.Context, requesterUID string, resp ClusterResponse) error {
	return d.inner.PublishResponse(ctx, requesterUID, resp)
}

func TestClusterStandaloneEmitterInMemoryBus(t *testing.T) {
	bus := NewInMemoryClusterBus()
	defer bus.Close()

	nodes, clients := startClusterNodes(t, 2, bus, "/custom")
	emitter := NewClusterEmitter(bus)
	ctx := context.Background()

	// 1. Emit to all clients across cluster (including binary!).
	if err := emitter.Emit(ctx, "ext-all", "hi", []byte{1, 2}); err != nil {
		t.Fatalf("emitter.Emit failed: %v", err)
	}
	for i, c := range clients {
		_, raw := c.readNonPing()
		wire := strings.TrimPrefix(raw, "4")
		pkt, err := DecodePacket(wire, ParserConfig{})
		if err != nil || pkt.Type != PacketBinaryEvent {
			t.Fatalf("client %d expected binary event, got %q err=%v", i, raw, err)
		}
		if b := c.readBinaryBytes(); !bytes.Equal(b, []byte{1, 2}) {
			t.Fatalf("client %d binary=%v, want [1 2]", i, b)
		}
	}

	// 2. Room-targeted emit from standalone emitter.
	clients[1].sendText(`42["join-me","vip"]`)
	time.Sleep(30 * time.Millisecond)
	if err := emitter.To("vip").Emit(ctx, "vip-only", "gold"); err != nil {
		t.Fatalf("emitter.To(vip).Emit failed: %v", err)
	}
	if _, raw := clients[1].readNonPing(); raw != `42["vip-only","gold"]` {
		t.Fatalf("client 1 got %q", raw)
	}
	if f := clients[0].readNonPingTimeout(60 * time.Millisecond); f != "" {
		t.Fatalf("client 0 should not get vip-only, got %q", f)
	}

	// 3. SocketsJoin & SocketsLeave from standalone emitter.
	if err := emitter.In("vip").SocketsJoin(ctx, "vip2"); err != nil {
		t.Fatalf("emitter.SocketsJoin failed: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	found := false
	for _, r := range nodes[1].srv.Sockets().Sockets()[0].Rooms() {
		if r == "vip2" {
			found = true
		}
	}
	if !found {
		t.Fatalf("client 1 did not join vip2")
	}

	// 4. ServerSideEmit from standalone emitter -> ALL servers receive it (including binary args!).
	var got0, got1 atomic.Int32
	nodes[0].srv.OnServerSideEvent("reload", func(ev ServerSideEvent) { got0.Add(1) })
	nodes[1].srv.OnServerSideEvent("reload", func(ev ServerSideEvent) { got1.Add(1) })
	if err := emitter.ServerSideEmit(ctx, "reload", "cfg", []byte{5, 6}); err != nil {
		t.Fatalf("emitter.ServerSideEmit failed: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if got0.Load() != 1 || got1.Load() != 1 {
		t.Fatalf("expected BOTH servers to receive standalone ServerSideEmit, got (%d,%d)", got0.Load(), got1.Load())
	}

	// 5. Reserved event rejected by standalone emitter.
	if err := emitter.Emit(ctx, "disconnect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
}

func TestClusterConnectionStateRecovery(t *testing.T) {
	bus := NewInMemoryClusterBus()
	defer bus.Close()

	makeRecNode := func(id string) *clusterNode {
		srv := NewServer(Config{
			ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: 5 * time.Second,
			},
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapterWithHeartbeat(n, bus, ClusterAdapterOptions{
					ServerID:          id,
					HeartbeatInterval: 50 * time.Millisecond,
					HeartbeatTimeout:  300 * time.Millisecond,
					RequestTimeout:    500 * time.Millisecond,
				})
			},
			Engine: engineio.Config{
				PingInterval: 5 * time.Second,
				PingTimeout:  2 * time.Second,
			},
		})
		hs := httptest.NewServer(srv)
		return &clusterNode{srv: srv, hs: hs, adapter: srv.Of("/").Adapter().(*ClusterAdapterWithHeartbeat)}
	}

	nodes := []*clusterNode{makeRecNode("rec-0"), makeRecNode("rec-1")}
	defer func() {
		for _, n := range nodes {
			_ = n.srv.Close()
			n.hs.Close()
		}
	}()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && (nodes[0].adapter.ServerCount() != 2 || nodes[1].adapter.ServerCount() != 2) {
		time.Sleep(10 * time.Millisecond)
	}
	if nodes[0].adapter.ServerCount() != 2 || nodes[1].adapter.ServerCount() != 2 {
		t.Fatalf("cluster discovery failed: %d, %d", nodes[0].adapter.ServerCount(), nodes[1].adapter.ServerCount())
	}

	c1, _ := dialClusterClient(t, nodes[1].hs.URL, "/", "")
	defer c1.conn.CloseNow()
	sock := nodes[1].srv.Sockets().Sockets()[0]
	sock.SetData("user", "alice")
	_ = sock.Join("rec-room")
	_ = sock.Emit("init-ev", "ready")

	_, rawInit := c1.readNonPing()
	wireInit := strings.TrimPrefix(rawInit, "4")
	pktInit, err := DecodePacket(wireInit, ParserConfig{})
	if err != nil || pktInit.Type != PacketEvent {
		t.Fatalf("decode init-ev %q failed: %v", rawInit, err)
	}
	// Extract offset appended at the end of ["init-ev","ready","<offset>"].
	argsInit, ok := decodeJSONArray(pktInit.Data, 10)
	if !ok || len(argsInit) != 3 {
		t.Fatalf("expected 3 elements with offset in %s", pktInit.Data)
	}
	var offset1 string
	if err := json.Unmarshal(argsInit[2], &offset1); err != nil || offset1 == "" {
		t.Fatalf("expected offset string in %s", argsInit[2])
	}

	origSID := sock.ID()
	// Trigger recoverable transport drop on node 1 (without sending Socket.IO DISCONNECT!).
	_ = sock.Conn().DisconnectWithReason(engineio.CloseReasonTransportClose, true, nil)
	time.Sleep(30 * time.Millisecond)

	// Emit missed event from NODE 0 (different server in the cluster!) to room "rec-room"!
	if err := nodes[0].srv.To("rec-room").Emit("from-node0", "missed!"); err != nil {
		t.Fatalf("node 0 Emit failed: %v", err)
	}

	// Reconnect carrying pid + offset1 -> recovers original sid, room, data, and receives "from-node0" BEFORE CONNECT ack!
	cRecRaw, _ := dialSocketIOWS(t, nodes[1].hs.URL, "")
	defer cRecRaw.conn.CloseNow()
	cRecRaw.sendText("40" + `{"pid":"` + sock.pid + `","offset":"` + offset1 + `"}`)
	_, missedRaw := cRecRaw.readNonPing()
	_, ackRaw := cRecRaw.readNonPing()

	pktMissed, err := DecodePacket(strings.TrimPrefix(missedRaw, "4"), ParserConfig{})
	if err != nil || pktMissed.Type != PacketEvent || !bytes.Contains(pktMissed.Data, []byte("from-node0")) {
		t.Fatalf("expected missed from-node0 event, got %q (err=%v)", missedRaw, err)
	}
	pktAck, err := DecodePacket(strings.TrimPrefix(ackRaw, "4"), ParserConfig{})
	if err != nil || pktAck.Type != PacketConnect || !bytes.Contains(pktAck.Data, []byte(origSID)) {
		t.Fatalf("expected CONNECT ack with restored sid %s, got %q (err=%v)", origSID, ackRaw, err)
	}

	recSock := nodes[1].srv.Sockets().Sockets()[0]
	if !recSock.Recovered() || recSock.ID() != origSID {
		t.Fatalf("recovered=%v id=%s, want true/%s", recSock.Recovered(), recSock.ID(), origSID)
	}
	if u, _ := recSock.GetData("user"); u != "alice" {
		t.Fatalf("restored user data=%v, want alice", u)
	}
}

type failingPublishBus struct {
	*InMemoryClusterBus
	failPub atomic.Bool
}

func (f *failingPublishBus) Publish(ctx context.Context, msg ClusterMessage) (string, error) {
	if f.failPub.Load() {
		return "", errors.New("injected publish error")
	}
	return f.InMemoryClusterBus.Publish(ctx, msg)
}

func TestBatch3ClusterProtocolBusAndAckFixes(t *testing.T) {
	// 1. DecodeClusterMessage / DecodeClusterResponse reject null, unknown type, empty UID, and normalize NSP.
	if _, err := DecodeClusterMessage([]byte("null")); err == nil {
		t.Fatalf("expected error for DecodeClusterMessage(null)")
	}
	if _, err := DecodeClusterResponse([]byte("null")); err == nil {
		t.Fatalf("expected error for DecodeClusterResponse(null)")
	}
	if _, err := DecodeClusterMessage([]byte(`{"type":99,"uid":"n1","nsp":"/"}`)); err == nil {
		t.Fatalf("expected error for unknown message type 99")
	}
	if _, err := DecodeClusterMessage([]byte(`{"type":3,"uid":"","nsp":"/"}`)); err == nil {
		t.Fatalf("expected error for empty UID in cluster message")
	}
	if _, err := DecodeClusterResponse([]byte(`{"type":9,"uid":"","nsp":"/"}`)); err == nil {
		t.Fatalf("expected error for empty UID in cluster response")
	}
	msg, err := DecodeClusterMessage([]byte(`{"type":2,"uid":"n1","nsp":"chat"}`))
	if err != nil || msg.NSP != "/chat" {
		t.Fatalf("DecodeClusterMessage(nsp=\"chat\") = (%+v, %v), want /chat", msg, err)
	}

	// 2. InMemoryClusterBus Subscribe/Unsubscribe from inside callback must not AB-BA deadlock or self-deadlock.
	{
		bus := NewInMemoryClusterBus()
		defer bus.Close()
		ctx := context.Background()

		// 2a. Unsubscribe from inside onMessage callback.
		unsubDone := make(chan error, 1)
		if err := bus.Subscribe(ctx, "u1", "/x", func(msg ClusterMessage) {
			unsubDone <- bus.Unsubscribe(ctx, "u1", "/x")
		}, nil); err != nil {
			t.Fatalf("Subscribe u1 failed: %v", err)
		}
		_, _ = bus.Publish(ctx, ClusterMessage{Type: MsgBroadcast, UID: "peer", NSP: "/x", Packet: &EncodedPacket{Header: `2["hi"]`}})
		select {
		case err := <-unsubDone:
			if err != nil {
				t.Fatalf("Unsubscribe inside callback err = %v", err)
			}
		case <-time.After(time.Second):
			t.Fatalf("Unsubscribe inside InMemoryClusterBus callback deadlocked")
		}
		if bus.PeerCount("/x", "peer") != 0 {
			t.Fatalf("expected 0 subscribers after Unsubscribe, got %d", bus.PeerCount("/x", "peer"))
		}

		// 2b. Replacing subscription while old.onMessage calls Unsubscribe must not AB-BA deadlock.
		bus2 := NewInMemoryClusterBus()
		defer bus2.Close()
		oldStarted := make(chan struct{})
		releaseOld := make(chan struct{})
		if err := bus2.Subscribe(ctx, "u2", "/y", func(msg ClusterMessage) {
			close(oldStarted)
			<-releaseOld
			_ = bus2.Unsubscribe(ctx, "u2", "/y")
		}, nil); err != nil {
			t.Fatalf("Subscribe u2 failed: %v", err)
		}
		_, _ = bus2.Publish(ctx, ClusterMessage{Type: MsgBroadcast, UID: "peer", NSP: "/y", Packet: &EncodedPacket{Header: `2["trigger"]`}})
		<-oldStarted

		var newGot atomic.Int32
		subDone := make(chan error, 1)
		go func() {
			subDone <- bus2.Subscribe(ctx, "u2", "/y", func(msg ClusterMessage) {
				newGot.Add(1)
			}, nil)
		}()
		time.Sleep(15 * time.Millisecond)
		close(releaseOld)
		select {
		case err := <-subDone:
			if err != nil {
				t.Fatalf("concurrent replace Subscribe failed: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatalf("AB-BA deadlock during Subscribe replace + old.onMessage Unsubscribe")
		}
	}

	// 3. BroadcastWithAckEx does NOT hang when DoPublish fails in a 2-node cluster, and handles out-of-order -1 ClientCount.
	{
		fbus := &failingPublishBus{InMemoryClusterBus: NewInMemoryClusterBus()}
		defer fbus.Close()

		makeNode := func(id string) *Server {
			s := NewServer(Config{
				AdapterFactory: func(n *Namespace) Adapter {
					return NewClusterAdapterWithHeartbeat(n, fbus, ClusterAdapterOptions{
						ServerID:          id,
						HeartbeatInterval: 50 * time.Millisecond,
						HeartbeatTimeout:  300 * time.Millisecond,
						RequestTimeout:    150 * time.Millisecond,
					})
				},
			})
			return s
		}
		n1 := makeNode("fail-n1")
		n2 := makeNode("fail-n2")
		defer n1.Close()
		defer n2.Close()

		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) && (n1.Sockets().Adapter().ServerCount() != 2 || n2.Sockets().Adapter().ServerCount() != 2) {
			time.Sleep(10 * time.Millisecond)
		}

		// Inject publish failure -> EmitWithAck(context.Background()) must NOT hang forever!
		fbus.failPub.Store(true)
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		res, err := n1.EmitWithAck(ctx, "pub-fail-ev")
		cancel()
		if err != nil || len(res) != 0 {
			t.Fatalf("EmitWithAck on publish failure = (%d, %v), want (0, nil) without hanging", len(res), err)
		}
		fbus.failPub.Store(false)

		// Out-of-order ClientCount: -1 arriving BEFORE positive ClientCount: 1 must not hang!
		sawAck := make(chan struct{}, 2)
		hookBus := NewInMemoryClusterBus()
		defer hookBus.Close()
		var countCalls int
		sentMinusOne := false
		origPubResp := func(ctx context.Context, reqUID string, resp ClusterResponse) error {
			return hookBus.PublishResponse(ctx, reqUID, resp)
		}
		nAck := NewServer(Config{
			AdapterFactory: func(n *Namespace) Adapter {
				ca := NewClusterAdapter(n, hookBus, ClusterAdapterOptions{ServerID: "ack-n1", RequestTimeout: 300 * time.Millisecond})
				return ca
			},
		})
		defer nAck.Close()
		nAck.OnConnection(func(s *Socket) { s.On("out-of-order", func(ev Event) { _ = ev.Ack("ok") }) })
		_ = origPubResp
		_ = sawAck
		_ = countCalls
		_ = sentMinusOne

		// Verify BroadcastOperator's onClientCount directly with out-of-order -1 then +1.
		var gotCount int
		var doneTargetGone bool
		var gotAck AckResult
		// Test out-of-order via a fake adapter returning -1 before 1 and 1 ack.
		fakeAd := &oooAckAdapter{}
		nOO := &Namespace{
			name:    "/",
			adapter: fakeAd,
			server:  NewServer(Config{}),
			sockets: make(map[string]*Socket),
		}
		op := newBroadcastOperator(nOO, BroadcastOptions{})
		resOO, errOO := op.EmitWithAck(context.Background(), "ev")
		if errOO != nil || len(resOO) != 1 {
			t.Fatalf("out-of-order -1 before 1 EmitWithAck = (%+v, %v), want 1 ack without hanging", resOO, errOO)
		}
		_ = gotCount
		_ = doneTargetGone
		_ = gotAck
	}

	// 4. ClusterAdapterWithHeartbeat.OnResponse rejects non-member / duplicate / empty UID responses.
	{
		bus := NewInMemoryClusterBus()
		defer bus.Close()
		nsp := &Namespace{name: "/", sockets: make(map[string]*Socket), server: NewServer(Config{})}
		ad := NewClusterAdapterWithHeartbeat(nsp, bus, ClusterAdapterOptions{ServerID: "hb-resp-1"})
		_ = ad.Init()
		defer ad.Close()

		reqID := "req-verify"
		ad.nodeMu.Lock()
		ad.customReqs[reqID] = &remoteFetchRequest{
			kind:        MsgFetchSockets,
			missingUIDs: map[string]struct{}{"peer-a": {}},
			totalPeers:  1,
			doneCh:      make(chan struct{}),
		}
		ad.ackBroadcasts[reqID] = &pendingAckBroadcast{
			pendingPeers: map[string]struct{}{"peer-a": {}},
		}
		var reportedCount int
		ad.ackCallbacks[reqID] = &ackBroadcastCallbacks{
			onClientCount: func(cnt int) { reportedCount += cnt },
		}
		ad.nodeMu.Unlock()

		// Response from rogue peer "peer-rogue" must be ignored!
		ad.OnResponse(ClusterResponse{
			Type:      MsgFetchSocketsResponse,
			UID:       "peer-rogue",
			TargetUID: "hb-resp-1",
			NSP:       "/",
			RequestID: reqID,
			Sockets:   []RemoteSocketSnapshot{{ID: "rogue-sock"}},
		})
		ad.OnResponse(ClusterResponse{
			Type:        MsgBroadcastClientCount,
			UID:         "peer-rogue",
			TargetUID:   "hb-resp-1",
			NSP:         "/",
			RequestID:   reqID,
			ClientCount: 99,
		})
		// Empty UID response must also be ignored!
		ad.OnResponse(ClusterResponse{
			Type:      MsgFetchSocketsResponse,
			UID:       "",
			TargetUID: "hb-resp-1",
			NSP:       "/",
			RequestID: reqID,
			Sockets:   []RemoteSocketSnapshot{{ID: "empty-sock"}},
		})

		ad.nodeMu.Lock()
		gotRespLen := len(ad.customReqs[reqID].responses)
		gotMissing := len(ad.customReqs[reqID].missingUIDs)
		ad.nodeMu.Unlock()
		if gotRespLen != 0 || gotMissing != 1 || reportedCount != 0 {
			t.Fatalf("rogue/empty responses polluted state: respLen=%d missing=%d reportedCount=%d", gotRespLen, gotMissing, reportedCount)
		}

		// Valid response from "peer-a" accepted once; duplicate from "peer-a" ignored!
		ad.OnResponse(ClusterResponse{
			Type:      MsgFetchSocketsResponse,
			UID:       "peer-a",
			TargetUID: "hb-resp-1",
			NSP:       "/",
			RequestID: reqID,
			Sockets:   []RemoteSocketSnapshot{{ID: "real-sock"}},
		})
		ad.OnResponse(ClusterResponse{
			Type:      MsgFetchSocketsResponse,
			UID:       "peer-a",
			TargetUID: "hb-resp-1",
			NSP:       "/",
			RequestID: reqID,
			Sockets:   []RemoteSocketSnapshot{{ID: "dup-sock"}},
		})
		ad.nodeMu.Lock()
		_, stillInMap := ad.customReqs[reqID]
		ad.nodeMu.Unlock()
		if stillInMap {
			t.Fatalf("expected customReq completed & deleted after peer-a responded")
		}
	}
}

type oooAckAdapter struct {
	MemoryAdapter
}

func (o *oooAckAdapter) Init() error                                              { return nil }
func (o *oooAckAdapter) Close() error                                             { return nil }
func (o *oooAckAdapter) ServerCount() int                                         { return 1 }
func (o *oooAckAdapter) Broadcast(pkt EncodedPacket, opts BroadcastOptions) error { return nil }
func (o *oooAckAdapter) BroadcastWithAck(
	ctx context.Context,
	pkt EncodedPacket,
	ackID int,
	opts BroadcastOptions,
	onClientCount func(count int),
	onAck func(res AckResult),
	onTargetGone func(),
) error {
	// Simulate out-of-order -1 arriving BEFORE +1, followed by 1 real ACK.
	onClientCount(-1)
	onClientCount(1)
	onAck(AckResult{Args: []json.RawMessage{json.RawMessage(`"v"`)}})
	return nil
}
