package redisadapter_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/redisadapter"
	"github.com/Stevenhwang/go-socketio/socketio"
)

var testRedisAddr string

func TestMain(m *testing.M) {
	addr, cleanup, err := startEphemeralRedis()
	if err != nil {
		fmt.Fprintf(os.Stderr, "skipping real redis-server tests (redis-server unavailable): %v\n", err)
		os.Exit(0)
	}
	testRedisAddr = addr
	code := m.Run()
	cleanup()
	os.Exit(code)
}

func startEphemeralRedis() (string, func(), error) {
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		return "", nil, err
	}
	// Pick a free TCP port on 127.0.0.1 so parallel test packages never collide.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	cmd := exec.Command(bin, "--bind", "127.0.0.1", "--port", strconv.Itoa(port), "--save", "", "--appendonly", "no", "--loglevel", "warning")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", nil, err
	}
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		return "", nil, err
	}
	// Drain stdout to prevent blocking.
	go func() { _, _ = io.Copy(io.Discard, stdout) }()

	rdb := redis.NewClient(&redis.Options{Addr: addr})
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := rdb.Ping(context.Background()).Err(); err == nil {
			_ = rdb.Close()
			cleanup := func() {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
			return addr, cleanup, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = rdb.Close()
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	return "", nil, fmt.Errorf("redis-server failed to start on %s", addr)
}

type wsClient struct {
	t    *testing.T
	conn *websocket.Conn
	ctx  context.Context
}

func dialWS(t *testing.T, httpURL string) *wsClient {
	t.Helper()
	ctx := context.Background()
	u := "ws" + strings.TrimPrefix(httpURL, "http") + "/socket.io/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(ctx, u, nil)
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}
	c := &wsClient{t: t, conn: conn, ctx: ctx}
	_, openMsg, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(openMsg), "0") {
		t.Fatalf("expected EIO open, got (%q, %v)", string(openMsg), err)
	}
	return c
}

func (c *wsClient) sendText(s string) {
	c.t.Helper()
	if err := c.conn.Write(c.ctx, websocket.MessageText, []byte(s)); err != nil {
		c.t.Fatalf("ws write %q failed: %v", s, err)
	}
}

func (c *wsClient) sendBinary(b []byte) {
	c.t.Helper()
	if err := c.conn.Write(c.ctx, websocket.MessageBinary, b); err != nil {
		c.t.Fatalf("ws write bin failed: %v", err)
	}
}

func (c *wsClient) readNonPing() (websocket.MessageType, string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.ctx, 3*time.Second)
	defer cancel()
	for {
		mt, data, err := c.conn.Read(ctx)
		if err != nil {
			c.t.Fatalf("ws read failed: %v", err)
		}
		s := string(data)
		if mt == websocket.MessageText && s == "2" {
			c.sendText("3")
			continue
		}
		return mt, s
	}
}

func (c *wsClient) readBinary() []byte {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.ctx, 3*time.Second)
	defer cancel()
	for {
		mt, data, err := c.conn.Read(ctx)
		if err != nil {
			c.t.Fatalf("ws read bin failed: %v", err)
		}
		if mt == websocket.MessageText && string(data) == "2" {
			c.sendText("3")
			continue
		}
		if mt != websocket.MessageBinary {
			c.t.Fatalf("expected binary frame, got text %q", string(data))
		}
		return append([]byte(nil), data...)
	}
}

func (c *wsClient) connectMain(authJSON string) (sid, pid string) {
	c.t.Helper()
	if authJSON == "" {
		c.sendText("40")
	} else {
		c.sendText("40" + authJSON)
	}
	_, resp := c.readNonPing()
	if !strings.HasPrefix(resp, "40{") {
		c.t.Fatalf("expected CONNECT ack, got %q", resp)
	}
	var p struct {
		SID string `json:"sid"`
		PID string `json:"pid"`
	}
	if err := json.Unmarshal([]byte(resp[2:]), &p); err != nil || p.SID == "" {
		c.t.Fatalf("invalid CONNECT ack %q: %v", resp, err)
	}
	return p.SID, p.PID
}

func (c *wsClient) connectNsp(nsp string) string {
	c.t.Helper()
	c.sendText("40" + nsp + ",")
	_, resp := c.readNonPing()
	rest := strings.TrimPrefix(resp, "40"+nsp+",")
	var p struct {
		SID string `json:"sid"`
	}
	if err := json.Unmarshal([]byte(rest), &p); err != nil || p.SID == "" {
		c.t.Fatalf("invalid custom nsp CONNECT ack %q: %v", resp, err)
	}
	return p.SID
}

func newRedisClient(t *testing.T) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func flushTestRedis(t *testing.T) {
	t.Helper()
	rdb := newRedisClient(t)
	if err := rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("flushdb failed: %v", err)
	}
}

type redisClusterNode struct {
	srv *socketio.Server
	hs  *httptest.Server
	ad  *redisadapter.Adapter
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("condition timed out: %s", msg)
}

func TestRedisClusterPubSubFullLifecycle(t *testing.T) {
	flushTestRedis(t)
	rdb := newRedisClient(t)

	prefix := fmt.Sprintf("test-ps-%d", time.Now().UnixNano())
	cfg := redisadapter.Config{
		Mode:          redisadapter.ModePubSub,
		ChannelPrefix: prefix,
		Cluster: socketio.ClusterAdapterOptions{
			HeartbeatInterval: 50 * time.Millisecond,
			HeartbeatTimeout:  400 * time.Millisecond,
			RequestTimeout:    800 * time.Millisecond,
		},
	}

	// Use a SINGLE *redis.Client for all 3 nodes to also verify automatic subClient cloning!
	nodes := make([]*redisClusterNode, 3)
	clients := make([]*wsClient, 3)
	var ssCounts [3]atomic.Int32
	var ssBin []byte
	var ssBinMu sync.Mutex

	for i := 0; i < 3; i++ {
		idx := i
		srv := socketio.NewServer(socketio.Config{
			AdapterFactory: redisadapter.NewAdapterFactory(rdb, nil, cfg),
			Engine: engineio.Config{
				PingInterval: 5 * time.Second,
				PingTimeout:  2 * time.Second,
			},
		})
		srv.OnConnection(func(sock *socketio.Socket) {
			sock.SetData("node", idx)
			sock.On("echo-ack", func(ev socketio.Event) {
				var s string
				_ = ev.Decode(&s)
				if ev.HasAck {
					_ = ev.Ack(fmt.Sprintf("ps-%d:%s", idx, s))
				}
			})
			sock.On("join", func(ev socketio.Event) {
				var rm string
				_ = ev.Decode(&rm)
				_ = sock.Join(rm)
			})
		})
		srv.Of("/custom").OnConnection(func(sock *socketio.Socket) {
			sock.On("c-ev", func(ev socketio.Event) {
				var s string
				_ = ev.Decode(&s)
				if ev.HasAck {
					_ = ev.Ack(fmt.Sprintf("custom-%d:%s", idx, s))
				}
			})
		})
		srv.OnServerSideEvent("reload", func(ev socketio.ServerSideEvent) {
			ssCounts[idx].Add(1)
			var tag string
			var b []byte
			_ = ev.Decode(&tag, &b)
			if tag == "cfg" && len(b) > 0 {
				ssBinMu.Lock()
				ssBin = append([]byte(nil), b...)
				ssBinMu.Unlock()
			}
		})
		srv.OnServerSideEvent("ping-ss", func(ev socketio.ServerSideEvent) {
			var arg string
			_ = ev.Decode(&arg)
			_ = ev.Ack(fmt.Sprintf("ss-%d:%s", idx, arg))
		})

		hs := httptest.NewServer(srv)
		nodes[i] = &redisClusterNode{
			srv: srv,
			hs:  hs,
			ad:  srv.Of("/").Adapter().(*redisadapter.Adapter),
		}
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

	// 1. Wait for 3-node discovery over REAL Redis Pub/Sub!
	waitUntil(t, 2*time.Second, func() bool {
		return nodes[0].ad.ServerCount() == 3 && nodes[1].ad.ServerCount() == 3 && nodes[2].ad.ServerCount() == 3
	}, "3-node Redis Pub/Sub discovery")

	for i, n := range nodes {
		c := dialWS(t, n.hs.URL)
		_, _ = c.connectMain("")
		clients[i] = c
	}

	// 2. Cross-node binary broadcast from Node 0 -> all 3 clients receive!
	if err := nodes[0].srv.Emit("hello", "pubsub", []byte{4, 5}); err != nil {
		t.Fatalf("Emit failed: %v", err)
	}
	for i, c := range clients {
		_, raw := c.readNonPing()
		pkt, err := socketio.DecodePacket(strings.TrimPrefix(raw, "4"), socketio.ParserConfig{})
		if err != nil || pkt.Type != socketio.PacketBinaryEvent {
			t.Fatalf("client %d expected binary event, got %q err=%v", i, raw, err)
		}
		if b := c.readBinary(); !bytes.Equal(b, []byte{4, 5}) {
			t.Fatalf("client %d binary=%v, want [4 5]", i, b)
		}
	}

	// 3. Cross-node EmitWithAck across all 3 nodes!
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, raw := clients[idx].readNonPing()
			pkt, err := socketio.DecodePacket(strings.TrimPrefix(raw, "4"), socketio.ParserConfig{})
			if err != nil || !pkt.HasAckID {
				t.Errorf("client %d expected ack event, got %q err=%v", idx, raw, err)
				return
			}
			clients[idx].sendText("43" + strconv.Itoa(pkt.AckID) + fmt.Sprintf(`["ps-%d:yo"]`, idx))
		}(i)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	res, err := nodes[0].srv.Timeout(time.Second).EmitWithAck(ctx, "echo-ack", "yo")
	wg.Wait()
	if err != nil || len(res) != 3 {
		t.Fatalf("EmitWithAck len=%d err=%v, want 3/nil", len(res), err)
	}
	var got []string
	for _, r := range res {
		var s string
		_ = r.Decode(&s)
		got = append(got, s)
	}
	sort.Strings(got)
	if !reflect.DeepEqual(got, []string{"ps-0:yo", "ps-1:yo", "ps-2:yo"}) {
		t.Fatalf("acks=%v", got)
	}

	// 4. Cross-node FetchSockets + RemoteSocket.EmitWithAck!
	remotes, err := nodes[0].srv.FetchSockets(ctx)
	if err != nil || len(remotes) != 3 {
		t.Fatalf("FetchSockets len=%d err=%v, want 3", len(remotes), err)
	}
	node2SockID := nodes[2].srv.Sockets().Sockets()[0].ID()
	rem2, err := nodes[0].srv.In(node2SockID).FetchSockets(ctx)
	if err != nil || len(rem2) != 1 {
		t.Fatalf("FetchSockets(node2) len=%d err=%v", len(rem2), err)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, raw := clients[2].readNonPing()
		pkt, _ := socketio.DecodePacket(strings.TrimPrefix(raw, "4"), socketio.ParserConfig{})
		clients[2].sendText("43" + strconv.Itoa(pkt.AckID) + `["ps-2:direct"]`)
	}()
	singleAck, err := rem2[0].Timeout(time.Second).EmitWithAck(ctx, "echo-ack", "direct")
	wg.Wait()
	var singleStr string
	_ = singleAck.Decode(&singleStr)
	if err != nil || singleStr != "ps-2:direct" {
		t.Fatalf("RemoteSocket.EmitWithAck=(%q, %v)", singleStr, err)
	}

	// 5. Cross-node SocketsJoin / SocketsLeave.
	if err := nodes[0].srv.SocketsJoin("all-room"); err != nil {
		t.Fatalf("SocketsJoin failed: %v", err)
	}
	waitUntil(t, time.Second, func() bool {
		for _, n := range nodes {
			found := false
			for _, r := range n.srv.Sockets().Sockets()[0].Rooms() {
				if r == "all-room" {
					found = true
				}
			}
			if !found {
				return false
			}
		}
		return true
	}, "all 3 nodes joined all-room")

	// 6. Cross-node ServerSideEmit & ServerSideEmitWithAck (including binary)!
	if err := nodes[0].srv.ServerSideEmit("reload", "cfg", []byte{0x11, 0x22}); err != nil {
		t.Fatalf("ServerSideEmit failed: %v", err)
	}
	waitUntil(t, time.Second, func() bool {
		return ssCounts[0].Load() == 0 && ssCounts[1].Load() == 1 && ssCounts[2].Load() == 1
	}, "ServerSideEmit delivery to peers 1 and 2")
	ssBinMu.Lock()
	gotBin := append([]byte(nil), ssBin...)
	ssBinMu.Unlock()
	if !bytes.Equal(gotBin, []byte{0x11, 0x22}) {
		t.Fatalf("ServerSideEmit binary=%v", gotBin)
	}

	ssReplies, err := nodes[0].srv.ServerSideEmitWithAck(ctx, "ping-ss", "hi")
	if err != nil || len(ssReplies) != 2 {
		t.Fatalf("ServerSideEmitWithAck len=%d err=%v", len(ssReplies), err)
	}
	var ssGot []string
	for _, r := range ssReplies {
		var s string
		_ = r.Decode(&s)
		ssGot = append(ssGot, s)
	}
	sort.Strings(ssGot)
	if !reflect.DeepEqual(ssGot, []string{"ss-1:hi", "ss-2:hi"}) {
		t.Fatalf("ServerSideEmitWithAck replies=%v", ssGot)
	}

	// 7. Graceful Close on node 2 -> ADAPTER_CLOSE -> nodes 0 and 1 drop ServerCount to 2!
	_ = clients[2].conn.CloseNow()
	_ = nodes[2].srv.Close()
	waitUntil(t, 2*time.Second, func() bool {
		return nodes[0].ad.ServerCount() == 2 && nodes[1].ad.ServerCount() == 2
	}, "node 2 departure over Redis Pub/Sub")
}

func TestRedisClusterStreamsFullLifecycle(t *testing.T) {
	flushTestRedis(t)
	rdb := newRedisClient(t)

	streamName := fmt.Sprintf("test-stream-%d", time.Now().UnixNano())
	cfg := redisadapter.Config{
		Mode:         redisadapter.ModeStreams,
		StreamName:   streamName,
		StreamMaxLen: 1000,
		XReadBlock:   200 * time.Millisecond,
		Cluster: socketio.ClusterAdapterOptions{
			HeartbeatInterval: 50 * time.Millisecond,
			HeartbeatTimeout:  400 * time.Millisecond,
			RequestTimeout:    800 * time.Millisecond,
		},
	}

	nodes := make([]*redisClusterNode, 3)
	clients := make([]*wsClient, 3)
	var ssCounts [3]atomic.Int32

	for i := 0; i < 3; i++ {
		idx := i
		srv := socketio.NewServer(socketio.Config{
			AdapterFactory: redisadapter.NewAdapterFactory(rdb, nil, cfg),
			Engine: engineio.Config{
				PingInterval: 5 * time.Second,
				PingTimeout:  2 * time.Second,
			},
		})
		srv.OnConnection(func(sock *socketio.Socket) {
			sock.On("join", func(ev socketio.Event) {
				var rm string
				_ = ev.Decode(&rm)
				_ = sock.Join(rm)
			})
		})
		srv.OnServerSideEvent("broadcast-ss", func(ev socketio.ServerSideEvent) {
			ssCounts[idx].Add(1)
			if ev.HasAck {
				_ = ev.Ack(fmt.Sprintf("st-%d", idx))
			}
		})
		hs := httptest.NewServer(srv)
		nodes[i] = &redisClusterNode{
			srv: srv,
			hs:  hs,
			ad:  srv.Of("/").Adapter().(*redisadapter.Adapter),
		}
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

	// 1. Discovery via INITIAL_HEARTBEAT over Redis Streams!
	waitUntil(t, 2*time.Second, func() bool {
		return nodes[0].ad.ServerCount() == 3 && nodes[1].ad.ServerCount() == 3 && nodes[2].ad.ServerCount() == 3
	}, "3-node Redis Streams discovery")

	for i, n := range nodes {
		c := dialWS(t, n.hs.URL)
		_, _ = c.connectMain("")
		clients[i] = c
	}

	// 2. Cross-node broadcast + room filtering + FetchSockets over Redis Streams.
	clients[1].sendText(`42["join","alpha"]`)
	waitUntil(t, time.Second, func() bool {
		for _, r := range nodes[1].srv.Sockets().Sockets()[0].Rooms() {
			if r == "alpha" {
				return true
			}
		}
		return false
	}, "client 1 joined alpha")

	if err := nodes[0].srv.To("alpha").Emit("only-alpha", "yes"); err != nil {
		t.Fatalf("To(alpha).Emit failed: %v", err)
	}
	_, raw1 := clients[1].readNonPing()
	if raw1 != `42["only-alpha","yes"]` {
		t.Fatalf("client 1 got %q", raw1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	remotes, err := nodes[0].srv.FetchSockets(ctx)
	if err != nil || len(remotes) != 3 {
		t.Fatalf("Streams FetchSockets len=%d err=%v", len(remotes), err)
	}

	// 3. ServerSideEmitWithAck over Redis Streams!
	replies, err := nodes[0].srv.ServerSideEmitWithAck(ctx, "broadcast-ss")
	if err != nil || len(replies) != 2 {
		t.Fatalf("Streams ServerSideEmitWithAck len=%d err=%v", len(replies), err)
	}

	// 4. DisconnectSockets(true) across all 3 nodes over Redis Streams!
	if err := nodes[0].srv.DisconnectSockets(true); err != nil {
		t.Fatalf("DisconnectSockets(true) failed: %v", err)
	}
	waitUntil(t, time.Second, func() bool {
		return nodes[0].srv.Sockets().Count() == 0 && nodes[1].srv.Sockets().Count() == 0 && nodes[2].srv.Sockets().Count() == 0
	}, "all clients disconnected across Streams cluster")
}

func TestRedisDistributedConnectionStateRecovery(t *testing.T) {
	flushTestRedis(t)
	rdb := newRedisClient(t)

	prefix := fmt.Sprintf("test-rec-%d", time.Now().UnixNano())
	cfg := redisadapter.Config{
		Mode:                redisadapter.ModePubSub,
		ChannelPrefix:       prefix,
		EnableRecoveryStore: true,
		RecoveryKeyPrefix:   prefix + ":rec",
		Cluster: socketio.ClusterAdapterOptions{
			HeartbeatInterval: 50 * time.Millisecond,
			HeartbeatTimeout:  400 * time.Millisecond,
			RequestTimeout:    800 * time.Millisecond,
		},
	}

	makeNode := func() *redisClusterNode {
		srv := socketio.NewServer(socketio.Config{
			ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: 5 * time.Second,
			},
			AdapterFactory: redisadapter.NewAdapterFactory(rdb, nil, cfg),
			Engine: engineio.Config{
				PingInterval: 5 * time.Second,
				PingTimeout:  2 * time.Second,
			},
		})
		hs := httptest.NewServer(srv)
		return &redisClusterNode{
			srv: srv,
			hs:  hs,
			ad:  srv.Of("/").Adapter().(*redisadapter.Adapter),
		}
	}

	n1 := makeNode()
	n2 := makeNode()
	defer func() {
		_ = n1.srv.Close()
		n1.hs.Close()
		_ = n2.srv.Close()
		n2.hs.Close()
	}()

	waitUntil(t, 2*time.Second, func() bool {
		return n1.ad.ServerCount() == 2 && n2.ad.ServerCount() == 2
	}, "2-node recovery cluster discovery")

	// 1. Client connects to Node 1, joins "vip", stores user data, receives initial offset event.
	c1 := dialWS(t, n1.hs.URL)
	origSID, origPID := c1.connectMain("")
	if origPID == "" {
		t.Fatalf("expected non-empty pid when ConnectionStateRecovery is enabled")
	}

	sock1 := n1.srv.Sockets().Sockets()[0]
	sock1.SetData("user", "alice")
	_ = sock1.Join("vip")
	_ = sock1.Emit("welcome", "hi")

	_, rawWelcome := c1.readNonPing()
	pktWelcome, err := socketio.DecodePacket(strings.TrimPrefix(rawWelcome, "4"), socketio.DefaultParserConfig())
	if err != nil {
		t.Fatalf("decode welcome %q failed: %v", rawWelcome, err)
	}
	var elems []json.RawMessage
	_ = json.Unmarshal(pktWelcome.Data, &elems)
	if len(elems) != 3 {
		t.Fatalf("expected 3 elems (event, arg, offset) in %s", pktWelcome.Data)
	}
	var offset1 string
	_ = json.Unmarshal(elems[2], &offset1)

	// 2. Recoverable transport drop on Node 1!
	_ = sock1.Conn().DisconnectWithReason(engineio.CloseReasonTransportClose, true, nil)
	_ = c1.conn.CloseNow()
	time.Sleep(50 * time.Millisecond)

	// 3. While client is offline, NODE 2 broadcasts "missed-from-n2" to room "vip"!
	if err := n2.srv.To("vip").Emit("missed-from-n2", "payload"); err != nil {
		t.Fatalf("n2 Emit failed: %v", err)
	}
	time.Sleep(30 * time.Millisecond)

	// 4. Client reconnects to NODE 2 (A DIFFERENT SERVER!) carrying origPID + offset1!
	c2 := dialWS(t, n2.hs.URL)
	defer c2.conn.CloseNow()
	c2.sendText("40" + fmt.Sprintf(`{"pid":%q,"offset":%q}`, origPID, offset1))

	_, missedRaw := c2.readNonPing()
	_, ackRaw := c2.readNonPing()
	pktMissed, err := socketio.DecodePacket(strings.TrimPrefix(missedRaw, "4"), socketio.DefaultParserConfig())
	if err != nil || pktMissed.Type != socketio.PacketEvent || !bytes.Contains(pktMissed.Data, []byte("missed-from-n2")) {
		t.Fatalf("expected missed-from-n2 replayed from Redis, got %q (err=%v)", missedRaw, err)
	}
	pktAck, err := socketio.DecodePacket(strings.TrimPrefix(ackRaw, "4"), socketio.DefaultParserConfig())
	if err != nil || pktAck.Type != socketio.PacketConnect || !bytes.Contains(pktAck.Data, []byte(origSID)) {
		t.Fatalf("expected CONNECT ack with origSID %s, got %q (err=%v)", origSID, ackRaw, err)
	}

	recSock := n2.srv.Sockets().Sockets()[0]
	if !recSock.Recovered() || recSock.ID() != origSID {
		t.Fatalf("cross-node recovery failed: recovered=%v id=%s want %s", recSock.Recovered(), recSock.ID(), origSID)
	}
	if u, _ := recSock.GetData("user"); u != "alice" {
		t.Fatalf("restored user data=%v, want alice", u)
	}
	rooms := recSock.Rooms()
	sort.Strings(rooms)
	wantRooms := []string{origSID, "vip"}
	sort.Strings(wantRooms)
	if !reflect.DeepEqual(rooms, wantRooms) {
		t.Fatalf("restored rooms=%v, want=%v (origSID=%s recID=%s)", rooms, wantRooms, origSID, recSock.ID())
	}

	// 5. Replaying the already-consumed origPID to Node 1 must NOT recover origSID!
	cReplay := dialWS(t, n1.hs.URL)
	defer cReplay.conn.CloseNow()
	replaySID, _ := cReplay.connectMain(fmt.Sprintf(`{"pid":%q,"offset":%q}`, origPID, offset1))
	if replaySID == "" || replaySID == origSID {
		t.Fatalf("consumed Redis recovery pid must not replay: origSID=%s replaySID=%s", origSID, replaySID)
	}

	// 6. Unknown pid or unknown offset falls back cleanly to fresh session!
	cFresh := dialWS(t, n2.hs.URL)
	defer cFresh.conn.CloseNow()
	freshSID, freshPID := cFresh.connectMain(`{"pid":"nonexistent","offset":"bogus"}`)
	if freshSID == "" || freshPID == "" || freshSID == origSID {
		t.Fatalf("expected fresh sid/pid for invalid recovery, got sid=%s pid=%s", freshSID, freshPID)
	}
}

func TestRedisRecoveryStoreHashTagDedupAndMaxBuf(t *testing.T) {
	flushTestRedis(t)
	rdb := newRedisClient(t)

	srv := socketio.NewServer(socketio.Config{
		ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
			MaxBufferedPackets:       2,
		},
	})
	defer srv.Close()

	store := redisadapter.NewRecoveryStore(rdb, srv.Of("/room"), "test:tag")
	ctx := context.Background()

	// Verify Redis keys include {hash_tag} so all namespace keys map to the same Redis Cluster slot.
	pkt := socketio.EncodedPacket{Header: `2["ev"]`}
	_ = store.RecordPacket("off-1", pkt, socketio.BroadcastOptions{})
	_ = store.RecordPacket("off-1", pkt, socketio.BroadcastOptions{}) // duplicate -> must be ignored atomically via Lua!
	_ = store.RecordPacket("off-2", pkt, socketio.BroadcastOptions{})
	_ = store.RecordPacket("off-3", pkt, socketio.BroadcastOptions{}) // exceeds MaxBufferedPackets=2 -> evicts off-1!

	seq, err := rdb.Get(ctx, "test:tag:{/room}:seq").Int64()
	if err != nil || seq != 3 {
		t.Fatalf("expected seq=3 after 3 unique records + 1 dup, got (%d, %v)", seq, err)
	}
	pktCount, err := rdb.ZCard(ctx, "test:tag:{/room}:pkts").Result()
	if err != nil || pktCount != 2 {
		t.Fatalf("expected MaxBufferedPackets=2 enforced in Redis ZSET, got count=%d err=%v", pktCount, err)
	}
	_, err = rdb.ZScore(ctx, "test:tag:{/room}:offs", "off-1").Result()
	if err == nil {
		t.Fatalf("expected oldest offset off-1 evicted by MaxBufferedPackets=2")
	}
}

func TestRedisBusModePubSubAutoReconnect(t *testing.T) {
	flushTestRedis(t)
	rdbPub := newRedisClient(t)
	rdbSub := newRedisClient(t)

	bus := redisadapter.NewBus(rdbPub, rdbSub, redisadapter.Config{
		Mode:          redisadapter.ModePubSub,
		ChannelPrefix: "test:recon:",
	})
	defer bus.Close()

	var gotCount atomic.Int32
	gotCh := make(chan string, 4)
	err := bus.Subscribe(context.Background(), "node-a", "/chat",
		func(msg socketio.ClusterMessage) {
			gotCount.Add(1)
			if msg.Packet != nil {
				select {
				case gotCh <- msg.Packet.Header:
				default:
				}
			}
		},
		nil,
	)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// 1. Publish before Pub/Sub connection kill -> received!
	pkt1 := socketio.EncodedPacket{Header: `2["before-drop"]`}
	if _, err := bus.Publish(context.Background(), socketio.ClusterMessage{
		Type:   socketio.MsgBroadcast,
		UID:    "node-b",
		NSP:    "/chat",
		Packet: &pkt1,
	}); err != nil {
		t.Fatalf("Publish 1: %v", err)
	}
	select {
	case p := <-gotCh:
		if !strings.Contains(p, "before-drop") {
			t.Fatalf("unexpected payload 1: %q", p)
		}
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for message 1")
	}

	// 2. Kill the Redis Pub/Sub client connection via CLIENT KILL TYPE pubsub -> bus must auto-reconnect!
	if err := rdbPub.Do(context.Background(), "CLIENT", "KILL", "TYPE", "pubsub").Err(); err != nil {
		t.Fatalf("CLIENT KILL TYPE pubsub: %v", err)
	}
	// Wait briefly for reconnect (initial backoff 50ms).
	time.Sleep(200 * time.Millisecond)

	// 3. Publish after kill -> must still be received on the reconnected Pub/Sub subscription!
	pkt2 := socketio.EncodedPacket{Header: `2["after-reconnect"]`}
	if _, err := bus.Publish(context.Background(), socketio.ClusterMessage{
		Type:   socketio.MsgBroadcast,
		UID:    "node-b",
		NSP:    "/chat",
		Packet: &pkt2,
	}); err != nil {
		t.Fatalf("Publish 2: %v", err)
	}
	select {
	case p := <-gotCh:
		if !strings.Contains(p, "after-reconnect") {
			t.Fatalf("unexpected payload 2: %q", p)
		}
	case <-time.After(time.Second):
		t.Fatalf("ModePubSub bus did NOT auto-reconnect after CLIENT KILL TYPE pubsub (gotCount=%d)", gotCount.Load())
	}
}

func TestRedisStreamsTargetedResponseStreamSeparation(t *testing.T) {
	flushTestRedis(t)
	rdb := newRedisClient(t)

	bus := redisadapter.NewBus(rdb, nil, redisadapter.Config{
		Mode:          redisadapter.ModeStreams,
		StreamName:    "testsep",
		StreamMaxLen:  100,
		XReadBlock:    100 * time.Millisecond,
		ChannelPrefix: "test:sep",
	})
	defer bus.Close()

	var nodeARespCount, nodeBRespCount, nodeBMsgCount atomic.Int32
	nodeARespCh := make(chan string, 2)

	if err := bus.Subscribe(context.Background(), "node-a", "/chat",
		func(msg socketio.ClusterMessage) {},
		func(resp socketio.ClusterResponse) {
			nodeARespCount.Add(1)
			if resp.Ack != nil {
				select {
				case nodeARespCh <- string(resp.Ack.Args[0]):
				default:
				}
			}
		},
	); err != nil {
		t.Fatalf("Subscribe node-a: %v", err)
	}
	if err := bus.Subscribe(context.Background(), "node-b", "/chat",
		func(msg socketio.ClusterMessage) { nodeBMsgCount.Add(1) },
		func(resp socketio.ClusterResponse) { nodeBRespCount.Add(1) },
	); err != nil {
		t.Fatalf("Subscribe node-b: %v", err)
	}

	// node-b sends a targeted response destined ONLY to node-a!
	resp := socketio.ClusterResponse{
		Type:      socketio.MsgServerSideEmitReply,
		UID:       "node-b",
		TargetUID: "node-a",
		NSP:       "/chat",
		RequestID: "req-1",
		Ack:       &socketio.AckResult{Args: []json.RawMessage{json.RawMessage(`"pong-a"`)}},
	}
	if err := bus.PublishResponse(context.Background(), "node-a", resp); err != nil {
		t.Fatalf("PublishResponse: %v", err)
	}

	select {
	case got := <-nodeARespCh:
		if !strings.Contains(got, "pong-a") {
			t.Fatalf("node-a got unexpected response: %q", got)
		}
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for node-a targeted response")
	}

	// Verify Redis Streams directly: response went ONLY to node-a's dedicated response stream,
	// NEVER to the shared broadcast stream (XLEN==0) and NEVER to node-b's response stream (XLEN==0)!
	bcastKey := socketio.RedisStreamKey("testsep", "/chat")
	respKeyA := socketio.RedisStreamResponseKey("testsep", "node-a", "/chat")
	respKeyB := socketio.RedisStreamResponseKey("testsep", "node-b", "/chat")

	if n, err := rdb.XLen(context.Background(), bcastKey).Result(); err != nil || n != 0 {
		t.Fatalf("broadcast stream %s XLEN = (%d, %v), want 0 (response must NOT pollute broadcast stream)", bcastKey, n, err)
	}
	if n, err := rdb.XLen(context.Background(), respKeyA).Result(); err != nil || n != 1 {
		t.Fatalf("node-a response stream %s XLEN = (%d, %v), want 1", respKeyA, n, err)
	}
	if n, err := rdb.XLen(context.Background(), respKeyB).Result(); err != nil || n != 0 {
		t.Fatalf("node-b response stream %s XLEN = (%d, %v), want 0", respKeyB, n, err)
	}
	if nodeBRespCount.Load() != 0 || nodeBMsgCount.Load() != 0 {
		t.Fatalf("node-b must NOT read node-a's response: respCount=%d msgCount=%d", nodeBRespCount.Load(), nodeBMsgCount.Load())
	}
	if nodeARespCount.Load() != 1 {
		t.Fatalf("node-a respCount = %d, want 1", nodeARespCount.Load())
	}
}

var (
	_ = bufio.NewReader
	_ = errors.Is
)
