package redisemitter_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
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
	"github.com/Stevenhwang/go-socketio/redisemitter"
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

func dialAndConnect(t *testing.T, httpURL, nsp string) *wsClient {
	t.Helper()
	ctx := context.Background()
	u := "ws" + strings.TrimPrefix(httpURL, "http") + "/socket.io/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(ctx, u, nil)
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}
	c := &wsClient{t: t, conn: conn, ctx: ctx}
	if _, openMsg, err := conn.Read(ctx); err != nil || !strings.HasPrefix(string(openMsg), "0") {
		t.Fatalf("expected EIO open, got (%q, %v)", string(openMsg), err)
	}
	if nsp == "" || nsp == "/" {
		c.sendText("40")
	} else {
		c.sendText("40" + nsp + ",")
	}
	_, resp := c.readNonPing()
	if !strings.HasPrefix(resp, "40") {
		t.Fatalf("expected CONNECT ack, got %q", resp)
	}
	return c
}

func (c *wsClient) sendText(s string) {
	c.t.Helper()
	if err := c.conn.Write(c.ctx, websocket.MessageText, []byte(s)); err != nil {
		c.t.Fatalf("ws write %q failed: %v", s, err)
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

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", msg)
}

func runStandaloneRedisEmitterSuite(t *testing.T, mode redisadapter.TransportMode) {
	rdb := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	defer rdb.Close()
	if err := rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("flushdb failed: %v", err)
	}

	ns := fmt.Sprintf("em-%s-%d", mode, time.Now().UnixNano())
	adCfg := redisadapter.Config{
		Mode:          mode,
		ChannelPrefix: ns,
		StreamName:    ns,
		StreamMaxLen:  1000,
		XReadBlock:    150 * time.Millisecond,
		Cluster: socketio.ClusterAdapterOptions{
			HeartbeatInterval: 50 * time.Millisecond,
			HeartbeatTimeout:  400 * time.Millisecond,
			RequestTimeout:    800 * time.Millisecond,
		},
	}
	emCfg := redisemitter.Config{
		Mode:          redisemitter.TransportMode(mode),
		ChannelPrefix: ns,
		StreamName:    ns,
		StreamMaxLen:  1000,
	}

	var servers [3]*socketio.Server
	var hsServers [3]*httptest.Server
	var ssCounts [3]atomic.Int32
	var ssBinOK [3]atomic.Bool

	for i := 0; i < 3; i++ {
		idx := i
		srv := socketio.NewServer(socketio.Config{
			AdapterFactory: redisadapter.NewAdapterFactory(rdb, nil, adCfg),
			Engine: engineio.Config{
				PingInterval: 5 * time.Second,
				PingTimeout:  2 * time.Second,
			},
		})
		srv.OnConnection(func(sock *socketio.Socket) {
			sock.On("join", func(ev socketio.Event) {
				var r string
				_ = ev.Decode(&r)
				_ = sock.Join(r)
			})
		})
		srv.Of("/chat")
		srv.OnServerSideEvent("ext-ss", func(ev socketio.ServerSideEvent) {
			var word string
			var num int
			var bin []byte
			_ = ev.Decode(&word, &num, &bin)
			if word == "from-emitter" && num == 99 && bytes.Equal(bin, []byte{0xDE, 0xAD}) {
				ssBinOK[idx].Store(true)
			}
			ssCounts[idx].Add(1)
		})
		servers[i] = srv
		hsServers[i] = httptest.NewServer(srv)
	}
	defer func() {
		for i := 0; i < 3; i++ {
			_ = servers[i].Close()
			hsServers[i].Close()
		}
	}()

	// Wait for 3-node cluster discovery.
	waitUntil(t, 2*time.Second, func() bool {
		return servers[0].Sockets().Adapter().ServerCount() == 3 &&
			servers[1].Sockets().Adapter().ServerCount() == 3 &&
			servers[2].Sockets().Adapter().ServerCount() == 3
	}, "3-node cluster ready for standalone emitter")

	var clients [3]*wsClient
	for i := 0; i < 3; i++ {
		clients[i] = dialAndConnect(t, hsServers[i].URL, "/")
		defer clients[i].conn.CloseNow()
	}

	// Standalone Emitter — NO *socketio.Server required!
	emitter := redisemitter.NewEmitter(rdb, emCfg)
	if emitter.Namespace() != "/" {
		t.Fatalf("default namespace=%q, want /", emitter.Namespace())
	}

	ctx := context.Background()

	// 1. Emit to ALL clients across all 3 nodes (including binary []byte!).
	if err := emitter.Emit(ctx, "test", 1, "2", []byte{3, 4}); err != nil {
		t.Fatalf("emitter.Emit failed: %v", err)
	}
	for i, c := range clients {
		_, raw := c.readNonPing()
		pkt, err := socketio.DecodePacket(strings.TrimPrefix(raw, "4"), socketio.DefaultParserConfig())
		if err != nil || pkt.Type != socketio.PacketBinaryEvent || pkt.Attachments != 1 {
			t.Fatalf("client %d expected BINARY_EVENT, got %q err=%v", i, raw, err)
		}
		if b := c.readBinary(); !bytes.Equal(b, []byte{3, 4}) {
			t.Fatalf("client %d binary=%v, want [3 4]", i, b)
		}
	}

	// 2. Custom namespace emission via emitter.Of("chat") (auto-normalized to "/chat").
	var customClients [3]*wsClient
	for i := 0; i < 3; i++ {
		customClients[i] = dialAndConnect(t, hsServers[i].URL, "/chat")
		defer customClients[i].conn.CloseNow()
	}
	chatEmitter := emitter.Of("chat")
	if chatEmitter.Namespace() != "/chat" {
		t.Fatalf("Of(chat).Namespace()=%q, want /chat", chatEmitter.Namespace())
	}
	if err := chatEmitter.Emit(ctx, "chat-msg", "hello-chat"); err != nil {
		t.Fatalf("chatEmitter.Emit failed: %v", err)
	}
	for i, c := range customClients {
		_, raw := c.readNonPing()
		if raw != `42/chat,["chat-msg","hello-chat"]` {
			t.Fatalf("chat client %d got %q", i, raw)
		}
	}

	// 3. Room targeting & Except via standalone EmitterOperator.
	clients[1].sendText(`42["join","room1"]`)
	waitUntil(t, time.Second, func() bool {
		for _, r := range servers[1].Sockets().Sockets()[0].Rooms() {
			if r == "room1" {
				return true
			}
		}
		return false
	}, "client 1 joined room1")

	if err := emitter.To("room1").Emit(ctx, "for-room1", "secret"); err != nil {
		t.Fatalf("emitter.To(room1).Emit failed: %v", err)
	}
	if _, raw := clients[1].readNonPing(); raw != `42["for-room1","secret"]` {
		t.Fatalf("client 1 got %q", raw)
	}

	if err := emitter.Except("room1").Emit(ctx, "not-room1"); err != nil {
		t.Fatalf("emitter.Except(room1).Emit failed: %v", err)
	}
	if _, r0 := clients[0].readNonPing(); r0 != `42["not-room1"]` {
		t.Fatalf("client 0 got %q", r0)
	}
	if _, r2 := clients[2].readNonPing(); r2 != `42["not-room1"]` {
		t.Fatalf("client 2 got %q", r2)
	}

	// 4. SocketsJoin & SocketsLeave from standalone emitter.
	if err := emitter.SocketsJoin(ctx, "ext-room"); err != nil {
		t.Fatalf("emitter.SocketsJoin failed: %v", err)
	}
	waitUntil(t, time.Second, func() bool {
		for i := 0; i < 3; i++ {
			found := false
			for _, r := range servers[i].Sockets().Sockets()[0].Rooms() {
				if r == "ext-room" {
					found = true
				}
			}
			if !found {
				return false
			}
		}
		return true
	}, "all 3 joined ext-room via standalone emitter")

	if err := emitter.In("room1").SocketsLeave(ctx, "ext-room"); err != nil {
		t.Fatalf("emitter.SocketsLeave failed: %v", err)
	}
	waitUntil(t, time.Second, func() bool {
		for _, r := range servers[1].Sockets().Sockets()[0].Rooms() {
			if r == "ext-room" {
				return false
			}
		}
		return true
	}, "client 1 left ext-room via standalone emitter")

	// 5. ServerSideEmit from standalone emitter -> ALL 3 server nodes receive it (including binary arg!).
	if err := emitter.ServerSideEmit(ctx, "ext-ss", "from-emitter", 99, []byte{0xDE, 0xAD}); err != nil {
		t.Fatalf("emitter.ServerSideEmit failed: %v", err)
	}
	waitUntil(t, time.Second, func() bool {
		return ssCounts[0].Load() == 1 && ssCounts[1].Load() == 1 && ssCounts[2].Load() == 1 &&
			ssBinOK[0].Load() && ssBinOK[1].Load() && ssBinOK[2].Load()
	}, "all 3 servers received standalone ServerSideEmit with binary payload")

	// 6. Reserved event name rejected.
	if err := emitter.Emit(ctx, "connect"); err != socketio.ErrReservedEvent {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	if err := emitter.ServerSideEmit(ctx, "disconnect"); err != socketio.ErrReservedEvent {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}

	// 7. DisconnectSockets(false) from standalone emitter sends "io server disconnect" ("41") across all 3 nodes!
	if err := emitter.DisconnectSockets(ctx, false); err != nil {
		t.Fatalf("emitter.DisconnectSockets failed: %v", err)
	}
	for i, c := range clients {
		_, disc := c.readNonPing()
		if disc != "41" {
			t.Fatalf("client %d expected 41 disconnect packet, got %q", i, disc)
		}
	}
}

func TestRedisEmitterPubSubAgainstThreeNodeCluster(t *testing.T) {
	runStandaloneRedisEmitterSuite(t, redisadapter.ModePubSub)
}

func TestRedisEmitterStreamsAgainstThreeNodeCluster(t *testing.T) {
	runStandaloneRedisEmitterSuite(t, redisadapter.ModeStreams)
}

func TestSeparateEmittersProduceDistinctOffsetsSameMillisecond(t *testing.T) {
	bus := socketio.NewInMemoryClusterBus()
	defer bus.Close()

	var mu sync.Mutex
	var offsets []string
	if err := bus.Subscribe(context.Background(), "collector", "/", func(msg socketio.ClusterMessage) {
		mu.Lock()
		offsets = append(offsets, msg.Offset)
		mu.Unlock()
	}, nil); err != nil {
		t.Fatalf("bus.Subscribe failed: %v", err)
	}

	e1 := socketio.NewClusterEmitter(bus)
	e2 := socketio.NewClusterEmitter(bus)
	// Emit synchronously back-to-back within the same millisecond from two distinct emitter instances.
	for i := 0; i < 20; i++ {
		if err := e1.Emit(context.Background(), "e", i); err != nil {
			t.Fatalf("e1.Emit: %v", err)
		}
		if err := e2.Emit(context.Background(), "e", i); err != nil {
			t.Fatalf("e2.Emit: %v", err)
		}
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(offsets)
		mu.Unlock()
		if n >= 40 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	got := append([]string(nil), offsets...)
	mu.Unlock()
	if len(got) != 40 {
		t.Fatalf("collected %d offsets, want 40", len(got))
	}
	seen := make(map[string]struct{}, len(got))
	for _, off := range got {
		if off == "" {
			t.Fatalf("empty emitter offset")
		}
		if _, dup := seen[off]; dup {
			t.Fatalf("duplicate offset %q from distinct emitter instances", off)
		}
		seen[off] = struct{}{}
	}
}
