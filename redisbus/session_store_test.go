package redisbus

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/redis/go-redis/v9"
)

func TestNewRedisSessionStoreValidationAndKeyLayout(t *testing.T) {
	if _, err := NewRedisSessionStore(nil, SessionStoreOptions{}); !errors.Is(err, ErrNilClient) {
		t.Fatalf("expected ErrNilClient, got %v", err)
	}

	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	defer client.Close()

	store, err := NewRedisSessionStore(client, SessionStoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if store.opts.KeyPrefix != DefaultKeyPrefix || store.sessionTTL != DefaultSessionTTL || store.maxPackets != DefaultMaxPacketsPerNamespace {
		t.Fatalf("unexpected defaults: %+v", store.opts)
	}

	// Namespaces containing '{' / '}' / ':' must produce clean, balanced single hash tags in Redis Cluster.
	k1 := store.SessionKey("/org/{a}:v1", "pid-1")
	k2, k3 := store.PacketKeys("/org/{a}:v1")
	for _, k := range []string{k1, k2, k3} {
		if strings.Count(k, "{") != 1 || strings.Count(k, "}") != 1 || k[0] != '{' {
			t.Fatalf("expected single balanced hash tag at start of key %q", k)
		}
	}
	// All keys for the same namespace must share the exact same hash tag.
	tag1 := k1[:strings.Index(k1, "}")+1]
	tag2 := k2[:strings.Index(k2, "}")+1]
	tag3 := k3[:strings.Index(k3, "}")+1]
	if tag1 != tag2 || tag2 != tag3 {
		t.Fatalf("expected identical hash tags for namespace keys, got %q %q %q", tag1, tag2, tag3)
	}

	// Negative SessionTTL clamps to 0 (immediate expiry).
	zeroStore, err := NewRedisSessionStore(client, SessionStoreOptions{
		SessionTTL:       -1,
		DefaultPacketTTL: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if zeroStore.sessionTTL != 0 || zeroStore.packetTTL != 0 {
		t.Fatalf("expected negative TTLs clamped to 0, got session=%v packet=%v", zeroStore.sessionTTL, zeroStore.packetTTL)
	}
}

func TestRedisSessionStorePersistRecordRestoreAndFiltering(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := uniqueTestPrefix(t, "store")

	store, err := NewRedisSessionStore(client, SessionStoreOptions{
		KeyPrefix:              prefix,
		SessionTTL:             5 * time.Second,
		MaxPacketsPerNamespace: 100,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	blob := []byte{0x10, 0x20, 0x30, 0xff}
	err = store.PersistSession(ctx, "/", socketio.SessionToPersist{
		SID:   "sid-1",
		PID:   "pid-1",
		Rooms: []string{"r1", "r2"},
		Data:  map[string]any{"user": "alice", "avatar": blob},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Record 5 packets in namespace "/" with varied rooms, except, binary payload, and duplicate offset.
	if err := store.RecordPacket(ctx, "/", "off-0", []any{"ev0", "init", "off-0"}, socketio.BroadcastOptions{}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	r1 := map[string]struct{}{"r1": {}}
	other := map[string]struct{}{"other": {}}
	r2 := map[string]struct{}{"r2": {}}

	if err := store.RecordPacket(ctx, "/", "off-1", []any{"ev1", blob, "off-1"}, socketio.BroadcastOptions{Rooms: r1}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	// Duplicate RecordPacket for off-1 must be idempotent (not replayed twice!).
	if err := store.RecordPacket(ctx, "/", "off-1", []any{"ev1", blob, "off-1"}, socketio.BroadcastOptions{Rooms: r1}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	// Different room "other" -> must NOT be replayed for session in ["r1", "r2"].
	if err := store.RecordPacket(ctx, "/", "off-2", []any{"ev2", "secret", "off-2"}, socketio.BroadcastOptions{Rooms: other}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	// Except "r2" -> must NOT be replayed because session is in "r2".
	if err := store.RecordPacket(ctx, "/", "off-3", []any{"ev3", "excluded", "off-3"}, socketio.BroadcastOptions{Except: r2}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	// Global broadcast -> MUST be replayed.
	if err := store.RecordPacket(ctx, "/", "off-4", []any{"ev4", "global", "off-4"}, socketio.BroadcastOptions{}, 5*time.Second); err != nil {
		t.Fatal(err)
	}

	// Record unrelated packets in another namespace "/chat" -> must not leak into "/".
	if err := store.PersistSession(ctx, "/chat", socketio.SessionToPersist{SID: "sid-chat", PID: "pid-1", Rooms: []string{"chat-room"}}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPacket(ctx, "/chat", "off-chat-0", []any{"c0", "x", "off-chat-0"}, socketio.BroadcastOptions{}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPacket(ctx, "/chat", "off-chat-1", []any{"chat-ev", "hi", "off-chat-1"}, socketio.BroadcastOptions{}, 5*time.Second); err != nil {
		t.Fatal(err)
	}

	// Restore "/" session from off-0.
	sess, err := store.RestoreSession(ctx, "/", "pid-1", "off-0")
	if err != nil {
		t.Fatal(err)
	}
	if sess == nil || sess.SID != "sid-1" || sess.PID != "pid-1" {
		t.Fatalf("unexpected restored session: %+v", sess)
	}
	dataMap, ok := sess.Data.(map[string]any)
	if !ok || dataMap["user"] != "alice" {
		t.Fatalf("expected restored Data map with user=alice, got %#v", sess.Data)
	}
	gotBlob, ok := dataMap["avatar"].([]byte)
	if !ok || string(gotBlob) != string(blob) {
		t.Fatalf("expected binary avatar preserved across RedisSessionStore, got %T %v", dataMap["avatar"], dataMap["avatar"])
	}
	if len(sess.MissedPackets) != 2 {
		t.Fatalf("expected 2 missed packets (off-1 and off-4), got %#v", sess.MissedPackets)
	}
	if sess.MissedPackets[0][0] != "ev1" || string(sess.MissedPackets[0][1].([]byte)) != string(blob) || sess.MissedPackets[0][2] != "off-1" {
		t.Fatalf("unexpected missed packet[0]: %#v", sess.MissedPackets[0])
	}
	if sess.MissedPackets[1][0] != "ev4" || sess.MissedPackets[1][1] != "global" {
		t.Fatalf("unexpected missed packet[1]: %#v", sess.MissedPackets[1])
	}

	// Restore "/chat" session independently (same PID, different namespace).
	chatSess, err := store.RestoreSession(ctx, "/chat", "pid-1", "off-chat-0")
	if err != nil || chatSess == nil || chatSess.SID != "sid-chat" || len(chatSess.MissedPackets) != 1 || chatSess.MissedPackets[0][0] != "chat-ev" {
		t.Fatalf("unexpected /chat restore: sess=%+v err=%v", chatSess, err)
	}

	// Missing pid / empty args -> (nil, nil).
	miss, err := store.RestoreSession(ctx, "/", "no-such-pid", "off-0")
	if err != nil || miss != nil {
		t.Fatalf("expected (nil, nil) for missing pid, got sess=%+v err=%v", miss, err)
	}
}

func TestRedisSessionStoreTTLAndMaxPacketsTrimming(t *testing.T) {
	client := newTestRedisClient(t)
	prefix := uniqueTestPrefix(t, "ttl-trim")
	ctx := context.Background()

	store, err := NewRedisSessionStore(client, SessionStoreOptions{
		KeyPrefix:              prefix,
		SessionTTL:             60 * time.Millisecond,
		DefaultPacketTTL:       500 * time.Millisecond,
		MaxPacketsPerNamespace: 3,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. MaxPacketsPerNamespace=3 trims old packets from both list and hash, and sets Redis TTL on keys.
	for i := 0; i < 5; i++ {
		off := fmt.Sprintf("o%d", i)
		if err := store.RecordPacket(ctx, "/", off, []any{"ev", i, off}, socketio.BroadcastOptions{}, 500*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}

	listKey, hashKey := store.PacketKeys("/")
	if llen, err := client.LLen(ctx, listKey).Result(); err != nil || llen != 3 {
		t.Fatalf("expected LLEN=3 after trimming, got %d err=%v", llen, err)
	}
	if hlen, err := client.HLen(ctx, hashKey).Result(); err != nil || hlen != 3 {
		t.Fatalf("expected HLEN=3 after evicting trimmed packets, got %d err=%v", hlen, err)
	}
	if pttl, err := client.PTTL(ctx, listKey).Result(); err != nil || pttl <= 0 {
		t.Fatalf("expected positive PTTL on packet list key, got %v err=%v", pttl, err)
	}

	// 2. Session expires after SessionTTL (60ms).
	if err := store.PersistSession(ctx, "/", socketio.SessionToPersist{SID: "s1", PID: "p1"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(90 * time.Millisecond)
	sess, err := store.RestoreSession(ctx, "/", "p1", "o2")
	if err != nil || sess != nil {
		t.Fatalf("expected expired session to return (nil, nil), got sess=%+v err=%v", sess, err)
	}

	// Re-persist fresh session; evicted offset "o0" returns (nil, nil), valid offset "o2" returns [o3, o4].
	if err := store.PersistSession(ctx, "/", socketio.SessionToPersist{SID: "s2", PID: "p2"}); err != nil {
		t.Fatal(err)
	}
	if s0, err := store.RestoreSession(ctx, "/", "p2", "o0"); err != nil || s0 != nil {
		t.Fatalf("expected evicted offset o0 to return (nil, nil), got sess=%+v err=%v", s0, err)
	}
	s2, err := store.RestoreSession(ctx, "/", "p2", "o2")
	if err != nil || s2 == nil || len(s2.MissedPackets) != 2 || s2.MissedPackets[0][2] != "o3" || s2.MissedPackets[1][2] != "o4" {
		t.Fatalf("expected [o3, o4] after o2, got sess=%+v err=%v", s2, err)
	}

	// 3. Negative SessionTTL / DefaultPacketTTL clamp to 0 (immediate expiry).
	zeroTTLStore, err := NewRedisSessionStore(client, SessionStoreOptions{
		KeyPrefix:        uniqueTestPrefix(t, "zero-ttl"),
		SessionTTL:       -1,
		DefaultPacketTTL: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := zeroTTLStore.PersistSession(ctx, "/", socketio.SessionToPersist{SID: "s0", PID: "p0"}); err != nil {
		t.Fatal(err)
	}
	if err := zeroTTLStore.RecordPacket(ctx, "/", "off0", []any{"ev", "x", "off0"}, socketio.BroadcastOptions{}, 0); err != nil {
		t.Fatal(err)
	}
	if s0, err := zeroTTLStore.RestoreSession(ctx, "/", "p0", "off0"); err != nil || s0 != nil {
		t.Fatalf("expected immediate expiry with negative TTLs, got sess=%+v err=%v", s0, err)
	}
}

func TestRedisCrossNodeConnectionStateRecoveryEndToEnd(t *testing.T) {
	client := newTestRedisClient(t)
	busOpts := Options{ChannelPrefix: uniqueTestPrefix(t, "csr-bus")}
	storeOpts := SessionStoreOptions{
		KeyPrefix:              uniqueTestPrefix(t, "csr-store"),
		SessionTTL:             5 * time.Second,
		DefaultPacketTTL:       5 * time.Second,
		MaxPacketsPerNamespace: 100,
	}

	bus1, err := NewPubSubBus(client, busOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer bus1.Close()
	bus2, err := NewPubSubBus(client, busOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer bus2.Close()

	store1, err := NewRedisSessionStore(client, storeOpts)
	if err != nil {
		t.Fatal(err)
	}
	store2, err := NewRedisSessionStore(client, storeOpts)
	if err != nil {
		t.Fatal(err)
	}

	clusterOpts := socketio.ClusterAdapterOptions{
		HeartbeatInterval: 100 * time.Millisecond,
		HeartbeatTimeout:  600 * time.Millisecond,
	}
	recCfg := socketio.RecoveryConfig{
		Enabled:                  true,
		MaxDisconnectionDuration: 5 * time.Second,
	}

	node1 := socketio.NewServer(socketio.Config{
		ConnectionStateRecovery: recCfg,
		Adapter: func(nsp *socketio.Namespace) socketio.Adapter {
			return socketio.NewClusterAdapterWithHeartbeat(nsp, bus1, clusterOpts, store1)
		},
	})
	ts1 := httptest.NewServer(node1)
	defer ts1.Close()
	defer node1.Close()

	node2 := socketio.NewServer(socketio.Config{
		ConnectionStateRecovery: recCfg,
		Adapter: func(nsp *socketio.Namespace) socketio.Adapter {
			return socketio.NewClusterAdapterWithHeartbeat(nsp, bus2, clusterOpts, store2)
		},
	})
	ts2 := httptest.NewServer(node2)
	defer ts2.Close()
	defer node2.Close()

	waitUntil(t, 3*time.Second, func() bool {
		c1, _ := node1.Sockets().Adapter().ServerCount(context.Background())
		c2, _ := node2.Sockets().Adapter().ServerCount(context.Background())
		return c1 == 2 && c2 == 2
	}, "expected 2 cluster nodes for cross-node Redis CSR")

	var sockMu sync.Mutex
	var sock2 *socketio.Socket
	node2.OnConnection(func(s *socketio.Socket) {
		sockMu.Lock()
		sock2 = s
		sockMu.Unlock()
	})

	// 1. Client connects to Node 2, joins "vip", sets binary Socket.Data, receives initial offset.
	c2, _ := dialTestSocketIO(t, ts2.URL, "/", `{}`)
	waitUntil(t, time.Second, func() bool {
		sockMu.Lock()
		defer sockMu.Unlock()
		return sock2 != nil
	}, "client connected to Node 2")

	sockMu.Lock()
	s2 := sock2
	sockMu.Unlock()
	if err := s2.Join("vip"); err != nil {
		t.Fatal(err)
	}
	origBlob := []byte{0xca, 0xfe, 0xba, 0xbe}
	s2.SetData(map[string]any{"role": "vip-user", "token": origBlob})

	if err := node2.To("vip").Emit("init", "ready"); err != nil {
		t.Fatal(err)
	}
	_, initFrame := readNonPing(t, c2)
	offset1 := extractTrailingOffset(string(initFrame))
	if offset1 == "" {
		t.Fatalf("expected non-empty CSR offset on initial event, got %q", string(initFrame))
	}

	// 2. Disconnect client from Node 2 -> PersistSession writes session to real Redis.
	origSID := s2.ID()
	origPID := s2.PID()
	s2.Conn().Close(true)
	_ = c2.CloseNow()
	waitUntil(t, time.Second, func() bool { return !s2.Connected() }, "client disconnected from Node 2")

	// 3. While offline, Node 1 broadcasts: one matching "vip" (with binary), one non-matching "other",
	//    and one via standalone ClusterEmitter to "vip".
	offlineBlob := []byte{0xaa, 0xbb, 0xcc}
	if err := node1.To("vip").Emit("missed-vip", offlineBlob); err != nil {
		t.Fatal(err)
	}
	if err := node1.To("other").Emit("missed-other", "should-not-replay"); err != nil {
		t.Fatal(err)
	}

	emitterBus, err := NewPubSubBus(client, busOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer emitterBus.Close()
	emitter := socketio.NewClusterEmitter(emitterBus, "/")
	if err := emitter.To("vip").Emit("missed-emitter", "from-worker"); err != nil {
		t.Fatal(err)
	}
	// Wait briefly for emitter broadcast to be processed and recorded by Node 1/Node 2.
	time.Sleep(80 * time.Millisecond)

	// 4. Client reconnects to Node 1 (DIFFERENT NODE!) with (pid, offset1).
	var recoveredSock *socketio.Socket
	var recMu sync.Mutex
	node1.OnConnection(func(s *socketio.Socket) {
		recMu.Lock()
		recoveredSock = s
		recMu.Unlock()
	})

	cRec, firstFrame := dialTestSocketIOAllowReplay(t, ts1.URL, "/", fmt.Sprintf(`{"pid":%q,"offset":%q}`, origPID, offset1))
	defer cRec.CloseNow()

	// Collect frames until we have received the recovered CONNECT frame ("40{...}"), the replayed binary
	// event ("451-[\"missed-vip\",...]") + its binary attachment (\xaa\xbb\xcc), and "missed-emitter".
	frames := []string{firstFrame}
	hasBinAttachment := false
	for i := 0; i < 6; i++ {
		joined := strings.Join(frames, "\n")
		if hasBinAttachment && strings.Contains(joined, "missed-vip") && strings.Contains(joined, "missed-emitter") && strings.Contains(joined, string(origSID)) {
			break
		}
		_, f := readNonPing(t, cRec)
		if string(f) == string(offlineBlob) {
			hasBinAttachment = true
		}
		frames = append(frames, string(f))
	}
	joined := strings.Join(frames, "\n")
	if !hasBinAttachment || !strings.Contains(joined, "missed-vip") {
		t.Fatalf("expected missed-vip with raw binary attachment replayed on Node 1, got frames:\n%s", joined)
	}
	if !strings.Contains(joined, "missed-emitter") || !strings.Contains(joined, "from-worker") {
		t.Fatalf("expected missed-emitter replayed on Node 1, got frames:\n%s", joined)
	}
	if strings.Contains(joined, "should-not-replay") {
		t.Fatalf("did not expect 'other' room packet to be replayed, got frames:\n%s", joined)
	}
	if !strings.Contains(joined, string(origSID)) {
		t.Fatalf("expected original SID %s in recovered CONNECT frame, got:\n%s", origSID, joined)
	}

	waitUntil(t, time.Second, func() bool {
		recMu.Lock()
		defer recMu.Unlock()
		return recoveredSock != nil
	}, "recovered socket registered on Node 1")

	recMu.Lock()
	rs := recoveredSock
	recMu.Unlock()
	if !rs.Recovered() || rs.ID() != origSID {
		t.Fatalf("expected recovered socket with original SID %s, got recovered=%v id=%s", origSID, rs.Recovered(), rs.ID())
	}
	hasVip := false
	for _, r := range rs.Rooms() {
		if r == "vip" {
			hasVip = true
			break
		}
	}
	if !hasVip {
		t.Fatalf("expected 'vip' room restored on Node 1, got rooms=%v", rs.Rooms())
	}
	recData, ok := rs.Data().(map[string]any)
	if !ok || recData["role"] != "vip-user" || string(recData["token"].([]byte)) != string(origBlob) {
		t.Fatalf("expected binary Socket.Data restored across nodes via Redis, got %#v", rs.Data())
	}
}
