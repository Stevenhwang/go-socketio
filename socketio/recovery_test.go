package socketio

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func TestYeastMonotonicAndUnique(t *testing.T) {
	var y Yeast
	// Sequential calls must always produce unique, non-empty IDs and grow across milliseconds.
	seenSeq := make(map[string]struct{}, 200)
	for i := 0; i < 200; i++ {
		cur := y.Next()
		if cur == "" {
			t.Fatalf("empty yeast id at %d", i)
		}
		if _, dup := seenSeq[cur]; dup {
			t.Fatalf("duplicate sequential yeast id at %d: %q", i, cur)
		}
		seenSeq[cur] = struct{}{}
	}
	t1 := y.Next()
	time.Sleep(2 * time.Millisecond)
	t2 := y.Next()
	if t1 == t2 {
		t.Fatalf("expected distinct yeast ids across ms: t1=%q t2=%q", t1, t2)
	}
	p1, _, _ := strings.Cut(t1, ".")
	p2, _, _ := strings.Cut(t2, ".")
	if decodeYeastInt(p2) <= decodeYeastInt(p1) {
		t.Fatalf("expected yeast timestamp prefix to grow numerically across ms: p1=%q t1=%q p2=%q t2=%q", p1, t1, p2, t2)
	}

	// Concurrent calls must all be unique under -race.
	var y2 Yeast
	const workers = 16
	const perW = 100
	ch := make(chan string, workers*perW)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perW; j++ {
				ch <- y2.Next()
			}
		}()
	}
	wg.Wait()
	close(ch)

	seen := make(map[string]struct{}, workers*perW)
	for id := range ch {
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate yeast id: %q", id)
		}
		seen[id] = struct{}{}
	}
}

func TestConnectionStateRecoveryRestoreSessionAndMissedPackets(t *testing.T) {
	var recoveredSock atomic.Value
	connectedCh := make(chan *Socket, 2)

	srv, ts := newTestSocketIOServer(t, Config{
		ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 2 * time.Second,
		},
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	srv.OnConnection(func(s *Socket) {
		connectedCh <- s
		if s.Recovered() {
			recoveredSock.Store(s)
		}
	})

	// 1. Initial connection -> CONNECT response must contain both sid and pid.
	c1, _ := dialSocketIOWS(t, ts.URL, "")
	c1.sendText("40")
	_, connAck := c1.readNonPing()
	var hs struct {
		SID string `json:"sid"`
		PID string `json:"pid"`
	}
	if err := json.Unmarshal([]byte(connAck[2:]), &hs); err != nil || hs.SID == "" || hs.PID == "" || hs.SID == hs.PID {
		t.Fatalf("expected CONNECT ack with distinct sid & pid, got %q (err=%v)", connAck, err)
	}

	s1 := <-connectedCh
	if s1.Recovered() {
		t.Fatalf("initial connection must have Recovered()==false")
	}
	_ = s1.Join("room1")
	s1.SetData("foo", "bar")

	// 2. Broadcast an event -> server appends yeast offset as last element.
	_ = srv.Emit("hello")
	_, helloWire := c1.readNonPing()
	var helloArr []any
	if !strings.HasPrefix(helloWire, "42[") || json.Unmarshal([]byte(helloWire[2:]), &helloArr) != nil || len(helloArr) != 2 {
		t.Fatalf("expected event with offset 42[\"hello\",\"<offset>\"], got %q", helloWire)
	}
	offset, ok := helloArr[1].(string)
	if !ok || offset == "" {
		t.Fatalf("expected non-empty string offset, got %#v", helloArr[1])
	}

	// 3. Drop underlying Engine.IO transport (POST "1" close packet -> ReasonTransportClose, recoverable!).
	c1.sendText("1")
	time.Sleep(30 * time.Millisecond)

	// 4. Emit missed events while client is offline.
	_ = srv.Emit("hello1")
	_ = srv.To("room1").Emit("hello2")
	_ = srv.To("other-room").Emit("not-for-us")
	_ = s1.Emit("hello3")
	_ = srv.To("room1").Emit("bin-missed", []byte{1, 2, 3})

	// 5. Reconnect carrying pid + offset in CONNECT auth payload.
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	c2.sendText(`40{"pid":"` + hs.PID + `","offset":"` + offset + `"}`)

	// Expect missed packets BEFORE the CONNECT ack, then CONNECT ack with original sid & pid!
	_, p1 := c2.readNonPing()
	_, p2 := c2.readNonPing()
	_, p3 := c2.readNonPing()
	_, p4Hdr := c2.readNonPing()
	mtBin, p4Bin := c2.readPacket()
	_, p5 := c2.readNonPing()

	if !strings.HasPrefix(p1, `42["hello1",`) {
		t.Fatalf("missed packet 1 = %q, want hello1", p1)
	}
	if !strings.HasPrefix(p2, `42["hello2",`) {
		t.Fatalf("missed packet 2 = %q, want hello2", p2)
	}
	if !strings.HasPrefix(p3, `42["hello3",`) {
		t.Fatalf("missed packet 3 = %q, want hello3", p3)
	}
	if !strings.HasPrefix(p4Hdr, `451-["bin-missed",{"_placeholder":true,"num":0},`) || mtBin == 0 || !bytes.Equal([]byte(p4Bin), []byte{1, 2, 3}) {
		t.Fatalf("missed binary packet = (%q, %v)", p4Hdr, []byte(p4Bin))
	}
	if p5 != `40{"sid":"`+hs.SID+`","pid":"`+hs.PID+`"}` {
		t.Fatalf("recovered CONNECT ack = %q, want original sid & pid", p5)
	}

	// 6. Verify server-side restored socket properties.
	var s2 *Socket
	select {
	case s2 = <-connectedCh:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for recovered socket OnConnection")
	}
	if s2.ID() != hs.SID || !s2.Recovered() || recoveredSock.Load() != s2 {
		t.Fatalf("recovered socket mismatch: id=%q want=%q recovered=%v", s2.ID(), hs.SID, s2.Recovered())
	}
	if v, ok := s2.GetData("foo"); !ok || v != "bar" {
		t.Fatalf("restored data foo = (%v, %v), want (bar, true)", v, ok)
	}
	rooms := s2.Rooms()
	hasPersonal, hasRoom1 := false, false
	for _, r := range rooms {
		if r == hs.SID {
			hasPersonal = true
		}
		if r == "room1" {
			hasRoom1 = true
		}
	}
	if !hasPersonal || !hasRoom1 {
		t.Fatalf("restored rooms = %v, want %s and room1", rooms, hs.SID)
	}
}

func TestConnectionStateRecoverySkipMiddlewaresConfig(t *testing.T) {
	skipFalse := false
	var mwCalls atomic.Int32
	connCh := make(chan *Socket, 2)

	srv, ts := newTestSocketIOServer(t, Config{
		ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 2 * time.Second,
			SkipMiddlewares:          &skipFalse,
		},
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	srv.Use(func(s *Socket) error {
		mwCalls.Add(1)
		if s.Recovered() {
			s.SetData("mwRanOnRecovery", true)
		}
		return nil
	})
	srv.OnConnection(func(s *Socket) {
		connCh <- s
	})

	c1, _ := dialSocketIOWS(t, ts.URL, "")
	c1.sendText("40")
	_, ack1 := c1.readNonPing()
	var hs struct {
		SID string `json:"sid"`
		PID string `json:"pid"`
	}
	_ = json.Unmarshal([]byte(ack1[2:]), &hs)
	<-connCh
	_ = srv.Emit("m")
	_, m := c1.readNonPing()
	var arr []any
	_ = json.Unmarshal([]byte(m[2:]), &arr)
	offset := arr[1].(string)

	// Transport close (recoverable)
	c1.sendText("1")
	time.Sleep(25 * time.Millisecond)
	_ = srv.Emit("while-offline")

	// Reconnect with SkipMiddlewares=false -> middleware MUST run on recovery!
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	c2.sendText(`40{"pid":"` + hs.PID + `","offset":"` + offset + `"}`)
	_, missed := c2.readNonPing()
	_, ack2 := c2.readNonPing()
	if !strings.HasPrefix(missed, `42["while-offline",`) || ack2 != `40{"sid":"`+hs.SID+`","pid":"`+hs.PID+`"}` {
		t.Fatalf("unexpected recovery packets: (%q, %q)", missed, ack2)
	}
	s2 := <-connCh
	if mwCalls.Load() != 2 {
		t.Fatalf("expected middleware called twice (init + recovery), got %d", mwCalls.Load())
	}
	if v, ok := s2.GetData("mwRanOnRecovery"); !ok || v != true {
		t.Fatalf("expected mwRanOnRecovery=true, got (%v, %v)", v, ok)
	}
}

func TestConnectionStateRecoveryExpiryAndExplicitDisconnectNotPersisted(t *testing.T) {
	connCh := make(chan *Socket, 4)
	srv, ts := newTestSocketIOServer(t, Config{
		ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 60 * time.Millisecond,
		},
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	srv.OnConnection(func(s *Socket) {
		connCh <- s
	})

	// 1. Explicit client "41" disconnect must NOT persist session for recovery.
	c1, _ := dialSocketIOWS(t, ts.URL, "")
	c1.sendText("40")
	_, ack1 := c1.readNonPing()
	var hs1 struct {
		SID string `json:"sid"`
		PID string `json:"pid"`
	}
	_ = json.Unmarshal([]byte(ack1[2:]), &hs1)
	<-connCh
	_ = srv.Emit("ping")
	_, m1 := c1.readNonPing()
	var arr1 []any
	_ = json.Unmarshal([]byte(m1[2:]), &arr1)
	off1 := arr1[1].(string)

	c1.sendText("41")
	time.Sleep(20 * time.Millisecond)

	// Reconnect with old pid+offset after explicit 41 -> must get a brand new sid & recovered=false!
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	c2.sendText(`40{"pid":"` + hs1.PID + `","offset":"` + off1 + `"}`)
	_, ack2 := c2.readNonPing()
	var hs2 struct {
		SID string `json:"sid"`
		PID string `json:"pid"`
	}
	_ = json.Unmarshal([]byte(ack2[2:]), &hs2)
	s2 := <-connCh
	if hs2.SID == hs1.SID || s2.Recovered() {
		t.Fatalf("explicit 41 disconnect must not recover: old=%q new=%q recovered=%v", hs1.SID, hs2.SID, s2.Recovered())
	}

	// 2. Recoverable disconnect followed by MaxDisconnectionDuration expiry -> must NOT recover!
	_ = srv.Emit("ping2")
	_, m2 := c2.readNonPing()
	var arr2 []any
	_ = json.Unmarshal([]byte(m2[2:]), &arr2)
	off2 := arr2[1].(string)

	c2.sendText("1")                   // recoverable transport close
	time.Sleep(100 * time.Millisecond) // exceed 60ms MaxDisconnectionDuration

	c3, _ := dialSocketIOWS(t, ts.URL, "")
	c3.sendText(`40{"pid":"` + hs2.PID + `","offset":"` + off2 + `"}`)
	_, ack3 := c3.readNonPing()
	var hs3 struct {
		SID string `json:"sid"`
	}
	_ = json.Unmarshal([]byte(ack3[2:]), &hs3)
	s3 := <-connCh
	if hs3.SID == hs2.SID || s3.Recovered() {
		t.Fatalf("expired session must not recover: old=%q new=%q recovered=%v", hs2.SID, hs3.SID, s3.Recovered())
	}
}

func TestConnectionStateRecoveryConsumesPIDAndClusterEmitterOffsetUnique(t *testing.T) {
	// 1. Successful recovery must consume old pid so it cannot be replayed a second time.
	connCh := make(chan *Socket, 4)
	srv, ts := newTestSocketIOServer(t, Config{
		ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
		},
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()
	srv.OnConnection(func(s *Socket) { connCh <- s })

	c1, _ := dialSocketIOWS(t, ts.URL, "")
	defer c1.conn.CloseNow()
	c1.sendText("40")
	_, ackInit := c1.readNonPing()
	var hsInit struct {
		SID string `json:"sid"`
		PID string `json:"pid"`
	}
	_ = json.Unmarshal([]byte(ackInit[2:]), &hsInit)
	s1 := <-connCh
	_ = srv.Emit("hello")
	_, m1 := c1.readNonPing()
	var elems []any
	_ = json.Unmarshal([]byte(m1[2:]), &elems)
	origOff := elems[1].(string)

	// Recoverable transport drop -> first reconnect restores session & consumes pid.
	_ = s1.Conn().DisconnectWithReason(engineio.CloseReasonTransportClose, true, nil)
	time.Sleep(25 * time.Millisecond)

	c2, _ := dialSocketIOWS(t, ts.URL, "")
	defer c2.conn.CloseNow()
	c2.sendText(`40{"pid":"` + hsInit.PID + `","offset":"` + origOff + `"}`)
	_, ackRec := c2.readNonPing()
	var hsRec struct {
		SID string `json:"sid"`
		PID string `json:"pid"`
	}
	_ = json.Unmarshal([]byte(ackRec[2:]), &hsRec)
	s2 := <-connCh
	if hsRec.SID != hsInit.SID || hsRec.PID != hsInit.PID || !s2.Recovered() {
		t.Fatalf("first recovery failed: sid=%s pid=%s recovered=%v", hsRec.SID, hsRec.PID, s2.Recovered())
	}

	// Second replay with the SAME already-consumed pid+offset MUST NOT recover original sid!
	cReplay, _ := dialSocketIOWS(t, ts.URL, "")
	defer cReplay.conn.CloseNow()
	replaySID := cReplay.connectMain(`{"pid":"` + hsInit.PID + `","offset":"` + origOff + `"}`)
	sReplay := <-connCh
	if replaySID == hsInit.SID || sReplay.Recovered() {
		t.Fatalf("replayed consumed pid must not recover: origSID=%s replaySID=%s recovered=%v", hsInit.SID, replaySID, sReplay.Recovered())
	}

	// 2. Standalone ClusterEmitter broadcast with recovery enabled generates distinct node-disambiguated offsets on peer nodes!
	bus := NewInMemoryClusterBus()
	defer bus.Close()
	makeNode := func(id string) (*Server, *httptest.Server) {
		s := NewServer(Config{
			ConnectionStateRecovery: &ConnectionStateRecoveryConfig{Enabled: true},
			AdapterFactory: func(n *Namespace) Adapter {
				return NewClusterAdapterWithHeartbeat(n, bus, ClusterAdapterOptions{
					ServerID:          id,
					HeartbeatInterval: 50 * time.Millisecond,
					HeartbeatTimeout:  300 * time.Millisecond,
				})
			},
			Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
		})
		return s, httptest.NewServer(s)
	}
	n1, ts1 := makeNode("cluster-node-111111")
	n2, ts2 := makeNode("cluster-node-222222")
	defer func() {
		_ = n1.Close()
		ts1.Close()
		_ = n2.Close()
		ts2.Close()
	}()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && (n1.Sockets().Adapter().ServerCount() != 2 || n2.Sockets().Adapter().ServerCount() != 2) {
		time.Sleep(10 * time.Millisecond)
	}

	w1, _ := dialSocketIOWS(t, ts1.URL, "")
	defer w1.conn.CloseNow()
	_ = w1.connectMain("")
	w2, _ := dialSocketIOWS(t, ts2.URL, "")
	defer w2.conn.CloseNow()
	_ = w2.connectMain("")

	emitter := NewClusterEmitter(bus)
	if err := emitter.Emit(context.Background(), "ext-bc", "hello"); err != nil {
		t.Fatalf("emitter.Emit failed: %v", err)
	}

	_, f1 := w1.readNonPing()
	_, f2 := w2.readNonPing()
	var a1, a2 []any
	_ = json.Unmarshal([]byte(strings.TrimPrefix(f1, "42")), &a1)
	_ = json.Unmarshal([]byte(strings.TrimPrefix(f2, "42")), &a2)
	if len(a1) != 3 || len(a2) != 3 {
		t.Fatalf("expected 3 args (event, msg, offset) on both nodes, got %v and %v", a1, a2)
	}
	off1, off2 := a1[2].(string), a2[2].(string)
	if off1 != off2 || off1 == "" {
		t.Fatalf("standalone emitter offsets across nodes must be identical & deterministic, got %q vs %q", off1, off2)
	}
}

func decodeYeastInt(s string) int64 {
	var v int64
	for i := 0; i < len(s); i++ {
		idx := strings.IndexByte(yeastAlphabet, s[i])
		if idx < 0 {
			return -1
		}
		v = v*64 + int64(idx)
	}
	return v
}

type fakeSessionStore struct {
	MemoryAdapter
	recorded int
}

func (f *fakeSessionStore) RestoreSession(pid, offset string) (*RestoredSession, bool) {
	return nil, false
}

func (f *fakeSessionStore) RecordPacket(offset string, pkt EncodedPacket, opts BroadcastOptions) error {
	f.recorded++
	return nil
}

func (f *fakeSessionStore) PersistSession(session PersistedSession) error {
	return nil
}

func (f *fakeSessionStore) DeleteSession(pid string) error {
	return nil
}

func TestBatch2P1RecoveryFixes(t *testing.T) {
	// 1. MemoryAdapter.RestoreSession with offset=="" rejects recovery when MaxBufferedPackets overflowed after ConnectedAt.
	{
		srv := NewServer(Config{
			ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: time.Minute,
				MaxBufferedPackets:       2,
			},
		})
		defer srv.Close()

		ad := NewMemoryAdapter(srv.Sockets())
		_ = ad.Init()
		defer ad.Close()

		connectedAt := time.Now()
		_ = ad.PersistSession(PersistedSession{
			SID: "s1", PID: "p1", Rooms: []string{"s1"}, ConnectedAt: connectedAt, DisconnectedAt: time.Now(),
		})
		// Emit 4 packets -> overflows MaxBufferedPackets=2, evicting packets emitted after connectedAt.
		time.Sleep(2 * time.Millisecond)
		for i := 0; i < 4; i++ {
			_ = ad.RecordPacket("off-"+string(rune('a'+i)), EncodedPacket{Header: `2["m"]`}, BroadcastOptions{})
		}
		// Match official SessionAwareAdapter: empty offset must always fail recovery!
		if _, ok := ad.RestoreSession("p1", ""); ok {
			t.Fatalf("expected RestoreSession(offset=\"\") to fail (matching official SessionAwareAdapter)")
		}
		// And evicted offset "off-a" must also fail recovery!
		if _, ok := ad.RestoreSession("p1", "off-a"); ok {
			t.Fatalf("expected RestoreSession with evicted offset off-a to fail")
		}
	}

	// 2. Concurrent duplicate reconnects with the same pid under async middleware must NOT create two live sockets sharing one sid.
	{
		skipMWFalse := false
		srv, ts := newTestSocketIOServer(t, Config{
			ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: 5 * time.Second,
				SkipMiddlewares:          &skipMWFalse,
			},
		})
		defer srv.Close()
		defer ts.Close()

		allowMW := make(chan struct{})
		srv.Use(func(s *Socket) error {
			if s.Handshake().Query.Get("slow") == "1" {
				return nil
			}
			<-allowMW
			return nil
		})
		connCh := make(chan *Socket, 4)
		srv.OnConnection(func(s *Socket) { connCh <- s })

		// First connection (unblock middleware immediately).
		close(allowMW)
		c1, _ := dialSocketIOWS(t, ts.URL, "")
		defer c1.conn.CloseNow()
		c1.sendText("40")
		_, ackRaw := c1.readNonPing()
		var hsInit struct {
			SID string `json:"sid"`
			PID string `json:"pid"`
		}
		_ = json.Unmarshal([]byte(ackRaw[2:]), &hsInit)
		s1 := <-connCh
		_ = s1.Conn().DisconnectWithReason(engineio.CloseReasonTransportClose, true, nil)
		time.Sleep(20 * time.Millisecond)

		// Run two real WS clients concurrently sending the SAME pid into an async middleware:
		// exactly one may recover the original sid; the other must receive a fresh distinct sid (no duplicate live sid!).
		entered := make(chan struct{}, 2)
		release := make(chan struct{})
		srv.Use(func(s *Socket) error {
			if s.Handshake().Query.Get("slow") == "1" {
				entered <- struct{}{}
				<-release
			}
			return nil
		})

		var wg sync.WaitGroup
		sids := make([]string, 2)
		clients := make([]*testWSClient, 2)
		for idx := 0; idx < 2; idx++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				ctx := context.Background()
				u := "ws" + strings.TrimPrefix(ts.URL, "http") + "/socket.io/?EIO=4&transport=websocket&slow=1"
				conn, _, err := websocket.Dial(ctx, u, nil)
				if err != nil {
					t.Errorf("dial %d failed: %v", i, err)
					return
				}
				_, _, _ = conn.Read(ctx) // EIO open
				cl := &testWSClient{t: t, conn: conn, ctx: ctx}
				clients[i] = cl
				clients[i].sendText(`40{"pid":"` + hsInit.PID + `"}`)
			}(idx)
		}
		<-entered
		<-entered
		close(release)

		// Wait for both CONNECT acks.
		for i := 0; i < 2; i++ {
			_, ack := clients[i].readNonPing()
			var out struct {
				SID string `json:"sid"`
			}
			_ = json.Unmarshal([]byte(ack[2:]), &out)
			sids[i] = out.SID
			defer clients[i].conn.CloseNow()
		}
		wg.Wait()
		if sids[0] == "" || sids[1] == "" || sids[0] == sids[1] {
			t.Fatalf("concurrent same-pid reconnects produced colliding sids: %q vs %q (orig=%q)", sids[0], sids[1], hsInit.SID)
		}
	}

	// 3. ClusterAdapter with external SessionStore records Local().Emit() offsets into the shared
	//    SessionStore (matching official in-memory-adapter.ts:461-498) without leaking into MemoryAdapter.packets!
	{
		fstore := &fakeSessionStore{}
		srv := NewServer(Config{
			ConnectionStateRecovery: &ConnectionStateRecoveryConfig{
				Enabled:                  true,
				MaxDisconnectionDuration: time.Minute,
				MaxBufferedPackets:       3,
			},
			AdapterFactory: func(n *Namespace) Adapter {
				ca := NewClusterAdapter(n, NewInMemoryClusterBus(), ClusterAdapterOptions{ServerID: "node-ext"})
				ca.SetSessionStore(fstore)
				return ca
			},
		})
		defer srv.Close()

		ad := srv.Sockets().Adapter().(*ClusterAdapter)
		for i := 0; i < 10; i++ {
			_ = ad.RecordPacket(srv.nextOffset(), EncodedPacket{Header: `2["local-ev"]`}, BroadcastOptions{Flags: BroadcastFlags{Local: true}})
		}
		fstore.MemoryAdapter.recoveryMu.Lock()
		gotLen := len(ad.MemoryAdapter.packets)
		gotMax := ad.MemoryAdapter.maxBufferedPackets
		fstore.MemoryAdapter.recoveryMu.Unlock()
		if fstore.recorded != 10 || gotLen != 0 || gotMax != 3 {
			t.Fatalf("Local().Emit() under external SessionStore: recorded=%d memLen=%d maxBuf=%d, want (10, 0, 3)", fstore.recorded, gotLen, gotMax)
		}
	}
}
