package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func TestCovServerNamespaceAndParentNamespaceAPIs(t *testing.T) {
	// 1. Server getters/setters/listeners/convenience delegates.
	srv := New()
	defer srv.Close()

	if srv.Engine() != nil {
		t.Fatal("expected nil Engine before ServeHTTP")
	}
	srv.SetPath("/custom-sio/")
	if srv.Path() != "/custom-sio" {
		t.Fatalf("expected /custom-sio, got %q", srv.Path())
	}
	srv.SetConnectTimeout(123 * time.Millisecond)
	if srv.ConnectTimeout() != 123*time.Millisecond {
		t.Fatalf("expected 123ms connectTimeout, got %v", srv.ConnectTimeout())
	}

	var newNspCount, sseCount, connCount atomic.Int32
	srv.OnNewNamespace(func(*Namespace) { newNspCount.Add(1) })
	srv.OnServerSideEvent("ping", func([]any, AckFunc) { sseCount.Add(1) })
	srv.OnConnection(func(*Socket) { connCount.Add(1) })
	fnParent := srv.OfFunc(func(name string, _ map[string]any) bool { return strings.HasPrefix(name, "/fn/") })
	_ = fnParent.CreateChild("/fn/a")

	if err := srv.Emit("hello"); err != nil {
		t.Fatal(err)
	}
	if err := srv.Send("hello"); err != nil {
		t.Fatal(err)
	}
	if err := srv.Write("hello"); err != nil {
		t.Fatal(err)
	}
	if err := srv.In("r1").Except("r2").Compress(false).Volatile().Emit("hello", "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.AllSockets(); err != nil {
		t.Fatal(err)
	}
	if err := srv.SocketsJoin("r1"); err != nil {
		t.Fatal(err)
	}
	if err := srv.SocketsLeave("r1"); err != nil {
		t.Fatal(err)
	}
	if err := srv.DisconnectSockets(); err != nil {
		t.Fatal(err)
	}
	if err := srv.ServerSideEmit("ping"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported on in-memory ServerSideEmit, got %v", err)
	}
	if newNspCount.Load() < 1 {
		t.Fatal("expected OnNewNamespace to fire for OfFunc")
	}
	srv.OffConnection()
	srv.OffNewNamespace()
	srv.OffServerSideEvent("ping")

	// ListenAndServeTLS error on missing cert file.
	if err := srv.ListenAndServeTLS("127.0.0.1:0", "/nonexistent/cert.pem", "/nonexistent/key.pem"); err == nil {
		t.Fatal("expected ListenAndServeTLS error on missing cert files")
	}

	// 2. Namespace methods & buildConnectErrorPayload(nil).
	nsp := srv.Of("/extra")
	if nsp.Server() != srv || len(nsp.Sockets()) != 0 {
		t.Fatalf("unexpected nsp metadata: srv=%v socks=%d", nsp.Server(), len(nsp.Sockets()))
	}
	if nsp.Parser() == nil {
		t.Fatal("expected non-nil Parser")
	}
	nsp.OnConnection(func(*Socket) {})
	nsp.OnNewNamespace(func(*Namespace) {})
	nsp.OnServerSideEvent("ev", func([]any, AckFunc) {})
	nsp.OffConnection()
	nsp.OffNewNamespace()
	nsp.OffServerSideEvent("ev")

	if err := nsp.Send("hi"); err != nil {
		t.Fatal(err)
	}
	if err := nsp.Write("hi"); err != nil {
		t.Fatal(err)
	}
	if err := nsp.In("r1").Except("r2").Compress(true).Volatile().Emit("hi"); err != nil {
		t.Fatal(err)
	}
	if _, err := nsp.AllSockets(); err != nil {
		t.Fatal(err)
	}
	if err := nsp.SocketsJoin("r1"); err != nil {
		t.Fatal(err)
	}
	if err := nsp.SocketsLeave("r1"); err != nil {
		t.Fatal(err)
	}
	if err := nsp.DisconnectSockets(); err != nil {
		t.Fatal(err)
	}
	if err := nsp.ServerSideEmit("connect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	//lint:ignore SA1012 intentionally testing nil context fallback
	if _, err := nsp.ServerSideEmitWithAck(nil, "ev", time.Second); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported, got %v", err)
	}
	if p := buildConnectErrorPayload(nil); len(p) != 0 {
		t.Fatalf("expected empty map for nil error, got %v", p)
	}

	// 3. ParentNamespace & ParentBroadcastOperator full surface!
	parentSrv := NewServer(Config{})
	defer parentSrv.Close()

	p := parentSrv.OfFunc(func(name string, _ map[string]any) bool {
		return strings.HasPrefix(name, "/dyn/")
	})
	c1 := p.CreateChild("/dyn/a")
	c2 := p.CreateChild("/dyn/b")
	if p.CreateChild("/dyn/a") != c1 || p.CreateChild("/dyn/b") != c2 {
		t.Fatal("expected idempotent CreateChild")
	}

	if err := p.Write("hello"); err != nil {
		t.Fatal(err)
	}
	if err := p.SocketsJoin("r1"); err != nil {
		t.Fatal(err)
	}
	if err := p.SocketsLeave("r1"); err != nil {
		t.Fatal(err)
	}
	if err := p.DisconnectSockets(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.EmitWithAck(context.Background(), "ev"); err != nil {
		t.Fatal(err)
	}
	if sids, err := p.AllSockets(); err != nil || len(sids) != 0 {
		t.Fatalf("unexpected parent AllSockets: %v %v", sids, err)
	}
	if _, err := p.FetchSocketsContext(context.Background()); !errors.Is(err, ErrParentFetchUnsupported) {
		t.Fatalf("expected ErrParentFetchUnsupported, got %v", err)
	}
	if err := p.In("r1").Except("r2").Local().Volatile().Compress(false).Timeout(time.Second).Emit("hi", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := p.To("r1").FetchSocketsContext(context.Background()); !errors.Is(err, ErrParentFetchUnsupported) {
		t.Fatalf("expected ErrParentFetchUnsupported on op, got %v", err)
	}
	//lint:ignore SA1012 intentionally testing nil context fallback
	if _, err := p.To().EmitWithAck(nil, "ev"); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.To().EmitWithAck(cctx, "ev"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := p.To().EmitWithAck(context.Background(), "connect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	if _, err := p.To("r1").AllSockets(); err != nil {
		t.Fatal(err)
	}
	if err := p.To("r1").SocketsJoin("r2"); err != nil {
		t.Fatal(err)
	}
	if err := p.To("r1").SocketsLeave("r2"); err != nil {
		t.Fatal(err)
	}
	if err := p.To("r1").DisconnectSockets(false); err != nil {
		t.Fatal(err)
	}

	// parentBroadcastAdapter direct methods.
	pad := &parentBroadcastAdapter{parent: p}
	if err := pad.Init(); err != nil {
		t.Fatal(err)
	}
	if err := pad.Close(); err != nil {
		t.Fatal(err)
	}
	if pad.Namespace() != p.Namespace {
		t.Fatal("unexpected pad.Namespace()")
	}
	pad.ClearAck(1)
	if cnt, err := pad.ServerCount(context.Background()); err != nil || cnt != 1 {
		t.Fatalf("unexpected ServerCount: %d %v", cnt, err)
	}
	if err := pad.AddAll("s1", map[Room]struct{}{}); err != nil {
		t.Fatal(err)
	}
	if err := pad.Del("s1", "r1"); err != nil {
		t.Fatal(err)
	}
	if err := pad.DelAll("s1"); err != nil {
		t.Fatal(err)
	}
	if s, err := pad.Sockets(nil); err != nil || s != nil {
		t.Fatalf("unexpected Sockets: %v %v", s, err)
	}
	if pad.SocketRooms("s1") != nil {
		t.Fatal("expected nil SocketRooms")
	}
	if _, err := pad.FetchSockets(BroadcastOptions{}); !errors.Is(err, ErrParentFetchUnsupported) {
		t.Fatalf("expected ErrParentFetchUnsupported, got %v", err)
	}
	if err := pad.AddSockets(BroadcastOptions{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := pad.DelSockets(BroadcastOptions{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := pad.DisconnectSockets(BroadcastOptions{}, false); err != nil {
		t.Fatal(err)
	}
	if err := pad.ServerSideEmit(nil); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported, got %v", err)
	}
	if _, err := pad.ServerSideEmitWithAck(cctx, time.Second, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if err := pad.PersistSession(SessionToPersist{}); err != nil {
		t.Fatal(err)
	}
	if s, err := pad.RestoreSession(context.Background(), "p1", "off"); err != nil || s != nil {
		t.Fatalf("unexpected RestoreSession: %v %v", s, err)
	}
	if err := pad.Broadcast(nil, BroadcastOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := pad.Broadcast(&Packet{Type: PacketEvent, Data: []any{"ev"}}, BroadcastOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := pad.BroadcastWithAck(nil, BroadcastOptions{}, nil, nil); err != nil {
		t.Fatal(err)
	}
}

func TestCovSocketClientBroadcastOperatorAndRemoteSocketAPIs(t *testing.T) {
	srv := NewServer(Config{
		PingInterval:   5 * time.Second,
		PingTimeout:    5 * time.Second,
		ConnectTimeout: 80 * time.Millisecond,
	})
	defer srv.Close()

	var onDisc, onDiscing, onErr atomic.Int32
	var anyIn, anyOut atomic.Int32

	srv.OnConnection(func(s *Socket) {
		s.SetOnDisconnect(func(DisconnectReason, any) { onDisc.Add(1) })
		s.SetOnDisconnecting(func(DisconnectReason, any) { onDiscing.Add(1) })
		s.SetOnError(func(error) { onErr.Add(1) })
		s.PrependAny(func(string, []any, AckFunc) { anyIn.Add(1) })
		s.PrependAnyOutgoing(func(string, []any) { anyOut.Add(1) })

		s.Once("one-shot", func(args []any, ack AckFunc) {
			if ack != nil {
				ack("once-ok")
			}
		})
		s.On("exercise", func(args []any, ack AckFunc) {
			_ = s.Send("m1")
			_ = s.Write("m2")
			_ = s.Volatile().Emit("vol-ev", 1)
			_ = s.Timeout(500*time.Millisecond).Emit("to-ev", 2)
			_ = s.Emitter().Compress(false).Volatile().Timeout(500 * time.Millisecond).Send("em-send")
			_ = s.Emitter().Write("em-write")
			_ = s.Emitter().Broadcast().To("r1").In("r2").Except("r3").Local().Emit("em-to", 3)
			if _, err := s.Emitter().EmitWithAck(context.Background(), "confirm-em", "x"); err != nil {
				ack("ERR:" + err.Error())
				return
			}
			if res, err := s.Emitter().EmitWithAckArgs(context.Background(), "confirm-multi", "y"); err != nil {
				ack("ERR:" + err.Error())
				return
			} else if len(res) == 0 {
				ack("ERR:empty")
				return
			}
			// BroadcastOperator fluent modifiers + DisconnectSockets.
			_ = s.To("r1").In("r2").Except("r3").Compress(false).Volatile().Local().DisconnectSockets(false)
			_ = s.In("r1").Local().Emit("in-ev")
			_ = s.Except("r1").Local().Emit("exc-ev")
			_ = s.Broadcast().Local().Emit("bc-ev")
			_ = s.Local().Emit("loc-ev")
			// RemoteSocket operations against a local socket!
			remotes, err := srv.FetchSockets()
			if err != nil || len(remotes) == 0 {
				ack("ERR:no-remotes")
				return
			}
			rs := remotes[0]
			if err := rs.Join("remote-r1"); err != nil {
				ack("ERR:" + err.Error())
				return
			}
			if err := rs.Leave("remote-r1"); err != nil {
				ack("ERR:" + err.Error())
				return
			}
			_ = rs.Timeout(-1).Emit("remote-ev", "hi")
			_, _ = rs.Timeout(time.Second).EmitWithAck(context.Background(), "confirm-remote", "z")
			ack("all-ok")
		})
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c.conn.CloseNow()
	// Also connect a raw WS client with NO Socket.IO handshake to exercise Client.onConnectTimeout & Client.close!
	wsRawURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/socket.io/?EIO=4&transport=websocket"
	cRaw, _, err := dialWSRaw(context.Background(), wsRawURL)
	if err == nil {
		_, _, _ = cRaw.Read(context.Background())
		_, _, _ = cRaw.Read(context.Background()) // closed by connectTimeout!
		_ = cRaw.CloseNow()
	}

	ctx := context.Background()

	// Trigger once twice -> only first acks.
	if err := writeWSText(ctx, c.conn, `420["one-shot"]`); err != nil {
		t.Fatal(err)
	}
	if err := writeWSText(ctx, c.conn, `421["one-shot"]`); err != nil {
		t.Fatal(err)
	}
	_, ackOnce, _ := readWSNonPing(ctx, c.conn)
	if string(ackOnce) != `430["once-ok"]` {
		t.Fatalf("expected once-ok, got %q", string(ackOnce))
	}

	// Trigger full exercise sequence while auto-acking any server->client acks dynamically in background.
	doneAck := make(chan string, 1)
	go func() {
		for {
			_, frame, err := readWSNonPing(ctx, c.conn)
			if err != nil {
				return
			}
			s := string(frame)
			if strings.HasPrefix(s, "43") && strings.Contains(s, `"all-ok"`) {
				doneAck <- s
				return
			}
			if !strings.HasPrefix(s, "42") {
				continue
			}
			// Extract packet id from "42<id>[\"event\",...]" and reply with "43<id>[\"ok\"]".
			rest := s[2:]
			idx := strings.IndexByte(rest, '[')
			if idx <= 0 {
				continue
			}
			ackID := rest[:idx]
			payload := rest[idx:]
			switch {
			case strings.HasPrefix(payload, `["confirm-em"`):
				_ = writeWSText(ctx, c.conn, "43"+ackID+`["em-1"]`)
			case strings.HasPrefix(payload, `["confirm-multi"`):
				_ = writeWSText(ctx, c.conn, "43"+ackID+`["m1","m2"]`)
			case strings.HasPrefix(payload, `["confirm-remote"`):
				_ = writeWSText(ctx, c.conn, "43"+ackID+`["rem-1"]`)
			case strings.HasPrefix(payload, `["to-ev"`), strings.HasPrefix(payload, `["em-to"`), strings.HasPrefix(payload, `["remote-ev"`):
				_ = writeWSText(ctx, c.conn, "43"+ackID+`["ok"]`)
			}
		}
	}()
	if err := writeWSText(ctx, c.conn, `425["exercise"]`); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-doneAck:
		if !strings.Contains(got, "all-ok") {
			t.Fatalf("expected all-ok, got %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for exercise ack")
	}

	// Verify Data(), Disconnected(), OffAny, OffAnyOutgoing, RemoveAllListeners, Disconnect.
	socks := srv.Sockets().allSockets()
	if len(socks) != 1 {
		t.Fatalf("expected 1 socket, got %d", len(socks))
	}
	s := socks[0]
	s.SetData("user-data")
	if s.Data() != "user-data" || s.Disconnected() {
		t.Fatalf("unexpected Data/Disconnected: data=%v disc=%v", s.Data(), s.Disconnected())
	}
	s.OffAny(nil)
	s.OffAnyOutgoing(nil)
	s.RemoveAllListeners()
	s.Disconnect(false)
	waitForCondition(t, time.Second, func() bool { return !s.Connected() && onDisc.Load() == 1 && onDiscing.Load() == 1 }, "disconnect callbacks fired")
	if anyIn.Load() == 0 || anyOut.Load() == 0 {
		t.Fatalf("expected anyIn and anyOut > 0, got %d %d", anyIn.Load(), anyOut.Load())
	}
}

func TestCovClusterEmitterProtocolAndMemoryAdapterAPIs(t *testing.T) {
	bus := NewInMemoryClusterBus()
	var gotMu sync.Mutex
	var gotMsgs []ClusterMessage
	_, err := bus.Subscribe(func(msg ClusterMessage, _ string) {
		gotMu.Lock()
		gotMsgs = append(gotMsgs, msg)
		gotMu.Unlock()
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// 1. ClusterEmitter full method coverage.
	em := NewClusterEmitter(bus)
	emOf := em.Of("chat")
	if err := emOf.To("r1").In("r2").Except("r3").Compress(false).Volatile().Emit("ev1", "hello"); err != nil {
		t.Fatal(err)
	}
	if err := emOf.Emit("ev2", "all"); err != nil {
		t.Fatal(err)
	}
	if err := emOf.SocketsJoin("r1"); err != nil {
		t.Fatal(err)
	}
	if err := emOf.SocketsLeave("r1"); err != nil {
		t.Fatal(err)
	}
	if err := emOf.DisconnectSockets(true); err != nil {
		t.Fatal(err)
	}
	if err := emOf.ServerSideEmit("srv-ev", 123); err != nil {
		t.Fatal(err)
	}
	// Error paths on ClusterEmitter.
	if err := emOf.Emit("connect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	if err := emOf.ServerSideEmit("connect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	if err := emOf.ServerSideEmit("ev", AckFunc(func(...any) {})); err == nil {
		t.Fatal("expected error for ack callback in ServerSideEmit")
	}
	nilEm := NewClusterEmitter(nil)
	if err := nilEm.Emit("ev"); err == nil {
		t.Fatal("expected nil bus error on Emit")
	}
	if err := nilEm.SocketsJoin("r"); err == nil {
		t.Fatal("expected nil bus error on SocketsJoin")
	}
	if err := nilEm.SocketsLeave("r"); err == nil {
		t.Fatal("expected nil bus error on SocketsLeave")
	}
	if err := nilEm.DisconnectSockets(); err == nil {
		t.Fatal("expected nil bus error on DisconnectSockets")
	}
	if err := nilEm.ServerSideEmit("ev"); err == nil {
		t.Fatal("expected nil bus error on ServerSideEmit")
	}
	waitForCondition(t, time.Second, func() bool {
		gotMu.Lock()
		defer gotMu.Unlock()
		return len(gotMsgs) == 6
	}, "expected 6 emitter messages delivered")

	// 2. Cluster protocol round-trips & error branches.
	rawResp, err := MarshalClusterResponse(ClusterResponse{
		UID:          "u1",
		RequesterUID: "u2",
		NSP:          "/",
		Type:         MessageTypeFetchSocketsResponse,
		Data:         []any{Binary([]byte{1, 2, 3})},
	})
	if err != nil {
		t.Fatal(err)
	}
	decResp, err := UnmarshalClusterResponse(rawResp)
	if err != nil || decResp.UID != "u1" {
		t.Fatalf("unexpected UnmarshalClusterResponse: %+v err=%v", decResp, err)
	}
	if _, err := UnmarshalClusterMessage([]byte("{bad")); err == nil {
		t.Fatal("expected error on invalid ClusterMessage JSON")
	}
	if _, err := UnmarshalClusterResponse([]byte("{bad")); err == nil {
		t.Fatal("expected error on invalid ClusterResponse JSON")
	}
	if err := UnmarshalValue([]byte("{bad"), &BroadcastMessageData{}); err == nil {
		t.Fatal("expected error on invalid UnmarshalValue []byte")
	}
	var bmd BroadcastMessageData
	if err := UnmarshalValue(json.RawMessage(`{"offset":"o1"}`), &bmd); err != nil || bmd.Offset != "o1" {
		t.Fatalf("unexpected UnmarshalValue RawMessage: %+v err=%v", bmd, err)
	}
	if enc, err := EncodeClusterValue(nil); err != nil || string(enc) != "null" {
		t.Fatalf("unexpected EncodeClusterValue(nil): %s %v", enc, err)
	}
	if _, err := DecodeClusterValue([]byte("{bad")); err == nil {
		t.Fatal("expected error on invalid DecodeClusterValue")
	}

	// encodeBinarySafeChecked edge cases: depth exceeded, arrays, pointers, structs with Marshaler, cyclic pointers, nil AckFunc.
	if _, err := EncodeClusterValue(ClusterResponse{Data: make([]any, maxEncodeBinaryDepth+2)}); err == nil {
		// Build genuinely deeply nested slice.
		var deep any = []byte{1}
		for range maxEncodeBinaryDepth + 2 {
			deep = []any{deep}
		}
		if _, err := EncodeClusterValue(deep); !errors.Is(err, ErrMaxBinaryDepthExceeded) {
			t.Fatalf("expected ErrMaxBinaryDepthExceeded, got %v", err)
		}
	}
	type sampleStruct struct {
		A []byte `json:"a"`
		B string `json:"b"`
	}
	sp := &sampleStruct{A: []byte{7}, B: "hi"}
	if enc, err := EncodeClusterValue([1]any{sp}); err != nil || len(enc) == 0 {
		t.Fatalf("unexpected EncodeClusterValue on array+ptr struct: %s %v", enc, err)
	}
	if enc, err := EncodeClusterValue(WirePacket{Type: PacketEvent, Data: []byte{1, 2}}); err != nil || len(enc) == 0 {
		t.Fatalf("unexpected EncodeClusterValue on WirePacket: %s %v", enc, err)
	}
	if isAckFuncArg(nil) || isAckFuncArg(123) {
		t.Fatal("expected false for non-ack args")
	}
	var nilAck AckFunc
	if isAckFuncArg(nilAck) {
		t.Fatal("expected false for typed-nil AckFunc")
	}

	// 3. MemoryAdapter & SessionAwareAdapter direct methods.
	mem := NewMemoryAdapter(nil)
	if mem.Namespace() != nil {
		t.Fatal("expected nil Namespace on nil-nsp MemoryAdapter")
	}
	if err := mem.PersistSession(SessionToPersist{}); err != nil {
		t.Fatal(err)
	}
	if s, err := mem.RestoreSession(context.Background(), "p1", "off"); err != nil || s != nil {
		t.Fatalf("unexpected RestoreSession: %v %v", s, err)
	}
	if err := mem.Broadcast(nil, BroadcastOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := mem.BroadcastWithAck(nil, BroadcastOptions{}, func(int) {}, func([]any) {}); err != nil {
		t.Fatal(err)
	}
	if len(mem.SocketRooms("unknown")) != 0 {
		t.Fatal("expected empty SocketRooms for unknown id")
	}
	if ShouldIncludePacket([]Room{"r1"}, BroadcastOptions{}) != true {
		t.Fatal("expected empty Rooms to match")
	}

	sa := NewSessionAwareAdapter(nil, 20*time.Millisecond)
	if err := sa.Init(); err != nil {
		t.Fatal(err)
	}
	if err := sa.Init(); err != nil { // idempotent
		t.Fatal(err)
	}
	if err := sa.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sa.Close(); err != nil { // idempotent
		t.Fatal(err)
	}
}

func TestCovParserAndEngineCloseReasonMapping(t *testing.T) {
	// 1. applyReplacer / applyReviver on nested maps and slices.
	rep := func(k string, v any) any {
		if k == "drop" {
			return nil
		}
		return v
	}
	got := applyReplacer("", map[string]any{"drop": 1, "keep": []any{map[string]any{"x": 2}}}, rep)
	if got.(map[string]any)["drop"] != nil {
		t.Fatalf("expected dropped key nil, got %#v", got)
	}
	rev := func(k string, v any) any {
		if s, ok := v.(string); ok && s == "rev" {
			return "revived"
		}
		return v
	}
	gotRev := applyReviver("", []any{map[string]any{"k": "rev"}}, rev)
	if gotRev.([]any)[0].(map[string]any)["k"] != "revived" {
		t.Fatalf("expected revived value, got %#v", gotRev)
	}

	// 2. Parser binary & is-binary helpers: typed slices, omitempty+string tags, parseInteger, TextMarshaler.
	type customTextKey struct{ S string }
	_ = customTextKey{}
	mixedMap := map[any]any{
		"k1": []int{1, 2, 3},
		"k2": []string{"a", "b"},
		"k3": true,
		"k4": int64(9),
		"k5": float64(0),
	}
	pkt := Packet{Type: PacketEvent, Data: []any{"ev", mixedMap}}
	items, err := (&Encoder{}).Encode(pkt)
	if err != nil || len(items) == 0 {
		t.Fatalf("expected encode mixed map, got %+v err=%v", items, err)
	}
	// Verify formatJSONStringOption & parseInteger & isJSONObject.
	if s, ok := formatJSONStringOption(true); !ok || s != "true" {
		t.Fatalf("unexpected formatJSONStringOption(true): %q %v", s, ok)
	}
	if s, ok := formatJSONStringOption(nil); ok || s != "" {
		t.Fatalf("unexpected formatJSONStringOption(nil): %q %v", s, ok)
	}
	if _, ok := formatJSONStringOption(make(chan int)); ok {
		t.Fatal("expected false for unsupported type")
	}
	if v, ok := parseInteger(int64(42)); !ok || v != 42 {
		t.Fatalf("unexpected parseInteger(int64): %d %v", v, ok)
	}
	if v, ok := parseInteger(float64(99)); !ok || v != 99 {
		t.Fatalf("unexpected parseInteger(float64): %d %v", v, ok)
	}
	if _, ok := parseInteger(1.5); ok {
		t.Fatal("expected false for non-integral float64")
	}
	if _, ok := parseInteger(json.Number("99")); ok {
		t.Fatal("expected false for json.Number")
	}
	if _, ok := parseInteger("bad"); ok {
		t.Fatal("expected false for parseInteger(string)")
	}
	var nilPtr *struct{ X int }
	if isJSONObject(nilPtr) || !isJSONObject(&struct{ X int }{X: 1}) || isJSONObject(123) {
		t.Fatal("unexpected isJSONObject result")
	}
	// Decoder.Destroy with active reconstructor.
	dec := NewDecoder(DecoderOptions{})
	if err := dec.AddString(`51-["ev",{"_placeholder":true,"num":0}]`); err != nil {
		t.Fatal(err)
	}
	dec.Destroy()

	// 3. mapEngineCloseReason covers all engineio.CloseReason constants.
	for _, r := range []engineio.CloseReason{
		engineio.CloseReasonTransportClose,
		engineio.CloseReasonForcedClose,
		engineio.CloseReasonPingTimeout,
		engineio.CloseReasonTransportError,
		engineio.CloseReasonParseError,
		engineio.CloseReasonServerShutdown,
		engineio.CloseReason("unknown-reason"),
	} {
		_ = mapEngineCloseReason(r)
	}
}

func TestCovListenAndServeLifecycle(t *testing.T) {
	srv := NewServer(Config{})
	ts := httptest.NewServer(srv)
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/other")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on unmatched path, got %d", resp.StatusCode)
	}
	//lint:ignore SA1012 intentionally testing nil context fallback
	if err := srv.Shutdown(nil); err != nil {
		t.Fatalf("Shutdown(nil) failed: %v", err)
	}
}
