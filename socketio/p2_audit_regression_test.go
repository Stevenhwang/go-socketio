package socketio

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAuditP2ParserRejectMalformedConnectDisconnectJSONAndFixedByteArray(t *testing.T) {
	// 1. Malformed JSON on CONNECT (0{bad) and DISCONNECT (1{bad) must be rejected consistently with 0null/1null.
	for _, raw := range []string{"0{bad json", "1{bad json", "0null", "1null"} {
		dec := NewDecoder(DecoderOptions{})
		if err := dec.AddString(raw); !errors.Is(err, ErrInvalidPayload) {
			t.Fatalf("expected ErrInvalidPayload for %q, got %v", raw, err)
		}
	}
	// Valid CONNECT without payload and valid DISCONNECT without payload still succeed.
	var decoded []Packet
	dec := NewDecoder(DecoderOptions{})
	dec.SetOnDecoded(func(p Packet) { decoded = append(decoded, p) })
	if err := dec.AddString("0"); err != nil {
		t.Fatalf("expected valid CONNECT '0', got %v", err)
	}
	if err := dec.AddString("1"); err != nil {
		t.Fatalf("expected valid DISCONNECT '1', got %v", err)
	}
	if len(decoded) != 2 || decoded[0].Type != PacketConnect || decoded[1].Type != PacketDisconnect {
		t.Fatalf("unexpected decoded packets: %+v", decoded)
	}

	// 2. Non-addressable [4]byte array (e.g. passed by value inside a struct) encodes as a binary attachment, not a JSON number array.
	type hashHolder struct {
		ID   string  `json:"id"`
		Hash [4]byte `json:"hash"`
	}
	enc := NewEncoder()
	items, err := enc.Encode(Packet{
		Type: PacketEvent,
		Data: []any{"hash-ev", hashHolder{ID: "h1", Hash: [4]byte{0xDE, 0xAD, 0xBE, 0xEF}}},
	})
	if err != nil || len(items) != 2 || !items[1].IsBinary {
		t.Fatalf("expected [4]byte by value to encode as binary attachment, got items=%+v err=%v", items, err)
	}
	if !bytes.Equal(items[1].Binary, []byte{0xDE, 0xAD, 0xBE, 0xEF}) {
		t.Fatalf("unexpected binary payload for [4]byte: %x", items[1].Binary)
	}
	if strings.Contains(items[0].Text, "222") {
		t.Fatalf("expected placeholder rather than JSON number array in header: %s", items[0].Text)
	}
}

func TestAuditP2ClusterCloseUnblocksEmitWithAckAndSentinelCollisionFree(t *testing.T) {
	// 1. User payload literally containing valid base64 under "__socketio_bin_v1__" or "__socketio_bin_lit_v1__"
	// must round-trip verbatim without being corrupted into []byte!
	tricky := []any{
		map[string]any{"__socketio_bin_v1__": "AQID"}, // valid base64 — previously corrupted into []byte{1,2,3}!
		map[string]any{"__socketio_bin_lit_v1__": "plain-string"},
		map[string]any{
			"nested": map[string]any{"__socketio_bin_v1__": "AAAA"},
			"real":   []byte{1, 2, 3},
		},
	}
	encoded, err := EncodeClusterValue(tricky)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeClusterValue(encoded)
	if err != nil {
		t.Fatal(err)
	}
	arr, ok := decoded.([]any)
	if !ok || len(arr) != 3 {
		t.Fatalf("expected 3-element slice, got %#v", decoded)
	}
	m0, ok := arr[0].(map[string]any)
	if !ok || m0["__socketio_bin_v1__"] != "AQID" {
		t.Fatalf("sentinel collision: expected literal string 'AQID', got %#v", arr[0])
	}
	m1, ok := arr[1].(map[string]any)
	if !ok || m1["__socketio_bin_lit_v1__"] != "plain-string" {
		t.Fatalf("literal sentinel key corrupted: got %#v", arr[1])
	}
	m2, ok := arr[2].(map[string]any)
	if !ok {
		t.Fatalf("expected map at idx 2, got %#v", arr[2])
	}
	if nested, ok := m2["nested"].(map[string]any); !ok || nested["__socketio_bin_v1__"] != "AAAA" {
		t.Fatalf("nested sentinel map corrupted: got %#v", m2["nested"])
	}
	if realBin, ok := m2["real"].([]byte); !ok || !bytes.Equal(realBin, []byte{1, 2, 3}) {
		t.Fatalf("expected real []byte{1,2,3} preserved, got %#v", m2["real"])
	}

	// 2. Closing ClusterAdapterWithHeartbeat unblocks in-flight BroadcastOperator.EmitWithAck immediately!
	bus := NewInMemoryClusterBus()
	srvA := NewServer(Config{
		Adapter: NewClusterAdapterFactory(bus, ClusterAdapterOptions{
			HeartbeatInterval: 100 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
		}),
	})
	if err := srvA.Sockets().Adapter().Init(); err != nil {
		t.Fatal(err)
	}
	// Inject a peer into srvA's nodesMap so EmitWithAck expects 2 servers and has no timeout set.
	adA := srvA.Sockets().Adapter().(*ClusterAdapterWithHeartbeat)
	adA.hbMu.Lock()
	adA.nodesMap["remote-peer-never-replies"] = time.Now()
	adA.hbMu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		// context.Background() with NO Timeout flag -> would previously hang forever when adapter closes!
		_, err := srvA.EmitWithAck(context.Background(), "waiting-for-peer")
		errCh <- err
	}()
	time.Sleep(30 * time.Millisecond)
	_ = adA.Close()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrClusterClosed) {
			t.Fatalf("expected ErrClusterClosed when adapter closes mid-EmitWithAck, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("EmitWithAck hung after ClusterAdapterWithHeartbeat.Close()")
	}
	_ = srvA.Close()
}

func TestAuditP2OfFuncMatchesInServerOfAndMemoryAdapterRoomSetters(t *testing.T) {
	// 1. Server.Of(name) matches synchronous OfFunc dynamic parent namespaces (without deadlocking if matchFn calls Of!).
	srv := NewServer(Config{})
	defer srv.Close()
	parent := srv.OfFunc(func(name string, _ map[string]any) bool {
		return strings.HasPrefix(name, "/tenant/")
	})
	parent.Use(func(s *Socket, next func(err error)) { next(nil) })

	// Calling srv.Of("/tenant/acme") directly creates it as a child of parent (inheriting parent middleware!).
	child := srv.Of("/tenant/acme")
	if child == nil || child.Name() != "/tenant/acme" {
		t.Fatalf("expected child /tenant/acme, got %v", child)
	}
	child.mu.RLock()
	mwLen := len(child.fns)
	child.mu.RUnlock()
	if mwLen != 1 {
		t.Fatalf("expected /tenant/acme created via srv.Of to inherit parent middleware, got len=%d", mwLen)
	}

	// 2. MemoryAdapter.SetOnCreateRoom / SetOnJoinRoom / SetOnLeaveRoom / SetOnDeleteRoom concurrency-safe setters.
	srvM := NewServer(Config{})
	defer srvM.Close()
	ad := srvM.Sockets().Adapter().(*MemoryAdapter)

	var created, joined, left, deleted atomic.Int32
	ad.SetOnCreateRoom(func(Room) { created.Add(1) })
	ad.SetOnJoinRoom(func(Room, SocketID) { joined.Add(1) })
	ad.SetOnLeaveRoom(func(Room, SocketID) { left.Add(1) })
	ad.SetOnDeleteRoom(func(Room) { deleted.Add(1) })

	if err := ad.AddAll("s1", map[Room]struct{}{"r1": {}}); err != nil {
		t.Fatal(err)
	}
	if err := ad.Del("s1", "r1"); err != nil {
		t.Fatal(err)
	}
	if created.Load() != 1 || joined.Load() != 1 || left.Load() != 1 || deleted.Load() != 1 {
		t.Fatalf("expected all 4 room hooks invoked once, got created=%d joined=%d left=%d deleted=%d",
			created.Load(), joined.Load(), left.Load(), deleted.Load())
	}

	// Ensure existing WS connection still works cleanly.
	ts := httptest.NewServer(srvM)
	defer ts.Close()
	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c.conn.CloseNow()
}
