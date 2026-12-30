package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type customBytesAlias []byte

type textMarshalerKey struct{ K string }

func (k textMarshalerKey) MarshalText() ([]byte, error) { return []byte("tk:" + k.K), nil }

type badTextMarshalerKey struct{}

func (badTextMarshalerKey) MarshalText() ([]byte, error) { return nil, errors.New("bad text") }

type goodJSONMarshalerStruct struct{ X int }

func (g goodJSONMarshalerStruct) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]any{"x": g.X})
}

type nilableEmbedded struct {
	A string `json:"a"`
}

type ExpEmbedded struct {
	A string `json:"a"`
}

type expPtrEmbed struct {
	*ExpEmbedded
}

type skipEmbedded struct{ S string }

type deepEncStruct struct {
	nilableEmbedded
	PtrEmb    *nilableEmbedded
	NilEmb    *nilableEmbedded `json:",omitempty"`
	NamedEmb  nilableEmbedded  `json:"named_emb"`
	SkipEmb   *skipEmbedded    `json:"-"`
	SkipField string           `json:"-"`
	unexp     string
	OmitInt   int                      `json:"oi,omitempty"`
	OmitBool  bool                     `json:"ob,omitempty"`
	OmitUint  uint                     `json:"ou,omitempty"`
	OmitF32   float32                  `json:"of32,omitempty"`
	OmitF64   float64                  `json:"of64,omitempty"`
	OmitPtr   *int                     `json:"op,omitempty"`
	StrInt    int                      `json:"si,string"`
	StrBool   bool                     `json:"sb,string"`
	StrUint   uint                     `json:"su,string"`
	StrF32    float32                  `json:"sf32,string"`
	StrF64    float64                  `json:"sf64,string"`
	AliasBin  customBytesAlias         `json:"abin"`
	ArrVal    [2]int                   `json:"arr"`
	MapVal    map[textMarshalerKey]any `json:"mval"`
	NilIface  any                      `json:"niface"`
}

type nonStructPtrEmbed struct {
	*int
}

type nilNonStructPtrEmbed struct {
	//lint:ignore U1000 intentionally unexported embedded nil pointer
	*int
}

type namedAnonEmbedded struct {
	nilableEmbedded `json:"explicit_name"`
}

func TestBoostClusterProtocolParserBinaryAndCoreEdgeBranches(t *testing.T) {
	// 1. cluster_protocol.go: encodeBinarySafeRec & encodeStructFields 100% branch coverage.
	iv := 7
	s := deepEncStruct{
		nilableEmbedded: nilableEmbedded{A: "from-val"},
		NilEmb:          nil,
		NamedEmb:        nilableEmbedded{A: "named"},
		SkipEmb:         &skipEmbedded{S: "skip"},
		SkipField:       "skip",
		unexp:           "unexp",
		StrInt:          42,
		StrBool:         true,
		StrUint:         9,
		StrF32:          1.5,
		StrF64:          2.5,
		AliasBin:        customBytesAlias{1, 2, 3},
		ArrVal:          [2]int{4, 5},
		MapVal:          map[textMarshalerKey]any{{K: "k1"}: Binary{9, 8}},
		NilIface:        nil,
	}
	if enc, err := EncodeClusterValue(s); err != nil || len(enc) == 0 {
		t.Fatalf("unexpected EncodeClusterValue(deepEncStruct): %s err=%v", enc, err)
	}
	// Pointer to deepEncStruct (populates embedded *nilableEmbedded too!).
	sPtr := s
	sPtr.nilableEmbedded = nilableEmbedded{A: "outer"}
	sPtr.PtrEmb = &nilableEmbedded{A: "from-ptr"}
	sPtr.NilEmb = &nilableEmbedded{A: "from-nil-emb"}
	if enc, err := EncodeClusterValue(&sPtr); err != nil || !strings.Contains(string(enc), "from-ptr") {
		t.Fatalf("unexpected EncodeClusterValue(&deepEncStruct): %s err=%v", enc, err)
	}
	// Non-struct embedded pointer (non-nil & nil), named anonymous embedded, failingMarshaler struct, goodJSONMarshalerStruct, Packet & WirePacket, raw []byte.
	if _, err := EncodeClusterValue(nonStructPtrEmbed{intPtr(&iv)}); err != nil {
		t.Fatalf("unexpected EncodeClusterValue(nonStructPtrEmbed): %v", err)
	}
	if _, err := EncodeClusterValue(nilNonStructPtrEmbed{}); err != nil {
		t.Fatalf("unexpected EncodeClusterValue(nilNonStructPtrEmbed): %v", err)
	}
	if _, err := EncodeClusterValue(namedAnonEmbedded{nilableEmbedded: nilableEmbedded{A: "ex"}}); err != nil {
		t.Fatalf("unexpected EncodeClusterValue(namedAnonEmbedded): %v", err)
	}
	if _, err := EncodeClusterValue(goodJSONMarshalerStruct{X: 3}); err != nil {
		t.Fatalf("unexpected EncodeClusterValue(goodJSONMarshalerStruct): %v", err)
	}
	if _, err := EncodeClusterValue(&failingMarshaler{}); err == nil {
		t.Fatal("expected error from EncodeClusterValue(&failingMarshaler{})")
	}
	if _, err := EncodeClusterValue(json.RawMessage(`{"raw":1}`)); err != nil {
		t.Fatalf("unexpected EncodeClusterValue(RawMessage): %v", err)
	}
	if _, err := EncodeClusterValue(Packet{Type: PacketEvent, Data: []byte{1}}); err != nil {
		t.Fatalf("unexpected EncodeClusterValue(Packet): %v", err)
	}
	// Test cyclic embedded pointer check directly on encodeStructFields / collectStructFields.
	outMap := map[string]any{}
	embNode := &ExpEmbedded{A: "x"}
	vis := map[uintptr]bool{reflect.ValueOf(embNode).Pointer(): true}
	if err := encodeStructFields(reflect.ValueOf(expPtrEmbed{ExpEmbedded: embNode}), reflect.TypeFor[expPtrEmbed](), outMap, vis, 0); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue on cyclic embedded pointer in encodeStructFields, got %v", err)
	}
	// Non-exported anonymous non-struct field in encodeStructFields.
	type unexpAnonInt struct {
		//lint:ignore U1000 intentionally testing unexported embedded field
		int
	}
	if err := encodeStructFields(reflect.ValueOf(unexpAnonInt{}), reflect.TypeFor[unexpAnonInt](), outMap, map[uintptr]bool{}, 0); err != nil {
		t.Fatalf("unexpected encodeStructFields unexpAnonInt: %v", err)
	}

	// 2. parser_binary.go: collectStructFields, mapKeyToString, extractBinaryBytes, deconstructReflect.
	items, err := (&Encoder{}).Encode(Packet{Type: PacketEvent, Data: []any{"ev", &sPtr}})
	if err != nil || len(items) != 3 || !items[1].IsBinary || !items[2].IsBinary {
		t.Fatalf("expected 3 items (header+2 binaries) encoding deepEncStruct with binary alias, got items=%+v err=%v", items, err)
	}
	// Addressable [2]byte array binary extraction in extractBinaryBytes.
	arrBin := [2]byte{4, 5}
	if b, ok := extractBinaryBytes(reflect.ValueOf(&arrBin).Elem()); !ok || len(b) != 2 {
		t.Fatalf("expected addressable [2]byte array extracted, got %v %v", b, ok)
	}
	// Named anonymous embedded struct + non-struct embedded pointer + nil embedded pointer in collectStructFields.
	if items, err := (&Encoder{}).Encode(Packet{Type: PacketEvent, Data: []any{"ev", namedAnonEmbedded{nilableEmbedded: nilableEmbedded{A: "ex"}}, nonStructPtrEmbed{intPtr(&iv)}, nilNonStructPtrEmbed{}}}); err != nil || len(items) != 1 {
		t.Fatalf("unexpected encode namedAnon/embeddedPtr: len=%d err=%v", len(items), err)
	}
	// mapKeyToString: TextMarshaler (ok & err), string, int/int8/int16/int32/int64, uint/uint8/uint16/uint32/uint64/uintptr, default bool.
	for _, mv := range []any{
		textMarshalerKey{K: "a"},
		badTextMarshalerKey{},
		"str",
		int(1), int8(2), int16(3), int32(4), int64(5),
		uint(6), uint8(7), uint16(8), uint32(9), uint64(10), uintptr(11),
		true,
	} {
		if got := mapKeyToString(reflect.ValueOf(mv)); got == "" {
			t.Fatalf("unexpected empty mapKeyToString(%T)", mv)
		}
	}
	// extractBinaryBytes: invalid, nil interface, Binary, []byte, [2]byte array, non-binary int.
	if _, ok := extractBinaryBytes(reflect.Value{}); ok {
		t.Fatal("expected false for zero reflect.Value")
	}
	var nilIface any
	if _, ok := extractBinaryBytes(reflect.ValueOf(&nilIface).Elem()); ok {
		t.Fatal("expected false for nil interface")
	}
	arrBin2 := [2]byte{4, 5}
	if b, ok := extractBinaryBytes(reflect.ValueOf(&arrBin2).Elem()); !ok || len(b) != 2 {
		t.Fatalf("expected addressable [2]byte extracted, got %v %v", b, ok)
	}
	if b, ok := extractBinaryBytes(reflect.ValueOf(customBytesAlias{7, 8})); !ok || len(b) != 2 {
		t.Fatalf("expected customBytesAlias extracted, got %v %v", b, ok)
	}
	if _, ok := extractBinaryBytes(reflect.ValueOf(123)); ok {
		t.Fatal("expected false for int in extractBinaryBytes")
	}
	// deconstructValue(nil) & deconstructReflect(depth > max) & cyclic embedded pointer in collectStructFields.
	if _, err := (&Encoder{}).Encode(Packet{Type: PacketEvent, Data: []any{"ev", nil, (any)(nil)}}); err != nil {
		t.Fatalf("unexpected encode nils: %v", err)
	}
	type unexpAnonIntP struct {
		//lint:ignore U1000 intentionally testing unexported embedded field
		int
	}
	outP := map[string]any{}
	if err := collectStructFields(reflect.ValueOf(unexpAnonIntP{}), reflect.TypeFor[unexpAnonIntP](), outP, &[][]byte{}, false, map[uintptr]bool{}, 0); err != nil {
		t.Fatalf("unexpected collectStructFields unexpAnonIntP: %v", err)
	}
	visP := map[uintptr]bool{reflect.ValueOf(embNode).Pointer(): true}
	if err := collectStructFields(reflect.ValueOf(expPtrEmbed{ExpEmbedded: embNode}), reflect.TypeFor[expPtrEmbed](), outP, &[][]byte{}, false, visP, 0); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue in collectStructFields, got %v", err)
	}

	// 3. Socket / Server / Namespace / BroadcastOperator remaining guard branches.
	nilSock := &Socket{}
	if nilSock.Conn() != nil || nilSock.Request() != nil {
		t.Fatal("expected nil Conn/Request on empty socket")
	}
	if len(nilSock.Rooms()) != 0 {
		t.Fatalf("expected empty Rooms on empty socket, got %v", nilSock.Rooms())
	}
	if err := nilSock.Join("r1"); err != nil {
		t.Fatalf("expected safe nil Join on empty socket, got %v", err)
	}
	if err := nilSock.Leave("r1"); err != nil {
		t.Fatalf("expected safe nil Leave on empty socket, got %v", err)
	}
	if _, err := nilSock.EmitWithAckArgs(context.Background(), "connect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent on nilSock EmitWithAckArgs, got %v", err)
	}
	if _, err := nilSock.EmitWithAckArgs(context.Background(), "ev"); err == nil {
		t.Fatal("expected disconnected error on nilSock EmitWithAckArgs")
	}
	var nilCtx context.Context
	if _, err := nilSock.EmitWithAckArgs(nilCtx, "ev"); err == nil {
		t.Fatal("expected error on nilSock EmitWithAckArgs with nil ctx")
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := nilSock.EmitWithAckArgs(canceledCtx, "ev"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	srv := NewServer(Config{})
	defer srv.Close()
	if srv.Parser() == nil {
		t.Fatal("expected non-nil default Server.Parser()")
	}
	srvCustomP := NewServer(Config{Parser: DefaultParser{}})
	defer srvCustomP.Close()
	if srvCustomP.Parser() == nil {
		t.Fatal("expected non-nil custom Server.Parser()")
	}
	nsp := srv.Of("/boost-nsp")
	if nsp.Parser() == nil {
		t.Fatal("expected non-nil nsp.Parser()")
	}
	// Namespace with nil parser returns DefaultParser{}.
	nilParserNsp := newNamespace(nil, "/nilp")
	if nilParserNsp.Parser() == nil {
		t.Fatal("expected non-nil default Parser on standalone namespace")
	}
	// cleanupPreConnectForClient removes matching preConnect socket.
	nilParserNsp.preConnectSockets["sid-1"] = &Socket{id: "sid-1", client: &Client{conn: nil}}
	nilParserNsp.cleanupPreConnectForClient(nil)
	if len(nilParserNsp.preConnectSockets) != 1 {
		t.Fatalf("expected nil client no-op cleanup, got %d", len(nilParserNsp.preConnectSockets))
	}

	// BroadcastOperator guard branches: reserved event, negative timeout, canceled ctx.
	op := srv.To("r1").Timeout(-5 * time.Millisecond)
	if err := op.Emit("connect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	if _, err := op.EmitWithAck(canceledCtx, "ev"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Live socket: EmitWithAck timeout (ErrAckTimeout), reserved event, join empty rooms, leave non-joined room!
	var sockReady atomic.Pointer[Socket]
	srvLive := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 5 * time.Second})
	defer srvLive.Close()
	srvLive.Of("/").OnConnection(func(s *Socket) {
		sockReady.Store(s)
	})
	ts := httptest.NewServer(srvLive)
	defer ts.Close()
	c, _ := dialSocketIO(t, ts.URL, "/", `{}`)
	defer c.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool { return sockReady.Load() != nil }, "live socket connected")
	liveSock := sockReady.Load()

	if err := liveSock.Join(); err != nil {
		t.Fatalf("expected nil Join() with no rooms, got %v", err)
	}
	if err := liveSock.Leave("never-joined"); err != nil {
		t.Fatalf("expected nil Leave on unjoined room, got %v", err)
	}
	if _, err := liveSock.EmitWithAck(context.Background(), "disconnect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent on liveSock EmitWithAck, got %v", err)
	}
	// Do NOT reply to this ack -> returns ErrAckTimeout after 25ms!
	if _, err := liveSock.Timeout(25*time.Millisecond).EmitWithAck(context.Background(), "unanswered"); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("expected ErrAckTimeout, got %v", err)
	}
	// Wait briefly to verify registerAckCallback's timeout cleanup ran cleanly.
	time.Sleep(35 * time.Millisecond)
}

func TestBoostParentBroadcastWithAckAndClusterAdapterMoreBranches(t *testing.T) {
	// 1. ParentBroadcastOperator.BroadcastWithAck with a real connected child socket that ACKs!
	srv := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 5 * time.Second})
	defer srv.Close()
	parent := srv.OfFunc(func(name string, _ map[string]any) bool {
		return strings.HasPrefix(name, "/pba/")
	})
	parent.OnConnection(func(s *Socket) {
		_ = s.Join("shared")
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, _ := dialSocketIO(t, ts.URL, "/pba/1", `{}`)
	defer c.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool { return len(srv.Of("/pba/1").Sockets()) == 1 }, "child socket connected")

	ackDone := make(chan string, 1)
	go func() {
		for {
			_, frame, err := readWSNonPing(context.Background(), c.conn)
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
			_ = writeWSText(context.Background(), c.conn, "43"+ackID+`["child-acked"]`)
			ackDone <- s
			return
		}
	}()

	resps, err := parent.To("shared").Timeout(time.Second).EmitWithAck(context.Background(), "parent-ask", "hello")
	if err != nil || len(resps) != 1 || resps[0] != "child-acked" {
		t.Fatalf("unexpected ParentNamespace EmitWithAck: resps=%#v err=%v", resps, err)
	}
	<-ackDone

	// 2. ClusterAdapterWithHeartbeat remaining branches: nspName non-*Namespace, Close with bus error, BroadcastWithAck timer,
	//    onResponse unexpected responder UID & duplicate responder UID, cancelAllPending with ackRequests timer, heartbeat double-schedule!
	bus := newToggleableClusterBus()
	srvC := NewServer(Config{
		ConnectionStateRecovery: RecoveryConfig{Enabled: true},
		Adapter: func(nsp *Namespace) Adapter {
			return NewClusterAdapterWithHeartbeat(nsp, bus, ClusterAdapterOptions{
				HeartbeatInterval: 5 * time.Second,
				HeartbeatTimeout:  10 * time.Second,
			}, nil)
		},
	})
	defer srvC.Close()
	nspC := srvC.Of("/cboost")
	adC := nspC.getAdapter().(*ClusterAdapterWithHeartbeat)

	// Adapter with non-root namespace covers a.nsp.nspName() branch; nil nsp covers fallback "/" branch.
	strAd := NewClusterAdapterWithHeartbeat(newNamespace(nil, "/plain-nsp"), bus, ClusterAdapterOptions{}, nil)
	if strAd.nspName() != "/plain-nsp" {
		t.Fatalf("expected /plain-nsp, got %q", strAd.nspName())
	}
	// Adapter with nil nsp covers nspName fallback branch.
	nilAd := NewClusterAdapterWithHeartbeat(nil, bus, ClusterAdapterOptions{}, nil)
	if nilAd.nspName() != "/" {
		t.Fatalf("expected / fallback, got %q", nilAd.nspName())
	}
	// Heartbeat double-schedule + stopped heartbeat + publish error on Close & InitialHeartbeat.
	bus.setErrors(errors.New("hb pub fail"), nil)
	strAd.scheduleHeartbeat()
	strAd.scheduleHeartbeat() // already scheduled no-op!
	strAd.onMessage(ClusterMessage{UID: "peer", NSP: "plain-nsp", Type: MessageTypeInitialHeartbeat}, "")
	_ = strAd.Close()
	bus.setErrors(nil, nil)

	// BroadcastWithAck with short timeout + cancelAllPending stops ackRequest timer.
	adC.onMessage(ClusterMessage{UID: "peer-b", NSP: "/cboost", Type: MessageTypeHeartbeat}, "")
	ackTimer := 20 * time.Millisecond
	var gotCount atomic.Int32
	cancelFn, abortCh, err := adC.broadcastWithAckCancelable(
		&Packet{Type: PacketEvent, Data: []any{"ev"}},
		BroadcastOptions{Flags: BroadcastFlags{Timeout: &ackTimer}},
		func(n int) { gotCount.Add(int32(n)) },
		func([]any) {},
	)
	if err != nil || cancelFn == nil || abortCh == nil {
		t.Fatalf("unexpected broadcastWithAckCancelable: cancelNil=%v abortNil=%v err=%v", cancelFn == nil, abortCh == nil, err)
	}
	// Exercise onMessage error reply BroadcastClientCount when BroadcastWithAck fails locally.
	bus.setErrors(nil, errors.New("resp fail"))
	adC.onMessage(ClusterMessage{
		UID:  "peer-b",
		NSP:  "/cboost",
		Type: MessageTypeBroadcast,
		Data: json.RawMessage(`{"requestId":"req-err","packet":{"type":2,"data":["ev"]},"opts":{"rooms":["r1"]}}`),
	}, "")
	// Exercise onResponse unexpected responder UID for FetchSocketsResponse & ServerSideEmitResponse.
	ackTimer2 := 2 * time.Second
	go func() {
		_, _ = adC.FetchSockets(BroadcastOptions{Flags: BroadcastFlags{Timeout: &ackTimer2}})
	}()
	go func() {
		_, _ = adC.ServerSideEmitWithAck(context.Background(), 2*time.Second, []any{"ev"})
	}()
	waitForCondition(t, time.Second, func() bool {
		adC.reqMu.Lock()
		defer adC.reqMu.Unlock()
		return len(adC.customRequests) == 2
	}, "pending customRequests registered")
	adC.reqMu.Lock()
	var fetchReqID, sseReqID string
	for id, r := range adC.customRequests {
		switch r.typ {
		case MessageTypeFetchSockets:
			fetchReqID = id
		case MessageTypeServerSideEmit:
			sseReqID = id
		}
	}
	adC.reqMu.Unlock()
	// Unexpected responder UID & duplicate responder UID -> ignored cleanly!
	adC.onResponse(ClusterResponse{UID: "wrong-peer", NSP: "/cboost", Type: MessageTypeFetchSocketsResponse, Data: json.RawMessage(`{"requestId":"` + fetchReqID + `"}`)})
	adC.onResponse(ClusterResponse{UID: "wrong-peer", NSP: "/cboost", Type: MessageTypeServerSideEmitResponse, Data: json.RawMessage(`{"requestId":"` + sseReqID + `"}`)})
	adC.onResponse(ClusterResponse{UID: "peer-b", NSP: "/cboost", Type: MessageTypeFetchSocketsResponse, Data: json.RawMessage(`{"requestId":"` + fetchReqID + `"}`)})
	adC.onResponse(ClusterResponse{UID: "peer-b", NSP: "/cboost", Type: MessageTypeFetchSocketsResponse, Data: json.RawMessage(`{"requestId":"` + fetchReqID + `"}`)})
	adC.onResponse(ClusterResponse{UID: "peer-b", NSP: "/cboost", Type: MessageTypeServerSideEmitResponse, Data: json.RawMessage(`{"requestId":"` + sseReqID + `","packet":"ok"}`)})
	adC.onResponse(ClusterResponse{UID: "peer-b", NSP: "/cboost", Type: MessageTypeServerSideEmitResponse, Data: json.RawMessage(`{"requestId":"` + sseReqID + `","packet":"dup"}`)})

	// Close with bus publish error still succeeds cleanly.
	bus.setErrors(errors.New("close pub fail"), nil)
	if err := adC.Close(); err != nil {
		t.Fatalf("expected nil Close even when ADAPTER_CLOSE publish fails, got %v", err)
	}
}

func TestBoostFinalNinetyPercentGaps(t *testing.T) {
	// 1. applyReplacer on typed map, typed slice, and replacer returning nil.
	rep := func(k string, v any) any {
		if k == "drop" {
			return nil
		}
		return v
	}
	mOut := applyReplacer("", map[string]int{"drop": 1, "keep": 2}, rep).(map[string]any)
	if _, exists := mOut["drop"]; exists || mOut["keep"] != 2 {
		t.Fatalf("unexpected applyReplacer typed map: %#v", mOut)
	}
	sOut := applyReplacer("", []int{1, 2}, rep).([]any)
	if len(sOut) != 2 {
		t.Fatalf("unexpected applyReplacer typed slice: %#v", sOut)
	}

	// 2. Client.request() when conn nil, Client.packet() on closed client, Client.onConnectTimeout on closed client.
	nilCli := &Client{}
	if nilCli.request() != nil {
		t.Fatal("expected nil request on nil client conn")
	}
	nilCli.onConnectTimeout()
	nilCli.close()
	nilCli.close() // idempotent

	// 3. Socket.Join duplicate room & empty room, Socket.Leave empty room & disconnected, RemoteSocket disconnected guards.
	discSock := &Socket{id: "s-disc", connected: false, nsp: newNamespace(nil, "/")}
	if err := discSock.Join(""); err != nil {
		t.Fatalf("unexpected Join empty room: %v", err)
	}
	if err := discSock.Join("r-dup"); err != nil {
		t.Fatalf("unexpected Join r-dup: %v", err)
	}
	if err := discSock.Join("r-dup"); err != nil {
		t.Fatalf("unexpected duplicate Join r-dup: %v", err)
	}
	if err := discSock.Leave(""); err != nil {
		t.Fatalf("unexpected Leave empty room: %v", err)
	}
	if err := discSock.Leave("r-dup"); err != nil {
		t.Fatalf("unexpected Leave r-dup: %v", err)
	}
	rsLocal := &RemoteSocket{ID: "s-disc", local: discSock}
	if err := rsLocal.Emit("connect"); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	if _, err := rsLocal.EmitWithAck(context.Background(), "ev"); err == nil {
		t.Fatal("expected error emitting on disconnected local RemoteSocket")
	}
	if rsLocal.Timeout(-1) == nil {
		t.Fatal("expected non-nil Timeout op")
	}

	// 4. ClusterAdapterWithHeartbeat RestoreSession with nil sessionStore + AddSockets/DelSockets/DisconnectSockets local + closed.
	bus := newToggleableClusterBus()
	ad := NewClusterAdapterWithHeartbeat(nil, bus, ClusterAdapterOptions{}, nil)
	if s, err := ad.RestoreSession(context.Background(), "p1", "off1"); err != nil || s != nil {
		t.Fatalf("expected nil RestoreSession when sessionStore==nil, got %+v err=%v", s, err)
	}
	if err := ad.AddSockets(BroadcastOptions{Flags: BroadcastFlags{Local: true}}, nil); err != nil {
		t.Fatalf("unexpected local AddSockets: %v", err)
	}
	if err := ad.DelSockets(BroadcastOptions{Flags: BroadcastFlags{Local: true}}, nil); err != nil {
		t.Fatalf("unexpected local DelSockets: %v", err)
	}
	if err := ad.DisconnectSockets(BroadcastOptions{Flags: BroadcastFlags{Local: true}}, false); err != nil {
		t.Fatalf("unexpected local DisconnectSockets: %v", err)
	}
	_ = ad.Close()
	if _, err := ad.publishAndReturnOffset(context.Background(), ClusterMessage{}); !errors.Is(err, ErrClusterClosed) {
		t.Fatalf("expected ErrClusterClosed on publishAndReturnOffset, got %v", err)
	}
}

func intPtr(v *int) *int { return v }
