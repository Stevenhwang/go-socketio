package socketio

import (
	"bytes"
	"errors"
	"sync"
	"testing"
)

type unexportedBinInner struct {
	Bin []byte `json:"bin"`
}

type unexportedBinOuter struct {
	unexportedBinInner
	Name string `json:"name"`
}

func TestP0ParserTypedNilWhitespaceNullIsPacketValid(t *testing.T) {
	var enc Encoder
	var nilMap map[string]any
	items, err := enc.Encode(Packet{Type: PacketConnect, NSP: "/", Data: nilMap})
	if err != nil || len(items) != 1 || items[0].Text != "0" {
		t.Fatalf("expected '0' for typed-nil CONNECT data, got %+v err=%v", items, err)
	}

	var nilSlice []any
	items2, err := enc.Encode(Packet{Type: PacketDisconnect, NSP: "/", Data: nilSlice})
	if err != nil || len(items2) != 1 || items2[0].Text != "1" {
		t.Fatalf("expected '1' for typed-nil DISCONNECT data, got %+v err=%v", items2, err)
	}

	// Whitespace around literal JSON null must also be rejected on CONNECT / DISCONNECT.
	for _, bad := range []string{"0null", "0 null", "0\tnull", "1null", "1 null", "1\nnull"} {
		dec := NewDecoder(DecoderOptions{})
		if err := dec.AddString(bad); err == nil {
			t.Fatalf("expected error decoding %q", bad)
		}
	}

	// IsPacketValid must accept Go int / []string event payloads.
	if !IsPacketValid(Packet{Type: PacketEvent, Data: []any{123, "ok"}}) {
		t.Fatal("expected IsPacketValid to accept int event name")
	}
	if !IsPacketValid(Packet{Type: PacketEvent, Data: []string{"hello", "world"}}) {
		t.Fatal("expected IsPacketValid to accept []string event data")
	}
	if !IsPacketValid(Packet{Type: PacketAck, Data: []int{1, 2, 3}}) {
		t.Fatal("expected IsPacketValid to accept []int ack data")
	}
}

func TestP0ParserUnexportedEmbeddedStructBinaryAndCycles(t *testing.T) {
	var enc Encoder
	payload := unexportedBinOuter{
		unexportedBinInner: unexportedBinInner{Bin: []byte{0xAA, 0xBB}},
		Name:               "outer",
	}
	items, err := enc.Encode(Packet{
		Type: PacketEvent,
		NSP:  "/",
		Data: []any{"bin-emb", payload},
	})
	if err != nil {
		t.Fatalf("unexpected encode error: %v", err)
	}
	if len(items) != 2 || items[0].Text != `51-["bin-emb",{"bin":{"_placeholder":true,"num":0},"name":"outer"}]` || !bytes.Equal(items[1].Binary, []byte{0xAA, 0xBB}) {
		t.Fatalf("unexpected encoded items for unexported embedded struct with binary: %+v", items)
	}

	// Cycle detection must return error instead of crashing the process with stack overflow.
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	if _, err := enc.Encode(Packet{Type: PacketEvent, Data: []any{"loop", cyclic}}); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue on cyclic map encode, got %v", err)
	}

	cyclicSlice := make([]any, 1)
	cyclicSlice[0] = cyclicSlice
	if _, err := enc.Encode(Packet{Type: PacketEvent, Data: []any{"loop", cyclicSlice}}); !errors.Is(err, ErrCyclicValue) {
		t.Fatalf("expected ErrCyclicValue on cyclic slice encode, got %v", err)
	}

	if _, err := MarshalValue(cyclic); err == nil {
		t.Fatal("expected error from MarshalValue on cyclic map")
	}
}

func TestP0DecoderConcurrentDestroyNoRaceOrPanic(t *testing.T) {
	dec := NewDecoder(DecoderOptions{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_ = dec.AddString(`51-["ev",{"_placeholder":true,"num":0}]`)
			_ = dec.AddBinary([]byte{byte(i)})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			dec.Destroy()
		}
	}()
	wg.Wait()
}

func TestP0ClusterProtocolSentinelCollisionAndBinaryRoundTrip(t *testing.T) {
	// User maps containing sentinel-like keys must NOT be corrupted into []byte.
	userVal := map[string]any{
		"__socketio_bin__":    "hello",
		"__socketio_bin_v1__": "not-valid-base64!!!",
		"__socketio_bin_v1":   "AQID",
		"normal":              "value",
	}
	raw, err := MarshalValue(userVal)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := UnmarshalValue(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if s, ok := decoded["__socketio_bin__"].(string); !ok || s != "hello" {
		t.Fatalf("expected string 'hello', got %#v", decoded["__socketio_bin__"])
	}
	if s, ok := decoded["__socketio_bin_v1__"].(string); !ok || s != "not-valid-base64!!!" {
		t.Fatalf("expected string untouched, got %#v", decoded["__socketio_bin_v1__"])
	}
	if s, ok := decoded["__socketio_bin_v1"].(string); !ok || s != "AQID" {
		t.Fatalf("expected string 'AQID', got %#v", decoded["__socketio_bin_v1"])
	}

	// Unexported embedded struct with binary must marshal without panicking.
	embVal := unexportedBinOuter{
		unexportedBinInner: unexportedBinInner{Bin: []byte{1, 2, 3}},
		Name:               "ok",
	}
	rawEmb, err := MarshalValue(embVal)
	if err != nil {
		t.Fatalf("MarshalValue on unexported embedded struct failed: %v", err)
	}
	var decodedEmb map[string]any
	if err := UnmarshalValue(rawEmb, &decodedEmb); err != nil {
		t.Fatalf("UnmarshalValue failed: %v", err)
	}
	decodedEmb = decodeBinarySafe(decodedEmb).(map[string]any)
	if !bytes.Equal(decodedEmb["bin"].([]byte), []byte{1, 2, 3}) {
		t.Fatalf("expected binary [1 2 3], got %#v", decodedEmb["bin"])
	}

	// MarshalClusterMessage -> UnmarshalClusterMessage -> UnmarshalValue preserves binary in BroadcastMessageData.
	origData, err := MarshalValue(BroadcastMessageData{
		Packet: ptrWirePacket(toWirePacket(Packet{
			Type: PacketEvent,
			NSP:  "/",
			Data: []any{"bin", Binary([]byte{9, 8, 7})},
		})),
	})
	if err != nil {
		t.Fatal(err)
	}
	wireBytes, err := MarshalClusterMessage(ClusterMessage{
		UID:  "node-1",
		NSP:  "/",
		Type: MessageTypeBroadcast,
		Data: origData,
	})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := UnmarshalClusterMessage(wireBytes)
	if err != nil {
		t.Fatal(err)
	}
	var bmd BroadcastMessageData
	if err := UnmarshalValue(msg.Data, &bmd); err != nil {
		t.Fatal(err)
	}
	restored := fromWirePacket(*bmd.Packet)
	arr := restored.Data.([]any)
	if !bytes.Equal(arr[1].([]byte), []byte{9, 8, 7}) {
		t.Fatalf("expected binary [9 8 7] after cluster message round-trip, got %#v", arr[1])
	}
}
