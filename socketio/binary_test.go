package socketio

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
)

func TestBinaryEventAndAckEncodeDecodeRoundTrip(t *testing.T) {
	b1 := []byte{1, 2, 3}
	b2 := []byte{4, 5, 6}

	// Matches official v5-test-suite binary event format
	enc, err := EncodeEventPacket("/", false, 0, "message", []any{
		b1,
		b2,
	}, ParserConfig{})
	if err != nil {
		t.Fatalf("EncodeEventPacket binary err=%v", err)
	}
	wantHeader := `52-["message",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]`
	if enc.Header != wantHeader {
		t.Fatalf("header = %q, want %q", enc.Header, wantHeader)
	}
	if len(enc.Binaries) != 2 || !bytes.Equal(enc.Binaries[0], b1) || !bytes.Equal(enc.Binaries[1], b2) {
		t.Fatalf("unexpected binaries: %v", enc.Binaries)
	}

	// Matches official v5-test-suite binary ack format
	ackEnc, err := EncodeAckPacket("/", 789, []any{b1, b2}, ParserConfig{})
	if err != nil {
		t.Fatalf("EncodeAckPacket binary err=%v", err)
	}
	wantAckHeader := `62-789[{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]`
	if ackEnc.Header != wantAckHeader {
		t.Fatalf("ack header = %q, want %q", ackEnc.Header, wantAckHeader)
	}

	// Reconstruct decoded binary event
	dec, err := DecodePacket(enc.Header, ParserConfig{})
	if err != nil {
		t.Fatalf("DecodePacket binary event err=%v", err)
	}
	if dec.Type != PacketBinaryEvent || dec.Attachments != 2 {
		t.Fatalf("decoded packet = %+v", dec)
	}
	args, err := ReconstructPacketArgs(dec.Data, enc.Binaries, DefaultMaxBinaryDepth)
	if err != nil {
		t.Fatalf("ReconstructPacketArgs err=%v", err)
	}
	if len(args) != 3 || args[0] != "message" {
		t.Fatalf("args = %#v", args)
	}
	if !bytes.Equal(args[1].([]byte), b1) || !bytes.Equal(args[2].([]byte), b2) {
		t.Fatalf("reconstructed binaries mismatch: %#v", args[1:])
	}
}

func TestNestedBinaryInMapAndStruct(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
		Blob []byte `json:"blob"`
	}
	p := payload{Name: "doc", Blob: []byte{9, 8, 7}}
	enc, err := EncodeEventPacket("/files", true, 3, "upload", []any{p, map[string]any{"k": Binary{1, 2}}}, ParserConfig{})
	if err != nil {
		t.Fatalf("EncodeEventPacket nested err=%v", err)
	}
	if len(enc.Binaries) != 2 {
		t.Fatalf("expected 2 binary attachments, got %d", len(enc.Binaries))
	}
	dec, err := DecodePacket(enc.Header, ParserConfig{})
	if err != nil {
		t.Fatalf("DecodePacket nested err=%v", err)
	}
	args, err := ReconstructPacketArgs(dec.Data, enc.Binaries, DefaultMaxBinaryDepth)
	if err != nil {
		t.Fatalf("ReconstructPacketArgs nested err=%v", err)
	}
	if len(args) != 3 {
		t.Fatalf("expected 3 args, got %d", len(args))
	}
	obj := args[1].(map[string]any)
	if obj["name"] != "doc" || !bytes.Equal(obj["blob"].([]byte), []byte{9, 8, 7}) {
		t.Fatalf("reconstructed struct = %#v", obj)
	}
	m := args[2].(map[string]any)
	if !bytes.Equal(m["k"].([]byte), []byte{1, 2}) {
		t.Fatalf("reconstructed map = %#v", m)
	}
}

func TestBinaryDepthAndLimitsValidation(t *testing.T) {
	// Deeply nested JSON exceeding maxBinaryDepth=3
	raw := json.RawMessage(`[{"a":{"b":{"c":{"d":{"_placeholder":true,"num":0}}}}}]`)
	if _, err := ReconstructPacketArgs(raw, [][]byte{{1}}, 3); !errors.Is(err, ErrMaxDepthExceeded) {
		t.Fatalf("expected ErrMaxDepthExceeded, got %v", err)
	}

	// Out-of-range placeholder index -> ErrInvalidPacket
	badIdx := json.RawMessage(`[{"_placeholder":true,"num":5}]`)
	if _, err := ReconstructPacketArgs(badIdx, [][]byte{{1}}, DefaultMaxBinaryDepth); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for out-of-range placeholder, got %v", err)
	}

	// Too many binary attachments (> 10)
	many := make([]any, 11)
	for i := range many {
		many[i] = []byte{byte(i)}
	}
	if _, err := EncodeEventPacket("/", false, 0, "big", many, ParserConfig{}); !errors.Is(err, ErrTooManyAttachments) {
		t.Fatalf("expected ErrTooManyAttachments, got %v", err)
	}
}

func TestEmptyBinaryPayloadEncodeAndReconstruct(t *testing.T) {
	empty := []byte{}
	enc, err := EncodeEventPacket("/", false, 0, "empty-bin", []any{empty}, ParserConfig{})
	if err != nil {
		t.Fatalf("EncodeEventPacket(empty []byte{}) failed: %v", err)
	}
	if len(enc.Binaries) != 1 || len(enc.Binaries[0]) != 0 {
		t.Fatalf("expected 1 empty binary attachment, got %#v", enc.Binaries)
	}
	pkt, err := DecodePacket(enc.Header, ParserConfig{})
	if err != nil || pkt.Type != PacketBinaryEvent || pkt.Attachments != 1 {
		t.Fatalf("DecodePacket(%q) = (%+v, %v), want BINARY_EVENT with 1 attachment", enc.Header, pkt, err)
	}
	args, err := ReconstructPacketArgs(pkt.Data, enc.Binaries, DefaultMaxBinaryDepth)
	if err != nil || len(args) != 2 {
		t.Fatalf("ReconstructPacketArgs = (%#v, %v), want 2 args", args, err)
	}
	got, ok := args[1].([]byte)
	if !ok || len(got) != 0 {
		t.Fatalf("reconstructed empty binary arg = (%T, %x), want empty []byte", args[1], got)
	}
}
