package engineio

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestEncodeDecodePacketAndPayload(t *testing.T) {
	// Plain text packets.
	txt, _, isBin, err := EncodePacket(TextPacket(PacketMessage, "hello"), true)
	if err != nil || isBin || txt != "4hello" {
		t.Fatalf("unexpected text encode: txt=%q isBin=%v err=%v", txt, isBin, err)
	}
	pkt, err := DecodePacketText("4hello")
	if err != nil || pkt.Type != PacketMessage || string(pkt.Data) != "hello" || pkt.IsBinary {
		t.Fatalf("unexpected text decode: %+v err=%v", pkt, err)
	}

	// Binary packet (raw WS vs base64 polling + empty binary "b").
	raw := []byte{1, 2, 3, 4}
	_, bin, isBin, err := EncodePacket(BinaryPacket(raw), true)
	if err != nil || !isBin || !bytes.Equal(bin, raw) {
		t.Fatalf("unexpected binary WS encode: bin=%v isBin=%v err=%v", bin, isBin, err)
	}
	txtB64, _, isBin, err := EncodePacket(BinaryPacket(raw), false)
	if err != nil || isBin || txtB64 != "bAQIDBA==" {
		t.Fatalf("unexpected base64 encode: txt=%q isBin=%v err=%v", txtB64, isBin, err)
	}
	txtEmpty, _, _, err := EncodePacket(BinaryPacket([]byte{}), false)
	if err != nil || txtEmpty != "b" {
		t.Fatalf("unexpected empty base64 encode: %q err=%v", txtEmpty, err)
	}
	decEmpty, err := DecodePacketText("b")
	if err != nil || !decEmpty.IsBinary || len(decEmpty.Data) != 0 {
		t.Fatalf("unexpected empty base64 decode: %+v err=%v", decEmpty, err)
	}
	decB64, err := DecodePacketText("bAQIDBA==")
	if err != nil || !decB64.IsBinary || !bytes.Equal(decB64.Data, raw) {
		t.Fatalf("unexpected base64 decode: %+v err=%v", decB64, err)
	}

	// Payload round-trip (mixed text + binary).
	payload, err := EncodePayload([]Packet{
		TextPacket(PacketMessage, "hello"),
		BinaryPacket([]byte{1, 2, 3, 4}),
	})
	if err != nil || payload != "4hello\x1ebAQIDBA==" {
		t.Fatalf("unexpected payload: %q err=%v", payload, err)
	}
	pkts, err := DecodePayload(payload)
	if err != nil || len(pkts) != 2 || string(pkts[0].Data) != "hello" || !bytes.Equal(pkts[1].Data, raw) {
		t.Fatalf("unexpected decoded payload: %+v err=%v", pkts, err)
	}

	// Partial decode before invalid segment returns decoded packets + error packet.
	partial, err := DecodePayload("4ok\x1eXbad\x1e4after")
	if err == nil || len(partial) != 2 || string(partial[0].Data) != "ok" || partial[1].Type != PacketError {
		t.Fatalf("unexpected partial decode: %+v err=%v", partial, err)
	}

	// Open packet guarantees [] instead of null for upgrades.
	openPkt, err := EncodeOpenPacket(OpenPayload{SID: "abc", PingInterval: 25000, PingTimeout: 20000, MaxPayload: 1000000})
	if err != nil {
		t.Fatalf("EncodeOpenPacket error: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(openPkt.Data, &parsed); err != nil {
		t.Fatalf("open packet invalid JSON: %v", err)
	}
	if _, ok := parsed["upgrades"].([]any); !ok {
		t.Fatalf("expected upgrades array, got %T (%v)", parsed["upgrades"], parsed["upgrades"])
	}
}

func TestGenerateIDAndHeaderCheck(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 100; i++ {
		id := generateID()
		if len(id) != 20 || seen[id] {
			t.Fatalf("bad or duplicate id: %q", id)
		}
		seen[id] = true
	}
	if checkInvalidHeaderChar("https://example.com") {
		t.Fatal("valid origin rejected")
	}
	if !checkInvalidHeaderChar("http://bad\x7fhost") {
		t.Fatal("DEL char accepted in Origin")
	}
}
