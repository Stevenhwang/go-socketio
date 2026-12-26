package engineio

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
)

func TestPacketEncodeDecodeText(t *testing.T) {
	cases := []struct {
		pkt  Packet
		want string
	}{
		{TextPacket(PacketClose, ""), "1"},
		{TextPacket(PacketPing, ""), "2"},
		{TextPacket(PacketPong, ""), "3"},
		{TextPacket(PacketPing, "probe"), "2probe"},
		{TextPacket(PacketPong, "probe"), "3probe"},
		{TextPacket(PacketMessage, "hello"), "4hello"},
		{TextPacket(PacketMessage, ""), "4"},
		{TextPacket(PacketUpgrade, ""), "5"},
		{TextPacket(PacketNoop, ""), "6"},
	}

	for _, tc := range cases {
		enc, bin, isBin, err := EncodePacket(tc.pkt, true)
		if err != nil || isBin || bin != nil {
			t.Fatalf("EncodePacket(%v) unexpected result: enc=%q bin=%v isBin=%v err=%v", tc.pkt, enc, bin, isBin, err)
		}
		if enc != tc.want {
			t.Fatalf("EncodePacket(%v) = %q, want %q", tc.pkt, enc, tc.want)
		}
		dec, err := DecodePacketText(enc)
		if err != nil {
			t.Fatalf("DecodePacketText(%q) err=%v", enc, err)
		}
		if dec.Type != tc.pkt.Type || dec.IsBinary || string(dec.Data) != string(tc.pkt.Data) {
			t.Fatalf("DecodePacketText(%q) = %+v, want %+v", enc, dec, tc.pkt)
		}
	}
}

func TestPacketBinaryEncodeDecode(t *testing.T) {
	raw := []byte{1, 2, 3, 4}
	pkt := BinaryPacket(raw)

	// supportsBinary = true -> raw bytes without prefix
	_, bin, isBin, err := EncodePacket(pkt, true)
	if err != nil || !isBin || !bytes.Equal(bin, raw) {
		t.Fatalf("EncodePacket(supportsBinary=true) = (%v, %v, %v), want raw %v", bin, isBin, err, raw)
	}
	dec := DecodePacketBinary(bin)
	if dec.Type != PacketMessage || !dec.IsBinary || !bytes.Equal(dec.Data, raw) {
		t.Fatalf("DecodePacketBinary = %+v, want %v", dec, raw)
	}

	// supportsBinary = false -> "b<base64>"
	enc, bin2, isBin2, err := EncodePacket(pkt, false)
	if err != nil || isBin2 || bin2 != nil || enc != "bAQIDBA==" {
		t.Fatalf("EncodePacket(supportsBinary=false) = (%q, %v, %v, %v)", enc, bin2, isBin2, err)
	}
	decText, err := DecodePacketText(enc)
	if err != nil {
		t.Fatalf("DecodePacketText(%q) err=%v", enc, err)
	}
	if decText.Type != PacketMessage || !decText.IsBinary || !bytes.Equal(decText.Data, raw) {
		t.Fatalf("DecodePacketText(%q) = %+v, want %v", enc, decText, raw)
	}

	// Empty binary payload: supportsBinary=false -> "b", DecodePacketText("b") -> empty []byte{} (valid)
	emptyPkt := BinaryPacket([]byte{})
	encEmpty, binEmpty, isBinEmpty, err := EncodePacket(emptyPkt, false)
	if err != nil || isBinEmpty || binEmpty != nil || encEmpty != "b" {
		t.Fatalf("EncodePacket(empty binary, false) = (%q, %v, %v, %v), want (\"b\", nil, false, nil)", encEmpty, binEmpty, isBinEmpty, err)
	}
	decEmpty, err := DecodePacketText("b")
	if err != nil || decEmpty.Type != PacketMessage || !decEmpty.IsBinary || len(decEmpty.Data) != 0 {
		t.Fatalf("DecodePacketText(\"b\") = (%+v, %v), want empty binary packet", decEmpty, err)
	}
	encPayload, err := EncodePayload([]Packet{TextPacket(PacketMessage, "a"), emptyPkt})
	if err != nil || encPayload != "4a\x1eb" {
		t.Fatalf("EncodePayload with empty binary = (%q, %v), want \"4a\\x1eb\"", encPayload, err)
	}
	decPayload, err := DecodePayload(encPayload)
	if err != nil || len(decPayload) != 2 || !decPayload[1].IsBinary || len(decPayload[1].Data) != 0 {
		t.Fatalf("DecodePayload with empty binary = (%+v, %v), want 2 packets ending in empty binary", decPayload, err)
	}
}

func TestPayloadEncodeDecode(t *testing.T) {
	packets := []Packet{
		TextPacket(PacketMessage, "hello"),
		BinaryPacket([]byte{1, 2, 3, 4}),
		TextPacket(PacketPing, ""),
		TextPacket(PacketMessage, "world"),
	}

	enc, err := EncodePayload(packets)
	if err != nil {
		t.Fatalf("EncodePayload failed: %v", err)
	}
	want := "4hello\x1ebAQIDBA==\x1e2\x1e4world"
	if enc != want {
		t.Fatalf("EncodePayload = %q, want %q", enc, want)
	}

	dec, err := DecodePayload(enc)
	if err != nil {
		t.Fatalf("DecodePayload failed: %v", err)
	}
	if len(dec) != len(packets) {
		t.Fatalf("len(dec)=%d, want %d", len(dec), len(packets))
	}
	for i := range packets {
		if dec[i].Type != packets[i].Type || dec[i].IsBinary != packets[i].IsBinary || !bytes.Equal(dec[i].Data, packets[i].Data) {
			t.Fatalf("packet[%d] = %+v, want %+v", i, dec[i], packets[i])
		}
	}
}

func TestPayloadAndPacketInvalidInputs(t *testing.T) {
	invalidPayloads := []string{"", "abc", "4ok\x1e", "\x1e4ok", "4ok\x1eb!!!notbase64!!!"}
	for _, p := range invalidPayloads {
		if _, err := DecodePayload(p); !errors.Is(err, ErrInvalidPacket) {
			t.Fatalf("DecodePayload(%q) err=%v, want ErrInvalidPacket", p, err)
		}
	}

	if _, err := DecodePacketText(""); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for empty string")
	}
	if _, err := DecodePacketText("9hello"); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for unknown packet type")
	}
	if _, err := DecodePacketText("b***"); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for invalid base64")
	}
	if _, err := DecodePacketText("b="); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for malformed padding-only base64 \"b=\"")
	}
	if _, err := EncodePayload(nil); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("expected ErrInvalidPacket for empty EncodePayload")
	}
}

func TestEncodeOpenPacketAlwaysEncodesEmptyUpgradesSlice(t *testing.T) {
	pkt, err := EncodeOpenPacket(OpenPayload{
		SID:          "abc123",
		Upgrades:     nil,
		PingInterval: 25000,
		PingTimeout:  20000,
		MaxPayload:   1000000,
	})
	if err != nil {
		t.Fatalf("EncodeOpenPacket failed: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(pkt.Data, &m); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if _, ok := m["upgrades"].([]any); !ok {
		t.Fatalf("expected upgrades to be JSON array [], got %#v", m["upgrades"])
	}
}
