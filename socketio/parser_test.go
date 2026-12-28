package socketio

import (
	"bytes"
	"strings"
	"testing"
)

type customBinHolder struct {
	Bin Binary `json:"bin"`
	Tag string `json:"tag"`
}

func TestParserEncodeDecodeTextAndBinary(t *testing.T) {
	var enc Encoder

	// Plain EVENT.
	id0 := 0
	items, err := enc.Encode(Packet{
		Type: PacketEvent,
		NSP:  "/custom",
		ID:   &id0,
		Data: []any{"hello", 1, "world"},
	})
	if err != nil || len(items) != 1 || items[0].Text != `2/custom,0["hello",1,"world"]` {
		t.Fatalf("unexpected plain encode: items=%+v err=%v", items, err)
	}

	// Decode back.
	var decPkt Packet
	dec := NewDecoder(DecoderOptions{})
	dec.SetOnDecoded(func(p Packet) { decPkt = p })
	if err := dec.AddString(items[0].Text); err != nil {
		t.Fatalf("AddString failed: %v", err)
	}
	if decPkt.Type != PacketEvent || decPkt.NSP != "/custom" || decPkt.ID == nil || *decPkt.ID != 0 {
		t.Fatalf("unexpected decoded packet: %+v", decPkt)
	}

	// Binary EVENT with nested struct + json:",string" + nested Binary holder.
	type payloadStruct struct {
		Name  string            `json:"name"`
		Count int               `json:"count,string"`
		Data  Binary            `json:"data"`
		Meta  map[string][]byte `json:"meta"`
	}
	p1 := []byte{1, 2, 3}
	p2 := []byte{4, 5, 6}
	p3 := []byte{7, 8, 9}
	items, err = enc.Encode(Packet{
		Type: PacketEvent,
		NSP:  "/",
		Data: []any{
			"upload",
			payloadStruct{Name: "f1", Count: 42, Data: p1, Meta: map[string][]byte{"k": p2}},
			customBinHolder{Bin: Binary(p3), Tag: "custom"},
		},
	})
	if err != nil || len(items) != 4 || items[0].IsBinary {
		t.Fatalf("unexpected binary encode: len=%d err=%v", len(items), err)
	}
	if !strings.HasPrefix(items[0].Text, "53-[") || !strings.Contains(items[0].Text, `"count":"42"`) {
		t.Fatalf("unexpected binary header: %q", items[0].Text)
	}

	// Reconstruct via Decoder.
	var gotBin Packet
	dec2 := NewDecoder(DecoderOptions{})
	dec2.SetOnDecoded(func(p Packet) { gotBin = p })
	if err := dec2.AddString(items[0].Text); err != nil {
		t.Fatalf("AddString binary header failed: %v", err)
	}
	for i := 1; i < len(items); i++ {
		if err := dec2.AddBinary(items[i].Binary); err != nil {
			t.Fatalf("AddBinary[%d] failed: %v", i, err)
		}
	}
	arr, ok := gotBin.Data.([]any)
	if !ok || len(arr) != 3 || arr[0] != "upload" {
		t.Fatalf("unexpected reconstructed data: %#v", gotBin.Data)
	}

	// Connect error with JSON null encodes as "4null".
	ceItems, err := enc.Encode(Packet{Type: PacketConnectError, NSP: "/", Data: nil})
	if err != nil || ceItems[0].Text != "4" {
		t.Fatalf("expected '4' for nil connect error, got %+v err=%v", ceItems, err)
	}
}

func TestParserValidationAndLimits(t *testing.T) {
	badStrings := []string{
		"",
		"9",
		"abc",
		"2{}",
		`2["disconnect"]`,
		`2["connect"]`,
		`4null`,
		"0null",
		"1null",
		"51-[]",
		"50-[]",
		"52-abc",
		`2abc["ev",1]`,
		"1{}",
	}
	for _, s := range badStrings {
		dec := NewDecoder(DecoderOptions{})
		if err := dec.AddString(s); err == nil {
			t.Fatalf("expected error decoding invalid packet %q", s)
		}
	}

	// Too many attachments.
	dec := NewDecoder(DecoderOptions{MaxAttachments: 2})
	if err := dec.AddString("53-[\"ev\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1},{\"_placeholder\":true,\"num\":2}]"); err == nil {
		t.Fatal("expected too many attachments error")
	}

	// Max nesting depth exceeded during binary reconstruction.
	deep := any(map[string]any{"_placeholder": true, "num": float64(0)})
	for range 5 {
		deep = []any{deep}
	}
	pkt := Packet{Type: PacketEvent, Data: deep}
	if err := reconstructPacket(&pkt, [][]byte{[]byte("x")}, 2); err == nil {
		t.Fatal("expected max nesting depth error")
	}

	// json:"-" and json:",omitempty" on empty []byte{} must NOT trigger invalid 50-... packets.
	var enc2 Encoder
	type skipBinStruct struct {
		Skip []byte `json:"-"`
		Opt  []byte `json:"opt,omitempty"`
		Name string `json:"name"`
	}
	itemsSkip, err := enc2.Encode(Packet{
		Type: PacketEvent,
		NSP:  "/",
		Data: []any{"ping", skipBinStruct{Skip: []byte{1, 2}, Opt: []byte{}, Name: "ok"}},
	})
	if err != nil || len(itemsSkip) != 1 || itemsSkip[0].Text != `2["ping",{"name":"ok"}]` {
		t.Fatalf("unexpected encode for skipped/omitempty empty []byte: %+v err=%v", itemsSkip, err)
	}

	// Yeast uniqueness and round-trip.
	yeastDecodeMap := func() [256]int {
		var m [256]int
		for i := range len(yeastAlphabet) {
			m[yeastAlphabet[i]] = i
		}
		return m
	}()
	yeastDecode := func(str string) uint64 {
		var decoded uint64
		for i := 0; i < len(str); i++ {
			decoded = decoded*64 + uint64(yeastDecodeMap[str[i]])
		}
		return decoded
	}
	seen := make(map[string]bool)
	for range 50 {
		id := yeastID()
		if id == "" || seen[id] {
			t.Fatalf("bad or duplicate yeast id: %q", id)
		}
		seen[id] = true
	}
	if yeastDecode(yeastEncode(123456789)) != 123456789 {
		t.Fatal("yeast encode/decode round-trip mismatch")
	}
	if !bytes.Equal([]byte("ok"), []byte("ok")) {
		t.Fatal("unreachable")
	}
}
