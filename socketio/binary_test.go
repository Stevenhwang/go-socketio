package socketio

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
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

type ptrCustomMarshaler struct {
	Raw string
}

func (p *ptrCustomMarshaler) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]any{"custom": "ptr:" + p.Raw})
}

func (p *ptrCustomMarshaler) MarshalText() ([]byte, error) {
	return []byte("text:" + p.Raw), nil
}

type valueCustomInt int

func (v valueCustomInt) MarshalJSON() ([]byte, error) {
	return []byte("99"), nil
}

func TestBinaryStructPointerMarshalerPreserved(t *testing.T) {
	// 1. Direct pointer with pointer-receiver MarshalJSON must preserve custom marshaling (matching json.Marshal).
	in := &ptrCustomMarshaler{Raw: "abc"}
	stdBytes, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("stdlib json.Marshal failed: %v", err)
	}
	enc, err := EncodeEventPacket("/", false, 0, "ev", []any{in}, ParserConfig{})
	if err != nil || len(enc.Binaries) != 0 {
		t.Fatalf("EncodeEventPacket(ptrCustomMarshaler) = (%+v, %v), want non-binary", enc, err)
	}
	wantHeader := `2["ev",` + string(stdBytes) + `]`
	if enc.Header != wantHeader {
		t.Fatalf("pointer MarshalJSON header = %q, want %q", enc.Header, wantHeader)
	}

	// 2. Pointer field implementing (*T).MarshalJSON inside a struct that ALSO carries []byte must keep custom JSON.
	type Outer struct {
		Blob []byte              `json:"blob"`
		Item *ptrCustomMarshaler `json:"item"`
	}
	out := Outer{Blob: []byte{1, 2, 3}, Item: &ptrCustomMarshaler{Raw: "xyz"}}
	enc2, err := EncodeEventPacket("/", false, 0, "outer", []any{out}, ParserConfig{})
	if err != nil || len(enc2.Binaries) != 1 {
		t.Fatalf("EncodeEventPacket(Outer) = (%+v, %v), want 1 binary", enc2, err)
	}
	wantStd, _ := json.Marshal(map[string]any{"custom": "ptr:xyz"})
	wantHeader2 := `51-["outer",{"blob":{"_placeholder":true,"num":0},"item":` + string(wantStd) + `}]`
	if enc2.Header != wantHeader2 {
		t.Fatalf("nested pointer MarshalJSON header = %q, want %q", enc2.Header, wantHeader2)
	}

	// 3. Typed nil pointer to custom marshaler must serialize as null without panicking.
	var nilPtr *ptrCustomMarshaler
	encNil, err := EncodeEventPacket("/", false, 0, "ev", []any{nilPtr}, ParserConfig{})
	if err != nil || encNil.Header != `2["ev",null]` {
		t.Fatalf("nil pointer marshaler header = (%q, %v), want `2[\"ev\",null]`", encNil.Header, err)
	}
}

func TestBinaryStructStringTagMatchesStdlibJSON(t *testing.T) {
	ptrStr := "ptrval"
	type payload struct {
		Blob   []byte         `json:"blob"`
		Text   string         `json:"text,string"`
		Esc    string         `json:"esc,string"`
		Count  int            `json:"count,string"`
		Flag   bool           `json:"flag,string"`
		PStr   *string        `json:"pstr,string"`
		PStrN  *string        `json:"pstrN,string"`
		BinStr []byte         `json:"binStr,string"`
		Custom valueCustomInt `json:"custom,string"`
	}

	in := payload{
		Blob:   []byte{0xDE, 0xAD},
		Text:   "hello",
		Esc:    `a"b`,
		Count:  42,
		Flag:   true,
		PStr:   &ptrStr,
		PStrN:  nil,
		BinStr: []byte{1, 2},
		Custom: 1,
	}

	enc, err := EncodeEventPacket("/", false, 0, "msg", []any{in}, ParserConfig{})
	if err != nil {
		t.Fatalf("EncodeEventPacket failed: %v", err)
	}
	if len(enc.Binaries) != 1 || !bytes.Equal(enc.Binaries[0], []byte{0xDE, 0xAD}) {
		t.Fatalf("expected Blob extracted as 1 binary attachment, got %#v", enc.Binaries)
	}
	pkt, err := DecodePacket(enc.Header, ParserConfig{})
	if err != nil || pkt.Type != PacketBinaryEvent {
		t.Fatalf("DecodePacket(%q) = (%+v, %v)", enc.Header, pkt, err)
	}
	var elems []json.RawMessage
	if err := json.Unmarshal(pkt.Data, &elems); err != nil || len(elems) != 2 {
		t.Fatalf("unmarshal elems from %q failed: %v", pkt.Data, err)
	}

	// Compare every non-blob field against standard encoding/json.Marshal!
	expectedStdlib := struct {
		Text   string         `json:"text,string"`
		Esc    string         `json:"esc,string"`
		Count  int            `json:"count,string"`
		Flag   bool           `json:"flag,string"`
		PStr   *string        `json:"pstr,string"`
		PStrN  *string        `json:"pstrN,string"`
		BinStr []byte         `json:"binStr,string"`
		Custom valueCustomInt `json:"custom,string"`
	}{
		Text:   in.Text,
		Esc:    in.Esc,
		Count:  in.Count,
		Flag:   in.Flag,
		PStr:   in.PStr,
		PStrN:  in.PStrN,
		BinStr: in.BinStr,
		Custom: in.Custom,
	}
	stdRaw, err := json.Marshal(expectedStdlib)
	if err != nil {
		t.Fatalf("stdlib json.Marshal failed: %v", err)
	}
	var wantMap, gotMap map[string]json.RawMessage
	if err := json.Unmarshal(stdRaw, &wantMap); err != nil {
		t.Fatalf("unmarshal stdlib map: %v", err)
	}
	if err := json.Unmarshal(elems[1], &gotMap); err != nil {
		t.Fatalf("unmarshal encoded struct %q: %v", string(elems[1]), err)
	}
	for k, wantVal := range wantMap {
		gotVal, ok := gotMap[k]
		if !ok || string(gotVal) != string(wantVal) {
			t.Fatalf("field %q with ,string tag = %s, want stdlib %s (full=%s)", k, string(gotVal), string(wantVal), string(elems[1]))
		}
	}
}

type ptrReceiverBinStruct struct {
	Blob []byte `json:"blob"`
	Name string `json:"name"`
}

func (p *ptrReceiverBinStruct) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]any{"custom": "ptr:" + p.Name})
}

type ptrReceiverTextBinStruct struct {
	Blob []byte `json:"blob"`
	Name string `json:"name"`
}

func (p *ptrReceiverTextBinStruct) MarshalText() ([]byte, error) {
	return []byte("text:" + p.Name), nil
}

func TestPointerReceiverMarshalerValueVsAddressableMatchingStdlib(t *testing.T) {
	// 1. Non-pointer value T{Blob: []byte{1,2,3}} where ONLY (*T).MarshalJSON() exists:
	//    Go encoding/json does NOT call (*T).MarshalJSON on a non-addressable value T,
	//    so fields are marshaled normally -> Blob MUST be extracted as a binary attachment!
	valT := ptrReceiverBinStruct{Blob: []byte{1, 2, 3}, Name: "x"}
	encVal, err := EncodeEventPacket("/", false, 0, "ev", []any{valT}, ParserConfig{})
	if err != nil {
		t.Fatalf("EncodeEventPacket(val T) failed: %v", err)
	}
	if len(encVal.Binaries) != 1 || !bytes.Equal(encVal.Binaries[0], []byte{1, 2, 3}) {
		t.Fatalf("val T must extract Blob as binary attachment, got header=%q binaries=%#v", encVal.Header, encVal.Binaries)
	}
	wantValHdr := `51-["ev",{"blob":{"_placeholder":true,"num":0},"name":"x"}]`
	if encVal.Header != wantValHdr {
		t.Fatalf("val T header = %q, want %q", encVal.Header, wantValHdr)
	}

	// 2. Pointer &T{Blob: []byte{1,2,3}} -> Go encoding/json DOES call (*T).MarshalJSON()!
	ptrT := &ptrReceiverBinStruct{Blob: []byte{1, 2, 3}, Name: "x"}
	encPtr, err := EncodeEventPacket("/", false, 0, "ev", []any{ptrT}, ParserConfig{})
	if err != nil || len(encPtr.Binaries) != 0 || encPtr.Header != `2["ev",{"custom":"ptr:x"}]` {
		t.Fatalf("&T = (%q, bins=%#v, err=%v), want non-binary custom JSON", encPtr.Header, encPtr.Binaries, err)
	}

	// 3. Non-pointer value TextT vs pointer &TextT where ONLY (*TextT).MarshalText() exists.
	valText := ptrReceiverTextBinStruct{Blob: []byte{4, 5}, Name: "y"}
	encTextVal, err := EncodeEventPacket("/", false, 0, "ev", []any{valText}, ParserConfig{})
	if err != nil || len(encTextVal.Binaries) != 1 || !bytes.Equal(encTextVal.Binaries[0], []byte{4, 5}) {
		t.Fatalf("val TextT = (%q, bins=%#v, err=%v), want binary attachment", encTextVal.Header, encTextVal.Binaries, err)
	}
	ptrText := &ptrReceiverTextBinStruct{Blob: []byte{4, 5}, Name: "y"}
	encTextPtr, err := EncodeEventPacket("/", false, 0, "ev", []any{ptrText}, ParserConfig{})
	if err != nil || len(encTextPtr.Binaries) != 0 || encTextPtr.Header != `2["ev","text:y"]` {
		t.Fatalf("&TextT = (%q, bins=%#v, err=%v), want `2[\"ev\",\"text:y\"]`", encTextPtr.Header, encTextPtr.Binaries, err)
	}

	// 4. Non-pointer Outer{Inner: T{...}} vs pointer &Outer{Inner: T{...}} (Outer also has its own []byte).
	type OuterWithBlob struct {
		Own   []byte               `json:"own"`
		Inner ptrReceiverBinStruct `json:"inner"`
	}
	outerVal := OuterWithBlob{Own: []byte{9}, Inner: valT}
	encOuterVal, err := EncodeEventPacket("/", false, 0, "ev", []any{outerVal}, ParserConfig{})
	if err != nil || len(encOuterVal.Binaries) != 2 {
		t.Fatalf("val OuterWithBlob = (%q, bins=%#v, err=%v), want 2 binaries (own + inner.blob)", encOuterVal.Header, encOuterVal.Binaries, err)
	}

	outerPtr := &OuterWithBlob{Own: []byte{9}, Inner: valT}
	encOuterPtr, err := EncodeEventPacket("/", false, 0, "ev", []any{outerPtr}, ParserConfig{})
	if err != nil || len(encOuterPtr.Binaries) != 1 || !bytes.Equal(encOuterPtr.Binaries[0], []byte{9}) {
		t.Fatalf("&OuterWithBlob = (%q, bins=%#v, err=%v), want 1 binary (own only)", encOuterPtr.Header, encOuterPtr.Binaries, err)
	}
	wantOuterPtrHdr := `51-["ev",{"inner":{"custom":"ptr:x"},"own":{"_placeholder":true,"num":0}}]`
	if encOuterPtr.Header != wantOuterPtrHdr {
		t.Fatalf("&OuterWithBlob header = %q, want %q", encOuterPtr.Header, wantOuterPtrHdr)
	}

	// 5. Slice []T{valT}: slice elements ARE addressable in encoding/json -> calls (*T).MarshalJSON()!
	encSlice, err := EncodeEventPacket("/", false, 0, "ev", []any{[]ptrReceiverBinStruct{valT}}, ParserConfig{})
	if err != nil || len(encSlice.Binaries) != 0 || encSlice.Header != `2["ev",[{"custom":"ptr:x"}]]` {
		t.Fatalf("[]T{v} = (%q, bins=%#v, err=%v), want `2[\"ev\",[{\"custom\":\"ptr:x\"}]]`", encSlice.Header, encSlice.Binaries, err)
	}

	// 6. Map map[string]T{"k": valT}: map values are NOT addressable in encoding/json -> extracts Blob as binary!
	encMap, err := EncodeEventPacket("/", false, 0, "ev", []any{map[string]ptrReceiverBinStruct{"k": valT}}, ParserConfig{})
	if err != nil || len(encMap.Binaries) != 1 || !bytes.Equal(encMap.Binaries[0], []byte{1, 2, 3}) {
		t.Fatalf("map[string]T = (%q, bins=%#v, err=%v), want 1 binary", encMap.Header, encMap.Binaries, err)
	}
	wantMapHdr := `51-["ev",{"k":{"blob":{"_placeholder":true,"num":0},"name":"x"}}]`
	if encMap.Header != wantMapHdr {
		t.Fatalf("map[string]T header = %q, want %q", encMap.Header, wantMapHdr)
	}
}

type textMapKey struct {
	K string
}

func (k textMapKey) MarshalText() ([]byte, error) {
	return []byte("tk:" + k.K), nil
}

type ptrTextMapKey struct {
	K string
}

func (k *ptrTextMapKey) MarshalText() ([]byte, error) {
	return []byte("ptk:" + k.K), nil
}

type strKeyWithTextMarshaler string

func (s strKeyWithTextMarshaler) MarshalText() ([]byte, error) {
	return []byte("should-not-use:" + string(s)), nil
}

type intKeyWithTextMarshaler int

func (i intKeyWithTextMarshaler) MarshalText() ([]byte, error) {
	return []byte(fmt.Sprintf("im:%d", i)), nil
}

type errTextMapKey struct{}

func (errTextMapKey) MarshalText() ([]byte, error) {
	return nil, errors.New("key marshal failed")
}

func TestBinaryExtractionNonStringMapKeys(t *testing.T) {
	// 1. map[int][]byte — sorted lexicographically by stringified key ("-5" < "10" < "2"), matching encoding/json.
	encIntMap, err := EncodeEventPacket("/", false, 0, "ev", []any{
		map[int][]byte{2: {2}, 10: {1}, -5: {3}},
	}, ParserConfig{})
	if err != nil {
		t.Fatalf("map[int][]byte encode failed: %v", err)
	}
	wantIntHdr := `53-["ev",{"-5":{"_placeholder":true,"num":0},"10":{"_placeholder":true,"num":1},"2":{"_placeholder":true,"num":2}}]`
	if encIntMap.Header != wantIntHdr {
		t.Fatalf("map[int][]byte header = %q, want %q", encIntMap.Header, wantIntHdr)
	}
	if len(encIntMap.Binaries) != 3 ||
		!bytes.Equal(encIntMap.Binaries[0], []byte{3}) ||
		!bytes.Equal(encIntMap.Binaries[1], []byte{1}) ||
		!bytes.Equal(encIntMap.Binaries[2], []byte{2}) {
		t.Fatalf("map[int][]byte binaries = %#v, want [{3} {1} {2}]", encIntMap.Binaries)
	}
	// Round-trip reconstruction into map[string]any{"-5": {3}, "10": {1}, "2": {2}}.
	pkt, err := DecodePacket(encIntMap.Header, ParserConfig{})
	if err != nil {
		t.Fatalf("DecodePacket failed: %v", err)
	}
	decoded, err := ReconstructPacketArgs(pkt.Data, encIntMap.Binaries, 0)
	if err != nil {
		t.Fatalf("ReconstructPacketArgs failed: %v", err)
	}
	gotMap := decoded[1].(map[string]any)
	if !bytes.Equal(gotMap["-5"].([]byte), []byte{3}) ||
		!bytes.Equal(gotMap["10"].([]byte), []byte{1}) ||
		!bytes.Equal(gotMap["2"].([]byte), []byte{2}) {
		t.Fatalf("reconstructed map[int][]byte = %#v", gotMap)
	}

	// 2. Custom unsigned int key & custom string key.
	type customU64 uint64
	type customStr string
	encCustomKeys, err := EncodeEventPacket("/", false, 0, "ev", []any{
		map[customU64][]byte{10: {1}, 2: {2}},
		map[customStr][]byte{"b": {4}, "a": {3}},
	}, ParserConfig{})
	if err != nil {
		t.Fatalf("custom key maps encode failed: %v", err)
	}
	wantCustomHdr := `54-["ev",{"10":{"_placeholder":true,"num":0},"2":{"_placeholder":true,"num":1}},{"a":{"_placeholder":true,"num":2},"b":{"_placeholder":true,"num":3}}]`
	if encCustomKeys.Header != wantCustomHdr {
		t.Fatalf("custom key maps header = %q, want %q", encCustomKeys.Header, wantCustomHdr)
	}

	// 3. TextMarshaler value key & pointer key (including nil pointer key -> "").
	encTM, err := EncodeEventPacket("/", false, 0, "ev", []any{
		map[textMapKey][]byte{{K: "b"}: {2}, {K: "a"}: {1}},
		map[*ptrTextMapKey][]byte{nil: {9}, {K: "a"}: {8}},
	}, ParserConfig{})
	if err != nil {
		t.Fatalf("TextMarshaler key maps encode failed: %v", err)
	}
	wantTMHdr := `54-["ev",{"tk:a":{"_placeholder":true,"num":0},"tk:b":{"_placeholder":true,"num":1}},{"":{"_placeholder":true,"num":2},"ptk:a":{"_placeholder":true,"num":3}}]`
	if encTM.Header != wantTMHdr {
		t.Fatalf("TextMarshaler key maps header = %q, want %q", encTM.Header, wantTMHdr)
	}

	// 4. Precedence matching encoding/json's resolveKeyName:
	//    - string kind wins over TextMarshaler
	//    - TextMarshaler wins over integer kind
	encPrec, err := EncodeEventPacket("/", false, 0, "ev", []any{
		map[strKeyWithTextMarshaler][]byte{"x": {1}},
		map[intKeyWithTextMarshaler][]byte{7: {2}},
	}, ParserConfig{})
	if err != nil {
		t.Fatalf("key precedence maps encode failed: %v", err)
	}
	wantPrecHdr := `52-["ev",{"x":{"_placeholder":true,"num":0}},{"im:7":{"_placeholder":true,"num":1}}]`
	if encPrec.Header != wantPrecHdr {
		t.Fatalf("key precedence header = %q, want %q", encPrec.Header, wantPrecHdr)
	}

	// 5. Non-string-key map nested inside a struct (valueContainsBinary must detect & extract).
	type structWithIntKeyMap struct {
		ID    int            `json:"id"`
		Blobs map[int][]byte `json:"blobs"`
	}
	encStruct, err := EncodeEventPacket("/", false, 0, "ev", []any{
		structWithIntKeyMap{ID: 42, Blobs: map[int][]byte{1: {5, 6}}},
	}, ParserConfig{})
	if err != nil {
		t.Fatalf("struct with map[int][]byte failed: %v", err)
	}
	wantStructHdr := `51-["ev",{"blobs":{"1":{"_placeholder":true,"num":0}},"id":42}]`
	if encStruct.Header != wantStructHdr || len(encStruct.Binaries) != 1 || !bytes.Equal(encStruct.Binaries[0], []byte{5, 6}) {
		t.Fatalf("struct with map[int][]byte = (%q, bins=%#v), want (%q, [{5 6}])", encStruct.Header, encStruct.Binaries, wantStructHdr)
	}

	// 6. Struct with non-binary map[int]string / nil map[int][]byte stays plain EVENT (2["ev",...]).
	type structNoBinIntMap struct {
		Names map[int]string `json:"names"`
		Empty map[int][]byte `json:"empty"`
	}
	encNoBin, err := EncodeEventPacket("/", false, 0, "ev", []any{
		structNoBinIntMap{Names: map[int]string{1: "one"}, Empty: nil},
	}, ParserConfig{})
	if err != nil || len(encNoBin.Binaries) != 0 || encNoBin.Header != `2["ev",{"names":{"1":"one"},"empty":null}]` {
		t.Fatalf("structNoBinIntMap = (%q, bins=%#v, err=%v)", encNoBin.Header, encNoBin.Binaries, err)
	}

	// 7. Non-addressable struct value inside map[int]T with pointer-receiver MarshalJSON -> extracts binary like stdlib.
	valT := ptrReceiverBinStruct{Blob: []byte{7, 8}, Name: "z"}
	encMapValT, err := EncodeEventPacket("/", false, 0, "ev", []any{
		map[int]ptrReceiverBinStruct{1: valT},
	}, ParserConfig{})
	if err != nil || len(encMapValT.Binaries) != 1 || !bytes.Equal(encMapValT.Binaries[0], []byte{7, 8}) {
		t.Fatalf("map[int]ptrReceiverBinStruct = (%q, bins=%#v, err=%v)", encMapValT.Header, encMapValT.Binaries, err)
	}
	wantMapValTHdr := `51-["ev",{"1":{"blob":{"_placeholder":true,"num":0},"name":"z"}}]`
	if encMapValT.Header != wantMapValTHdr {
		t.Fatalf("map[int]ptrReceiverBinStruct header = %q, want %q", encMapValT.Header, wantMapValTHdr)
	}

	// 8. TextMarshaler key error is propagated.
	if _, err := EncodeEventPacket("/", false, 0, "ev", []any{
		map[errTextMapKey][]byte{{}: {1}},
	}, ParserConfig{}); err == nil {
		t.Fatalf("expected error from failing TextMarshaler key, got nil")
	}

	// 9. Unsupported map key type (map[bool][]byte) returns error matching encoding/json.
	if _, err := EncodeEventPacket("/", false, 0, "ev", []any{
		map[bool][]byte{true: {1}},
	}, ParserConfig{}); err == nil {
		t.Fatalf("expected error for map[bool][]byte, got nil")
	}

	// 10. Cyclic map[int]any does not stack overflow and returns ErrMaxDepthExceeded.
	cyclic := map[int]any{}
	cyclic[1] = cyclic
	if _, err := EncodeEventPacket("/", false, 0, "ev", []any{cyclic}, ParserConfig{}); !errors.Is(err, ErrMaxDepthExceeded) {
		t.Fatalf("cyclic map[int]any err = %v, want ErrMaxDepthExceeded", err)
	}
}

func TestBatch4BinaryArrayShadowingAndStringOption(t *testing.T) {
	// 1. Fixed-size array [2][]byte extracts binary attachments.
	encArr, err := EncodeEventPacket("/", false, 0, "ev", []any{[2][]byte{{1, 2}, {3, 4}}}, ParserConfig{})
	if err != nil || len(encArr.Binaries) != 2 {
		t.Fatalf("[2][]byte = (%q, bins=%#v, err=%v), want 2 binaries", encArr.Header, encArr.Binaries, err)
	}
	wantArr := `52-["ev",[{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]]`
	if encArr.Header != wantArr {
		t.Fatalf("[2][]byte header = %q, want %q", encArr.Header, wantArr)
	}

	// 2. Embedded struct field shadowing: outer Derived.Data []byte shadows Base.Data string.
	type baseShadow struct {
		Data string `json:"data"`
	}
	type derivedShadow struct {
		Data []byte `json:"data"`
		baseShadow
	}
	encShadow, err := EncodeEventPacket("/", false, 0, "ev", []any{
		derivedShadow{Data: []byte{9, 8, 7}, baseShadow: baseShadow{Data: "base"}},
	}, ParserConfig{})
	if err != nil || len(encShadow.Binaries) != 1 || !bytes.Equal(encShadow.Binaries[0], []byte{9, 8, 7}) {
		t.Fatalf("shadowed struct = (%q, bins=%#v, err=%v), want Derived.Data extracted", encShadow.Header, encShadow.Binaries, err)
	}
	wantShadow := `51-["ev",{"data":{"_placeholder":true,"num":0}}]`
	if encShadow.Header != wantShadow {
		t.Fatalf("shadowed struct header = %q, want %q", encShadow.Header, wantShadow)
	}

	// 3. json:",string" on non-scalar map field is ignored (matching Go encoding/json).
	type strOptStruct struct {
		Bin []byte         `json:"bin"`
		M   map[string]int `json:"m,string"`
	}
	encStrOpt, err := EncodeEventPacket("/", false, 0, "ev", []any{
		strOptStruct{Bin: []byte{1}, M: map[string]int{"a": 1}},
	}, ParserConfig{})
	if err != nil || len(encStrOpt.Binaries) != 1 {
		t.Fatalf("strOptStruct = (%q, bins=%#v, err=%v)", encStrOpt.Header, encStrOpt.Binaries, err)
	}
	wantStrOpt := `51-["ev",{"bin":{"_placeholder":true,"num":0},"m":{"a":1}}]`
	if encStrOpt.Header != wantStrOpt {
		t.Fatalf("strOptStruct header = %q, want %q", encStrOpt.Header, wantStrOpt)
	}
}
