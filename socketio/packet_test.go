package socketio

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestEncodeDecodeControlAndEventPackets(t *testing.T) {
	cases := []struct {
		name string
		pkt  Packet
		want string
	}{
		{
			name: "connect main no payload",
			pkt:  Packet{Type: PacketConnect, Namespace: "/"},
			want: "0",
		},
		{
			name: "connect main with sid",
			pkt:  Packet{Type: PacketConnect, Namespace: "/", Data: json.RawMessage(`{"sid":"abc"}`)},
			want: `0{"sid":"abc"}`,
		},
		{
			name: "connect custom nsp with sid",
			pkt:  Packet{Type: PacketConnect, Namespace: "/admin", Data: json.RawMessage(`{"sid":"xyz"}`)},
			want: `0/admin,{"sid":"xyz"}`,
		},
		{
			name: "connect_error unknown nsp",
			pkt:  Packet{Type: PacketConnectError, Namespace: "/random", Data: json.RawMessage(`{"message":"Invalid namespace"}`)},
			want: `4/random,{"message":"Invalid namespace"}`,
		},
		{
			name: "disconnect main",
			pkt:  Packet{Type: PacketDisconnect, Namespace: "/"},
			want: "1",
		},
		{
			name: "disconnect custom nsp",
			pkt:  Packet{Type: PacketDisconnect, Namespace: "/admin"},
			want: "1/admin,",
		},
		{
			name: "event main no ack",
			pkt:  Packet{Type: PacketEvent, Namespace: "/", Data: json.RawMessage(`["foo"]`)},
			want: `2["foo"]`,
		},
		{
			name: "event main ack id 0",
			pkt:  Packet{Type: PacketEvent, Namespace: "/", HasAckID: true, AckID: 0, Data: json.RawMessage(`["foo"]`)},
			want: `20["foo"]`,
		},
		{
			name: "event custom nsp with ack id 12",
			pkt:  Packet{Type: PacketEvent, Namespace: "/admin", HasAckID: true, AckID: 12, Data: json.RawMessage(`["bar",1]`)},
			want: `2/admin,12["bar",1]`,
		},
		{
			name: "ack empty array id 0",
			pkt:  Packet{Type: PacketAck, Namespace: "/", HasAckID: true, AckID: 0, Data: json.RawMessage(`[]`)},
			want: `30[]`,
		},
		{
			name: "ack custom nsp id 13",
			pkt:  Packet{Type: PacketAck, Namespace: "/admin", HasAckID: true, AckID: 13, Data: json.RawMessage(`["bar"]`)},
			want: `3/admin,13["bar"]`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := EncodePacket(tc.pkt)
			if err != nil {
				t.Fatalf("EncodePacket err=%v", err)
			}
			if enc != tc.want {
				t.Fatalf("EncodePacket = %q, want %q", enc, tc.want)
			}
			dec, err := DecodePacket(enc, ParserConfig{})
			if err != nil {
				t.Fatalf("DecodePacket(%q) err=%v", enc, err)
			}
			if !reflect.DeepEqual(dec, tc.pkt) {
				t.Fatalf("DecodePacket(%q) = %+v, want %+v", enc, dec, tc.pkt)
			}
		})
	}
}

func TestDecodeNamespaceWithAndWithoutTrailingComma(t *testing.T) {
	// Per v5-test-suite: 0/custom, 0/custom, 1/custom, 1/custom, must all decode cleanly
	cases := []struct {
		wire string
		typ  PacketType
		nsp  string
	}{
		{"0", PacketConnect, "/"},
		{"0/", PacketConnect, "/"},
		{"0/custom", PacketConnect, "/custom"},
		{"0/custom,", PacketConnect, "/custom"},
		{`0/custom,{"token":"abc"}`, PacketConnect, "/custom"},
		{"1", PacketDisconnect, "/"},
		{"1/custom", PacketDisconnect, "/custom"},
		{"1/custom,", PacketDisconnect, "/custom"},
		{`2/room/42,["msg"]`, PacketEvent, "/room/42"},
		{"0/room/42", PacketConnect, "/room/42"},
		{"1/room/42", PacketDisconnect, "/room/42"},
	}
	for _, tc := range cases {
		pkt, err := DecodePacket(tc.wire, ParserConfig{})
		if err != nil {
			t.Fatalf("DecodePacket(%q) unexpected error: %v", tc.wire, err)
		}
		if pkt.Type != tc.typ || pkt.Namespace != tc.nsp {
			t.Fatalf("DecodePacket(%q) = (type=%d, nsp=%q), want (%d, %q)", tc.wire, pkt.Type, pkt.Namespace, tc.typ, tc.nsp)
		}
	}
	// Payload-bearing EVENT without comma after namespace is invalid per v5 spec
	if _, err := DecodePacket(`2/room/42["msg"]`, ParserConfig{}); err == nil {
		t.Fatalf("expected error for payload-bearing packet without namespace comma")
	}
}

func TestDecodeRejectsMalformedPackets(t *testing.T) {
	bad := []string{
		"",
		"4abc",                                   // invalid packet type
		`9["foo"]`,                               // out-of-range type
		`0/admin,"invalid"`,                      // CONNECT payload must be object
		`0[]`,                                    // CONNECT payload must be object, not array
		`0null`,                                  // CONNECT payload must be object, not null
		`1/admin,{}`,                             // DISCONNECT must have no payload
		`2["connect"]`,                           // reserved event name
		`2["disconnect"]`,                        // reserved event name
		`2["connect_error"]`,                     // reserved event name
		`2["disconnecting"]`,                     // reserved event name
		`2["newListener"]`,                       // reserved event name
		`2["removeListener"]`,                    // reserved event name
		`2[]`,                                    // EVENT array cannot be empty
		`2{}`,                                    // EVENT payload must be array
		`2null`,                                  // EVENT payload cannot be null
		`2[null]`,                                // event name cannot be null
		`2[true]`,                                // event name cannot be boolean
		`2[false]`,                               // event name cannot be boolean
		`2[{}]`,                                  // event name cannot be object
		`2[[]]`,                                  // event name cannot be array
		`42abc["message",1]`,                     // invalid non-numeric ack id
		`2/`,                                     // missing payload
		`2/admin,"not-an-array"`,                 // EVENT payload must be array
		`3{}`,                                    // ACK payload must be array
		`3null`,                                  // ACK payload cannot be null
		`4`,                                      // CONNECT_ERROR needs payload
		`4[1,2]`,                                 // CONNECT_ERROR must be object or string
		`52-["x",{"_placeholder":true,"num":2}]`, // placeholder index out of range
		`52-["x",{"_placeholder":true}]`,         // placeholder missing num
		`50-["x"]`,                               // 0 attachments illegal
		`5-["x"]`,                                // empty attachment count
		`511-["x"]`,                              // > default maxAttachments (10)
		`2["a","b","c"]`,                         // exceeds maxPayloadElements=2 when configured below
	}

	cfg := ParserConfig{MaxPayloadElements: 2}
	for _, raw := range bad {
		if _, err := DecodePacket(raw, cfg); err == nil {
			t.Fatalf("DecodePacket(%q) succeeded, expected error", raw)
		}
	}

	// Verify specific error classes & official zero-placeholder binary packet acceptance
	if _, err := DecodePacket(`512-["x",{"_placeholder":true,"num":0}]`, ParserConfig{}); !errors.Is(err, ErrTooManyAttachments) {
		t.Fatalf("expected ErrTooManyAttachments, got %v", err)
	}
	if _, err := DecodePacket(`52-["x"]`, ParserConfig{}); err != nil {
		t.Fatalf("expected zero-placeholder BINARY_EVENT to match official socket.io-parser, got %v", err)
	}
	if _, err := EncodeEventPacket("/", false, 0, "connect", []any{}, ParserConfig{}); !errors.Is(err, ErrReservedEvent) {
		t.Fatalf("expected ErrReservedEvent, got %v", err)
	}
	if strings.Contains("0/admin,", ",") {
		// namespace containing comma must fail encode
		if _, err := EncodePacket(Packet{Type: PacketConnect, Namespace: "/a,b"}); err == nil {
			t.Fatalf("expected error encoding namespace containing comma")
		}
	}
}

func TestNumericEventNameValidationAndJSNormalization(t *testing.T) {
	// Non-string, non-number first elements must be rejected for EVENT (including null).
	// Note: ACK payloads such as 3[null] ARE valid arrays per Socket.IO v5 spec.
	for _, bad := range []string{`2[null]`, `2[true]`, `2[false]`, `2[{}]`, `2[[]]`} {
		if _, err := DecodePacket(bad, ParserConfig{}); !errors.Is(err, ErrInvalidPayload) {
			t.Fatalf("DecodePacket(%q) err=%v, want ErrInvalidPayload", bad, err)
		}
	}
	if _, err := DecodePacket(`30[null]`, ParserConfig{}); err != nil {
		t.Fatalf("DecodePacket(\"30[null]\") err=%v, want valid ACK array", err)
	}

	// Numeric event names must normalize identically to JS Number::toString(10).
	cases := []struct {
		raw  string
		want string
	}{
		{`2[0]`, "0"},
		{`2[-0]`, "0"},
		{`2[1]`, "1"},
		{`2[1.0]`, "1"},
		{`2[1.5]`, "1.5"},
		{`2[-1.5]`, "-1.5"},
		{`2[42]`, "42"},
		{`2[1e3,"arg"]`, "1000"},
		{`2[1e-6]`, "0.000001"},
		{`2[1e-7]`, "1e-7"},
		{`2[1e20]`, "100000000000000000000"},
		{`2[1e21]`, "1e+21"},
		{`2[-1e21]`, "-1e+21"},
		{`2["1000"]`, "1000"},
	}
	for _, tc := range cases {
		pkt, err := DecodePacket(tc.raw, ParserConfig{})
		if err != nil {
			t.Fatalf("DecodePacket(%q) unexpected err: %v", tc.raw, err)
		}
		got, _, ok := extractEventName(pkt.Data)
		if !ok || got != tc.want {
			t.Fatalf("extractEventName(%q) = (%q, %v), want (%q, true)", tc.raw, got, ok, tc.want)
		}
	}
}

func TestBatch5P3ProtocolEdgeCases(t *testing.T) {
	// 1. Trailing whitespace on empty-payload CONNECT / DISCONNECT accepted (matching socket.io-parser).
	if pkt, err := DecodePacket("1 ", ParserConfig{}); err != nil || pkt.Type != PacketDisconnect || len(pkt.Data) != 0 {
		t.Fatalf("DecodePacket(\"1 \") = (%+v, %v), want empty DISCONNECT", pkt, err)
	}
	if pkt, err := DecodePacket("0/admin,   ", ParserConfig{}); err != nil || pkt.Type != PacketConnect || pkt.Namespace != "/admin" || len(pkt.Data) != 0 {
		t.Fatalf("DecodePacket(\"0/admin,   \") = (%+v, %v), want empty CONNECT /admin", pkt, err)
	}
	if _, err := DecodePacket("2   ", ParserConfig{}); err == nil {
		t.Fatalf("DecodePacket(\"2   \") must fail")
	}

	// 2. Binary placeholder with float-form integer num: 1.0 accepted on decode & reconstruct.
	encHdr := `51-["bin",{"_placeholder":true,"num":0.0}]`
	pkt, err := DecodePacket(encHdr, ParserConfig{})
	if err != nil || pkt.Type != PacketBinaryEvent {
		t.Fatalf("DecodePacket(num: 0.0) = (%+v, %v), want valid PacketBinaryEvent", pkt, err)
	}
	args, err := ReconstructPacketArgs(pkt.Data, [][]byte{{7, 8}}, 10)
	if err != nil || len(args) != 2 || !bytes.Equal(args[1].([]byte), []byte{7, 8}) {
		t.Fatalf("ReconstructPacketArgs(num: 0.0) = (%#v, %v)", args, err)
	}

	// 3. BuildConnectErrorPayload handles typed-nil *ConnectError without emitting "null".
	var nilCE *ConnectError
	raw, err := BuildConnectErrorPayload(nilCE)
	if err != nil || string(raw) == "null" || !bytes.Contains(raw, []byte(`"message"`)) {
		t.Fatalf("BuildConnectErrorPayload(typed-nil) = (%q, %v), want JSON object with message", string(raw), err)
	}

	// 4. EncodePacket preserves literal "null" for EVENT/ACK/CONNECT_ERROR, omitting only for CONNECT/DISCONNECT.
	if got, err := EncodePacket(Packet{Type: PacketEvent, Data: json.RawMessage("null")}); err != nil || got != "2null" {
		t.Fatalf("EncodePacket(EVENT, null) = (%q, %v), want \"2null\"", got, err)
	}
	if got, err := EncodePacket(Packet{Type: PacketAck, HasAckID: true, AckID: 1, Data: json.RawMessage("null")}); err != nil || got != "31null" {
		t.Fatalf("EncodePacket(ACK, null) = (%q, %v), want \"31null\"", got, err)
	}
	if got, err := EncodePacket(Packet{Type: PacketConnectError, Data: json.RawMessage("null")}); err != nil || got != "4null" {
		t.Fatalf("EncodePacket(CONNECT_ERROR, null) = (%q, %v), want \"4null\"", got, err)
	}
	if got, err := EncodePacket(Packet{Type: PacketConnect, Data: json.RawMessage("null")}); err != nil || got != "0" {
		t.Fatalf("EncodePacket(CONNECT, null) = (%q, %v), want \"0\"", got, err)
	}
}
