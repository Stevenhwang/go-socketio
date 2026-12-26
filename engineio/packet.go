package engineio

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"strings"
)

// Separator is the ASCII Record Separator (0x1e) used to delimit packets in
// Engine.IO v4 HTTP long-polling payloads.
const Separator byte = 0x1e

// PacketType is the single ASCII digit identifying an Engine.IO v4 packet type.
type PacketType byte

const (
	PacketOpen    PacketType = '0'
	PacketClose   PacketType = '1'
	PacketPing    PacketType = '2'
	PacketPong    PacketType = '3'
	PacketMessage PacketType = '4'
	PacketUpgrade PacketType = '5'
	PacketNoop    PacketType = '6'
)

// Valid reports whether t is a valid wire-level Engine.IO v4 packet type.
func (t PacketType) Valid() bool {
	return t >= PacketOpen && t <= PacketNoop
}

// Packet represents a single Engine.IO v4 protocol packet.
// When IsBinary is true, the packet carries a binary message payload.
type Packet struct {
	Type     PacketType
	Data     []byte
	IsBinary bool
}

// TextPacket constructs a plaintext Engine.IO packet.
func TextPacket(t PacketType, data string) Packet {
	var b []byte
	if data != "" {
		b = []byte(data)
	}
	return Packet{Type: t, Data: b, IsBinary: false}
}

// BinaryPacket constructs a binary Engine.IO message packet.
func BinaryPacket(data []byte) Packet {
	cp := make([]byte, len(data))
	copy(cp, data)
	return Packet{Type: PacketMessage, Data: cp, IsBinary: true}
}

// OpenPayload is the JSON payload sent in the Engine.IO v4 "open" (0) packet.
type OpenPayload struct {
	SID          string   `json:"sid"`
	Upgrades     []string `json:"upgrades"`
	PingInterval int64    `json:"pingInterval"`
	PingTimeout  int64    `json:"pingTimeout"`
	MaxPayload   int64    `json:"maxPayload"`
}

// EncodeOpenPacket encodes an OpenPayload into an Engine.IO open packet,
// guaranteeing that Upgrades marshals as [] instead of null.
func EncodeOpenPacket(p OpenPayload) (Packet, error) {
	if p.Upgrades == nil {
		p.Upgrades = []string{}
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return Packet{}, err
	}
	return Packet{
		Type:     PacketOpen,
		Data:     raw,
		IsBinary: false,
	}, nil
}

// EncodePacket encodes a single Engine.IO v4 packet for transport transmission.
// When pkt.IsBinary is true:
//   - supportsBinary=true returns raw binary bytes (WebSocket binary frame).
//   - supportsBinary=false returns "b<standard-base64>" as a text frame (HTTP
//     long-polling or WebSocket with a non-empty b64 parameter; empty payload encodes as "b").
//
// For plaintext packets, it returns "<type>[<data>]" with isBinary=false.
func EncodePacket(pkt Packet, supportsBinary bool) (text string, binary []byte, isBinary bool, err error) {
	if !pkt.IsBinary {
		if !pkt.Type.Valid() {
			return "", nil, false, ErrInvalidPacket
		}
		if len(pkt.Data) == 0 {
			return string(pkt.Type), nil, false, nil
		}
		return string(pkt.Type) + string(pkt.Data), nil, false, nil
	}

	if pkt.Type != PacketMessage && pkt.Type != 0 {
		return "", nil, false, ErrInvalidPacket
	}
	if supportsBinary {
		cp := make([]byte, len(pkt.Data))
		copy(cp, pkt.Data)
		return "", cp, true, nil
	}
	return "b" + base64.StdEncoding.EncodeToString(pkt.Data), nil, false, nil
}

// DecodePacketBinary decodes a raw binary WebSocket frame into a binary Engine.IO message packet.
func DecodePacketBinary(raw []byte) Packet {
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return Packet{
		Type:     PacketMessage,
		Data:     cp,
		IsBinary: true,
	}
}

// DecodePacketText decodes a single plaintext Engine.IO v4 packet string,
// including base64-encoded binary message packets prefixed with 'b'.
func DecodePacketText(raw string) (Packet, error) {
	if len(raw) == 0 {
		return Packet{}, ErrInvalidPacket
	}
	if raw[0] == 'b' {
		payload := raw[1:]
		// Match official engine.io-parser/lib/decodePacket.ts:20-26: "b" decodes to an empty binary message.
		if payload == "" {
			return Packet{
				Type:     PacketMessage,
				Data:     []byte{},
				IsBinary: true,
			}, nil
		}
		trimmed := strings.TrimRight(payload, "=")
		if len(trimmed) == 0 {
			return Packet{}, ErrInvalidPacket
		}
		decoded, err := base64.RawStdEncoding.DecodeString(trimmed)
		if err != nil {
			return Packet{}, ErrInvalidPacket
		}
		return Packet{
			Type:     PacketMessage,
			Data:     decoded,
			IsBinary: true,
		}, nil
	}
	pt := PacketType(raw[0])
	if !pt.Valid() {
		return Packet{}, ErrInvalidPacket
	}
	var data []byte
	if len(raw) > 1 {
		data = []byte(raw[1:])
	}
	return Packet{
		Type:     pt,
		Data:     data,
		IsBinary: false,
	}, nil
}

// EncodePayload concatenates Engine.IO v4 packets into a single HTTP
// long-polling payload separated by ASCII RS (0x1e). Binary packets are always
// base64-encoded with a leading 'b'.
func EncodePayload(packets []Packet) (string, error) {
	if len(packets) == 0 {
		return "", ErrInvalidPacket
	}
	var buf bytes.Buffer
	for i, pkt := range packets {
		if i > 0 {
			buf.WriteByte(Separator)
		}
		text, _, isBin, err := EncodePacket(pkt, false)
		if err != nil {
			return "", err
		}
		if isBin {
			return "", ErrInvalidPacket
		}
		buf.WriteString(text)
	}
	return buf.String(), nil
}

// DecodePayload parses an Engine.IO v4 HTTP long-polling payload delimited by 0x1e.
// If an invalid packet segment is encountered, all valid packets decoded prior to it are
// returned alongside ErrInvalidPacket so callers can dispatch preceding valid packets first
// (matching official engine.io-parser/lib/index.ts:33-47).
func DecodePayload(payload string) ([]Packet, error) {
	if payload == "" {
		return nil, ErrInvalidPacket
	}
	parts := strings.Split(payload, string(Separator))
	packets := make([]Packet, 0, len(parts))
	for _, part := range parts {
		pkt, err := DecodePacketText(part)
		if err != nil {
			return packets, err
		}
		packets = append(packets, pkt)
	}
	return packets, nil
}
