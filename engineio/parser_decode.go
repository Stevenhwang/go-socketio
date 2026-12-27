package engineio

import (
	"encoding/base64"
	"strings"
)

// Direct translation of socket.io/packages/engine.io-parser/lib/decodePacket.ts.

// DecodePacketBinary decodes a raw binary WebSocket frame into a binary message packet
// (matching official decodePacket.ts:13-18).
func DecodePacketBinary(raw []byte) Packet {
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return Packet{Type: PacketMessage, Data: cp, IsBinary: true}
}

// DecodePacketText decodes a plaintext Engine.IO v4 packet string, including base64
// binary packets prefixed with 'b' (matching official decodePacket.ts:19-37).
func DecodePacketText(raw string) (Packet, error) {
	if len(raw) == 0 {
		return ErrorPacket(), ErrInvalidPacket
	}
	if raw[0] == 'b' {
		payload := raw[1:]
		if payload == "" {
			return Packet{Type: PacketMessage, Data: []byte{}, IsBinary: true}, nil
		}
		trimmed := strings.TrimRight(payload, "=")
		if len(trimmed) == 0 {
			return ErrorPacket(), ErrInvalidPacket
		}
		decoded, err := base64.RawStdEncoding.DecodeString(trimmed)
		if err != nil {
			return ErrorPacket(), ErrInvalidPacket
		}
		return Packet{Type: PacketMessage, Data: decoded, IsBinary: true}, nil
	}
	pt := PacketType(raw[0])
	if !pt.Valid() {
		return ErrorPacket(), ErrInvalidPacket
	}
	var data []byte
	if len(raw) > 1 {
		data = []byte(raw[1:])
	}
	return Packet{Type: pt, Data: data, IsBinary: false}, nil
}
