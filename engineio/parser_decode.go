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
// Accepts standard (+/) and URL-safe (-_) base64 and rejects malformed or excess '=' padding.
func DecodePacketText(raw string) (Packet, error) {
	if len(raw) == 0 {
		return ErrorPacket(), ErrInvalidPacket
	}
	if raw[0] == 'b' {
		payload := raw[1:]
		if payload == "" {
			return Packet{Type: PacketMessage, Data: []byte{}, IsBinary: true}, nil
		}
		decoded, ok := decodeBase64StrictOrURL(payload)
		if !ok {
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

func decodeBase64StrictOrURL(payload string) ([]byte, bool) {
	if payload == "" {
		return []byte{}, true
	}
	// Reject '=' anywhere except as trailing padding of length 1 or 2 on a multiple-of-4 string.
	firstPad := strings.IndexByte(payload, '=')
	if firstPad >= 0 {
		padLen := len(payload) - firstPad
		if padLen > 2 || len(payload)%4 != 0 {
			return nil, false
		}
		for i := firstPad; i < len(payload); i++ {
			if payload[i] != '=' {
				return nil, false
			}
		}
	}

	hasURLChars := strings.ContainsAny(payload, "-_")
	hasStdChars := strings.ContainsAny(payload, "+/")
	if hasURLChars && hasStdChars {
		return nil, false
	}

	trimmed := strings.TrimRight(payload, "=")
	var enc *base64.Encoding
	if hasURLChars {
		if firstPad >= 0 {
			enc = base64.URLEncoding.Strict()
		} else {
			enc = base64.RawURLEncoding.Strict()
		}
	} else {
		if firstPad >= 0 {
			enc = base64.StdEncoding.Strict()
		} else {
			enc = base64.RawStdEncoding.Strict()
		}
	}
	decoded, err := enc.DecodeString(payload)
	if err != nil {
		// Retry without padding if unpadded string happened to contain no '='.
		if firstPad < 0 && !strings.HasSuffix(payload, "=") {
			if hasURLChars {
				decoded, err = base64.RawURLEncoding.Strict().DecodeString(trimmed)
			} else {
				decoded, err = base64.RawStdEncoding.Strict().DecodeString(trimmed)
			}
		}
		if err != nil {
			return nil, false
		}
	}
	return decoded, true
}
