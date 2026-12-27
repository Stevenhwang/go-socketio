package engineio

import "bytes"

// Direct translation of socket.io/packages/engine.io-parser/lib/index.ts.

// EncodePayload concatenates Engine.IO v4 packets into a single HTTP long-polling
// payload delimited by ASCII RS (0x1e), always base64-encoding binary packets with 'b'
// (matching official index.ts:13-31).
func EncodePayload(packets []Packet) (string, error) {
	if len(packets) == 0 {
		return "", nil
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

// DecodePayload splits and decodes an Engine.IO v4 HTTP long-polling payload delimited
// by 0x1e (matching official index.ts:33-47). If a segment fails to decode, the decoded
// packets up to and including ErrorPacket() are returned alongside ErrInvalidPacket.
func DecodePayload(payload string) ([]Packet, error) {
	if payload == "" {
		return []Packet{ErrorPacket()}, ErrInvalidPacket
	}
	parts := bytes.Split([]byte(payload), []byte{Separator})
	packets := make([]Packet, 0, len(parts))
	for _, part := range parts {
		pkt, err := DecodePacketText(string(part))
		packets = append(packets, pkt)
		if err != nil {
			return packets, err
		}
	}
	return packets, nil
}
