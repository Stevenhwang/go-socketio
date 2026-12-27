package engineio

import (
	"encoding/base64"
	"encoding/json"
)

// Direct translation of socket.io/packages/engine.io-parser/lib/encodePacket.ts.

// EncodeOpenPacket encodes an OpenPayload into an Engine.IO v4 "open" (0) packet.
func EncodeOpenPacket(p OpenPayload) (Packet, error) {
	if p.Upgrades == nil {
		p.Upgrades = []string{}
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return Packet{}, err
	}
	return Packet{Type: PacketOpen, Data: raw, IsBinary: false}, nil
}

// EncodePacket encodes a single Engine.IO v4 packet (matching official encodePacket.ts:3-15).
//   - Binary packet (IsBinary == true): raw bytes when supportsBinary == true,
//     otherwise "b" + base64 (empty slice encodes as "b").
//   - Text packet (IsBinary == false): "<type>[<data>]".
func EncodePacket(pkt Packet, supportsBinary bool) (text string, binary []byte, isBinary bool, err error) {
	if pkt.IsBinary {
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
	if !pkt.Type.Valid() {
		return "", nil, false, ErrInvalidPacket
	}
	if len(pkt.Data) == 0 {
		return string(rune(pkt.Type)), nil, false, nil
	}
	return string(rune(pkt.Type)) + string(pkt.Data), nil, false, nil
}
