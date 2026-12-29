package engineio

// Direct translation of socket.io/packages/engine.io-parser/lib/commons.ts
// and protocol constant from socket.io/packages/engine.io-parser/lib/index.ts:199.

// PacketType identifies an Engine.IO v4 wire packet type ('0'..'6'), or -1 for PacketError.
type PacketType int8

const (
	PacketOpen    PacketType = '0'
	PacketClose   PacketType = '1'
	PacketPing    PacketType = '2'
	PacketPong    PacketType = '3'
	PacketMessage PacketType = '4'
	PacketUpgrade PacketType = '5'
	PacketNoop    PacketType = '6'
	PacketError   PacketType = -1 // distinct from Go zero value Packet{}; mirrors official ERROR_PACKET.type === "error"
)

// Separator is the ASCII Record Separator (0x1e) used to delimit HTTP long-polling payloads.
// Reference: socket.io/packages/engine.io-parser/lib/index.ts:11.
const Separator byte = 0x1e

// Valid reports whether t is a valid Engine.IO v4 wire packet type ('0'..'6').
func (t PacketType) Valid() bool {
	return t >= PacketOpen && t <= PacketNoop
}

// Packet represents a single Engine.IO v4 packet (matching official commons.ts:33-41).
type Packet struct {
	Type     PacketType
	Data     []byte
	IsBinary bool
	Compress *bool // nil defaults to false in ShouldCompress; Socket.Send/SendText/SendBinary default to true
}

// ShouldCompress reports whether HTTP polling compression is enabled for this packet
// (matching official polling.ts:243-245: packet.options && packet.options.compress).
func (p Packet) ShouldCompress() bool {
	return p.Compress != nil && *p.Compress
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

// OpenPayload is the JSON payload sent in an Engine.IO v4 "open" (0) packet.
// Reference: socket.io/packages/engine.io/lib/socket.ts:135-141.
type OpenPayload struct {
	SID          string   `json:"sid"`
	Upgrades     []string `json:"upgrades"`
	PingInterval int64    `json:"pingInterval"`
	PingTimeout  int64    `json:"pingTimeout"`
	MaxPayload   int64    `json:"maxPayload"`
}

// ErrorPacket returns ERROR_PACKET matching official commons.ts:15.
func ErrorPacket() Packet {
	return Packet{Type: PacketError, Data: []byte("parser error")}
}
