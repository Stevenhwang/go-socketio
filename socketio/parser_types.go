package socketio

// Direct translation of socket.io/packages/socket.io-parser/lib/types.ts.

// PacketType identifies a Socket.IO v5 wire packet type (0..6).
type PacketType int

const (
	PacketConnect      PacketType = 0
	PacketDisconnect   PacketType = 1
	PacketEvent        PacketType = 2
	PacketAck          PacketType = 3
	PacketConnectError PacketType = 4
	PacketBinaryEvent  PacketType = 5
	PacketBinaryAck    PacketType = 6
)

// Packet represents a single Socket.IO v5 protocol packet (matching official types.ts:11-17).
type Packet struct {
	Type        PacketType
	NSP         string
	Data        any
	ID          *int // nil means no ack id; non-nil pointer (even to 0) means ack id is present
	Attachments int
}

// ReservedEvents lists event names forbidden for application usage
// (matching official socket.io-parser/lib/index.ts:22-29).
var ReservedEvents = map[string]struct{}{
	"connect":        {},
	"connect_error":  {},
	"disconnect":     {},
	"disconnecting":  {},
	"newListener":    {},
	"removeListener": {},
}

func isReservedEvent(name string) bool {
	_, ok := ReservedEvents[name]
	return ok
}

// serverReservedEvents matches official Namespace RESERVED_EVENTS (socket.io/lib/namespace.ts:64-66).
var serverReservedEvents = map[string]struct{}{
	"connect":       {},
	"connection":    {},
	"new_namespace": {},
}

func isServerReservedEvent(name string) bool {
	_, ok := serverReservedEvents[name]
	return ok
}
