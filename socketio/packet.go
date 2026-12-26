package socketio

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

// PacketType identifies a Socket.IO v5 wire packet type (0..6).
type PacketType byte

const (
	PacketConnect      PacketType = 0
	PacketDisconnect   PacketType = 1
	PacketEvent        PacketType = 2
	PacketAck          PacketType = 3
	PacketConnectError PacketType = 4
	PacketBinaryEvent  PacketType = 5
	PacketBinaryAck    PacketType = 6
)

// Default protocol payload limits matching socket.io-parser.
const (
	DefaultMaxAttachments     = 10
	DefaultMaxPayloadElements = 100
	DefaultMaxBinaryDepth     = 100
)

// ParserConfig configures Socket.IO v5 packet decoding limits.
type ParserConfig struct {
	MaxAttachments     int
	MaxPayloadElements int
	MaxBinaryDepth     int
}

// DefaultParserConfig returns a ParserConfig populated with the default Socket.IO v5 limits.
func DefaultParserConfig() ParserConfig {
	return ParserConfig{}.withDefaults()
}

func (c ParserConfig) withDefaults() ParserConfig {
	if c.MaxAttachments <= 0 {
		c.MaxAttachments = DefaultMaxAttachments
	}
	if c.MaxPayloadElements <= 0 {
		c.MaxPayloadElements = DefaultMaxPayloadElements
	}
	if c.MaxBinaryDepth <= 0 {
		c.MaxBinaryDepth = DefaultMaxBinaryDepth
	}
	return c
}

var parserReservedEvents = map[string]struct{}{
	"connect":        {},
	"connect_error":  {},
	"disconnect":     {},
	"disconnecting":  {},
	"newListener":    {},
	"removeListener": {},
}

// IsReservedEvent reports whether name is a Socket.IO reserved event name for client packets.
func IsReservedEvent(name string) bool {
	_, ok := parserReservedEvents[name]
	return ok
}

// IsReservedServerSideEvent reports whether name is reserved for ServerSideEmit
// (includes "connection" and "new_namespace" in addition to standard reserved events).
func IsReservedServerSideEvent(name string) bool {
	if IsReservedEvent(name) {
		return true
	}
	return name == "connection" || name == "new_namespace"
}

// Packet represents a decoded Socket.IO v5 control or non-binary packet.
type Packet struct {
	Type        PacketType
	Namespace   string
	HasAckID    bool
	AckID       int
	Attachments int
	Data        json.RawMessage
}

// EncodedPacket is a pre-encoded Socket.IO v5 packet ready to be wrapped in an
// Engine.IO '4' message packet followed by any binary attachment frames.
type EncodedPacket struct {
	Header   string
	Binaries [][]byte
}

// NormalizeNamespace converts "" to "/" and prepends "/" when omitted.
func NormalizeNamespace(nsp string) string {
	if nsp == "" {
		return "/"
	}
	if !strings.HasPrefix(nsp, "/") {
		return "/" + nsp
	}
	return nsp
}

// EncodePacket encodes a Socket.IO v5 packet header string according to:
//
//	<packet type>[<# of binary attachments>-][<namespace>,][<acknowledgment id>][JSON-stringified payload]
func EncodePacket(pkt Packet) (string, error) {
	if pkt.Type > PacketBinaryAck {
		return "", ErrInvalidPacket
	}
	nsp := NormalizeNamespace(pkt.Namespace)
	if strings.Contains(nsp, ",") {
		return "", ErrInvalidPacket
	}

	var buf bytes.Buffer
	buf.WriteByte(byte('0' + pkt.Type))

	if pkt.Type == PacketBinaryEvent || pkt.Type == PacketBinaryAck {
		if pkt.Attachments < 1 {
			return "", ErrInvalidPacket
		}
		buf.WriteString(strconv.Itoa(pkt.Attachments))
		buf.WriteByte('-')
	}

	if nsp != "/" {
		buf.WriteString(nsp)
		buf.WriteByte(',')
	}

	if pkt.HasAckID {
		if pkt.AckID < 0 {
			return "", ErrInvalidPacket
		}
		buf.WriteString(strconv.Itoa(pkt.AckID))
	}

	trimmed := bytes.TrimSpace(pkt.Data)
	if len(trimmed) > 0 {
		// Only CONNECT and DISCONNECT treat JSON null as an omitted payload;
		// official socket.io-parser encodes null for EVENT/ACK/CONNECT_ERROR as "null".
		if !bytes.Equal(trimmed, []byte("null")) || (pkt.Type != PacketConnect && pkt.Type != PacketDisconnect) {
			buf.Write(trimmed)
		}
	}

	return buf.String(), nil
}

// DecodePacket parses and validates a Socket.IO v5 packet wire string.
// Custom namespaces are accepted both with and without a trailing comma on decode.
func DecodePacket(raw string, cfg ParserConfig) (Packet, error) {
	cfg = cfg.withDefaults()
	if len(raw) == 0 {
		return Packet{}, ErrInvalidPacket
	}

	ptByte := raw[0]
	if ptByte < '0' || ptByte > '6' {
		return Packet{}, ErrInvalidPacket
	}
	pkt := Packet{
		Type:      PacketType(ptByte - '0'),
		Namespace: "/",
	}

	i := 1
	// Binary attachment count for BINARY_EVENT (5) and BINARY_ACK (6).
	if pkt.Type == PacketBinaryEvent || pkt.Type == PacketBinaryAck {
		start := i
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
		if i == start || i >= len(raw) || raw[i] != '-' {
			return Packet{}, ErrInvalidPacket
		}
		n, err := strconv.Atoi(raw[start:i])
		if err != nil || n < 1 {
			return Packet{}, ErrInvalidPacket
		}
		if n > cfg.MaxAttachments {
			return Packet{}, ErrTooManyAttachments
		}
		pkt.Attachments = n
		i++ // skip '-'
	}

	// Namespace: starts with '/', delimited by ',' or end of string.
	if i < len(raw) && raw[i] == '/' {
		start := i
		for i < len(raw) && raw[i] != ',' {
			i++
		}
		nsp := raw[start:i]
		if nsp == "" || nsp == "/" {
			pkt.Namespace = "/"
		} else {
			pkt.Namespace = nsp
		}
		if i < len(raw) && raw[i] == ',' {
			i++
		}
	}

	// Optional acknowledgment ID (non-negative integer, including 0).
	if i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
		start := i
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
		ackID, err := strconv.Atoi(raw[start:i])
		if err != nil || ackID < 0 {
			return Packet{}, ErrInvalidPacket
		}
		pkt.HasAckID = true
		pkt.AckID = ackID
	}

	// Optional JSON payload.
	var payloadBytes []byte
	if i < len(raw) {
		payloadBytes = bytes.TrimSpace([]byte(raw[i:]))
		if len(payloadBytes) == 0 {
			// Trailing whitespace with no payload: official socket.io-parser's tryParse(" ")
			// returns undefined, which is valid for CONNECT and DISCONNECT.
			if pkt.Type != PacketConnect && pkt.Type != PacketDisconnect {
				return Packet{}, ErrInvalidPayload
			}
		} else if !json.Valid(payloadBytes) {
			return Packet{}, ErrInvalidPayload
		} else {
			pkt.Data = payloadBytes
		}
	}

	if err := validatePacketPayload(pkt, cfg); err != nil {
		return Packet{}, err
	}
	return pkt, nil
}

func validatePacketPayload(pkt Packet, cfg ParserConfig) error {
	switch pkt.Type {
	case PacketConnect:
		if len(pkt.Data) == 0 {
			return nil
		}
		// Must be a JSON object {...}, not null/array/string/primitive.
		if pkt.Data[0] != '{' {
			return ErrInvalidPayload
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(pkt.Data, &obj); err != nil || obj == nil {
			return ErrInvalidPayload
		}
		return nil

	case PacketDisconnect:
		if len(pkt.Data) != 0 {
			return ErrInvalidPayload
		}
		return nil

	case PacketConnectError:
		if len(pkt.Data) == 0 {
			return ErrInvalidPayload
		}
		if pkt.Data[0] == '{' {
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(pkt.Data, &obj); err != nil || obj == nil {
				return ErrInvalidPayload
			}
			return nil
		}
		if pkt.Data[0] == '"' {
			var s string
			if err := json.Unmarshal(pkt.Data, &s); err != nil {
				return ErrInvalidPayload
			}
			return nil
		}
		return ErrInvalidPayload

	case PacketEvent, PacketBinaryEvent:
		elems, ok := decodeJSONArray(pkt.Data, cfg.MaxPayloadElements)
		if !ok || len(elems) < 1 {
			return ErrInvalidPayload
		}
		// First element must be a non-reserved string or a JSON number (reject null/booleans/objects/arrays,
		// matching official socket.io-parser/lib/index.ts:327-333).
		first := bytes.TrimSpace(elems[0])
		if len(first) == 0 {
			return ErrInvalidPayload
		}
		if first[0] == '"' {
			var evName string
			if err := json.Unmarshal(first, &evName); err != nil || IsReservedEvent(evName) {
				return ErrInvalidPayload
			}
		} else {
			if _, ok := parseJSONEventNumber(first); !ok {
				return ErrInvalidPayload
			}
		}
		if pkt.Type == PacketBinaryEvent && !hasValidPlaceholders(pkt.Data, pkt.Attachments, cfg.MaxBinaryDepth) {
			return ErrInvalidPayload
		}
		return nil

	case PacketAck, PacketBinaryAck:
		_, ok := decodeJSONArray(pkt.Data, cfg.MaxPayloadElements)
		if !ok {
			return ErrInvalidPayload
		}
		if pkt.Type == PacketBinaryAck && !hasValidPlaceholders(pkt.Data, pkt.Attachments, cfg.MaxBinaryDepth) {
			return ErrInvalidPayload
		}
		return nil

	default:
		return ErrInvalidPacket
	}
}

func decodeJSONArray(data []byte, maxElements int) ([]json.RawMessage, bool) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, false
	}
	var elems []json.RawMessage
	if err := json.Unmarshal(trimmed, &elems); err != nil || elems == nil {
		return nil, false
	}
	if len(elems) > maxElements {
		return nil, false
	}
	return elems, true
}

func hasValidPlaceholders(data json.RawMessage, attachments, maxDepth int) bool {
	var decoded any
	if err := unmarshalPreserveNumbers(data, &decoded); err != nil {
		return false
	}
	count := 0
	if !scanPlaceholders(decoded, attachments, 0, maxDepth, &count) {
		return false
	}
	// Match official socket.io-parser/lib/binary.ts:73-106: all present placeholders must be valid,
	// while zero placeholders with unused attachments are permitted.
	return true
}

func scanPlaceholders(v any, attachments, depth, maxDepth int, count *int) bool {
	if depth > maxDepth {
		return false
	}
	switch val := v.(type) {
	case map[string]any:
		if ph, ok := val["_placeholder"].(bool); ok && ph {
			numVal, exists := val["num"]
			if !exists {
				return false
			}
			switch n := numVal.(type) {
			case json.Number:
				idx, ok := parseExactNonNegInt(n)
				if !ok || idx >= attachments {
					return false
				}
			case float64:
				if n != float64(int(n)) || int(n) < 0 || int(n) >= attachments {
					return false
				}
			default:
				return false
			}
			*count++
			return true
		}
		for _, elem := range val {
			if !scanPlaceholders(elem, attachments, depth+1, maxDepth, count) {
				return false
			}
		}
		return true
	case []any:
		for _, elem := range val {
			if !scanPlaceholders(elem, attachments, depth+1, maxDepth, count) {
				return false
			}
		}
		return true
	default:
		return true
	}
}
