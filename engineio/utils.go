package engineio

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// Protocol is the Engine.IO protocol version implemented by this package (v4).
// Reference: socket.io/packages/engine.io-parser/lib/index.ts:199.
const Protocol = 4

// ErrorCode matches official Engine.IO v4 protocol error codes (0..5).
// Reference: socket.io/packages/engine.io/lib/server.ts:665-672.
type ErrorCode int

const (
	ErrCodeUnknownTransport           ErrorCode = 0
	ErrCodeUnknownSID                 ErrorCode = 1
	ErrCodeBadHandshakeMethod         ErrorCode = 2
	ErrCodeBadRequest                 ErrorCode = 3
	ErrCodeForbidden                  ErrorCode = 4
	ErrCodeUnsupportedProtocolVersion ErrorCode = 5
)

// errorMessages matches official Server.errorMessages (engine.io/lib/server.ts:674-681).
var errorMessages = map[ErrorCode]string{
	ErrCodeUnknownTransport:           "Transport unknown",
	ErrCodeUnknownSID:                 "Session ID unknown",
	ErrCodeBadHandshakeMethod:         "Bad handshake method",
	ErrCodeBadRequest:                 "Bad request",
	ErrCodeForbidden:                  "Forbidden",
	ErrCodeUnsupportedProtocolVersion: "Unsupported protocol version",
}

// ErrorMessage returns the canonical Engine.IO v4 error message for code.
func ErrorMessage(code ErrorCode) string {
	return errorMessages[code]
}

// Sentinel errors.
var (
	ErrInvalidPacket = errors.New("engineio: invalid packet")
	ErrClosed        = errors.New("engineio: server closed")
)

var (
	errPayloadTooLarge = errors.New("payload too large")
	errTooManyChunks   = errors.New("too many chunks")
)

// ConnectionError carries the payload of an Engine.IO "connection_error" event
// (matching official engine.io/lib/server.ts:467-512, 823-828, 875-880).
type ConnectionError struct {
	Request *http.Request
	Code    ErrorCode
	Message string
	Context map[string]any
}

func (e *ConnectionError) Error() string {
	if len(e.Context) > 0 {
		return fmt.Sprintf("engineio connection error (code=%d): %s (%v)", e.Code, e.Message, e.Context)
	}
	return fmt.Sprintf("engineio connection error (code=%d): %s", e.Code, e.Message)
}

// abortRequestResponse is the JSON payload returned by abortRequest
// (matching official engine.io/lib/server.ts:1069-1075).
type abortRequestResponse struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
}

// CloseReason describes why an Engine.IO Socket closed (matching official engine.io/lib/socket.ts:439).
type CloseReason string

const (
	CloseReasonTransportClose    CloseReason = "transport close"
	CloseReasonTransportError    CloseReason = "transport error"
	CloseReasonForcedClose       CloseReason = "forced close"
	CloseReasonPingTimeout       CloseReason = "ping timeout"
	CloseReasonParseError        CloseReason = "parse error"
	CloseReasonServerShutdown    CloseReason = "server shutting down"
	CloseReasonForcedServerClose CloseReason = "forced server close"
)

// Message represents an application message received from or sent to a peer.
type Message struct {
	Data     []byte
	IsBinary bool
}

// Text returns the message payload as a string.
func (m Message) Text() string {
	return string(m.Data)
}

// TextMessage constructs a plaintext Message.
func TextMessage(s string) Message {
	return Message{Data: []byte(s), IsBinary: false}
}

// BinaryMessage constructs a binary Message.
func BinaryMessage(b []byte) Message {
	cp := make([]byte, len(b))
	copy(cp, b)
	return Message{Data: cp, IsBinary: true}
}

// SendOptions controls per-message send options (matching official engine.io/lib/socket.ts:12-18).
type SendOptions struct {
	Compress *bool
	OnSent   func(Transport)
}

// objectFromEntries translates socket.io/packages/engine.io/lib/utils/objectFromEntries.ts:
// iterates query values in order so duplicate keys keep the LAST value.
func objectFromEntries(values url.Values) map[string]string {
	out := make(map[string]string, len(values))
	for k, vals := range values {
		if len(vals) > 0 {
			out[k] = vals[len(vals)-1]
		} else {
			out[k] = ""
		}
	}
	return out
}

// validHdrChars mirrors socket.io/packages/engine.io/lib/server.ts:1154-1171:
// tab (0x09) and 0x20..0xFF are valid; 0x00..0x08, 0x0A..0x1F, and 0x7F are invalid.
var validHdrChars = func() [256]bool {
	var tbl [256]bool
	tbl[0x09] = true
	for i := 0x20; i <= 0xFF; i++ {
		if i == 0x7f {
			continue
		}
		tbl[byte(i)] = true
	}
	return tbl
}()

// checkInvalidHeaderChar translates socket.io/packages/engine.io/lib/server.ts:1173-1202.
func checkInvalidHeaderChar(val string) bool {
	if len(val) == 0 {
		return false
	}
	for i := 0; i < len(val); i++ {
		if !validHdrChars[val[i]] {
			return true
		}
	}
	return false
}

// computeProtocolRevision translates socket.io/packages/engine.io/lib/server.ts:186-188.
func computeProtocolRevision(query map[string]string) int {
	if query["EIO"] == "4" {
		return 4
	}
	return 3
}
