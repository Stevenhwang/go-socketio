package engineio

import (
	"errors"
	"fmt"
	"net/http"
)

// ProtocolVersion is the Engine.IO protocol version implemented by this package (v4).
const ProtocolVersion = 4

// ErrorCode matches the Engine.IO v4 protocol error codes (0..5).
type ErrorCode int

const (
	ErrCodeUnknownTransport           ErrorCode = 0
	ErrCodeUnknownSID                 ErrorCode = 1
	ErrCodeBadHandshakeMethod         ErrorCode = 2
	ErrCodeBadRequest                 ErrorCode = 3
	ErrCodeForbidden                  ErrorCode = 4
	ErrCodeUnsupportedProtocolVersion ErrorCode = 5
)

var defaultErrorMessages = map[ErrorCode]string{
	ErrCodeUnknownTransport:           "Transport unknown",
	ErrCodeUnknownSID:                 "Session ID unknown",
	ErrCodeBadHandshakeMethod:         "Bad handshake method",
	ErrCodeBadRequest:                 "Bad request",
	ErrCodeForbidden:                  "Forbidden",
	ErrCodeUnsupportedProtocolVersion: "Unsupported protocol version",
}

// ProtocolError represents a protocol-level handshake or request error
// serialized as JSON {"code":n,"message":"..."} on HTTP polling requests.
type ProtocolError struct {
	Code    ErrorCode      `json:"code"`
	Message string         `json:"message"`
	Status  int            `json:"-"`
	Context map[string]any `json:"context,omitempty"`
}

// NewProtocolError constructs a ProtocolError with the appropriate HTTP status.
func NewProtocolError(code ErrorCode, message string) *ProtocolError {
	if message == "" {
		message = defaultErrorMessages[code]
	}
	status := http.StatusBadRequest
	if code == ErrCodeForbidden {
		status = http.StatusForbidden
	}
	return &ProtocolError{
		Code:    code,
		Message: message,
		Status:  status,
	}
}

// NewProtocolErrorWithContext constructs a ProtocolError carrying structured context metadata.
func NewProtocolErrorWithContext(code ErrorCode, message string, ctx map[string]any) *ProtocolError {
	pe := NewProtocolError(code, message)
	pe.Context = ctx
	return pe
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("engineio error %d: %s", e.Code, e.Message)
}

var (
	ErrClosed             = errors.New("engineio: socket closed")
	ErrInvalidPacket      = errors.New("engineio: invalid packet")
	ErrPayloadTooLarge    = errors.New("engineio: payload too large")
	ErrTooManyChunks      = errors.New("engineio: too many chunks")
	ErrTransportClosed    = errors.New("engineio: transport closed")
	ErrUpgradeTimeout     = errors.New("engineio: upgrade timed out")
	ErrDuplicateSID       = errors.New("engineio: duplicate session id")
	ErrHTTPRequestTimeout = errors.New("engineio: http request timeout")
	ErrInvalidContent     = errors.New("engineio: invalid content type")
)
