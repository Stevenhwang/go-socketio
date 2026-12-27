package socketio

import (
	"errors"
	"fmt"
)

var (
	ErrReservedEvent          = errors.New("socketio: reserved event name")
	ErrAckTimeout             = errors.New("socketio: acknowledgement timed out")
	ErrSocketClosed           = errors.New("socketio: socket closed")
	ErrNotConnected           = errors.New("socketio: socket not connected")
	ErrNoAckExpected          = errors.New("socketio: event does not expect an acknowledgement")
	ErrInvalidPacket          = errors.New("socketio: invalid packet")
	ErrInvalidPayload         = errors.New("socketio: invalid payload")
	ErrTooManyAttachments     = errors.New("socketio: too many attachments")
	ErrMaxDepthExceeded       = errors.New("socketio: maximum nesting depth exceeded")
	ErrUnsupported            = errors.New("socketio: operation not supported by adapter")
	ErrParentFetchUnsupported = errors.New("socketio: fetchSockets() is not supported on parent namespaces")
	ErrAdapterInitFailed      = errors.New("socketio: adapter initialization failed")
	ErrClusterTimeout         = errors.New("socketio: cluster request timed out")
)

// ConnectError represents a Socket.IO v5 CONNECT_ERROR packet payload {"message":"...","data":...}.
type ConnectError struct {
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// NewConnectError creates a ConnectError with an optional structured Data field.
func NewConnectError(message string, data any) *ConnectError {
	return &ConnectError{
		Message: message,
		Data:    data,
	}
}

func (e ConnectError) Error() string {
	if e.Data != nil {
		return fmt.Sprintf("socketio connect error: %s (data=%v)", e.Message, e.Data)
	}
	return fmt.Sprintf("socketio connect error: %s", e.Message)
}

// DisconnectReason mirrors the server-side Socket.IO disconnection reasons.
type DisconnectReason string

const (
	ReasonTransportClose         DisconnectReason = "transport close"
	ReasonTransportError         DisconnectReason = "transport error"
	ReasonForcedClose            DisconnectReason = "forced close"
	ReasonPingTimeout            DisconnectReason = "ping timeout"
	ReasonParseError             DisconnectReason = "parse error"
	ReasonServerShutdown         DisconnectReason = "server shutting down"
	ReasonForcedServerClose      DisconnectReason = "forced server close"
	ReasonClientNamespaceDisconn DisconnectReason = "client namespace disconnect"
	ReasonServerNamespaceDisconn DisconnectReason = "server namespace disconnect"
)
