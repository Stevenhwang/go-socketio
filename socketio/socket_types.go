package socketio

import (
	"errors"
	"net/http"
	"net/url"
)

// Direct translation of socket.io/packages/socket.io/lib/socket-types.ts.

// DisconnectReason matches official DisconnectReason (socket-types.ts:8-19).
type DisconnectReason string

const (
	// Engine.IO close reasons.
	ReasonTransportError DisconnectReason = "transport error"
	ReasonTransportClose DisconnectReason = "transport close"
	ReasonForcedClose    DisconnectReason = "forced close"
	ReasonPingTimeout    DisconnectReason = "ping timeout"
	ReasonParseError     DisconnectReason = "parse error"
	// Socket.IO disconnect reasons.
	ReasonServerShutdown            DisconnectReason = "server shutting down"
	ReasonForcedServerClose         DisconnectReason = "forced server close"
	ReasonClientNamespaceDisconnect DisconnectReason = "client namespace disconnect"
	ReasonServerNamespaceDisconnect DisconnectReason = "server namespace disconnect"
)

// recoverableDisconnectReasons mirrors socket.ts:39-46.
var recoverableDisconnectReasons = map[DisconnectReason]struct{}{
	ReasonTransportError:    {},
	ReasonTransportClose:    {},
	ReasonForcedClose:       {},
	ReasonPingTimeout:       {},
	ReasonServerShutdown:    {},
	ReasonForcedServerClose: {},
}

// Handshake mirrors official Handshake (socket-types.ts:56-100).
type Handshake struct {
	Headers     http.Header       `json:"headers"`
	Time        string            `json:"time"`
	Address     string            `json:"address"`
	XDomain     bool              `json:"xdomain"`
	Secure      bool              `json:"secure"`
	Issued      int64             `json:"issued"`
	URL         string            `json:"url"`
	Query       map[string]string `json:"query"`
	QueryValues url.Values        `json:"queryValues,omitempty"`
	Auth        map[string]any    `json:"auth"`
}

// ConnectError matches official ExtendedError (namespace.ts:25-27).
type ConnectError struct {
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func (e ConnectError) Error() string {
	return e.Message
}

// Sentinel errors.
var (
	ErrReservedEvent          = errors.New("socketio: reserved event name")
	ErrAckTimeout             = errors.New("socketio: operation has timed out")
	ErrVolatileDropped        = errors.New("socketio: volatile packet dropped: transport not writable")
	ErrUnsupported            = errors.New("socketio: operation not supported by adapter")
	ErrParentFetchUnsupported = errors.New("socketio: fetchSockets() is not supported on parent namespaces")
	ErrClosed                 = errors.New("socketio: server closed")
)
