package engineio

// TransportState represents the lifecycle state of a transport connection.
type TransportState int

const (
	TransportOpen TransportState = iota
	TransportClosing
	TransportClosed
)

// Transport abstracts an Engine.IO v4 underlying connection (HTTP long-polling or WebSocket).
type Transport interface {
	Name() TransportName
	SupportsBinary() bool
	ReadyState() TransportState
	IsWritable() bool
	Send(packets []Packet) error
	Close(discard bool) error
}
