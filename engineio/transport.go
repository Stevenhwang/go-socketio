package engineio

import (
	"net/http"
	"sync"
)

// Direct translation of socket.io/packages/engine.io/lib/transport.ts.

// TransportReadyState mirrors official Transport readyState ("open" | "closing" | "closed").
type TransportReadyState string

const (
	TransportReadyOpen    TransportReadyState = "open"
	TransportReadyClosing TransportReadyState = "closing"
	TransportReadyClosed  TransportReadyState = "closed"
)

// Transport is the low-level Engine.IO v4 transport interface (polling or websocket),
// corresponding to official Transport (socket.io/packages/engine.io/lib/transport.ts).
type Transport interface {
	Name() string
	SID() string
	Protocol() int
	IsWritable() bool
	ReadyState() TransportReadyState
	SupportsBinary() bool
	Discard()
	OnRequest(w http.ResponseWriter, r *http.Request)
	Send(packets []Packet)
	Close(fn func())
}

// TransportOptions mirrors official TransportOptions (engine.io/lib/transport.ts:27-33).
type TransportOptions struct {
	MaxHTTPBufferSize        int64
	MaxBufferedChunks        int
	HTTPRequestBodyTimeout   int64 // nanoseconds (time.Duration)
	DisableHTTPCompression   bool
	HTTPCompressionThreshold int
}

// transportBase implements the common state and lifecycle of official Transport (transport.ts:35-208).
type transportBase struct {
	mu             sync.Mutex
	sid            string
	protocol       int
	writable       bool
	readyState     TransportReadyState
	discarded      bool
	supportsBinary bool
	silenced       bool
	closedNotified bool
	errorNotified  bool

	onPacket  func(Packet)
	onDrain   func()
	onReady   func()
	onClose   func()
	onError   func(error)
	onHeaders func(http.Header, *http.Request)
}

func initTransportBase(query map[string]string) transportBase {
	protocol := computeProtocolRevision(query)
	// Official transport.ts:109: this.supportsBinary = !(req._query && req._query.b64);
	// In JS, !undefined and !"" are true; !"1" is false.
	b64Val := query["b64"]
	supportsBinary := b64Val == ""
	return transportBase{
		protocol:       protocol,
		readyState:     TransportReadyOpen,
		supportsBinary: supportsBinary,
	}
}

func (b *transportBase) SID() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sid
}

func (b *transportBase) setSID(sid string) {
	b.mu.Lock()
	b.sid = sid
	b.mu.Unlock()
}

func (b *transportBase) Protocol() int {
	return b.protocol
}

func (b *transportBase) IsWritable() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.writable
}

func (b *transportBase) ReadyState() TransportReadyState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.readyState
}

func (b *transportBase) SupportsBinary() bool {
	return b.supportsBinary
}

func (b *transportBase) Discard() {
	b.mu.Lock()
	b.discarded = true
	b.mu.Unlock()
}

func (b *transportBase) isDiscarded() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.discarded
}

func (b *transportBase) setCallbacks(
	onPacket func(Packet),
	onDrain func(),
	onReady func(),
	onClose func(),
	onError func(error),
	onHeaders func(http.Header, *http.Request),
) {
	b.mu.Lock()
	b.onPacket = onPacket
	b.onDrain = onDrain
	b.onReady = onReady
	b.onClose = onClose
	b.onError = onError
	b.onHeaders = onHeaders
	b.closedNotified = false
	b.errorNotified = false
	b.silenced = false
	b.mu.Unlock()
}

func (b *transportBase) clearCallbacks(silenceErrors bool) {
	b.mu.Lock()
	b.onPacket = nil
	b.onDrain = nil
	b.onReady = nil
	b.onClose = nil
	if silenceErrors {
		// Mirrors official socket.ts:423: silence further transport errors on discarded transport.
		b.onError = func(error) {}
	} else {
		b.onError = nil
	}
	b.silenced = silenceErrors
	b.mu.Unlock()
}

func (b *transportBase) emitPacket(pkt Packet) {
	b.mu.Lock()
	fn := b.onPacket
	b.mu.Unlock()
	if fn != nil {
		fn(pkt)
	}
}

func (b *transportBase) emitDrain() {
	b.mu.Lock()
	fn := b.onDrain
	b.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func (b *transportBase) emitReady() {
	b.mu.Lock()
	fn := b.onReady
	b.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func (b *transportBase) emitError(err error) {
	b.mu.Lock()
	if b.errorNotified {
		b.mu.Unlock()
		return
	}
	b.errorNotified = true
	fn := b.onError
	b.mu.Unlock()
	if fn != nil {
		fn(err)
	}
}

func (b *transportBase) emitHeaders(h http.Header, r *http.Request) {
	b.mu.Lock()
	fn := b.onHeaders
	b.mu.Unlock()
	if fn != nil {
		fn(h, r)
	}
}

// emitClose mirrors official Transport.onClose() (transport.ts:186-189) with once semantics.
// Returns true if this call actually transitioned an open transport to closed and should notify onClose.
// If the transport was already transitioned to closing via Close(fn) (or Discard), the onClose callback
// is not stolen so that Close(fn)'s completion callback determines the close reason (e.g. "forced close").
func (b *transportBase) markClosedAndTakeCallback() (func(), bool) {
	b.mu.Lock()
	wasOpen := b.readyState == TransportReadyOpen
	b.readyState = TransportReadyClosed
	b.writable = false
	if !wasOpen || b.closedNotified {
		b.mu.Unlock()
		return nil, false
	}
	b.closedNotified = true
	fn := b.onClose
	b.mu.Unlock()
	return fn, true
}
