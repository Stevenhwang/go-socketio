package socketio

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Stevenhwang/go-socketio/internal/idgen"
)

// NewInstanceToken returns a short URL-safe random token for disambiguating
// standalone emitter offset sequences across multiple processes/instances.
func NewInstanceToken() string {
	id := idgen.NewID()
	if len(id) > 6 {
		return id[:6]
	}
	return id
}

type emitterOffsetGen struct {
	mu     sync.Mutex
	instID string
	seq    atomic.Uint64
	yeast  Yeast
}

func newEmitterOffsetGen() *emitterOffsetGen {
	return &emitterOffsetGen{
		instID: NewInstanceToken(),
	}
}

func (g *emitterOffsetGen) Next() string {
	g.mu.Lock()
	off := g.yeast.Next()
	g.mu.Unlock()
	return off + "-" + g.instID + "-" + formatEmitterBase36(g.seq.Add(1))
}

func formatEmitterBase36(n uint64) string {
	if n == 0 {
		return "0"
	}
	const digits = "0123456789abcdefghijklmnopqrstuvwxyz"
	var buf [16]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = digits[n%36]
		n /= 36
	}
	return string(buf[i:])
}

// ClusterEmitter is a transport-agnostic standalone emitter that publishes cluster messages
// via any EmitterPublisher without requiring a running Socket.IO Server instance.
type ClusterEmitter struct {
	pub   EmitterPublisher
	nsp   string
	cfg   ParserConfig
	offMu *emitterOffsetGen
}

// NewClusterEmitter creates a standalone ClusterEmitter targeting namespace "/" (or cfg's namespace).
func NewClusterEmitter(pub EmitterPublisher) *ClusterEmitter {
	return &ClusterEmitter{
		pub:   pub,
		nsp:   "/",
		cfg:   DefaultParserConfig(),
		offMu: newEmitterOffsetGen(),
	}
}

// Of returns a new standalone ClusterEmitter targeting the specified namespace.
func (e *ClusterEmitter) Of(nsp string) *ClusterEmitter {
	offMu := e.offMu
	if offMu == nil {
		offMu = newEmitterOffsetGen()
	}
	return &ClusterEmitter{
		pub:   e.pub,
		nsp:   NormalizeNamespace(nsp),
		cfg:   e.cfg,
		offMu: offMu,
	}
}

// Namespace returns the normalized namespace this emitter targets.
func (e *ClusterEmitter) Namespace() string { return e.nsp }

// Emit broadcasts an event to all connected sockets in this namespace across the cluster.
func (e *ClusterEmitter) Emit(ctx context.Context, event string, args ...any) error {
	return e.newOperator().Emit(ctx, event, args...)
}

// To returns an immutable EmitterOperator targeting the specified rooms.
func (e *ClusterEmitter) To(rooms ...string) *EmitterOperator {
	return e.newOperator().To(rooms...)
}

// In is an alias for To.
func (e *ClusterEmitter) In(rooms ...string) *EmitterOperator {
	return e.To(rooms...)
}

// Except returns an immutable EmitterOperator excluding the specified rooms.
func (e *ClusterEmitter) Except(rooms ...string) *EmitterOperator {
	return e.newOperator().Except(rooms...)
}

// Volatile returns an immutable EmitterOperator with volatile delivery enabled.
func (e *ClusterEmitter) Volatile() *EmitterOperator {
	return e.newOperator().Volatile()
}

// Compress returns an immutable EmitterOperator with explicit HTTP polling compression setting.
func (e *ClusterEmitter) Compress(compress bool) *EmitterOperator {
	return e.newOperator().Compress(compress)
}

// SocketsJoin makes matching sockets across the cluster join rooms.
func (e *ClusterEmitter) SocketsJoin(ctx context.Context, rooms ...string) error {
	return e.newOperator().SocketsJoin(ctx, rooms...)
}

// SocketsLeave makes matching sockets across the cluster leave rooms.
func (e *ClusterEmitter) SocketsLeave(ctx context.Context, rooms ...string) error {
	return e.newOperator().SocketsLeave(ctx, rooms...)
}

// DisconnectSockets disconnects matching sockets across the cluster.
func (e *ClusterEmitter) DisconnectSockets(ctx context.Context, closeTransport bool) error {
	return e.newOperator().DisconnectSockets(ctx, closeTransport)
}

// ServerSideEmit sends a server-side event to ALL Socket.IO servers in the cluster
// (acknowledgements are not supported from a standalone emitter).
func (e *ClusterEmitter) ServerSideEmit(ctx context.Context, event string, args ...any) error {
	return e.newOperator().ServerSideEmit(ctx, event, args...)
}

func (e *ClusterEmitter) newOperator() *EmitterOperator {
	offMu := e.offMu
	if offMu == nil {
		offMu = &emitterOffsetGen{}
	}
	return &EmitterOperator{
		pub:   e.pub,
		nsp:   e.nsp,
		cfg:   e.cfg,
		offMu: offMu,
	}
}

// EmitterOperator builds immutable room-targeted operations for a standalone ClusterEmitter.
type EmitterOperator struct {
	pub    EmitterPublisher
	nsp    string
	cfg    ParserConfig
	offMu  *emitterOffsetGen
	rooms  []string
	except []string
	flags  BroadcastFlags
}

func (op *EmitterOperator) clone() *EmitterOperator {
	var comp *bool
	if op.flags.Compress != nil {
		v := *op.flags.Compress
		comp = &v
	}
	return &EmitterOperator{
		pub:    op.pub,
		nsp:    op.nsp,
		cfg:    op.cfg,
		offMu:  op.offMu,
		rooms:  append([]string(nil), op.rooms...),
		except: append([]string(nil), op.except...),
		flags: BroadcastFlags{
			Volatile: op.flags.Volatile,
			Compress: comp,
			Local:    op.flags.Local,
			Timeout:  op.flags.Timeout,
		},
	}
}

// To targets one or more rooms.
func (op *EmitterOperator) To(rooms ...string) *EmitterOperator {
	cp := op.clone()
	cp.rooms = append(cp.rooms, rooms...)
	return cp
}

// In is an alias for To.
func (op *EmitterOperator) In(rooms ...string) *EmitterOperator {
	return op.To(rooms...)
}

// Except excludes sockets in the specified rooms.
func (op *EmitterOperator) Except(rooms ...string) *EmitterOperator {
	cp := op.clone()
	cp.except = append(cp.except, rooms...)
	return cp
}

// Volatile enables volatile delivery for subsequent emits.
func (op *EmitterOperator) Volatile() *EmitterOperator {
	cp := op.clone()
	cp.flags.Volatile = true
	return cp
}

// Compress sets the HTTP polling compression flag for subsequent emits.
func (op *EmitterOperator) Compress(compress bool) *EmitterOperator {
	cp := op.clone()
	v := compress
	cp.flags.Compress = &v
	return cp
}

// Timeout sets a timeout flag for subsequent operations.
func (op *EmitterOperator) Timeout(d time.Duration) *EmitterOperator {
	cp := op.clone()
	cp.flags.Timeout = d
	return cp
}

func (op *EmitterOperator) wireOpts() *ClusterWireBroadcastOptions {
	return ToWireBroadcastOptions(BroadcastOptions{
		Rooms:  op.rooms,
		Except: op.except,
		Flags:  op.flags,
	})
}

// Emit publishes an event packet to matching sockets across the cluster.
func (op *EmitterOperator) Emit(ctx context.Context, event string, args ...any) error {
	if IsReservedEvent(event) {
		return ErrReservedEvent
	}
	if op.pub == nil {
		return ErrUnsupported
	}
	enc, err := EncodeEventPacket(op.nsp, false, 0, event, args, op.cfg)
	if err != nil {
		return err
	}
	var offset string
	if op.offMu != nil && !op.flags.Volatile {
		offset = op.offMu.Next()
	}
	_, err = op.pub.Publish(ctx, ClusterMessage{
		Type:   MsgBroadcast,
		UID:    EmitterUID,
		NSP:    op.nsp,
		Packet: &enc,
		Opts:   op.wireOpts(),
		Offset: offset,
	})
	return err
}

// SocketsJoin makes matching sockets across the cluster join the specified rooms.
func (op *EmitterOperator) SocketsJoin(ctx context.Context, rooms ...string) error {
	if op.pub == nil {
		return ErrUnsupported
	}
	if len(rooms) == 0 {
		return nil
	}
	_, err := op.pub.Publish(ctx, ClusterMessage{
		Type:  MsgSocketsJoin,
		UID:   EmitterUID,
		NSP:   op.nsp,
		Opts:  op.wireOpts(),
		Rooms: append([]string(nil), rooms...),
	})
	return err
}

// SocketsLeave makes matching sockets across the cluster leave the specified rooms.
func (op *EmitterOperator) SocketsLeave(ctx context.Context, rooms ...string) error {
	if op.pub == nil {
		return ErrUnsupported
	}
	if len(rooms) == 0 {
		return nil
	}
	_, err := op.pub.Publish(ctx, ClusterMessage{
		Type:  MsgSocketsLeave,
		UID:   EmitterUID,
		NSP:   op.nsp,
		Opts:  op.wireOpts(),
		Rooms: append([]string(nil), rooms...),
	})
	return err
}

// DisconnectSockets disconnects matching sockets across the cluster.
func (op *EmitterOperator) DisconnectSockets(ctx context.Context, closeTransport bool) error {
	if op.pub == nil {
		return ErrUnsupported
	}
	_, err := op.pub.Publish(ctx, ClusterMessage{
		Type:           MsgDisconnectSockets,
		UID:            EmitterUID,
		NSP:            op.nsp,
		Opts:           op.wireOpts(),
		CloseTransport: closeTransport,
	})
	return err
}

// ServerSideEmit sends a server-side event to ALL Socket.IO servers in the cluster.
func (op *EmitterOperator) ServerSideEmit(ctx context.Context, event string, args ...any) error {
	if op.pub == nil {
		return ErrUnsupported
	}
	msg, err := BuildServerSideEmitMessage(op.nsp, EmitterUID, event, "", args, op.cfg)
	if err != nil {
		return err
	}
	_, err = op.pub.Publish(ctx, msg)
	return err
}
