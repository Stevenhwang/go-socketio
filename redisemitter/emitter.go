package redisemitter

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/redis/go-redis/v9"

	"github.com/Stevenhwang/go-socketio/socketio"
)

// ErrNilRedisClient is returned when a nil Redis client is supplied to the Emitter.
var ErrNilRedisClient = errors.New("redisemitter: redis client is nil")

type emitterOffsetGen struct {
	instID string
	seq    atomic.Uint64
	yeast  socketio.Yeast
}

func newEmitterOffsetGen() *emitterOffsetGen {
	return &emitterOffsetGen{
		instID: socketio.NewInstanceToken(),
	}
}

func (g *emitterOffsetGen) Next() string {
	return g.yeast.Next() + "-" + g.instID + "-" + formatBase36(g.seq.Add(1))
}

func formatBase36(n uint64) string {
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

// Emitter is a standalone Socket.IO v5 Redis emitter that operates without requiring
// a running Socket.IO Server instance. It is wire-compatible with github.com/Stevenhwang/go-socketio/redisadapter
// in both ModePubSub and ModeStreams.
type Emitter struct {
	client redis.UniversalClient
	cfg    Config
	nsp    string
	pCfg   socketio.ParserConfig
	offGen *emitterOffsetGen
}

// NewEmitter constructs a standalone Redis Emitter targeting the default "/" namespace.
func NewEmitter(client redis.UniversalClient, cfg Config) *Emitter {
	return &Emitter{
		client: client,
		cfg:    cfg.withDefaults(),
		nsp:    "/",
		pCfg:   socketio.DefaultParserConfig(),
		offGen: newEmitterOffsetGen(),
	}
}

// Of returns a new Emitter targeting the specified namespace (e.g. "/" or "/chat").
func (e *Emitter) Of(nsp string) *Emitter {
	return &Emitter{
		client: e.client,
		cfg:    e.cfg,
		nsp:    socketio.NormalizeNamespace(nsp),
		pCfg:   e.pCfg,
		offGen: e.offGen,
	}
}

// Namespace returns the normalized namespace this Emitter targets.
func (e *Emitter) Namespace() string { return e.nsp }

// Mode returns the configured Redis TransportMode.
func (e *Emitter) Mode() TransportMode { return e.cfg.Mode }

// Emit broadcasts an event to all connected clients in this namespace across the cluster.
func (e *Emitter) Emit(ctx context.Context, event string, args ...any) error {
	return e.newOperator().Emit(ctx, event, args...)
}

// To returns an immutable EmitterOperator targeting the specified rooms.
func (e *Emitter) To(rooms ...string) *EmitterOperator {
	return e.newOperator().To(rooms...)
}

// In is an alias for To.
func (e *Emitter) In(rooms ...string) *EmitterOperator {
	return e.To(rooms...)
}

// Except returns an immutable EmitterOperator excluding the specified rooms.
func (e *Emitter) Except(rooms ...string) *EmitterOperator {
	return e.newOperator().Except(rooms...)
}

// Volatile returns an immutable EmitterOperator with volatile delivery enabled.
func (e *Emitter) Volatile() *EmitterOperator {
	return e.newOperator().Volatile()
}

// Compress returns an immutable EmitterOperator with explicit HTTP polling compression setting.
func (e *Emitter) Compress(compress bool) *EmitterOperator {
	return e.newOperator().Compress(compress)
}

// SocketsJoin makes matching sockets across the cluster join the specified rooms.
func (e *Emitter) SocketsJoin(ctx context.Context, rooms ...string) error {
	return e.newOperator().SocketsJoin(ctx, rooms...)
}

// SocketsLeave makes matching sockets across the cluster leave the specified rooms.
func (e *Emitter) SocketsLeave(ctx context.Context, rooms ...string) error {
	return e.newOperator().SocketsLeave(ctx, rooms...)
}

// DisconnectSockets disconnects matching sockets across the cluster.
func (e *Emitter) DisconnectSockets(ctx context.Context, closeTransport bool) error {
	return e.newOperator().DisconnectSockets(ctx, closeTransport)
}

// ServerSideEmit sends a server-side event to ALL Socket.IO servers in the cluster.
// Acknowledgements are not supported from a standalone emitter.
func (e *Emitter) ServerSideEmit(ctx context.Context, event string, args ...any) error {
	return e.newOperator().ServerSideEmit(ctx, event, args...)
}

func (e *Emitter) newOperator() *EmitterOperator {
	offGen := e.offGen
	if offGen == nil {
		offGen = newEmitterOffsetGen()
	}
	return &EmitterOperator{
		emitter: e,
		nsp:     e.nsp,
		offGen:  offGen,
	}
}

// EmitterOperator builds immutable room-targeted operations for a standalone Redis Emitter.
type EmitterOperator struct {
	emitter *Emitter
	nsp     string
	offGen  *emitterOffsetGen
	rooms   []string
	except  []string
	flags   socketio.BroadcastFlags
}

func (op *EmitterOperator) clone() *EmitterOperator {
	var comp *bool
	if op.flags.Compress != nil {
		v := *op.flags.Compress
		comp = &v
	}
	return &EmitterOperator{
		emitter: op.emitter,
		nsp:     op.nsp,
		offGen:  op.offGen,
		rooms:   append([]string(nil), op.rooms...),
		except:  append([]string(nil), op.except...),
		flags: socketio.BroadcastFlags{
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

// Emit publishes an event packet to matching sockets across the Redis cluster.
func (op *EmitterOperator) Emit(ctx context.Context, event string, args ...any) error {
	if socketio.IsReservedEvent(event) {
		return socketio.ErrReservedEvent
	}
	enc, err := socketio.EncodeEventPacket(op.nsp, false, 0, event, args, op.emitter.pCfg)
	if err != nil {
		return err
	}
	var offset string
	if op.offGen != nil && !op.flags.Volatile {
		offset = op.offGen.Next()
	}
	return op.publish(ctx, socketio.ClusterMessage{
		Type:   socketio.MsgBroadcast,
		UID:    socketio.EmitterUID,
		NSP:    op.nsp,
		Packet: &enc,
		Opts: socketio.ToWireBroadcastOptions(socketio.BroadcastOptions{
			Rooms:  op.rooms,
			Except: op.except,
			Flags:  op.flags,
		}),
		Offset: offset,
	})
}

// SocketsJoin makes matching sockets across the Redis cluster join the specified rooms.
func (op *EmitterOperator) SocketsJoin(ctx context.Context, rooms ...string) error {
	if len(rooms) == 0 {
		return nil
	}
	return op.publish(ctx, socketio.ClusterMessage{
		Type: socketio.MsgSocketsJoin,
		UID:  socketio.EmitterUID,
		NSP:  op.nsp,
		Opts: socketio.ToWireBroadcastOptions(socketio.BroadcastOptions{
			Rooms:  op.rooms,
			Except: op.except,
			Flags:  op.flags,
		}),
		Rooms: append([]string(nil), rooms...),
	})
}

// SocketsLeave makes matching sockets across the Redis cluster leave the specified rooms.
func (op *EmitterOperator) SocketsLeave(ctx context.Context, rooms ...string) error {
	if len(rooms) == 0 {
		return nil
	}
	return op.publish(ctx, socketio.ClusterMessage{
		Type: socketio.MsgSocketsLeave,
		UID:  socketio.EmitterUID,
		NSP:  op.nsp,
		Opts: socketio.ToWireBroadcastOptions(socketio.BroadcastOptions{
			Rooms:  op.rooms,
			Except: op.except,
			Flags:  op.flags,
		}),
		Rooms: append([]string(nil), rooms...),
	})
}

// DisconnectSockets disconnects matching sockets across the Redis cluster.
func (op *EmitterOperator) DisconnectSockets(ctx context.Context, closeTransport bool) error {
	return op.publish(ctx, socketio.ClusterMessage{
		Type: socketio.MsgDisconnectSockets,
		UID:  socketio.EmitterUID,
		NSP:  op.nsp,
		Opts: socketio.ToWireBroadcastOptions(socketio.BroadcastOptions{
			Rooms:  op.rooms,
			Except: op.except,
			Flags:  op.flags,
		}),
		CloseTransport: closeTransport,
	})
}

// ServerSideEmit sends a server-side event to ALL Socket.IO servers in the Redis cluster.
func (op *EmitterOperator) ServerSideEmit(ctx context.Context, event string, args ...any) error {
	msg, err := socketio.BuildServerSideEmitMessage(op.nsp, socketio.EmitterUID, event, "", args, op.emitter.pCfg)
	if err != nil {
		return err
	}
	return op.publish(ctx, msg)
}

func (op *EmitterOperator) publish(ctx context.Context, msg socketio.ClusterMessage) error {
	if op.emitter == nil || op.emitter.client == nil {
		return ErrNilRedisClient
	}
	data, err := socketio.EncodeClusterMessage(msg)
	if err != nil {
		return err
	}

	cfg := op.emitter.cfg
	switch cfg.Mode {
	case ModePubSub:
		ch := socketio.PubSubBroadcastChannel(cfg.ChannelPrefix, msg.NSP)
		return op.emitter.client.Publish(ctx, ch, data).Err()

	case ModeStreams:
		key := socketio.RedisStreamKey(cfg.StreamName, msg.NSP)
		return op.emitter.client.XAdd(ctx, &redis.XAddArgs{
			Stream: key,
			MaxLen: cfg.StreamMaxLen,
			Approx: true,
			Values: map[string]any{
				"kind": "msg",
				"data": string(data),
			},
		}).Err()

	default:
		return errors.New("redisemitter: invalid transport mode")
	}
}
