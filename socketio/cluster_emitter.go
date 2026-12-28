package socketio

import (
	"context"
	"errors"
	"strings"
)

// Direct translation of socket.io/packages/socket.io-redis-streams-emitter/lib/index.ts
// (BaseEmitter + BroadcastOperator for standalone cluster emitters).

// ClusterEmitter broadcasts events and room mutations into a Socket.IO cluster via a ClusterBus
// without needing direct access to a Server instance.
type ClusterEmitter struct {
	bus ClusterBus
	nsp string
}

func normalizeEmitterNsp(name string) string {
	if name == "" {
		return "/"
	}
	if !strings.HasPrefix(name, "/") {
		return "/" + name
	}
	return name
}

// NewClusterEmitter creates a standalone ClusterEmitter targeting nsp (default "/").
func NewClusterEmitter(bus ClusterBus, nsp ...string) *ClusterEmitter {
	name := "/"
	if len(nsp) > 0 && nsp[0] != "" {
		name = normalizeEmitterNsp(nsp[0])
	}
	return &ClusterEmitter{
		bus: bus,
		nsp: name,
	}
}

// Of returns a new ClusterEmitter targeting namespace nsp.
func (e *ClusterEmitter) Of(nsp string) *ClusterEmitter {
	return &ClusterEmitter{
		bus: e.bus,
		nsp: normalizeEmitterNsp(nsp),
	}
}

func (e *ClusterEmitter) To(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).To(rooms...)
}

func (e *ClusterEmitter) In(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return e.To(rooms...)
}

func (e *ClusterEmitter) Except(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).Except(rooms...)
}

func (e *ClusterEmitter) Compress(c bool) *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).Compress(c)
}

func (e *ClusterEmitter) Volatile() *ClusterEmitterBroadcastOperator {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).Volatile()
}

func (e *ClusterEmitter) Emit(event string, args ...any) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).Emit(event, args...)
}

func (e *ClusterEmitter) SocketsJoin(rooms ...Room) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).SocketsJoin(rooms...)
}

func (e *ClusterEmitter) SocketsLeave(rooms ...Room) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).SocketsLeave(rooms...)
}

func (e *ClusterEmitter) DisconnectSockets(closeConn ...bool) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).DisconnectSockets(closeConn...)
}

func (e *ClusterEmitter) ServerSideEmit(event string, args ...any) error {
	return newClusterEmitterOperator(e.bus, e.nsp, nil, nil, BroadcastFlags{}).ServerSideEmit(event, args...)
}

// ClusterEmitterBroadcastOperator translates official redis-streams-emitter BroadcastOperator (index.ts:165-398).
type ClusterEmitterBroadcastOperator struct {
	bus         ClusterBus
	nsp         string
	rooms       map[Room]struct{}
	exceptRooms map[Room]struct{}
	flags       BroadcastFlags
}

func newClusterEmitterOperator(
	bus ClusterBus,
	nsp string,
	rooms map[Room]struct{},
	exceptRooms map[Room]struct{},
	flags BroadcastFlags,
) *ClusterEmitterBroadcastOperator {
	return &ClusterEmitterBroadcastOperator{
		bus:         bus,
		nsp:         nsp,
		rooms:       cloneStringSet(rooms),
		exceptRooms: cloneStringSet(exceptRooms),
		flags:       flags,
	}
}

func (op *ClusterEmitterBroadcastOperator) To(rooms ...Room) *ClusterEmitterBroadcastOperator {
	next := cloneStringSet(op.rooms)
	for _, r := range rooms {
		next[r] = struct{}{}
	}
	return newClusterEmitterOperator(op.bus, op.nsp, next, op.exceptRooms, op.flags)
}

func (op *ClusterEmitterBroadcastOperator) In(rooms ...Room) *ClusterEmitterBroadcastOperator {
	return op.To(rooms...)
}

func (op *ClusterEmitterBroadcastOperator) Except(rooms ...Room) *ClusterEmitterBroadcastOperator {
	next := cloneStringSet(op.exceptRooms)
	for _, r := range rooms {
		next[r] = struct{}{}
	}
	return newClusterEmitterOperator(op.bus, op.nsp, op.rooms, next, op.flags)
}

func (op *ClusterEmitterBroadcastOperator) Compress(c bool) *ClusterEmitterBroadcastOperator {
	nextFlags := op.flags
	b := c
	nextFlags.Compress = &b
	return newClusterEmitterOperator(op.bus, op.nsp, op.rooms, op.exceptRooms, nextFlags)
}

func (op *ClusterEmitterBroadcastOperator) Volatile() *ClusterEmitterBroadcastOperator {
	nextFlags := op.flags
	nextFlags.Volatile = true
	return newClusterEmitterOperator(op.bus, op.nsp, op.rooms, op.exceptRooms, nextFlags)
}

func (op *ClusterEmitterBroadcastOperator) Emit(event string, args ...any) error {
	if isReservedEvent(event) {
		return ErrReservedEvent
	}
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	data := make([]any, 0, 1+len(args))
	data = append(data, event)
	data = append(data, args...)
	pkt := Packet{
		Type: PacketEvent,
		NSP:  op.nsp,
		Data: data,
	}
	var offset string
	if !op.flags.Volatile {
		// Pre-generate a shared fallback CSR offset so Pub/Sub buses (whose Publish returns "")
		// deliver the exact same offset to every node in the cluster.
		offset = nextOffsetFallback()
	}
	wireData, err := MarshalValue(BroadcastMessageData{
		Opts:   encodeOptions(BroadcastOptions{Rooms: op.rooms, Except: op.exceptRooms, Flags: op.flags}),
		Packet: ptrWirePacket(toWirePacket(pkt)),
		Offset: offset,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeBroadcast,
		Data: wireData,
	})
	return err
}

func (op *ClusterEmitterBroadcastOperator) SocketsJoin(rooms ...Room) error {
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	wireData, err := MarshalValue(RoomMutationMessageData{
		Opts:  encodeOptions(BroadcastOptions{Rooms: op.rooms, Except: op.exceptRooms, Flags: BroadcastFlags{}}),
		Rooms: rooms,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeSocketsJoin,
		Data: wireData,
	})
	return err
}

func (op *ClusterEmitterBroadcastOperator) SocketsLeave(rooms ...Room) error {
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	wireData, err := MarshalValue(RoomMutationMessageData{
		Opts:  encodeOptions(BroadcastOptions{Rooms: op.rooms, Except: op.exceptRooms, Flags: BroadcastFlags{}}),
		Rooms: rooms,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeSocketsLeave,
		Data: wireData,
	})
	return err
}

func (op *ClusterEmitterBroadcastOperator) DisconnectSockets(closeConn ...bool) error {
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	cls := false
	if len(closeConn) > 0 {
		cls = closeConn[0]
	}
	wireData, err := MarshalValue(RoomMutationMessageData{
		Opts:  encodeOptions(BroadcastOptions{Rooms: op.rooms, Except: op.exceptRooms, Flags: BroadcastFlags{}}),
		Close: cls,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeDisconnectSockets,
		Data: wireData,
	})
	return err
}

func (op *ClusterEmitterBroadcastOperator) ServerSideEmit(event string, args ...any) error {
	if isReservedEvent(event) {
		return ErrReservedEvent
	}
	if op.bus == nil {
		return errors.New("socketio: nil cluster bus")
	}
	if len(args) > 0 && isAckFuncArg(args[len(args)-1]) {
		return errors.New("socketio: acknowledgements are not supported in serverSideEmit")
	}
	pkt := make([]any, 0, 1+len(args))
	pkt = append(pkt, event)
	pkt = append(pkt, args...)
	wireData, err := MarshalValue(ServerSideEmitMessageData{
		Packet: pkt,
	})
	if err != nil {
		return err
	}
	_, err = op.bus.Publish(context.Background(), ClusterMessage{
		UID:  EmitterUID,
		NSP:  op.nsp,
		Type: MessageTypeServerSideEmit,
		Data: wireData,
	})
	return err
}
