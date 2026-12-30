package socketio

import (
	"context"
	"reflect"
	"sync"
	"time"
)

// Direct translation of socket.io/packages/socket.io-adapter/lib/in-memory-adapter.ts.

// SocketID is a public Socket.IO session identifier (matching in-memory-adapter.ts:11).
type SocketID = string

// PrivateSessionID is a private session identifier used for connection state recovery
// (matching in-memory-adapter.ts:16).
type PrivateSessionID = string

// Room is a Socket.IO room name (matching in-memory-adapter.ts:20).
type Room = string

// BroadcastFlags translates official BroadcastFlags (in-memory-adapter.ts:22-29).
type BroadcastFlags struct {
	Volatile  bool
	Compress  *bool
	Local     bool
	Broadcast bool
	Binary    bool
	Timeout   *time.Duration
}

// BroadcastOptions translates official BroadcastOptions (in-memory-adapter.ts:31-35).
type BroadcastOptions struct {
	Rooms   map[string]struct{}
	Except  map[string]struct{}
	Flags   BroadcastFlags
	Context context.Context // optional cancellation context for cluster RPCs
}

// SessionToPersist translates official SessionToPersist (in-memory-adapter.ts:37-42).
type SessionToPersist struct {
	SID   string
	PID   string
	Rooms []string
	Data  any
}

// Session translates official Session (in-memory-adapter.ts:44).
type Session struct {
	SID           string
	PID           string
	Rooms         []string
	Data          any
	MissedPackets [][]any
}

// SocketDetails translates official SocketDetails (broadcast-operator.ts:481-486).
type SocketDetails struct {
	ID        string
	Handshake Handshake
	Rooms     []string
	Data      any
}

// Adapter is the Socket.IO namespace adapter interface matching official Adapter
// (socket.io-adapter/lib/in-memory-adapter.ts:46-398).
// Note: Unlike Node.js Socket.IO, Go is natively multi-core concurrent, so Node-specific IPC
// adapters (such as NodeClusterAdapter) and non-sticky ClusterEngine are intentionally not included;
// single-instance deployments use MemoryAdapter with zero overhead, and multi-node deployments
// plug in ClusterAdapterWithHeartbeat with a ClusterBus.
type Adapter interface {
	Init() error
	Close() error
	Namespace() *Namespace
	ClearAck(id int)
	ServerCount(ctx context.Context) (int, error)
	AddAll(id SocketID, rooms map[Room]struct{}) error
	Del(id SocketID, room Room) error
	DelAll(id SocketID) error
	Broadcast(packet *Packet, opts BroadcastOptions) error
	BroadcastWithAck(packet *Packet, opts BroadcastOptions, clientCountCallback func(int), ack func([]any)) error
	Sockets(rooms map[Room]struct{}) (map[SocketID]struct{}, error)
	SocketRooms(id SocketID) []Room
	FetchSockets(opts BroadcastOptions) ([]SocketDetails, error)
	AddSockets(opts BroadcastOptions, rooms []Room) error
	DelSockets(opts BroadcastOptions, rooms []Room) error
	DisconnectSockets(opts BroadcastOptions, close bool) error
	ServerSideEmit(packet []any) error
	ServerSideEmitWithAck(ctx context.Context, timeout time.Duration, packet []any) ([]any, error)
	PersistSession(session SessionToPersist) error
	RestoreSession(ctx context.Context, pid PrivateSessionID, offset string) (*Session, error)
}

// namespaceAdapterHost is implemented by *Namespace so adapters can access local sockets and packet IDs.
type namespaceAdapterHost interface {
	nspName() string
	nspNextID() int
	nspGetSocket(id string) *Socket
}

type roomListenerEntry struct {
	id uint64
	fn func(args ...any)
}

// MemoryAdapter translates official Adapter (in-memory-adapter.ts:46-398).
type MemoryAdapter struct {
	nsp namespaceAdapterHost

	mu           sync.RWMutex
	rooms        map[Room]map[SocketID]struct{}
	sids         map[SocketID]map[Room]struct{}
	roomEvents   map[string][]roomListenerEntry
	nextListener uint64

	// Optional room lifecycle hooks (Go-idiomatic counterparts to emit("create-room") etc.).
	// Use SetOnCreateRoom / SetOnDeleteRoom / SetOnJoinRoom / SetOnLeaveRoom for concurrent updates.
	OnCreateRoom func(room Room)
	OnDeleteRoom func(room Room)
	OnJoinRoom   func(room Room, id SocketID)
	OnLeaveRoom  func(room Room, id SocketID)
}

// SetOnCreateRoom safely sets the room creation lifecycle hook.
func (a *MemoryAdapter) SetOnCreateRoom(fn func(room Room)) {
	a.mu.Lock()
	a.OnCreateRoom = fn
	a.mu.Unlock()
}

// SetOnDeleteRoom safely sets the room deletion lifecycle hook.
func (a *MemoryAdapter) SetOnDeleteRoom(fn func(room Room)) {
	a.mu.Lock()
	a.OnDeleteRoom = fn
	a.mu.Unlock()
}

// SetOnJoinRoom safely sets the socket room-join lifecycle hook.
func (a *MemoryAdapter) SetOnJoinRoom(fn func(room Room, id SocketID)) {
	a.mu.Lock()
	a.OnJoinRoom = fn
	a.mu.Unlock()
}

// SetOnLeaveRoom safely sets the socket room-leave lifecycle hook.
func (a *MemoryAdapter) SetOnLeaveRoom(fn func(room Room, id SocketID)) {
	a.mu.Lock()
	a.OnLeaveRoom = fn
	a.mu.Unlock()
}

// NewMemoryAdapter creates an in-memory Adapter bound to nsp.
func NewMemoryAdapter(nsp namespaceAdapterHost) *MemoryAdapter {
	return &MemoryAdapter{
		nsp:   nsp,
		rooms: make(map[Room]map[SocketID]struct{}),
		sids:  make(map[SocketID]map[Room]struct{}),
	}
}

func (a *MemoryAdapter) Init() error  { return nil }
func (a *MemoryAdapter) Close() error { return nil }

// Namespace returns the concrete *Namespace bound to this adapter, if any.
func (a *MemoryAdapter) Namespace() *Namespace {
	if a == nil || a.nsp == nil {
		return nil
	}
	nsp, _ := a.nsp.(*Namespace)
	return nsp
}

func (a *MemoryAdapter) newEncoder() PacketEncoder {
	if nsp := a.Namespace(); nsp != nil && nsp.server != nil {
		return nsp.server.Parser().NewEncoder()
	}
	return &Encoder{}
}

// ClearAck removes a pending broadcast ACK id from all local sockets in this namespace.
func (a *MemoryAdapter) ClearAck(id int) {
	if nsp := a.Namespace(); nsp != nil {
		nsp.clearAck(id)
	}
}

func (a *MemoryAdapter) ServerCount(ctx context.Context) (int, error) {
	return 1, nil
}

// AddAll translates official Adapter.addAll (in-memory-adapter.ts:87-104).
// Even when rooms is empty, the socket ID is registered in a.sids (matching in-memory-adapter.ts:88-90).
func (a *MemoryAdapter) AddAll(id SocketID, rooms map[Room]struct{}) error {
	var created, joined []Room

	a.mu.Lock()
	sidRooms, ok := a.sids[id]
	if !ok {
		sidRooms = make(map[Room]struct{})
		a.sids[id] = sidRooms
	}
	for room := range rooms {
		sidRooms[room] = struct{}{}
		rSet, exists := a.rooms[room]
		if !exists {
			rSet = make(map[SocketID]struct{})
			a.rooms[room] = rSet
			created = append(created, room)
		}
		if _, inRoom := rSet[id]; !inRoom {
			rSet[id] = struct{}{}
			joined = append(joined, room)
		}
	}
	a.mu.Unlock()

	a.mu.RLock()
	onCreate := a.OnCreateRoom
	onJoin := a.OnJoinRoom
	createListeners := a.snapshotRoomListenersLocked("create-room")
	joinListeners := a.snapshotRoomListenersLocked("join-room")
	a.mu.RUnlock()

	for _, r := range created {
		if onCreate != nil {
			onCreate(r)
		}
		for _, fn := range createListeners {
			fn(r)
		}
	}
	for _, r := range joined {
		if onJoin != nil {
			onJoin(r, id)
		}
		for _, fn := range joinListeners {
			fn(r, id)
		}
	}
	return nil
}

// AddRoomListener registers a multi-listener hook for room lifecycle events:
// "create-room" (room), "delete-room" (room), "join-room" (room, id), "leave-room" (room, id).
// Returns a remove function that is safe to call multiple times.
func (a *MemoryAdapter) AddRoomListener(event string, fn func(args ...any)) (remove func()) {
	if fn == nil {
		return func() {}
	}
	a.mu.Lock()
	if a.roomEvents == nil {
		a.roomEvents = make(map[string][]roomListenerEntry)
	}
	a.nextListener++
	id := a.nextListener
	a.roomEvents[event] = append(a.roomEvents[event], roomListenerEntry{id: id, fn: fn})
	a.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			list := a.roomEvents[event]
			for i, item := range list {
				if item.id == id {
					copy(list[i:], list[i+1:])
					list[len(list)-1] = roomListenerEntry{}
					list = list[:len(list)-1]
					if len(list) == 0 {
						delete(a.roomEvents, event)
					} else {
						a.roomEvents[event] = list
					}
					break
				}
			}
			a.mu.Unlock()
		})
	}
}

// RemoveRoomListeners removes all multi-listener hooks registered for event (or all when event == "").
func (a *MemoryAdapter) RemoveRoomListeners(event string) {
	a.mu.Lock()
	if event == "" {
		a.roomEvents = nil
	} else {
		delete(a.roomEvents, event)
	}
	a.mu.Unlock()
}

func (a *MemoryAdapter) snapshotRoomListenersLocked(event string) []func(args ...any) {
	list := a.roomEvents[event]
	if len(list) == 0 {
		return nil
	}
	out := make([]func(args ...any), len(list))
	for i, item := range list {
		out[i] = item.fn
	}
	return out
}

// Del translates official Adapter.del (in-memory-adapter.ts:112-131).
func (a *MemoryAdapter) Del(id SocketID, room Room) error {
	var left, deleted bool
	a.mu.Lock()
	if sidRooms, ok := a.sids[id]; ok {
		delete(sidRooms, room)
	}
	left, deleted = a.delLocked(room, id)
	onLeave := a.OnLeaveRoom
	onDelete := a.OnDeleteRoom
	var leaveListeners, deleteListeners []func(args ...any)
	if left {
		leaveListeners = a.snapshotRoomListenersLocked("leave-room")
	}
	if deleted {
		deleteListeners = a.snapshotRoomListenersLocked("delete-room")
	}
	a.mu.Unlock()

	if left {
		if onLeave != nil {
			onLeave(room, id)
		}
		for _, fn := range leaveListeners {
			fn(room, id)
		}
	}
	if deleted {
		if onDelete != nil {
			onDelete(room)
		}
		for _, fn := range deleteListeners {
			fn(room)
		}
	}
	return nil
}

func (a *MemoryAdapter) delLocked(room Room, id SocketID) (left bool, deleted bool) {
	rSet, ok := a.rooms[room]
	if !ok {
		return false, false
	}
	if _, exists := rSet[id]; exists {
		delete(rSet, id)
		left = true
	}
	if len(rSet) == 0 {
		delete(a.rooms, room)
		deleted = true
	}
	return left, deleted
}

// DelAll translates official Adapter.delAll (in-memory-adapter.ts:138-148).
func (a *MemoryAdapter) DelAll(id SocketID) error {
	type roomEvt struct {
		room    Room
		left    bool
		deleted bool
	}
	var evts []roomEvt

	a.mu.Lock()
	sidRooms, ok := a.sids[id]
	if !ok {
		a.mu.Unlock()
		return nil
	}
	for room := range sidRooms {
		left, deleted := a.delLocked(room, id)
		evts = append(evts, roomEvt{room: room, left: left, deleted: deleted})
	}
	delete(a.sids, id)
	onLeave := a.OnLeaveRoom
	onDelete := a.OnDeleteRoom
	leaveListeners := a.snapshotRoomListenersLocked("leave-room")
	deleteListeners := a.snapshotRoomListenersLocked("delete-room")
	a.mu.Unlock()

	for _, e := range evts {
		if e.left {
			if onLeave != nil {
				onLeave(e.room, id)
			}
			for _, fn := range leaveListeners {
				fn(e.room, id)
			}
		}
		if e.deleted {
			if onDelete != nil {
				onDelete(e.room)
			}
			for _, fn := range deleteListeners {
				fn(e.room)
			}
		}
	}
	return nil
}

// Broadcast translates official Adapter.broadcast (in-memory-adapter.ts:162-180).
func (a *MemoryAdapter) Broadcast(packet *Packet, opts BroadcastOptions) error {
	if packet == nil {
		return nil
	}
	pktCopy := *packet
	if pktCopy.NSP == "" && a.nsp != nil {
		pktCopy.NSP = a.nsp.nspName()
	}
	enc := a.newEncoder()
	encoded, err := enc.Encode(pktCopy)
	if err != nil {
		return err
	}
	wOpts := writeOptionsFromFlags(opts.Flags)

	a.apply(opts, func(sock *Socket) {
		sock.notifyOutgoingListeners(&pktCopy)
		if sock.client != nil {
			sock.client.writeToEngine(encoded, wOpts)
		}
	})
	return nil
}

// BroadcastWithAck translates official Adapter.broadcastWithAck (in-memory-adapter.ts:197-232).
func (a *MemoryAdapter) BroadcastWithAck(
	packet *Packet,
	opts BroadcastOptions,
	clientCountCallback func(int),
	ack func([]any),
) error {
	if packet == nil {
		if clientCountCallback != nil {
			clientCountCallback(0)
		}
		return nil
	}
	pktCopy := *packet
	if pktCopy.NSP == "" && a.nsp != nil {
		pktCopy.NSP = a.nsp.nspName()
	}
	id := 0
	if a.nsp != nil {
		id = a.nsp.nspNextID()
	}
	pktCopy.ID = &id
	packet.ID = &id

	enc := a.newEncoder()
	encoded, err := enc.Encode(pktCopy)
	if err != nil {
		return err
	}
	wOpts := writeOptionsFromFlags(opts.Flags)

	clientCount := 0
	a.apply(opts, func(sock *Socket) {
		if opts.Flags.Volatile {
			if sock.client == nil || sock.client.conn == nil {
				return
			}
			trans := sock.client.conn.Transport()
			if trans == nil || !trans.IsWritable() {
				return
			}
		}
		if !sock.registerAckCallback(id, ack, nil) {
			return
		}
		clientCount++
		sock.notifyOutgoingListeners(&pktCopy)
		if sock.client != nil {
			sock.client.writeToEngine(encoded, wOpts)
		}
	})

	if clientCountCallback != nil {
		clientCountCallback(clientCount)
	}
	return nil
}

// Sockets translates official Adapter.sockets (in-memory-adapter.ts:263-271).
func (a *MemoryAdapter) Sockets(rooms map[Room]struct{}) (map[SocketID]struct{}, error) {
	sids := make(map[SocketID]struct{})
	a.apply(BroadcastOptions{Rooms: rooms}, func(sock *Socket) {
		sids[sock.id] = struct{}{}
	})
	return sids, nil
}

// Rooms returns a defensive snapshot of all rooms and their member socket IDs.
func (a *MemoryAdapter) Rooms() map[Room][]SocketID {
	a.mu.RLock()
	defer a.mu.RUnlock()
	out := make(map[Room][]SocketID, len(a.rooms))
	for room, members := range a.rooms {
		sids := make([]SocketID, 0, len(members))
		for id := range members {
			sids = append(sids, id)
		}
		out[room] = sids
	}
	return out
}

// SocketRooms translates official Adapter.socketRooms (in-memory-adapter.ts:278-280).
func (a *MemoryAdapter) SocketRooms(id SocketID) []Room {
	a.mu.RLock()
	defer a.mu.RUnlock()
	rSet, ok := a.sids[id]
	if !ok {
		return nil
	}
	out := make([]Room, 0, len(rSet))
	for r := range rSet {
		out = append(out, r)
	}
	return out
}

// FetchSockets translates official Adapter.fetchSockets (in-memory-adapter.ts:287-295).
func (a *MemoryAdapter) FetchSockets(opts BroadcastOptions) ([]SocketDetails, error) {
	var list []SocketDetails
	a.apply(opts, func(sock *Socket) {
		list = append(list, sock.details())
	})
	return list, nil
}

// AddSockets translates official Adapter.addSockets (in-memory-adapter.ts:303-307).
func (a *MemoryAdapter) AddSockets(opts BroadcastOptions, rooms []Room) error {
	a.apply(opts, func(sock *Socket) {
		_ = sock.Join(rooms...)
	})
	return nil
}

// DelSockets translates official Adapter.delSockets (in-memory-adapter.ts:315-319).
func (a *MemoryAdapter) DelSockets(opts BroadcastOptions, rooms []Room) error {
	a.apply(opts, func(sock *Socket) {
		for _, r := range rooms {
			_ = sock.Leave(r)
		}
	})
	return nil
}

// DisconnectSockets translates official Adapter.disconnectSockets (in-memory-adapter.ts:327-331).
func (a *MemoryAdapter) DisconnectSockets(opts BroadcastOptions, closeConn bool) error {
	a.apply(opts, func(sock *Socket) {
		sock.Disconnect(closeConn)
	})
	return nil
}

// ServerSideEmit mirrors official Adapter.serverSideEmit (in-memory-adapter.ts:376-380).
func (a *MemoryAdapter) ServerSideEmit(packet []any) error {
	return ErrUnsupported
}

// ServerSideEmitWithAck returns ErrUnsupported on in-memory adapters because cluster peers require a ClusterAdapter.
func (a *MemoryAdapter) ServerSideEmitWithAck(ctx context.Context, timeout time.Duration, packet []any) ([]any, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, ErrUnsupported
}

func (a *MemoryAdapter) PersistSession(session SessionToPersist) error {
	return nil
}

func (a *MemoryAdapter) RestoreSession(ctx context.Context, pid PrivateSessionID, offset string) (*Session, error) {
	return nil, nil
}

// apply translates official Adapter.apply (in-memory-adapter.ts:333-358) while invoking callbacks outside a.mu.
func (a *MemoryAdapter) apply(opts BroadcastOptions, callback func(*Socket)) {
	if a.nsp == nil {
		return
	}
	a.mu.RLock()
	exceptSids := a.computeExceptSidsLocked(opts.Except)
	var targetIDs []SocketID
	if len(opts.Rooms) > 0 {
		seen := make(map[SocketID]struct{})
		for room := range opts.Rooms {
			rSet, ok := a.rooms[room]
			if !ok {
				continue
			}
			for id := range rSet {
				if _, dup := seen[id]; dup {
					continue
				}
				if _, excl := exceptSids[id]; excl {
					continue
				}
				seen[id] = struct{}{}
				targetIDs = append(targetIDs, id)
			}
		}
	} else {
		for id := range a.sids {
			if _, excl := exceptSids[id]; excl {
				continue
			}
			targetIDs = append(targetIDs, id)
		}
	}
	a.mu.RUnlock()

	for _, id := range targetIDs {
		if sock := a.nsp.nspGetSocket(id); sock != nil {
			callback(sock)
		}
	}
}

func (a *MemoryAdapter) computeExceptSidsLocked(exceptRooms map[Room]struct{}) map[SocketID]struct{} {
	exceptSids := make(map[SocketID]struct{})
	for room := range exceptRooms {
		if rSet, ok := a.rooms[room]; ok {
			for sid := range rSet {
				exceptSids[sid] = struct{}{}
			}
		}
	}
	return exceptSids
}

// SessionAwareAdapter translates official SessionAwareAdapter (in-memory-adapter.ts:409-509).
type SessionAwareAdapter struct {
	*MemoryAdapter

	maxDisconnectionDuration time.Duration
	maxPacketsPerNamespace   int

	recMu      sync.Mutex
	sessions   map[PrivateSessionID]sessionWithTimestamp
	packets    []persistedPacket
	lastPruned time.Time
	stopCh     chan struct{}
	started    bool
}

type persistedPacket struct {
	id        string
	emittedAt time.Time
	data      []any
	opts      BroadcastOptions
}

type sessionWithTimestamp struct {
	Session
	disconnectedAt time.Time
}

// NewSessionAwareAdapter creates an in-memory adapter with Connection State Recovery
// matching in-memory-adapter.ts:415-438.
// When maxDisconnectionDuration == 0 it defaults to 2m; negative values clamp to 0 (immediate expiry).
// Retained broadcast packets default to maxPacketsPerNamespace = 1000 (configurable via SetMaxPacketsPerNamespace).
// Direct construction without calling Init() still prunes expired sessions and packets lazily.
func NewSessionAwareAdapter(nsp namespaceAdapterHost, maxDisconnectionDuration time.Duration) *SessionAwareAdapter {
	if maxDisconnectionDuration == 0 {
		maxDisconnectionDuration = 2 * time.Minute
	} else if maxDisconnectionDuration < 0 {
		maxDisconnectionDuration = 0
	}
	now := time.Now()
	return &SessionAwareAdapter{
		MemoryAdapter:            NewMemoryAdapter(nsp),
		maxDisconnectionDuration: maxDisconnectionDuration,
		maxPacketsPerNamespace:   defaultRecoveryMaxPackets,
		sessions:                 make(map[PrivateSessionID]sessionWithTimestamp),
		lastPruned:               now,
		stopCh:                   make(chan struct{}),
	}
}

// SetMaxPacketsPerNamespace sets the maximum number of recent broadcast packets retained
// for Connection State Recovery replay. 0 restores the default (1000); negative disables trimming.
func (a *SessionAwareAdapter) SetMaxPacketsPerNamespace(maxPackets int) {
	if maxPackets == 0 {
		maxPackets = defaultRecoveryMaxPackets
	}
	a.recMu.Lock()
	a.maxPacketsPerNamespace = maxPackets
	if maxPackets > 0 && len(a.packets) > maxPackets {
		excess := len(a.packets) - maxPackets
		trimmed := make([]persistedPacket, maxPackets)
		copy(trimmed, a.packets[excess:])
		a.packets = trimmed
	}
	a.recMu.Unlock()
}

// MaxPacketsPerNamespace returns the configured maximum retained broadcast packet count
// (negative means unbounded).
func (a *SessionAwareAdapter) MaxPacketsPerNamespace() int {
	a.recMu.Lock()
	defer a.recMu.Unlock()
	return a.maxPacketsPerNamespace
}

func (a *SessionAwareAdapter) pruneExpiredLocked(now time.Time, force bool) {
	if !force {
		if a.maxDisconnectionDuration > 0 {
			interval := min(60*time.Second, a.maxDisconnectionDuration)
			if now.Sub(a.lastPruned) < interval {
				return
			}
		}
	}
	a.lastPruned = now
	threshold := now.Add(-a.maxDisconnectionDuration)
	for pid, sess := range a.sessions {
		if a.maxDisconnectionDuration <= 0 || sess.disconnectedAt.Before(threshold) {
			delete(a.sessions, pid)
		}
	}
	for i := len(a.packets) - 1; i >= 0; i-- {
		if a.maxDisconnectionDuration <= 0 || a.packets[i].emittedAt.Before(threshold) {
			a.packets = append([]persistedPacket(nil), a.packets[i+1:]...)
			break
		}
	}
}

func (a *SessionAwareAdapter) Init() error {
	a.recMu.Lock()
	if a.started {
		a.recMu.Unlock()
		return nil
	}
	a.started = true
	if a.stopCh == nil {
		a.stopCh = make(chan struct{})
	}
	stop := a.stopCh
	a.recMu.Unlock()

	go a.evictionLoop(stop)
	return nil
}

func (a *SessionAwareAdapter) Close() error {
	a.recMu.Lock()
	a.started = false
	if a.stopCh != nil {
		close(a.stopCh)
		a.stopCh = nil
	}
	a.recMu.Unlock()
	return a.MemoryAdapter.Close()
}

func (a *SessionAwareAdapter) evictionInterval() time.Duration {
	a.recMu.Lock()
	maxDur := a.maxDisconnectionDuration
	a.recMu.Unlock()
	if maxDur <= 0 {
		return time.Second
	}
	return min(60*time.Second, max(50*time.Millisecond, maxDur))
}

func (a *SessionAwareAdapter) evictionLoop(stop <-chan struct{}) {
	interval := a.evictionInterval()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			nextInterval := a.evictionInterval()
			if nextInterval != interval {
				ticker.Reset(nextInterval)
				interval = nextInterval
			}
			a.recMu.Lock()
			a.pruneExpiredLocked(time.Now(), true)
			a.recMu.Unlock()
		case <-stop:
			return
		}
	}
}

// PersistSession translates official SessionAwareAdapter.persistSession (in-memory-adapter.ts:440-443).
func (a *SessionAwareAdapter) PersistSession(session SessionToPersist) error {
	rooms := make([]string, len(session.Rooms))
	copy(rooms, session.Rooms)
	now := time.Now()
	a.recMu.Lock()
	a.pruneExpiredLocked(now, false)
	a.sessions[session.PID] = sessionWithTimestamp{
		Session: Session{
			SID:   session.SID,
			PID:   session.PID,
			Rooms: rooms,
			Data:  session.Data,
		},
		disconnectedAt: now,
	}
	a.recMu.Unlock()
	return nil
}

// RestoreSession translates official SessionAwareAdapter.restoreSession (in-memory-adapter.ts:445-477).
func (a *SessionAwareAdapter) RestoreSession(ctx context.Context, pid PrivateSessionID, offset string) (*Session, error) {
	now := time.Now()
	a.recMu.Lock()
	defer a.recMu.Unlock()
	a.pruneExpiredLocked(now, false)

	sess, ok := a.sessions[pid]
	if !ok {
		return nil, nil
	}
	if a.maxDisconnectionDuration <= 0 || sess.disconnectedAt.Add(a.maxDisconnectionDuration).Before(now) {
		delete(a.sessions, pid)
		return nil, nil
	}
	index := -1
	for i, pkt := range a.packets {
		if pkt.id == offset {
			index = i
			break
		}
	}
	if index == -1 {
		return nil, nil
	}

	roomsCopy := make([]string, len(sess.Rooms))
	copy(roomsCopy, sess.Rooms)
	missed := make([][]any, 0)
	for i := index + 1; i < len(a.packets); i++ {
		pkt := a.packets[i]
		if shouldIncludePacket(roomsCopy, pkt.opts) {
			cp := make([]any, len(pkt.data))
			copy(cp, pkt.data)
			missed = append(missed, cp)
		}
	}
	return &Session{
		SID:           sess.SID,
		PID:           sess.PID,
		Rooms:         roomsCopy,
		Data:          sess.Data,
		MissedPackets: missed,
	}, nil
}

// localCSRRecorder is an optional internal interface implemented by CSR-aware adapters so
// single-socket Emit() records the event for Connection State Recovery without broadcasting
// a unicast packet across the entire cluster bus.
type localCSRRecorder interface {
	recordLocalBroadcast(packet *Packet, opts BroadcastOptions) error
}

func (a *SessionAwareAdapter) recordLocalBroadcast(packet *Packet, opts BroadcastOptions) error {
	return a.Broadcast(packet, opts)
}

// Broadcast translates official SessionAwareAdapter.broadcast (in-memory-adapter.ts:479-498).
func (a *SessionAwareAdapter) Broadcast(packet *Packet, opts BroadcastOptions) error {
	if packet == nil {
		return nil
	}
	isEventPacket := packet.Type == PacketEvent
	withoutAck := packet.ID == nil
	notVolatile := !opts.Flags.Volatile
	if isEventPacket && withoutAck && notVolatile {
		id := yeastID()
		dataSlice, ok := toEventArgsSlice(packet.Data)
		if ok {
			// Official in-memory-adapter.ts:489: append yeast offset at the end of data array.
			dataWithOffset := append(append([]any(nil), dataSlice...), id)
			pktCopy := *packet
			pktCopy.Data = dataWithOffset
			a.RecordPacketWithOffset(id, dataWithOffset, opts)
			return a.broadcastDirect(&pktCopy, opts)
		}
	}
	return a.broadcastDirect(packet, opts)
}

func (a *SessionAwareAdapter) broadcastDirect(packet *Packet, opts BroadcastOptions) error {
	return a.MemoryAdapter.Broadcast(packet, opts)
}

// RecordPacketWithOffset stores a broadcast packet under an explicit offset so RestoreSession can replay it.
func (a *SessionAwareAdapter) RecordPacketWithOffset(id string, data []any, opts BroadcastOptions) {
	storedOpts := BroadcastOptions{
		Rooms:  cloneStringSet(opts.Rooms),
		Except: cloneStringSet(opts.Except),
		Flags:  opts.Flags,
	}
	cp := make([]any, len(data))
	copy(cp, data)
	now := time.Now()
	a.recMu.Lock()
	a.pruneExpiredLocked(now, false)
	a.packets = append(a.packets, persistedPacket{
		id:        id,
		emittedAt: now,
		data:      cp,
		opts:      storedOpts,
	})
	if a.maxPacketsPerNamespace > 0 && len(a.packets) > a.maxPacketsPerNamespace {
		excess := len(a.packets) - a.maxPacketsPerNamespace
		trimmed := make([]persistedPacket, a.maxPacketsPerNamespace)
		copy(trimmed, a.packets[excess:])
		a.packets = trimmed
	}
	a.recMu.Unlock()
}

// ShouldIncludePacket reports whether a persisted broadcast matching opts should be replayed
// to a client whose recovered session belonged to sessionRooms (matching in-memory-adapter.ts:501-509).
func ShouldIncludePacket(sessionRooms []Room, opts BroadcastOptions) bool {
	return shouldIncludePacket(sessionRooms, opts)
}

// shouldIncludePacket translates official in-memory-adapter.ts:501-509.
func shouldIncludePacket(sessionRooms []Room, opts BroadcastOptions) bool {
	included := len(opts.Rooms) == 0
	if !included {
		for _, r := range sessionRooms {
			if _, ok := opts.Rooms[r]; ok {
				included = true
				break
			}
		}
	}
	notExcluded := true
	for _, r := range sessionRooms {
		if _, ok := opts.Except[r]; ok {
			notExcluded = false
			break
		}
	}
	return included && notExcluded
}

func toEventArgsSlice(data any) ([]any, bool) {
	if data == nil {
		return nil, false
	}
	if s, ok := data.([]any); ok {
		return s, true
	}
	rv := reflect.ValueOf(data)
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return nil, false
	}
	out := make([]any, rv.Len())
	for i := 0; i < rv.Len(); i++ {
		out[i] = rv.Index(i).Interface()
	}
	return out, true
}

func cloneStringSet(in map[string]struct{}) map[string]struct{} {
	out := make(map[string]struct{}, len(in))
	for k := range in {
		out[k] = struct{}{}
	}
	return out
}
