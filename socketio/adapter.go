package socketio

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

// BroadcastFlags controls per-broadcast delivery behavior.
type BroadcastFlags struct {
	Volatile   bool
	Compress   *bool // nil defaults to true
	Local      bool
	Timeout    time.Duration
	TimeoutSet bool // true when Timeout(0) was explicitly configured
}

// BroadcastOptions selects target rooms, excluded rooms, and delivery flags.
type BroadcastOptions struct {
	Rooms                 []string // empty targets all sockets in the namespace
	Except                []string // rooms (including personal socket IDs) to exclude
	Flags                 BroadcastFlags
	SessionOffset         string // optional recovery offset propagated across cluster nodes
	SessionOffsetAppended bool   // true when SessionOffset is already appended at the end of the encoded event
}

// PersistedSession holds recoverable state for a disconnected Socket.IO namespace socket.
type PersistedSession struct {
	SID            string
	PID            string
	Rooms          []string
	Data           map[string]any
	ConnectedAt    time.Time
	DisconnectedAt time.Time
}

// RestoredSession holds the recovered state and missed outgoing packets returned by RestoreSession.
type RestoredSession struct {
	SID           string
	PID           string
	Rooms         []string
	Data          map[string]any
	MissedPackets []EncodedPacket
}

// SessionStore is optionally implemented by an Adapter that supports Connection State Recovery.
type SessionStore interface {
	PersistSession(session PersistedSession) error
	RestoreSession(pid string, offset string) (*RestoredSession, bool)
	RecordPacket(offset string, pkt EncodedPacket, opts BroadcastOptions) error
}

// SessionConsumer is optionally implemented by a SessionStore to consume/delete a persisted session
// once recovery completes (allowing recovery retries if connection middleware rejects or transport drops).
type SessionConsumer interface {
	DeleteSession(pid string) error
}

// ServerSideEmitter is optionally implemented by cluster-capable Adapters that support
// ServerSideEmit and ServerSideEmitWithAck across cluster nodes.
type ServerSideEmitter interface {
	ServerSideEmit(event string, args []any) error
	ServerSideEmitWithAck(ctx context.Context, event string, args []any) ([]AckResult, error)
}

// ClusterAckAdapter is optionally implemented by cluster-capable Adapters to support
// peer-departure and exact server-count coordination during multi-node BroadcastWithAck.
type ClusterAckAdapter interface {
	Adapter
	BroadcastWithAckEx(
		ctx context.Context,
		pkt EncodedPacket,
		ackID int,
		opts BroadcastOptions,
		onClientCount func(count int),
		onAck func(res AckResult),
		onTargetGone func(),
		onServerGone func(),
		onExpectedServers func(total int),
	) error
}

// RemoteSocket represents a socket returned from FetchSockets for targeted operations.
// For sockets hosted on the current server instance, IsLocal reports true, LocalSocket
// returns the live *Socket (matching official broadcast-operator.ts:388-397), and room,
// data, event, and disconnect operations act directly on that live socket.
type RemoteSocket struct {
	id         string
	handshake  Handshake
	rooms      []string
	data       map[string]any
	target     *BroadcastOperator
	local      *Socket
	timeout    time.Duration
	hasTimeout bool
}

func (r *RemoteSocket) ID() string {
	if r.local != nil {
		return r.local.ID()
	}
	return r.id
}

func (r *RemoteSocket) Handshake() Handshake {
	if r.local != nil {
		return r.local.Handshake()
	}
	return r.handshake
}

func (r *RemoteSocket) Rooms() []string {
	if r.local != nil {
		return r.local.Rooms()
	}
	return append([]string(nil), r.rooms...)
}

func (r *RemoteSocket) Data() map[string]any {
	if r.local != nil {
		return r.local.AllData()
	}
	cp := make(map[string]any, len(r.data))
	for k, v := range r.data {
		cp[k] = v
	}
	return cp
}

// IsLocal reports whether this socket resides on the current server instance (true) or a remote cluster peer (false).
func (r *RemoteSocket) IsLocal() bool { return r.local != nil }

// LocalSocket returns the live local *Socket when IsLocal is true, or nil for remote cluster peer sockets.
func (r *RemoteSocket) LocalSocket() *Socket { return r.local }

// Timeout returns a copy of this RemoteSocket configured with an ack timeout.
func (r *RemoteSocket) Timeout(d time.Duration) *RemoteSocket {
	cp := *r
	cp.timeout = d
	cp.hasTimeout = true
	if cp.target != nil {
		cp.target = r.target.Timeout(d)
	}
	return &cp
}

func (r *RemoteSocket) localEmitOptions() EmitOptions {
	var opts EmitOptions
	if r.target != nil {
		opts.Volatile = r.target.flags.Volatile
		opts.Compress = r.target.flags.Compress
		if r.target.hasTimeout {
			opts.Timeout = r.target.timeout
			opts.TimeoutSet = true
		}
	}
	if r.hasTimeout {
		opts.Timeout = r.timeout
		opts.TimeoutSet = true
	}
	return opts
}

func (r *RemoteSocket) Send(args ...any) error {
	return r.Emit("message", args...)
}

func (r *RemoteSocket) Write(args ...any) error {
	return r.Send(args...)
}

func (r *RemoteSocket) Emit(event string, args ...any) error {
	if r.local != nil {
		return r.local.WithOptions(r.localEmitOptions()).Emit(event, args...)
	}
	return r.target.Emit(event, args...)
}

func (r *RemoteSocket) SendWithAck(ctx context.Context, args ...any) (AckResult, error) {
	return r.EmitWithAck(ctx, "message", args...)
}

func (r *RemoteSocket) WriteWithAck(ctx context.Context, args ...any) (AckResult, error) {
	return r.SendWithAck(ctx, args...)
}

func (r *RemoteSocket) EmitWithAck(ctx context.Context, event string, args ...any) (AckResult, error) {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && (r.hasTimeout || (r.target != nil && r.target.hasTimeout)) {
			return AckResult{}, ErrAckTimeout
		}
		return AckResult{}, err
	}
	if r.local != nil {
		opts := r.localEmitOptions()
		res, err := r.local.WithOptions(opts).EmitWithAck(ctx, event, args...)
		if len(res) > 0 {
			return res[0], err
		}
		return AckResult{}, err
	}
	if r.target.hasTimeout {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.target.timeout)
		defer cancel()
	}
	return r.target.emitSingleWithAck(ctx, event, args...)
}

func (r *RemoteSocket) Join(rooms ...string) error {
	if r.local != nil {
		return r.local.Join(rooms...)
	}
	return r.target.SocketsJoin(rooms...)
}

func (r *RemoteSocket) Leave(rooms ...string) error {
	if r.local != nil {
		return r.local.Leave(rooms...)
	}
	return r.target.SocketsLeave(rooms...)
}

func (r *RemoteSocket) Disconnect(closeTransport bool) error {
	if r.local != nil {
		return r.local.Disconnect(closeTransport)
	}
	return r.target.DisconnectSockets(closeTransport)
}

// Adapter abstracts room membership, broadcasting, and bulk operations for a Namespace.
// The default implementation is MemoryAdapter.
type Adapter interface {
	Init() error
	Close() error

	AddAll(sid string, rooms ...string) error
	Del(sid string, room string) error
	DelAll(sid string) error
	Rooms(sid string) []string
	SocketIDs(rooms ...string) []string

	Broadcast(pkt EncodedPacket, opts BroadcastOptions) error
	BroadcastWithAck(
		ctx context.Context,
		pkt EncodedPacket,
		ackID int,
		opts BroadcastOptions,
		onClientCount func(count int),
		onAck func(res AckResult),
		onTargetGone func(),
	) error

	AddSockets(opts BroadcastOptions, rooms ...string) error
	DelSockets(opts BroadcastOptions, rooms ...string) error
	DisconnectSockets(opts BroadcastOptions, closeTransport bool) error
	FetchSockets(ctx context.Context, opts BroadcastOptions) ([]*RemoteSocket, error)
	ServerCount() int

	OnCreateRoom(fn func(room string))
	OnDeleteRoom(fn func(room string))
	OnJoinRoom(fn func(room, sid string))
	OnLeaveRoom(fn func(room, sid string))
}

type persistedPacket struct {
	id        string
	pkt       EncodedPacket
	opts      BroadcastOptions
	emittedAt time.Time
}

// MemoryAdapter is the default, thread-safe, in-memory Socket.IO room and broadcast adapter.
// It also implements SessionStore when Connection State Recovery is enabled.
type MemoryAdapter struct {
	nsp *Namespace

	mu    sync.RWMutex
	rooms map[string]map[string]struct{} // room -> set of socket IDs
	sids  map[string]map[string]struct{} // socket ID -> set of rooms

	recoveryMu               sync.Mutex
	sessions                 map[string]PersistedSession
	packets                  []persistedPacket
	evictedThrough           time.Time // latest emittedAt of packets evicted by maxBufferedPackets
	maxDisconnectionDuration time.Duration
	maxBufferedPackets       int
	initialized              bool
	closed                   bool
	cleanupStop              chan struct{}
}

// NewMemoryAdapter constructs an in-memory Adapter bound to nsp.
func NewMemoryAdapter(nsp *Namespace) *MemoryAdapter {
	return &MemoryAdapter{
		nsp:   nsp,
		rooms: make(map[string]map[string]struct{}),
		sids:  make(map[string]map[string]struct{}),
	}
}

func (m *MemoryAdapter) Init() error {
	if m.nsp != nil && m.nsp.server != nil && m.nsp.server.rc.recoveryEnabled {
		m.recoveryMu.Lock()
		if m.closed || m.initialized {
			m.recoveryMu.Unlock()
			return nil
		}
		m.initialized = true
		m.sessions = make(map[string]PersistedSession)
		m.packets = nil
		m.maxDisconnectionDuration = m.nsp.server.rc.recoveryMaxDur
		m.maxBufferedPackets = m.nsp.server.rc.recoveryMaxBuf
		m.cleanupStop = make(chan struct{})
		stopCh := m.cleanupStop
		maxDur := m.maxDisconnectionDuration
		m.recoveryMu.Unlock()

		interval := 60 * time.Second
		if maxDur > 0 && maxDur < interval {
			interval = maxDur
			if interval < 25*time.Millisecond {
				interval = 25 * time.Millisecond
			}
		}
		go m.recoveryCleanupLoop(stopCh, interval)
	}
	return nil
}

func (m *MemoryAdapter) Close() error {
	m.recoveryMu.Lock()
	m.closed = true
	if m.cleanupStop != nil {
		close(m.cleanupStop)
		m.cleanupStop = nil
	}
	m.recoveryMu.Unlock()
	return nil
}

func (m *MemoryAdapter) recoveryCleanupLoop(stopCh <-chan struct{}, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			m.pruneExpiredRecovery()
		}
	}
}

func (m *MemoryAdapter) pruneExpiredRecovery() {
	m.recoveryMu.Lock()
	defer m.recoveryMu.Unlock()
	if m.maxDisconnectionDuration <= 0 {
		return
	}
	threshold := time.Now().Add(-m.maxDisconnectionDuration)
	for pid, sess := range m.sessions {
		if sess.DisconnectedAt.Before(threshold) {
			delete(m.sessions, pid)
		}
	}
	for i := len(m.packets) - 1; i >= 0; i-- {
		if m.packets[i].emittedAt.Before(threshold) {
			m.packets = m.packets[i+1:]
			break
		}
	}
}

func (m *MemoryAdapter) PersistSession(session PersistedSession) error {
	m.recoveryMu.Lock()
	defer m.recoveryMu.Unlock()
	if m.sessions == nil {
		m.sessions = make(map[string]PersistedSession)
	}
	if session.DisconnectedAt.IsZero() {
		session.DisconnectedAt = time.Now()
	}
	session.Rooms = append([]string(nil), session.Rooms...)
	session.Data = cloneAnyMap(session.Data)
	m.sessions[session.PID] = session
	return nil
}

func (m *MemoryAdapter) syncRecoveryLimitsLocked() {
	if m.maxDisconnectionDuration == 0 && m.nsp != nil && m.nsp.server != nil && m.nsp.server.rc.recoveryEnabled {
		m.maxDisconnectionDuration = m.nsp.server.rc.recoveryMaxDur
		if m.maxBufferedPackets == 0 {
			m.maxBufferedPackets = m.nsp.server.rc.recoveryMaxBuf
		}
	}
}

func (m *MemoryAdapter) RecordPacket(offset string, pkt EncodedPacket, opts BroadcastOptions) error {
	if offset == "" {
		return nil
	}
	m.recoveryMu.Lock()
	defer m.recoveryMu.Unlock()
	m.syncRecoveryLimitsLocked()
	now := time.Now()
	// Deduplicate by offset so identical offsets are never replayed twice.
	for i := len(m.packets) - 1; i >= 0; i-- {
		if m.packets[i].id == offset {
			return nil
		}
	}
	m.packets = append(m.packets, persistedPacket{
		id:        offset,
		pkt:       cloneEncodedPacket(pkt),
		opts:      cloneBroadcastOptions(opts),
		emittedAt: now,
	})
	// Enforce maxBufferedPackets cap when configured (> 0).
	if m.maxBufferedPackets > 0 && len(m.packets) > m.maxBufferedPackets {
		excess := len(m.packets) - m.maxBufferedPackets
		if lastEvicted := m.packets[excess-1].emittedAt; lastEvicted.After(m.evictedThrough) {
			m.evictedThrough = lastEvicted
		}
		m.packets = append([]persistedPacket(nil), m.packets[excess:]...)
	}
	// Opportunistically prune expired prefix when buffer grows.
	if m.maxDisconnectionDuration > 0 && len(m.packets) > 256 {
		threshold := now.Add(-m.maxDisconnectionDuration)
		cut := 0
		for cut < len(m.packets) && m.packets[cut].emittedAt.Before(threshold) {
			cut++
		}
		if cut > 0 {
			if lastCut := m.packets[cut-1].emittedAt; lastCut.After(m.evictedThrough) {
				m.evictedThrough = lastCut
			}
			m.packets = append([]persistedPacket(nil), m.packets[cut:]...)
		}
	}
	return nil
}

// DeleteSession removes a persisted session by pid once recovery completes.
func (m *MemoryAdapter) DeleteSession(pid string) error {
	m.recoveryMu.Lock()
	delete(m.sessions, pid)
	m.recoveryMu.Unlock()
	return nil
}

func (m *MemoryAdapter) RestoreSession(pid string, offset string) (*RestoredSession, bool) {
	m.recoveryMu.Lock()
	defer m.recoveryMu.Unlock()
	if m.sessions == nil {
		return nil, false
	}
	sess, ok := m.sessions[pid]
	if !ok {
		return nil, false
	}
	now := time.Now()
	if m.maxDisconnectionDuration > 0 && now.Sub(sess.DisconnectedAt) > m.maxDisconnectionDuration {
		delete(m.sessions, pid)
		return nil, false
	}

	roomSet := make(map[string]struct{}, len(sess.Rooms))
	for _, r := range sess.Rooms {
		roomSet[r] = struct{}{}
	}

	// Match official SessionAwareAdapter.restoreSession (in-memory-adapter.ts:461-465):
	// offset must match a recorded packet.id exactly; empty or missing offset cannot recover.
	if offset == "" {
		return nil, false
	}
	idx := -1
	for i := range m.packets {
		if m.packets[i].id == offset {
			idx = i
			break
		}
	}
	if idx == -1 {
		return nil, false
	}
	startIdx := idx + 1

	missed := make([]EncodedPacket, 0)
	for i := startIdx; i < len(m.packets); i++ {
		p := m.packets[i]
		if m.maxDisconnectionDuration > 0 && now.Sub(p.emittedAt) > m.maxDisconnectionDuration {
			continue
		}
		if shouldIncludePacket(roomSet, p.opts) {
			missed = append(missed, cloneEncodedPacket(p.pkt))
		}
	}
	return &RestoredSession{
		SID:           sess.SID,
		PID:           sess.PID,
		Rooms:         append([]string(nil), sess.Rooms...),
		Data:          cloneAnyMap(sess.Data),
		MissedPackets: missed,
	}, true
}

func shouldIncludePacket(sessionRooms map[string]struct{}, opts BroadcastOptions) bool {
	included := len(opts.Rooms) == 0
	if !included {
		for _, r := range opts.Rooms {
			if _, ok := sessionRooms[r]; ok {
				included = true
				break
			}
		}
	}
	if !included {
		return false
	}
	for _, ex := range opts.Except {
		if _, ok := sessionRooms[ex]; ok {
			return false
		}
	}
	return true
}

func cloneAnyMap(src map[string]any) map[string]any {
	cp := make(map[string]any, len(src))
	for k, v := range src {
		cp[k] = v
	}
	return cp
}

func cloneEncodedPacket(pkt EncodedPacket) EncodedPacket {
	bins := make([][]byte, len(pkt.Binaries))
	for i, b := range pkt.Binaries {
		cp := make([]byte, len(b))
		copy(cp, b)
		bins[i] = cp
	}
	return EncodedPacket{
		Header:   pkt.Header,
		Binaries: bins,
	}
}

func cloneBroadcastOptions(opts BroadcastOptions) BroadcastOptions {
	var comp *bool
	if opts.Flags.Compress != nil {
		v := *opts.Flags.Compress
		comp = &v
	}
	return BroadcastOptions{
		Rooms:                 append([]string(nil), opts.Rooms...),
		Except:                append([]string(nil), opts.Except...),
		SessionOffset:         opts.SessionOffset,
		SessionOffsetAppended: opts.SessionOffsetAppended,
		Flags: BroadcastFlags{
			Volatile: opts.Flags.Volatile,
			Compress: comp,
			Local:    opts.Flags.Local,
			Timeout:  opts.Flags.Timeout,
		},
	}
}

func (m *MemoryAdapter) ServerCount() int { return 1 }

func (m *MemoryAdapter) AddAll(sid string, rooms ...string) error {
	if len(rooms) == 0 {
		return nil
	}
	var createEvents []string
	var joinEvents [][2]string

	m.mu.Lock()
	sidRooms, ok := m.sids[sid]
	if !ok {
		sidRooms = make(map[string]struct{})
		m.sids[sid] = sidRooms
	}
	for _, room := range rooms {
		roomSet, exists := m.rooms[room]
		if !exists {
			roomSet = make(map[string]struct{})
			m.rooms[room] = roomSet
			createEvents = append(createEvents, room)
		}
		if _, inRoom := roomSet[sid]; !inRoom {
			roomSet[sid] = struct{}{}
			sidRooms[room] = struct{}{}
			joinEvents = append(joinEvents, [2]string{room, sid})
		}
	}
	m.mu.Unlock()

	if m.nsp != nil {
		m.nsp.fireCreateRooms(createEvents)
		m.nsp.fireJoinRooms(joinEvents)
	}
	return nil
}

func (m *MemoryAdapter) Del(sid string, room string) error {
	var left bool
	var deleted bool

	m.mu.Lock()
	if sidRooms, ok := m.sids[sid]; ok {
		if _, has := sidRooms[room]; has {
			delete(sidRooms, room)
			left = true
		}
		if len(sidRooms) == 0 {
			delete(m.sids, sid)
		}
	}
	if roomSet, ok := m.rooms[room]; ok {
		delete(roomSet, sid)
		if len(roomSet) == 0 {
			delete(m.rooms, room)
			deleted = true
		}
	}
	m.mu.Unlock()

	if m.nsp != nil {
		if left {
			m.nsp.fireLeaveRoom(room, sid)
		}
		if deleted {
			m.nsp.fireDeleteRoom(room)
		}
	}
	return nil
}

func (m *MemoryAdapter) DelAll(sid string) error {
	var leaveEvents [][2]string
	var deleteEvents []string

	m.mu.Lock()
	if sidRooms, ok := m.sids[sid]; ok {
		for room := range sidRooms {
			leaveEvents = append(leaveEvents, [2]string{room, sid})
			if roomSet, exists := m.rooms[room]; exists {
				delete(roomSet, sid)
				if len(roomSet) == 0 {
					delete(m.rooms, room)
					deleteEvents = append(deleteEvents, room)
				}
			}
		}
		delete(m.sids, sid)
	}
	m.mu.Unlock()

	if m.nsp != nil {
		for _, ev := range leaveEvents {
			m.nsp.fireLeaveRoom(ev[0], ev[1])
		}
		m.nsp.fireDeleteRooms(deleteEvents)
	}
	return nil
}

func (m *MemoryAdapter) Rooms(sid string) []string {
	m.mu.RLock()
	sidRooms, ok := m.sids[sid]
	if !ok || len(sidRooms) == 0 {
		m.mu.RUnlock()
		return []string{}
	}
	out := make([]string, 0, len(sidRooms))
	for r := range sidRooms {
		out = append(out, r)
	}
	m.mu.RUnlock()
	sort.Strings(out)
	return out
}

func (m *MemoryAdapter) SocketIDs(rooms ...string) []string {
	m.mu.RLock()
	seen := make(map[string]struct{})
	if len(rooms) == 0 {
		for sid := range m.sids {
			seen[sid] = struct{}{}
		}
	} else {
		for _, room := range rooms {
			for sid := range m.rooms[room] {
				seen[sid] = struct{}{}
			}
		}
	}
	m.mu.RUnlock()

	out := make([]string, 0, len(seen))
	for sid := range seen {
		out = append(out, sid)
	}
	sort.Strings(out)
	return out
}

func (m *MemoryAdapter) resolveTargetsLocked(opts BroadcastOptions) []*Socket {
	exceptSids := make(map[string]struct{})
	for _, exRoom := range opts.Except {
		for sid := range m.rooms[exRoom] {
			exceptSids[sid] = struct{}{}
		}
	}

	targetIDs := make(map[string]struct{})
	if len(opts.Rooms) > 0 {
		for _, room := range opts.Rooms {
			for sid := range m.rooms[room] {
				if _, excluded := exceptSids[sid]; !excluded {
					targetIDs[sid] = struct{}{}
				}
			}
		}
	} else {
		for sid := range m.sids {
			if _, excluded := exceptSids[sid]; !excluded {
				targetIDs[sid] = struct{}{}
			}
		}
	}

	targets := make([]*Socket, 0, len(targetIDs))
	for sid := range targetIDs {
		if sock := m.nsp.getSocket(sid); sock != nil {
			targets = append(targets, sock)
		}
	}
	return targets
}

func (m *MemoryAdapter) Broadcast(pkt EncodedPacket, opts BroadcastOptions) error {
	m.mu.RLock()
	targets := m.resolveTargetsLocked(opts)
	m.mu.RUnlock()

	omitTrailingOffset := opts.SessionOffsetAppended
	for _, sock := range targets {
		if !sock.Connected() {
			continue
		}
		sock.fireAnyOutgoingEncodedPacket(pkt, omitTrailingOffset)
		_ = sock.sendEncoded(pkt, opts.Flags)
	}
	return nil
}

func (m *MemoryAdapter) BroadcastWithAck(
	ctx context.Context,
	pkt EncodedPacket,
	ackID int,
	opts BroadcastOptions,
	onClientCount func(count int),
	onAck func(res AckResult),
	onTargetGone func(),
) error {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && (opts.Flags.TimeoutSet || opts.Flags.Timeout > 0) {
			return ErrAckTimeout
		}
		return err
	}
	m.mu.RLock()
	targets := m.resolveTargetsLocked(opts)
	m.mu.RUnlock()

	omitTrailingOffset := opts.SessionOffsetAppended
	activeTargets := make([]*Socket, 0, len(targets))
	var (
		gateMu        sync.Mutex
		countReported bool
		earlyGone     int
	)
	wrappedGone := func() {
		gateMu.Lock()
		if !countReported {
			earlyGone++
			gateMu.Unlock()
			return
		}
		gateMu.Unlock()
		if onTargetGone != nil {
			onTargetGone()
		}
	}
	for _, sock := range targets {
		if !sock.Connected() {
			continue
		}
		if !sock.tryRegisterBroadcastAck(ackID, onAck, wrappedGone) {
			continue
		}
		sock.fireAnyOutgoingEncodedPacket(pkt, omitTrailingOffset)
		if err := sock.sendEncoded(pkt, opts.Flags); err != nil {
			sock.unregisterAck(ackID)
			if onTargetGone != nil {
				onTargetGone()
			}
			continue
		}
		activeTargets = append(activeTargets, sock)
	}

	gateMu.Lock()
	countReported = true
	effectiveCount := len(activeTargets) - earlyGone
	if effectiveCount < 0 {
		effectiveCount = 0
	}
	if onClientCount != nil {
		onClientCount(effectiveCount)
	}
	gateMu.Unlock()
	if len(activeTargets) == 0 {
		return nil
	}

	go func() {
		<-ctx.Done()
		for _, sock := range activeTargets {
			sock.unregisterAck(ackID)
		}
	}()
	return nil
}

func (m *MemoryAdapter) AddSockets(opts BroadcastOptions, rooms ...string) error {
	m.mu.RLock()
	targets := m.resolveTargetsLocked(opts)
	m.mu.RUnlock()

	for _, sock := range targets {
		_ = sock.Join(rooms...)
	}
	return nil
}

func (m *MemoryAdapter) DelSockets(opts BroadcastOptions, rooms ...string) error {
	m.mu.RLock()
	targets := m.resolveTargetsLocked(opts)
	m.mu.RUnlock()

	for _, sock := range targets {
		for _, room := range rooms {
			_ = sock.Leave(room)
		}
	}
	return nil
}

func (m *MemoryAdapter) DisconnectSockets(opts BroadcastOptions, closeTransport bool) error {
	m.mu.RLock()
	targets := m.resolveTargetsLocked(opts)
	m.mu.RUnlock()

	for _, sock := range targets {
		_ = sock.Disconnect(closeTransport)
	}
	return nil
}

func (m *MemoryAdapter) FetchSockets(ctx context.Context, opts BroadcastOptions) ([]*RemoteSocket, error) {
	m.mu.RLock()
	targets := m.resolveTargetsLocked(opts)
	m.mu.RUnlock()

	out := make([]*RemoteSocket, 0, len(targets))
	for _, sock := range targets {
		if !sock.Connected() {
			continue
		}
		rooms := sock.Rooms()
		targetOp := newBroadcastOperator(m.nsp, BroadcastOptions{
			Rooms: []string{sock.ID()},
		})
		if opts.Flags.Volatile {
			targetOp = targetOp.Volatile()
		}
		if opts.Flags.Compress != nil {
			targetOp = targetOp.Compress(*opts.Flags.Compress)
		}
		if opts.Flags.Local {
			targetOp = targetOp.Local()
		}
		if opts.Flags.TimeoutSet || opts.Flags.Timeout > 0 {
			targetOp = targetOp.Timeout(opts.Flags.Timeout)
		}
		hasT := opts.Flags.TimeoutSet || opts.Flags.Timeout > 0
		out = append(out, &RemoteSocket{
			id:         sock.ID(),
			handshake:  sock.Handshake(),
			rooms:      rooms,
			data:       sock.AllData(),
			target:     targetOp,
			local:      sock,
			timeout:    opts.Flags.Timeout,
			hasTimeout: hasT,
		})
	}
	return out, nil
}

func (m *MemoryAdapter) OnCreateRoom(fn func(room string)) {
	if m.nsp != nil {
		m.nsp.addCreateRoomHook(fn)
	}
}

func (m *MemoryAdapter) OnDeleteRoom(fn func(room string)) {
	if m.nsp != nil {
		m.nsp.addDeleteRoomHook(fn)
	}
}

func (m *MemoryAdapter) OnJoinRoom(fn func(room, sid string)) {
	if m.nsp != nil {
		m.nsp.addJoinRoomHook(fn)
	}
}

func (m *MemoryAdapter) OnLeaveRoom(fn func(room, sid string)) {
	if m.nsp != nil {
		m.nsp.addLeaveRoomHook(fn)
	}
}
