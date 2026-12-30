package redisbus

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/redis/go-redis/v9"
)

// SessionStoreOptions configures a RedisSessionStore implementing socketio.SessionStore.
type SessionStoreOptions struct {
	// KeyPrefix is prepended to all Redis keys (default: "socketio").
	KeyPrefix string

	// SessionTTL is the TTL applied to persisted disconnected sessions.
	// 0 defaults to 2m; negative (e.g. -1) clamps to 0 (immediate expiry).
	SessionTTL time.Duration

	// DefaultPacketTTL is used when RecordPacket is called with ttl == 0 (default: 2m).
	// Negative clamps to 0 (immediate expiry).
	DefaultPacketTTL time.Duration

	// MaxPacketsPerNamespace bounds the number of recent broadcast packets kept per
	// namespace for Connection State Recovery replay (default: 1000).
	// Negative disables trimming (not recommended in production).
	MaxPacketsPerNamespace int

	// OpTimeout bounds Redis operations when the caller's context has no deadline (default: 5s).
	OpTimeout time.Duration
}

func (o SessionStoreOptions) withDefaults() SessionStoreOptions {
	if o.KeyPrefix == "" {
		o.KeyPrefix = DefaultKeyPrefix
	}
	if o.SessionTTL == 0 {
		o.SessionTTL = DefaultSessionTTL
	} else if o.SessionTTL < 0 {
		o.SessionTTL = 0
	}
	if o.DefaultPacketTTL == 0 {
		o.DefaultPacketTTL = DefaultSessionTTL
	} else if o.DefaultPacketTTL < 0 {
		o.DefaultPacketTTL = 0
	}
	if o.MaxPacketsPerNamespace == 0 {
		o.MaxPacketsPerNamespace = DefaultMaxPacketsPerNamespace
	}
	if o.OpTimeout <= 0 {
		o.OpTimeout = DefaultOpTimeout
	}
	return o
}

var recordPacketLua = redis.NewScript(`
local listKey = KEYS[1]
local hashKey = KEYS[2]
local offset = ARGV[1]
local payload = ARGV[2]
local maxLen = tonumber(ARGV[3])
local ttlMs = tonumber(ARGV[4])

if redis.call('HEXISTS', hashKey, offset) == 0 then
	redis.call('RPUSH', listKey, offset)
end
redis.call('HSET', hashKey, offset, payload)

local evictedCount = 0
if maxLen > 0 then
	local len = redis.call('LLEN', listKey)
	if len > maxLen then
		local excess = len - maxLen
		local evicted = redis.call('LRANGE', listKey, 0, excess - 1)
		redis.call('LTRIM', listKey, excess, -1)
		for i = 1, #evicted do
			redis.call('HDEL', hashKey, evicted[i])
		end
		evictedCount = #evicted
	end
end

if ttlMs > 0 then
	redis.call('PEXPIRE', listKey, ttlMs)
	redis.call('PEXPIRE', hashKey, ttlMs)
end
return evictedCount
`)

var fetchMissedPacketsLua = redis.NewScript(`
local listKey = KEYS[1]
local hashKey = KEYS[2]
local target = ARGV[1]

local items = redis.call('LRANGE', listKey, 0, -1)
local idx = 0
for i = 1, #items do
	if items[i] == target then
		idx = i
		break
	end
end
if idx == 0 then
	return nil
end

local out = {}
for i = idx + 1, #items do
	local val = redis.call('HGET', hashKey, items[i])
	if val then
		out[#out + 1] = val
	end
end
return out
`)

type persistedSessionRecord struct {
	SID              string   `json:"sid"`
	PID              string   `json:"pid"`
	Rooms            []string `json:"rooms,omitempty"`
	Data             any      `json:"data,omitempty"`
	DisconnectedAtMs int64    `json:"disconnectedAtMs"`
}

type persistedPacketRecord struct {
	Offset      string          `json:"offset"`
	Data        json.RawMessage `json:"data,omitempty"`
	Rooms       []socketio.Room `json:"rooms,omitempty"`
	Except      []socketio.Room `json:"except,omitempty"`
	Volatile    bool            `json:"volatile,omitempty"`
	ExpiresAtMs int64           `json:"expiresAtMs"`
}

// RedisSessionStore implements socketio.SessionStore backed by Redis for cross-node
// Connection State Recovery.
//
// Each namespace's keys share a Redis Cluster hash tag ("{<prefix>:nsp:<encodedNSP>}"),
// so atomic Lua scripts and commands work seamlessly across standalone Redis, Sentinel,
// and Redis Cluster deployments.
type RedisSessionStore struct {
	client             redis.UniversalClient
	opts               SessionStoreOptions
	keyPrefix          string
	sessionTTL         time.Duration
	explicitSessionTTL bool
	packetTTL          time.Duration
	maxPackets         int
	opTimeout          time.Duration

	closed         atomic.Bool
	persistedCount atomic.Int64
	recordedCount  atomic.Int64
	restoredCount  atomic.Int64
	deletedCount   atomic.Int64
	evictedCount   atomic.Int64
	errorCount     atomic.Int64
}

// SessionStoreStats is a point-in-time operational snapshot of RedisSessionStore state.
type SessionStoreStats struct {
	Closed            bool
	PersistedSessions int64
	RecordedPackets   int64
	RestoredSessions  int64
	DeletedSessions   int64
	EvictedPackets    int64
	Errors            int64
}

var _ socketio.SessionStore = (*RedisSessionStore)(nil)

// NewRedisSessionStore constructs a RedisSessionStore backed by client.
// The caller retains ownership of client and is responsible for closing it.
func NewRedisSessionStore(client redis.UniversalClient, opts SessionStoreOptions) (*RedisSessionStore, error) {
	if client == nil {
		return nil, ErrNilClient
	}
	cfg := opts.withDefaults()
	return &RedisSessionStore{
		client:             client,
		opts:               cfg,
		keyPrefix:          cfg.KeyPrefix,
		sessionTTL:         cfg.SessionTTL,
		explicitSessionTTL: opts.SessionTTL != 0,
		packetTTL:          cfg.DefaultPacketTTL,
		maxPackets:         cfg.MaxPacketsPerNamespace,
		opTimeout:          cfg.OpTimeout,
	}, nil
}

// Close marks this session store closed (subsequent operations return ErrStoreClosed).
// It does NOT close the redis.UniversalClient passed to NewRedisSessionStore.
func (s *RedisSessionStore) Close() error {
	s.closed.Store(true)
	return nil
}

// Ping verifies connectivity to the underlying Redis server (ideal for /readyz health checks).
func (s *RedisSessionStore) Ping(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if s.closed.Load() {
		return ErrStoreClosed
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()
	return s.client.Ping(opCtx).Err()
}

// Stats returns a thread-safe point-in-time operational snapshot of this RedisSessionStore.
func (s *RedisSessionStore) Stats() SessionStoreStats {
	return SessionStoreStats{
		Closed:            s.closed.Load(),
		PersistedSessions: s.persistedCount.Load(),
		RecordedPackets:   s.recordedCount.Load(),
		RestoredSessions:  s.restoredCount.Load(),
		DeletedSessions:   s.deletedCount.Load(),
		EvictedPackets:    s.evictedCount.Load(),
		Errors:            s.errorCount.Load(),
	}
}

// SessionKey returns the Redis key used to persist session pid in namespace nsp.
func (s *RedisSessionStore) SessionKey(nsp string, pid socketio.PrivateSessionID) string {
	return s.nspTag(nsp) + ":sess:" + encodeKeyPart(pid)
}

// PacketKeys returns the (listKey, hashKey) pair used to store broadcast packets in namespace nsp.
func (s *RedisSessionStore) PacketKeys(nsp string) (listKey, hashKey string) {
	tag := s.nspTag(nsp)
	return tag + ":pkts:list", tag + ":pkts:data"
}

func (s *RedisSessionStore) nspTag(nsp string) string {
	return "{" + s.keyPrefix + ":nsp:" + encodeKeyPart(normalizeNSP(nsp)) + "}"
}

func (s *RedisSessionStore) effectiveSessionTTL(recoveryMaxDur time.Duration) time.Duration {
	if recoveryMaxDur < 0 {
		return 0
	}
	if recoveryMaxDur == 0 {
		return s.sessionTTL
	}
	if s.explicitSessionTTL {
		return min(s.sessionTTL, recoveryMaxDur)
	}
	return recoveryMaxDur
}

// PersistSession stores a disconnected client's session in Redis with TTL.
func (s *RedisSessionStore) PersistSession(ctx context.Context, nsp string, session socketio.SessionToPersist) error {
	return s.PersistSessionWithTTL(ctx, nsp, session, 0)
}

// PersistSessionWithTTL stores a disconnected client's session in Redis, coordinating the TTL
// with recoveryMaxDur (from socketio.RecoveryConfig.MaxDisconnectionDuration).
func (s *RedisSessionStore) PersistSessionWithTTL(ctx context.Context, nsp string, session socketio.SessionToPersist, ttl time.Duration) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if session.PID == "" {
		return nil
	}

	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	effTTL := s.effectiveSessionTTL(ttl)
	key := s.SessionKey(nsp, session.PID)
	if effTTL <= 0 {
		return s.client.Del(opCtx, key).Err()
	}

	encodedData, err := socketio.EncodeClusterValue(session.Data)
	if err != nil {
		return err
	}
	var dataRaw any
	if len(encodedData) > 0 && string(encodedData) != "null" {
		dataRaw = json.RawMessage(encodedData)
	}

	rooms := make([]socketio.Room, len(session.Rooms))
	copy(rooms, session.Rooms)

	rec := persistedSessionRecord{
		SID:              session.SID,
		PID:              session.PID,
		Rooms:            rooms,
		Data:             dataRaw,
		DisconnectedAtMs: time.Now().UnixMilli(),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := s.client.Set(opCtx, key, raw, effTTL).Err(); err != nil {
		s.errorCount.Add(1)
		return err
	}
	s.persistedCount.Add(1)
	return nil
}

// DeleteSession removes a persisted recoverable session for pid in namespace nsp (e.g. on logout or revocation).
// Deleting a non-existent or empty pid is a no-op.
func (s *RedisSessionStore) DeleteSession(ctx context.Context, nsp string, pid socketio.PrivateSessionID) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if pid == "" {
		return nil
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.client.Del(opCtx, s.SessionKey(nsp, pid)).Err(); err != nil {
		s.errorCount.Add(1)
		return err
	}
	s.deletedCount.Add(1)
	return nil
}

// ClearNamespace removes all retained recovery packets (list and hash) for namespace nsp.
func (s *RedisSessionStore) ClearNamespace(ctx context.Context, nsp string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if s.closed.Load() {
		return ErrStoreClosed
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()
	listKey, hashKey := s.PacketKeys(nsp)
	if err := s.client.Del(opCtx, listKey, hashKey).Err(); err != nil {
		s.errorCount.Add(1)
		return err
	}
	return nil
}

// RecordPacket appends a broadcast packet under offset so disconnected clients can replay missed events.
// Recording the same offset multiple times is idempotent.
func (s *RedisSessionStore) RecordPacket(
	ctx context.Context,
	nsp string,
	offset socketio.Offset,
	data []any,
	opts socketio.BroadcastOptions,
	ttl time.Duration,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if offset == "" {
		return nil
	}

	effTTL := ttl
	if effTTL == 0 {
		effTTL = s.packetTTL
	} else if effTTL < 0 {
		effTTL = 0
	}
	if effTTL <= 0 {
		return nil
	}

	encodedData, err := socketio.EncodeClusterValue(data)
	if err != nil {
		return err
	}

	rooms := make([]socketio.Room, 0, len(opts.Rooms))
	for r := range opts.Rooms {
		rooms = append(rooms, r)
	}
	except := make([]socketio.Room, 0, len(opts.Except))
	for r := range opts.Except {
		except = append(except, r)
	}

	rec := persistedPacketRecord{
		Offset:      offset,
		Data:        json.RawMessage(encodedData),
		Rooms:       rooms,
		Except:      except,
		Volatile:    opts.Flags.Volatile,
		ExpiresAtMs: time.Now().Add(effTTL).UnixMilli(),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}

	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	listKey, hashKey := s.PacketKeys(nsp)
	ttlMs := max(int64(1), effTTL.Milliseconds())
	evicted, err := recordPacketLua.Run(
		opCtx,
		s.client,
		[]string{listKey, hashKey},
		offset,
		raw,
		s.maxPackets,
		ttlMs,
	).Int64()
	if err != nil {
		s.errorCount.Add(1)
		return err
	}
	s.recordedCount.Add(1)
	if evicted > 0 {
		s.evictedCount.Add(evicted)
	}
	return nil
}

// RestoreSession restores session pid in namespace nsp and replays all non-expired missed packets
// emitted after offset that match the session's rooms.
// Returns (nil, nil) when the session or offset is absent or expired.
func (s *RedisSessionStore) RestoreSession(
	ctx context.Context,
	nsp string,
	pid socketio.PrivateSessionID,
	offset socketio.Offset,
) (*socketio.Session, error) {
	return s.RestoreSessionWithTTL(ctx, nsp, pid, offset, 0)
}

// RestoreSessionWithTTL restores session pid in namespace nsp, enforcing recoveryMaxDur alongside SessionTTL.
func (s *RedisSessionStore) RestoreSessionWithTTL(
	ctx context.Context,
	nsp string,
	pid socketio.PrivateSessionID,
	offset socketio.Offset,
	maxDur time.Duration,
) (*socketio.Session, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if s.closed.Load() {
		return nil, ErrStoreClosed
	}
	if pid == "" || offset == "" {
		return nil, nil
	}

	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	sessKey := s.SessionKey(nsp, pid)
	rawSess, err := s.client.Get(opCtx, sessKey).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		s.errorCount.Add(1)
		return nil, err
	}

	var rec persistedSessionRecord
	if err := json.Unmarshal(rawSess, &rec); err != nil {
		s.errorCount.Add(1)
		return nil, err
	}

	effTTL := s.effectiveSessionTTL(maxDur)
	nowMs := time.Now().UnixMilli()
	if effTTL <= 0 || (rec.DisconnectedAtMs > 0 && nowMs >= rec.DisconnectedAtMs+effTTL.Milliseconds()) {
		_ = s.client.Del(opCtx, sessKey).Err()
		return nil, nil
	}

	listKey, hashKey := s.PacketKeys(nsp)
	rawPkts, err := fetchMissedPacketsLua.Run(opCtx, s.client, []string{listKey, hashKey}, offset).StringSlice()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		s.errorCount.Add(1)
		return nil, err
	}

	var decodedData any
	if rec.Data != nil {
		rawData, mErr := json.Marshal(rec.Data)
		if mErr != nil {
			return nil, mErr
		}
		decodedData, err = socketio.DecodeClusterValue(rawData)
		if err != nil {
			return nil, err
		}
	}

	roomsCopy := make([]socketio.Room, len(rec.Rooms))
	copy(roomsCopy, rec.Rooms)

	missed := make([][]any, 0, len(rawPkts))
	for _, pktRaw := range rawPkts {
		var pkt persistedPacketRecord
		if err := json.Unmarshal([]byte(pktRaw), &pkt); err != nil {
			continue
		}
		if pkt.ExpiresAtMs > 0 && nowMs > pkt.ExpiresAtMs {
			continue
		}
		pktOpts := broadcastOptionsFromRecord(pkt)
		if !socketio.ShouldIncludePacket(roomsCopy, pktOpts) {
			continue
		}
		decodedPktVal, err := socketio.DecodeClusterValue(pkt.Data)
		if err != nil {
			continue
		}
		if args, ok := decodedPktVal.([]any); ok {
			missed = append(missed, args)
		}
	}

	s.restoredCount.Add(1)
	return &socketio.Session{
		SID:           rec.SID,
		PID:           rec.PID,
		Rooms:         roomsCopy,
		Data:          decodedData,
		MissedPackets: missed,
	}, nil
}

func (s *RedisSessionStore) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, s.opTimeout)
}

func broadcastOptionsFromRecord(pkt persistedPacketRecord) socketio.BroadcastOptions {
	rooms := make(map[socketio.Room]struct{}, len(pkt.Rooms))
	for _, r := range pkt.Rooms {
		rooms[r] = struct{}{}
	}
	except := make(map[socketio.Room]struct{}, len(pkt.Except))
	for _, r := range pkt.Except {
		except[r] = struct{}{}
	}
	return socketio.BroadcastOptions{
		Rooms:  rooms,
		Except: except,
		Flags:  socketio.BroadcastFlags{Volatile: pkt.Volatile},
	}
}
