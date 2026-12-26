package redisadapter

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Stevenhwang/go-socketio/socketio"
)

type redisRecoveryPacket struct {
	ID            string                    `json:"id"`
	Pkt           socketio.EncodedPacket    `json:"pkt"`
	Opts          redisBroadcastOptionsWire `json:"opts"`
	EmittedAtMs   int64                     `json:"emittedAtMs"`
	EmittedAtNano int64                     `json:"emittedAtNano,omitempty"`
}

func (p redisRecoveryPacket) emittedTime() time.Time {
	if p.EmittedAtNano > 0 {
		return time.Unix(0, p.EmittedAtNano)
	}
	return time.UnixMilli(p.EmittedAtMs)
}

type redisPersistedSession struct {
	socketio.PersistedSession
	DataTypes map[string]string `json:"dataTypes,omitempty"`
}

type redisBroadcastOptionsWire struct {
	Rooms  []string `json:"rooms,omitempty"`
	Except []string `json:"except,omitempty"`
}

// Lua script atomically deduplicates by offset, increments seq, inserts into pkts/offsets, and refreshes TTLs.
// KEYS[1]=offsKey, KEYS[2]=seqKey, KEYS[3]=pktsKey
// ARGV[1]=offset, ARGV[2]=payload, ARGV[3]=keyTTLms
var recordPacketLua = redis.NewScript(`
if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
	return 0
end
local seq = redis.call('INCR', KEYS[2])
redis.call('ZADD', KEYS[3], seq, ARGV[2])
redis.call('ZADD', KEYS[1], seq, ARGV[1])
local ttl = tonumber(ARGV[3])
if ttl and ttl > 0 then
	redis.call('PEXPIRE', KEYS[1], ttl)
	redis.call('PEXPIRE', KEYS[2], ttl)
	redis.call('PEXPIRE', KEYS[3], ttl)
end
return seq
`)

// RecoveryStore is a Redis-backed socketio.SessionStore enabling distributed
// Connection State Recovery across multiple Socket.IO cluster nodes.
type RecoveryStore struct {
	client      redis.UniversalClient
	nsp         *socketio.Namespace
	nspName     string
	hashTag     string
	keyPrefix   string
	fallbackTTL time.Duration
	pruneTick   atomic.Uint64
}

// NewRecoveryStore constructs a Redis-backed Connection State Recovery store bound to nsp.
func NewRecoveryStore(client redis.UniversalClient, nsp *socketio.Namespace, keyPrefix string) *RecoveryStore {
	if keyPrefix == "" {
		keyPrefix = DefaultRecoveryKeyPrefix
	}
	nspName := "/"
	if nsp != nil {
		nspName = socketio.NormalizeNamespace(nsp.Name())
	}
	return &RecoveryStore{
		client:      client,
		nsp:         nsp,
		nspName:     nspName,
		hashTag:     "{" + nspName + "}",
		keyPrefix:   keyPrefix,
		fallbackTTL: socketio.DefaultRecoveryMaxDisconnectionDuration,
	}
}

func (r *RecoveryStore) maxDuration() time.Duration {
	if r.nsp != nil && r.nsp.Server() != nil {
		if d := r.nsp.Server().RecoveryMaxDisconnectionDuration(); d > 0 {
			return d
		}
	}
	if r.fallbackTTL > 0 {
		return r.fallbackTTL
	}
	return socketio.DefaultRecoveryMaxDisconnectionDuration
}

func (r *RecoveryStore) maxBufferedPackets() int {
	if r.nsp != nil && r.nsp.Server() != nil {
		return r.nsp.Server().RecoveryMaxBufferedPackets()
	}
	return 0
}

func (r *RecoveryStore) sessionKey(pid string) string {
	return r.keyPrefix + ":" + r.hashTag + ":sess:" + pid
}

func (r *RecoveryStore) packetsKey() string {
	return r.keyPrefix + ":" + r.hashTag + ":pkts"
}

func (r *RecoveryStore) offsetsKey() string {
	return r.keyPrefix + ":" + r.hashTag + ":offs"
}

func (r *RecoveryStore) seqKey() string {
	return r.keyPrefix + ":" + r.hashTag + ":seq"
}

// PersistSession stores a disconnected session in Redis with an atomic TTL matching MaxDisconnectionDuration.
func (r *RecoveryStore) PersistSession(session socketio.PersistedSession) error {
	if r.client == nil {
		return ErrNilRedisClient
	}
	if session.DisconnectedAt.IsZero() {
		session.DisconnectedAt = time.Now()
	}
	maxDur := r.maxDuration()

	// Preserve Go scalar/binary types across JSON round-trip and skip any non-JSON-serializable entries.
	dataTypes := make(map[string]string, len(session.Data))
	cleanData := make(map[string]any, len(session.Data))
	for k, v := range session.Data {
		switch tv := v.(type) {
		case int:
			dataTypes[k] = "int"
			cleanData[k] = tv
		case int64:
			dataTypes[k] = "int64"
			cleanData[k] = tv
		case float64:
			dataTypes[k] = "float64"
			cleanData[k] = tv
		case []byte:
			dataTypes[k] = "bytes"
			cleanData[k] = tv
		case bool, string:
			cleanData[k] = tv
		default:
			if _, err := json.Marshal(v); err == nil {
				cleanData[k] = v
			}
		}
	}
	session.Data = cleanData
	wire := redisPersistedSession{
		PersistedSession: session,
		DataTypes:        dataTypes,
	}
	payload, err := json.Marshal(wire)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return r.client.Set(ctx, r.sessionKey(session.PID), payload, maxDur).Err()
}

// RecordPacket stores an outgoing event packet in Redis sorted sets indexed by monotonic sequence.
// Local-only broadcasts (opts.Flags.Local == true) are never written to shared Redis state.
func (r *RecoveryStore) RecordPacket(offset string, pkt socketio.EncodedPacket, opts socketio.BroadcastOptions) error {
	if r.client == nil {
		return ErrNilRedisClient
	}
	if offset == "" || opts.Flags.Local {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	now := time.Now()
	rec := redisRecoveryPacket{
		ID:  offset,
		Pkt: pkt,
		Opts: redisBroadcastOptionsWire{
			Rooms:  append([]string(nil), opts.Rooms...),
			Except: append([]string(nil), opts.Except...),
		},
		EmittedAtMs:   now.UnixMilli(),
		EmittedAtNano: now.UnixNano(),
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}

	maxDur := r.maxDuration()
	keyTTL := maxDur * 2
	if keyTTL < time.Minute {
		keyTTL = time.Minute
	}

	// Atomically deduplicate by offset, increment seq, and insert into pkts/offsets (all share {hashTag}).
	_, err = recordPacketLua.Run(ctx, r.client, []string{r.offsetsKey(), r.seqKey(), r.packetsKey()}, offset, string(payload), keyTTL.Milliseconds()).Int64()
	if err != nil {
		return err
	}

	if maxBuf := r.maxBufferedPackets(); maxBuf > 0 {
		r.enforceMaxBuffer(ctx, maxBuf)
	}
	if r.pruneTick.Add(1)%32 == 0 {
		r.pruneExpired(ctx, maxDur)
	}
	return nil
}

func (r *RecoveryStore) enforceMaxBuffer(ctx context.Context, maxBuf int) {
	offCount, err := r.client.ZCard(ctx, r.offsetsKey()).Result()
	if err != nil || offCount <= int64(maxBuf) {
		return
	}
	excess := offCount - int64(maxBuf)
	expiredOffs, err := r.client.ZRangeWithScores(ctx, r.offsetsKey(), 0, excess-1).Result()
	if err != nil || len(expiredOffs) == 0 {
		return
	}
	maxScore := expiredOffs[len(expiredOffs)-1].Score
	pipe := r.client.Pipeline()
	pipe.ZRemRangeByScore(ctx, r.packetsKey(), "-inf", strconv.FormatFloat(maxScore, 'f', -1, 64))
	pipe.ZRemRangeByRank(ctx, r.offsetsKey(), 0, excess-1)
	_, _ = pipe.Exec(ctx)
}

// DeleteSession removes a persisted recovery session key from Redis once recovery completes.
func (r *RecoveryStore) DeleteSession(pid string) error {
	if r.client == nil || pid == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return r.client.Del(ctx, r.sessionKey(pid)).Err()
}

// RestoreSession restores a persisted session from Redis and replays all matching missed packets
// emitted after offset across ANY node in the cluster.
func (r *RecoveryStore) RestoreSession(pid string, offset string) (*socketio.RestoredSession, bool) {
	if r.client == nil || pid == "" {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sKey := r.sessionKey(pid)
	rawSess, err := r.client.Get(ctx, sKey).Bytes()
	if err != nil {
		return nil, false
	}
	var wire redisPersistedSession
	dec := json.NewDecoder(bytes.NewReader(rawSess))
	dec.UseNumber()
	if err := dec.Decode(&wire); err != nil {
		return nil, false
	}
	sess := wire.PersistedSession
	if len(sess.Data) > 0 && len(wire.DataTypes) > 0 {
		restoredData := make(map[string]any, len(sess.Data))
		for k, v := range sess.Data {
			switch wire.DataTypes[k] {
			case "int":
				if num, ok := v.(json.Number); ok {
					if iv, err := num.Int64(); err == nil {
						restoredData[k] = int(iv)
						continue
					}
				}
			case "int64":
				if num, ok := v.(json.Number); ok {
					if iv, err := num.Int64(); err == nil {
						restoredData[k] = iv
						continue
					}
				}
			case "float64":
				if num, ok := v.(json.Number); ok {
					if fv, err := num.Float64(); err == nil {
						restoredData[k] = fv
						continue
					}
				}
			case "bytes":
				if s, ok := v.(string); ok {
					if b, err := base64.StdEncoding.DecodeString(s); err == nil {
						restoredData[k] = b
						continue
					}
				}
			}
			restoredData[k] = v
		}
		sess.Data = restoredData
	}

	now := time.Now()
	maxDur := r.maxDuration()
	if maxDur > 0 && now.Sub(sess.DisconnectedAt) > maxDur {
		_ = r.client.Del(ctx, sKey).Err()
		return nil, false
	}

	var rawPackets []string
	if offset != "" {
		offScore, err := r.client.ZScore(ctx, r.offsetsKey(), offset).Result()
		if err != nil {
			// Offset not found or expired -> cannot guarantee complete recovery.
			return nil, false
		}
		min := "(" + strconv.FormatFloat(offScore, 'f', -1, 64)
		rawPackets, err = r.client.ZRangeByScore(ctx, r.packetsKey(), &redis.ZRangeBy{
			Min: min,
			Max: "+inf",
		}).Result()
		if err != nil {
			return nil, false
		}
	} else {
		rawPackets, err = r.client.ZRange(ctx, r.packetsKey(), 0, -1).Result()
		if err != nil {
			return nil, false
		}
	}

	roomSet := make(map[string]struct{}, len(sess.Rooms))
	for _, rm := range sess.Rooms {
		roomSet[rm] = struct{}{}
	}

	var cutoffTime time.Time
	if maxDur > 0 {
		cutoffTime = now.Add(-maxDur)
	}

	missed := make([]socketio.EncodedPacket, 0)
	for _, raw := range rawPackets {
		var rp redisRecoveryPacket
		if err := json.Unmarshal([]byte(raw), &rp); err != nil {
			continue
		}
		emittedAt := rp.emittedTime()
		if !cutoffTime.IsZero() && emittedAt.Before(cutoffTime) {
			continue
		}
		if offset == "" && !sess.ConnectedAt.IsZero() && emittedAt.Before(sess.ConnectedAt) {
			continue
		}
		if shouldIncludeRedisPacket(roomSet, rp.Opts) {
			missed = append(missed, rp.Pkt)
		}
	}

	r.pruneExpired(ctx, maxDur)

	return &socketio.RestoredSession{
		SID:           sess.SID,
		PID:           sess.PID,
		Rooms:         append([]string(nil), sess.Rooms...),
		Data:          sess.Data,
		MissedPackets: missed,
	}, true
}

func (r *RecoveryStore) pruneExpired(ctx context.Context, maxDur time.Duration) {
	if maxDur <= 0 {
		return
	}
	cutoff := time.Now().Add(-maxDur)
	pkts, err := r.client.ZRangeWithScores(ctx, r.packetsKey(), 0, 63).Result()
	if err != nil || len(pkts) == 0 {
		return
	}
	cutRank := int64(-1)
	var maxExpiredScore float64
	for i, z := range pkts {
		rawStr, ok := z.Member.(string)
		if !ok {
			break
		}
		var rp redisRecoveryPacket
		if err := json.Unmarshal([]byte(rawStr), &rp); err != nil {
			cutRank = int64(i)
			maxExpiredScore = z.Score
			continue
		}
		if rp.emittedTime().Before(cutoff) {
			cutRank = int64(i)
			maxExpiredScore = z.Score
		} else {
			break
		}
	}
	if cutRank >= 0 {
		pipe := r.client.Pipeline()
		pipe.ZRemRangeByRank(ctx, r.packetsKey(), 0, cutRank)
		pipe.ZRemRangeByScore(ctx, r.offsetsKey(), "-inf", strconv.FormatFloat(maxExpiredScore, 'f', -1, 64))
		_, _ = pipe.Exec(ctx)
	}
}

func shouldIncludeRedisPacket(sessionRooms map[string]struct{}, opts redisBroadcastOptionsWire) bool {
	included := len(opts.Rooms) == 0
	if !included {
		for _, rm := range opts.Rooms {
			if _, ok := sessionRooms[rm]; ok {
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
