package redisadapter

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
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
	DataTypes map[string]string          `json:"dataTypes,omitempty"`
	TypedData map[string]json.RawMessage `json:"typedData,omitempty"`
}

type taggedRecoveryVal struct {
	T string          `json:"t"`
	V json.RawMessage `json:"v,omitempty"`
}

type taggedMapEntry struct {
	K string          `json:"k"`
	V json.RawMessage `json:"v"`
}

type redisBroadcastOptionsWire struct {
	Rooms  []string `json:"rooms,omitempty"`
	Except []string `json:"except,omitempty"`
}

// Lua script atomically deduplicates by offset, increments seq, inserts into pkts/offsets,
// trims to maxBuf (when > 0) in lockstep, records eviction timestamp, and refreshes TTLs.
// KEYS[1]=offsKey, KEYS[2]=seqKey, KEYS[3]=pktsKey, KEYS[4]=evictKey
// ARGV[1]=offset, ARGV[2]=payload, ARGV[3]=keyTTLms, ARGV[4]=maxBuf, ARGV[5]=emittedAtMs
var recordPacketLua = redis.NewScript(`
if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
	return 0
end
local seq = redis.call('INCR', KEYS[2])
redis.call('ZADD', KEYS[3], seq, ARGV[2])
redis.call('ZADD', KEYS[1], seq, ARGV[1])
local maxBuf = tonumber(ARGV[4])
if maxBuf and maxBuf > 0 then
	local card = redis.call('ZCARD', KEYS[1])
	if card > maxBuf then
		local excess = card - maxBuf
		local expired = redis.call('ZRANGE', KEYS[1], 0, excess - 1, 'WITHSCORES')
		if #expired >= 2 then
			local maxScoreStr = expired[#expired]
			redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', maxScoreStr)
			redis.call('ZREMRANGEBYRANK', KEYS[1], 0, excess - 1)
			redis.call('SET', KEYS[4], ARGV[5])
		end
	end
end
local ttl = tonumber(ARGV[3])
if ttl and ttl > 0 then
	redis.call('PEXPIRE', KEYS[1], ttl)
	redis.call('PEXPIRE', KEYS[2], ttl)
	redis.call('PEXPIRE', KEYS[3], ttl)
	if redis.call('EXISTS', KEYS[4]) == 1 then
		redis.call('PEXPIRE', KEYS[4], ttl)
	end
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

func (r *RecoveryStore) evictKey() string {
	return r.keyPrefix + ":" + r.hashTag + ":evict"
}

// PersistSession stores a disconnected session in Redis with an atomic TTL matching MaxDisconnectionDuration.
func (r *RecoveryStore) PersistSession(session socketio.PersistedSession) error {
	if r.client == nil {
		return ErrNilRedisClient
	}
	if session.PID == "" {
		return errors.New("redisadapter: empty session pid")
	}
	if session.DisconnectedAt.IsZero() {
		session.DisconnectedAt = time.Now()
	}
	maxDur := r.maxDuration()

	// Preserve Go scalar, time, binary, and nested collection types across JSON round-trip
	// and skip any non-JSON-serializable entries.
	var typedData map[string]json.RawMessage
	if len(session.Data) > 0 {
		typedData = make(map[string]json.RawMessage, len(session.Data))
		for k, v := range session.Data {
			if raw, ok := encodeRecoveryValue(v); ok {
				typedData[k] = raw
			}
		}
	}
	session.Data = nil
	wire := redisPersistedSession{
		PersistedSession: session,
		TypedData:        typedData,
	}
	payload, err := json.Marshal(wire)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return r.client.Set(ctx, r.sessionKey(session.PID), payload, maxDur).Err()
}

func encodeRecoveryValue(v any) (json.RawMessage, bool) {
	marshalTagged := func(tag string, val any) (json.RawMessage, bool) {
		var vb []byte
		if val != nil {
			var err error
			vb, err = json.Marshal(val)
			if err != nil {
				return nil, false
			}
		}
		raw, err := json.Marshal(taggedRecoveryVal{T: tag, V: vb})
		if err != nil {
			return nil, false
		}
		return raw, true
	}

	if v == nil {
		return marshalTagged("nil", nil)
	}
	switch tv := v.(type) {
	case bool:
		return marshalTagged("bool", tv)
	case string:
		return marshalTagged("str", tv)
	case int:
		return marshalTagged("int", tv)
	case int8:
		return marshalTagged("int8", tv)
	case int16:
		return marshalTagged("int16", tv)
	case int32:
		return marshalTagged("int32", tv)
	case int64:
		return marshalTagged("int64", tv)
	case uint:
		return marshalTagged("uint", tv)
	case uint8:
		return marshalTagged("uint8", tv)
	case uint16:
		return marshalTagged("uint16", tv)
	case uint32:
		return marshalTagged("uint32", tv)
	case uint64:
		return marshalTagged("uint64", tv)
	case float32:
		if math.IsNaN(float64(tv)) || math.IsInf(float64(tv), 0) {
			return nil, false
		}
		return marshalTagged("f32", tv)
	case float64:
		if math.IsNaN(tv) || math.IsInf(tv, 0) {
			return nil, false
		}
		return marshalTagged("f64", tv)
	case []byte:
		if tv == nil {
			return marshalTagged("nilbytes", nil)
		}
		return marshalTagged("bytes", base64.StdEncoding.EncodeToString(tv))
	case socketio.Binary:
		if tv == nil {
			return marshalTagged("nilbin", nil)
		}
		return marshalTagged("bin", base64.StdEncoding.EncodeToString(tv))
	case time.Time:
		return marshalTagged("time", tv.Format(time.RFC3339Nano))
	case json.Number:
		return marshalTagged("num", string(tv))
	case map[string]any:
		if tv == nil {
			return marshalTagged("nilmap", nil)
		}
		entries := make([]taggedMapEntry, 0, len(tv))
		for k, elem := range tv {
			if raw, ok := encodeRecoveryValue(elem); ok {
				entries = append(entries, taggedMapEntry{K: k, V: raw})
			}
		}
		return marshalTagged("map", entries)
	case []any:
		if tv == nil {
			return marshalTagged("nilslice", nil)
		}
		elems := make([]json.RawMessage, 0, len(tv))
		for _, elem := range tv {
			if raw, ok := encodeRecoveryValue(elem); ok {
				elems = append(elems, raw)
			}
		}
		return marshalTagged("slice", elems)
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, false
		}
		return marshalTagged("json", json.RawMessage(raw))
	}
}

func decodeRecoveryValue(raw json.RawMessage) any {
	var tv taggedRecoveryVal
	if err := json.Unmarshal(raw, &tv); err != nil || tv.T == "" {
		var plain any
		if err := json.Unmarshal(raw, &plain); err == nil {
			return plain
		}
		return nil
	}
	switch tv.T {
	case "nil":
		return nil
	case "bool":
		var v bool
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "str":
		var v string
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "int":
		var v int64
		_ = json.Unmarshal(tv.V, &v)
		return int(v)
	case "int8":
		var v int8
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "int16":
		var v int16
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "int32":
		var v int32
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "int64":
		var v int64
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "uint":
		var v uint64
		_ = json.Unmarshal(tv.V, &v)
		return uint(v)
	case "uint8":
		var v uint8
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "uint16":
		var v uint16
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "uint32":
		var v uint32
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "uint64":
		var v uint64
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "f32":
		var v float32
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "f64":
		var v float64
		_ = json.Unmarshal(tv.V, &v)
		return v
	case "bytes":
		var s string
		_ = json.Unmarshal(tv.V, &s)
		b, _ := base64.StdEncoding.DecodeString(s)
		return b
	case "nilbytes":
		return []byte(nil)
	case "bin":
		var s string
		_ = json.Unmarshal(tv.V, &s)
		b, _ := base64.StdEncoding.DecodeString(s)
		return socketio.Binary(b)
	case "nilbin":
		return socketio.Binary(nil)
	case "time":
		var s string
		_ = json.Unmarshal(tv.V, &s)
		parsed, err := time.Parse(time.RFC3339Nano, s)
		if err == nil {
			return parsed
		}
		return s
	case "num":
		var s string
		_ = json.Unmarshal(tv.V, &s)
		return json.Number(s)
	case "map":
		var entries []taggedMapEntry
		_ = json.Unmarshal(tv.V, &entries)
		out := make(map[string]any, len(entries))
		for _, e := range entries {
			out[e.K] = decodeRecoveryValue(e.V)
		}
		return out
	case "nilmap":
		return map[string]any(nil)
	case "slice":
		var elems []json.RawMessage
		_ = json.Unmarshal(tv.V, &elems)
		out := make([]any, len(elems))
		for i, e := range elems {
			out[i] = decodeRecoveryValue(e)
		}
		return out
	case "nilslice":
		return []any(nil)
	case "json":
		var out any
		_ = json.Unmarshal(tv.V, &out)
		return out
	default:
		return nil
	}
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

	// Atomically deduplicate by offset, increment seq, insert into pkts/offsets, and trim to maxBuf (all share {hashTag}).
	maxBuf := r.maxBufferedPackets()
	_, err = recordPacketLua.Run(ctx, r.client, []string{r.offsetsKey(), r.seqKey(), r.packetsKey(), r.evictKey()}, offset, string(payload), keyTTL.Milliseconds(), maxBuf, now.UnixMilli()).Int64()
	if err != nil {
		return err
	}

	if r.pruneTick.Add(1)%32 == 0 {
		r.pruneExpired(ctx, maxDur)
	}
	return nil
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
	if len(wire.TypedData) > 0 {
		restoredData := make(map[string]any, len(wire.TypedData))
		for k, raw := range wire.TypedData {
			restoredData[k] = decodeRecoveryValue(raw)
		}
		sess.Data = restoredData
	} else if len(sess.Data) > 0 && len(wire.DataTypes) > 0 {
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
		if evictStr, err := r.client.Get(ctx, r.evictKey()).Result(); err == nil {
			if evictMs, convErr := strconv.ParseInt(evictStr, 10, 64); convErr == nil {
				evictAt := time.UnixMilli(evictMs)
				if sess.ConnectedAt.IsZero() || evictAt.After(sess.ConnectedAt) {
					// Packets emitted after the client connected were evicted due to MaxBufferedPackets overflow.
					return nil, false
				}
			}
		}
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
