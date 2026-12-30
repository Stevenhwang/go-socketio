package socketio

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"strings"
	"sync"
	"time"
)

// Direct translation of socket.io/packages/socket.io-adapter/lib/cluster-adapter.ts (protocol types & codecs).
//
// Wire format note:
// ClusterMessage and ClusterResponse are encoded as JSON, with binary payloads ([]byte / Binary)
// tagged as {"__socketio_bin_v1__":"<base64>"} so Go cluster nodes and Go ClusterEmitters interoperate
// without extra dependencies. This wire format is self-consistent across Go nodes, but is not
// wire-compatible with Node.js @socket.io/redis-streams-emitter's MessagePack binary envelope.

const (
	// EmitterUID mirrors official EMITTER_UID (cluster-adapter.ts:11).
	EmitterUID = "emitter"

	defaultClusterTimeout            = 5 * time.Second
	defaultHeartbeatInterval         = 5 * time.Second
	defaultHeartbeatTimeout          = 10 * time.Second
	inMemoryBinarySentinelKey        = "__socketio_bin_v1__"
	inMemoryBinaryLiteralSentinelKey = "__socketio_bin_lit_v1__"
)

// ServerID is the unique identifier of a cluster server node (cluster-adapter.ts:25).
type ServerID = string

// Offset is the unique packet identifier used for Connection State Recovery (cluster-adapter.ts:30).
type Offset = string

// MessageType matches official MessageType enum (cluster-adapter.ts:45-59).
type MessageType int

const (
	MessageTypeInitialHeartbeat       MessageType = 1
	MessageTypeHeartbeat              MessageType = 2
	MessageTypeBroadcast              MessageType = 3
	MessageTypeSocketsJoin            MessageType = 4
	MessageTypeSocketsLeave           MessageType = 5
	MessageTypeDisconnectSockets      MessageType = 6
	MessageTypeFetchSockets           MessageType = 7
	MessageTypeFetchSocketsResponse   MessageType = 8
	MessageTypeServerSideEmit         MessageType = 9
	MessageTypeServerSideEmitResponse MessageType = 10
	MessageTypeBroadcastClientCount   MessageType = 11
	MessageTypeBroadcastAck           MessageType = 12
	MessageTypeAdapterClose           MessageType = 13
	MessageTypeEmitterPing            MessageType = 14
	MessageTypeEmitterPong            MessageType = 15
)

// ClusterAdapterOptions mirrors official ClusterAdapterOptions (cluster-adapter.ts:32-43).
type ClusterAdapterOptions struct {
	HeartbeatInterval time.Duration // default: 5s
	HeartbeatTimeout  time.Duration // default: 10s
	Timeout           time.Duration // cluster RPC default timeout (default: 5s)
}

// WireBroadcastFlags is the JSON-serializable representation of BroadcastFlags (cluster-adapter.ts:68-75).
type WireBroadcastFlags struct {
	Volatile  bool   `json:"volatile,omitempty"`
	Compress  *bool  `json:"compress,omitempty"`
	Local     bool   `json:"local,omitempty"`
	Broadcast bool   `json:"broadcast,omitempty"`
	Binary    bool   `json:"binary,omitempty"`
	TimeoutMs *int64 `json:"timeout,omitempty"`
}

// WireBroadcastOptions is the JSON-serializable representation of BroadcastOptions (cluster-adapter.ts:74).
type WireBroadcastOptions struct {
	Rooms  []Room             `json:"rooms"`
	Except []Room             `json:"except"`
	Flags  WireBroadcastFlags `json:"flags"`
}

// ClusterMessage matches official ClusterMessage (cluster-adapter.ts:61-107).
type ClusterMessage struct {
	UID  ServerID    `json:"uid"`
	NSP  string      `json:"nsp"`
	Type MessageType `json:"type"`
	Data any         `json:"data,omitempty"`
}

// ClusterResponse matches official ClusterResponse (cluster-adapter.ts:118-150).
type ClusterResponse struct {
	UID          ServerID    `json:"uid"`
	RequesterUID ServerID    `json:"requesterUid,omitempty"`
	NSP          string      `json:"nsp"`
	Type         MessageType `json:"type"`
	Data         any         `json:"data,omitempty"`
}

// BroadcastMessageData matches MessageType.BROADCAST data payload (cluster-adapter.ts:72-78).
type BroadcastMessageData struct {
	Opts      WireBroadcastOptions `json:"opts"`
	Packet    *WirePacket          `json:"packet"`
	RequestID string               `json:"requestId,omitempty"`
	Offset    string               `json:"offset,omitempty"`
}

// RoomMutationMessageData matches SOCKETS_JOIN / SOCKETS_LEAVE / DISCONNECT_SOCKETS payload (cluster-adapter.ts:79-92).
type RoomMutationMessageData struct {
	Opts  WireBroadcastOptions `json:"opts"`
	Rooms []Room               `json:"rooms,omitempty"`
	Close bool                 `json:"close,omitempty"`
}

// FetchSocketsMessageData matches MessageType.FETCH_SOCKETS payload (cluster-adapter.ts:93-99).
type FetchSocketsMessageData struct {
	Opts      WireBroadcastOptions `json:"opts"`
	RequestID string               `json:"requestId"`
}

// ServerSideEmitMessageData matches MessageType.SERVER_SIDE_EMIT payload (cluster-adapter.ts:100-106).
type ServerSideEmitMessageData struct {
	RequestID string `json:"requestId,omitempty"`
	Packet    []any  `json:"packet"`
}

// RemoteSocketDetails is the wire representation of SocketDetails (cluster-adapter.ts:295-300).
type RemoteSocketDetails struct {
	ID        SocketID  `json:"id"`
	Handshake Handshake `json:"handshake"`
	Rooms     []Room    `json:"rooms"`
	Data      any       `json:"data,omitempty"`
}

// FetchSocketsResponseData matches FETCH_SOCKETS_RESPONSE payload (cluster-adapter.ts:123-128).
type FetchSocketsResponseData struct {
	RequestID string                `json:"requestId"`
	Sockets   []RemoteSocketDetails `json:"sockets"`
}

// ServerSideEmitResponseData matches SERVER_SIDE_EMIT_RESPONSE payload (cluster-adapter.ts:130-135).
type ServerSideEmitResponseData struct {
	RequestID string `json:"requestId"`
	Packet    any    `json:"packet"`
}

// BroadcastClientCountData matches BROADCAST_CLIENT_COUNT payload (cluster-adapter.ts:137-142).
type BroadcastClientCountData struct {
	RequestID   string `json:"requestId"`
	ClientCount int    `json:"clientCount"`
}

// BroadcastAckData matches BROADCAST_ACK payload (cluster-adapter.ts:144-149).
type BroadcastAckData struct {
	RequestID string `json:"requestId"`
	Packet    []any  `json:"packet"`
}

// EmitterPingData is sent by a standalone ClusterEmitter to discover active cluster nodes.
type EmitterPingData struct {
	RequestID string `json:"requestId"`
}

// EmitterPongData is returned by each ClusterAdapterWithHeartbeat node in response to EmitterPing.
type EmitterPongData struct {
	RequestID   string     `json:"requestId,omitempty"`
	UID         ServerID   `json:"uid"`
	ServerCount int        `json:"serverCount"`
	Peers       []ServerID `json:"peers,omitempty"`
}

// WirePacket is the JSON-serializable representation of a Socket.IO Packet (preserving binary payloads).
type WirePacket struct {
	Type PacketType `json:"type"`
	NSP  string     `json:"nsp,omitempty"`
	Data any        `json:"data,omitempty"`
	ID   *int       `json:"id,omitempty"`
}

func toWirePacket(pkt Packet) WirePacket {
	return WirePacket{
		Type: pkt.Type,
		NSP:  pkt.NSP,
		Data: pkt.Data,
		ID:   pkt.ID,
	}
}

func fromWirePacket(wp WirePacket) Packet {
	return Packet{
		Type: wp.Type,
		NSP:  wp.NSP,
		Data: decodeBinarySafe(wp.Data),
		ID:   wp.ID,
	}
}

// MarshalClusterMessage encodes a ClusterMessage to JSON preserving binary payloads.
func MarshalClusterMessage(msg ClusterMessage) ([]byte, error) {
	encoded := msg
	encoded.Data = encodeBinarySafe(msg.Data)
	return json.Marshal(encoded)
}

// UnmarshalClusterMessage decodes a JSON ClusterMessage restoring binary payloads.
func UnmarshalClusterMessage(raw []byte) (ClusterMessage, error) {
	var msg ClusterMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		return ClusterMessage{}, err
	}
	msg.Data = decodeBinarySafe(msg.Data)
	return msg, nil
}

// MarshalClusterResponse encodes a ClusterResponse to JSON preserving binary payloads.
func MarshalClusterResponse(resp ClusterResponse) ([]byte, error) {
	encoded := resp
	encoded.Data = encodeBinarySafe(resp.Data)
	return json.Marshal(encoded)
}

// UnmarshalClusterResponse decodes a JSON ClusterResponse restoring binary payloads.
func UnmarshalClusterResponse(raw []byte) (ClusterResponse, error) {
	var resp ClusterResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return ClusterResponse{}, err
	}
	resp.Data = decodeBinarySafe(resp.Data)
	return resp, nil
}

// MarshalValue encodes arbitrary data (such as BroadcastMessageData) as JSON bytes for ClusterMessage.Data.
func MarshalValue(v any) ([]byte, error) {
	encoded, err := encodeBinarySafeChecked(v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(encoded)
}

// UnmarshalValue decodes ClusterMessage.Data into dst, preserving binary payloads even when
// src was already decoded from JSON by UnmarshalClusterMessage.
func UnmarshalValue(src any, dst any) error {
	var raw []byte
	switch x := src.(type) {
	case []byte:
		raw = x
	case json.RawMessage:
		raw = x
	default:
		b, err := json.Marshal(encodeBinarySafe(src))
		if err != nil {
			return err
		}
		raw = b
	}
	return json.Unmarshal(raw, dst)
}

// EncodeClusterValue encodes an arbitrary Go value to JSON bytes while preserving binary payloads
// ([]byte / Binary) using the cluster binary sentinel format.
func EncodeClusterValue(v any) ([]byte, error) {
	encoded, err := encodeBinarySafeChecked(v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(encoded)
}

// DecodeClusterValue decodes JSON bytes encoded by EncodeClusterValue, restoring binary payloads.
func DecodeClusterValue(raw []byte) (any, error) {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	return decodeBinarySafe(v), nil
}

func encodeOptions(opts BroadcastOptions) WireBroadcastOptions {
	rooms := make([]Room, 0, len(opts.Rooms))
	for r := range opts.Rooms {
		rooms = append(rooms, r)
	}
	except := make([]Room, 0, len(opts.Except))
	for r := range opts.Except {
		except = append(except, r)
	}
	wf := WireBroadcastFlags{
		Volatile:  opts.Flags.Volatile,
		Compress:  opts.Flags.Compress,
		Local:     opts.Flags.Local,
		Broadcast: opts.Flags.Broadcast,
		Binary:    opts.Flags.Binary,
	}
	if opts.Flags.Timeout != nil {
		ms := opts.Flags.Timeout.Milliseconds()
		wf.TimeoutMs = &ms
	}
	return WireBroadcastOptions{
		Rooms:  rooms,
		Except: except,
		Flags:  wf,
	}
}

func decodeOptions(w WireBroadcastOptions) BroadcastOptions {
	rooms := make(map[Room]struct{}, len(w.Rooms))
	for _, r := range w.Rooms {
		rooms[r] = struct{}{}
	}
	except := make(map[Room]struct{}, len(w.Except))
	for _, r := range w.Except {
		except[r] = struct{}{}
	}
	bf := BroadcastFlags{
		Volatile:  w.Flags.Volatile,
		Compress:  w.Flags.Compress,
		Local:     w.Flags.Local,
		Broadcast: w.Flags.Broadcast,
		Binary:    w.Flags.Binary,
	}
	if w.Flags.TimeoutMs != nil {
		d := time.Duration(*w.Flags.TimeoutMs) * time.Millisecond
		bf.Timeout = &d
	}
	return BroadcastOptions{
		Rooms:  rooms,
		Except: except,
		Flags:  bf,
	}
}

// randomClusterID mirrors official randomId() (cluster-adapter.ts:14-16): 8 random bytes hex-encoded.
func randomClusterID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// OffsetGenerator generates monotonic, collision-free recovery offsets across processes.
type OffsetGenerator struct {
	mu     sync.Mutex
	prev   string
	seq    uint64
	instID string
}

// NewOffsetGenerator creates an OffsetGenerator with a unique random instance token
// so independent processes emitting within the same millisecond never collide.
func NewOffsetGenerator() *OffsetGenerator {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return &OffsetGenerator{instID: hex.EncodeToString(b[:])}
}

// Next generates a new unique recovery offset.
func (g *OffsetGenerator) Next() string {
	now := yeastEncode(uint64(time.Now().UnixMilli()))
	g.mu.Lock()
	defer g.mu.Unlock()
	if now != g.prev {
		g.seq = 0
		g.prev = now
		return now + "-" + g.instID
	}
	s := g.seq
	g.seq++
	return now + "." + yeastEncode(s) + "-" + g.instID
}

var sharedFallbackOffsetGen = NewOffsetGenerator()

func nextOffsetFallback() string {
	return sharedFallbackOffsetGen.Next()
}

// encodeBinarySafe recursively converts []byte/Binary values into tagged base64 objects
// so JSON round-trips across Redis / ClusterBus never turn binary payloads into plain strings.
// Cycle detection and depth bounding prevent stack overflows and unexported embedded struct panics.
func encodeBinarySafe(v any) any {
	out, _ := encodeBinarySafeChecked(v)
	return out
}

func encodeBinarySafeChecked(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	visited := make(map[uintptr]bool)
	return encodeBinarySafeRec(v, visited, 0)
}

func encodeBinarySafeRec(v any, visited map[uintptr]bool, depth int) (any, error) {
	if v == nil {
		return nil, nil
	}
	if depth > maxEncodeBinaryDepth {
		return nil, ErrMaxBinaryDepthExceeded
	}
	switch x := v.(type) {
	case json.RawMessage:
		return x, nil
	case Binary:
		if x == nil {
			return nil, nil
		}
		return map[string]any{inMemoryBinarySentinelKey: base64.StdEncoding.EncodeToString(x)}, nil
	case []byte:
		if x == nil {
			return nil, nil
		}
		return map[string]any{inMemoryBinarySentinelKey: base64.StdEncoding.EncodeToString(x)}, nil
	case []any:
		if len(x) > 0 {
			ptr := reflect.ValueOf(x).Pointer()
			if visited[ptr] {
				return nil, ErrCyclicValue
			}
			visited[ptr] = true
			defer delete(visited, ptr)
		}
		out := make([]any, len(x))
		for i, item := range x {
			enc, err := encodeBinarySafeRec(item, visited, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = enc
		}
		return out, nil
	case map[string]any:
		if x != nil {
			ptr := reflect.ValueOf(x).Pointer()
			if visited[ptr] {
				return nil, ErrCyclicValue
			}
			visited[ptr] = true
			defer delete(visited, ptr)
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			enc, err := encodeBinarySafeRec(val, visited, depth+1)
			if err != nil {
				return nil, err
			}
			out[k] = enc
		}
		if needsBinaryLiteralEscape(out) {
			return map[string]any{inMemoryBinaryLiteralSentinelKey: out}, nil
		}
		return out, nil
	case Packet:
		data, err := encodeBinarySafeRec(x.Data, visited, depth+1)
		if err != nil {
			return nil, err
		}
		return WirePacket{Type: x.Type, NSP: x.NSP, Data: data, ID: x.ID}, nil
	case WirePacket:
		data, err := encodeBinarySafeRec(x.Data, visited, depth+1)
		if err != nil {
			return nil, err
		}
		return WirePacket{Type: x.Type, NSP: x.NSP, Data: data, ID: x.ID}, nil
	case []RemoteSocketDetails:
		out := make([]RemoteSocketDetails, len(x))
		for i, item := range x {
			itemCopy := item
			data, err := encodeBinarySafeRec(item.Data, visited, depth+1)
			if err != nil {
				return nil, err
			}
			itemCopy.Data = data
			out[i] = itemCopy
		}
		return out, nil
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Interface:
		if rv.IsNil() {
			return nil, nil
		}
		return encodeBinarySafeRec(rv.Elem().Interface(), visited, depth+1)
	case reflect.Pointer:
		if rv.IsNil() {
			return nil, nil
		}
		ptr := rv.Pointer()
		if visited[ptr] {
			return nil, ErrCyclicValue
		}
		visited[ptr] = true
		res, err := encodeBinarySafeRec(rv.Elem().Interface(), visited, depth+1)
		delete(visited, ptr)
		return res, err
	case reflect.Slice:
		if rv.IsNil() {
			return nil, nil
		}
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			cp := make([]byte, rv.Len())
			reflect.Copy(reflect.ValueOf(cp), rv)
			return map[string]any{inMemoryBinarySentinelKey: base64.StdEncoding.EncodeToString(cp)}, nil
		}
		if rv.Len() > 0 {
			ptr := rv.Pointer()
			if visited[ptr] {
				return nil, ErrCyclicValue
			}
			visited[ptr] = true
			defer delete(visited, ptr)
		}
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			enc, err := encodeBinarySafeRec(rv.Index(i).Interface(), visited, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = enc
		}
		return out, nil
	case reflect.Array:
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			enc, err := encodeBinarySafeRec(rv.Index(i).Interface(), visited, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = enc
		}
		return out, nil
	case reflect.Map:
		if rv.IsNil() {
			return nil, nil
		}
		ptr := rv.Pointer()
		if visited[ptr] {
			return nil, ErrCyclicValue
		}
		visited[ptr] = true
		defer delete(visited, ptr)
		out := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			enc, err := encodeBinarySafeRec(iter.Value().Interface(), visited, depth+1)
			if err != nil {
				return nil, err
			}
			out[mapKeyToString(iter.Key())] = enc
		}
		if needsBinaryLiteralEscape(out) {
			return map[string]any{inMemoryBinaryLiteralSentinelKey: out}, nil
		}
		return out, nil
	case reflect.Struct:
		if canMarshalToJSON(rv) {
			if m, ok := marshalValueToAny(rv); ok {
				return encodeBinarySafeRec(m, visited, depth+1)
			}
			return v, nil
		}
		out := make(map[string]any)
		if err := encodeStructFields(rv, rv.Type(), out, visited, depth+1); err != nil {
			return nil, err
		}
		return out, nil
	}
	return v, nil
}

func encodeStructFields(rv reflect.Value, t reflect.Type, out map[string]any, visited map[uintptr]bool, depth int) error {
	if depth > maxEncodeBinaryDepth {
		return ErrMaxBinaryDepthExceeded
	}
	// Pass 1: direct non-anonymous exported fields.
	for i := 0; i < rv.NumField(); i++ {
		sf := t.Field(i)
		if sf.Anonymous {
			continue
		}
		tag := sf.Tag.Get("json")
		if tag == "-" || !sf.IsExported() {
			continue
		}
		parts := splitComma(tag)
		name := parts[0]
		omitempty := false
		stringOpt := false
		for _, opt := range parts[1:] {
			switch opt {
			case "omitempty":
				omitempty = true
			case "string":
				stringOpt = true
			}
		}
		fv := rv.Field(i)
		if !fv.CanInterface() || (omitempty && isEmptyJSONValue(fv)) {
			continue
		}
		if name == "" {
			name = sf.Name
		}
		if name != "" {
			enc, err := encodeBinarySafeRec(fv.Interface(), visited, depth+1)
			if err != nil {
				return err
			}
			if _, exists := out[name]; exists {
				continue
			}
			if stringOpt && enc != nil {
				if s, ok := formatJSONStringOption(enc); ok {
					enc = s
				}
			}
			out[name] = enc
		}
	}
	// Pass 2: anonymous embedded structs (including unexported embedded structs, without panicking on Interface()).
	for i := 0; i < rv.NumField(); i++ {
		sf := t.Field(i)
		if !sf.Anonymous {
			continue
		}
		tag := sf.Tag.Get("json")
		if tag == "-" {
			continue
		}
		parts := splitComma(tag)
		name := parts[0]
		omitempty := false
		for _, opt := range parts[1:] {
			if opt == "omitempty" {
				omitempty = true
			}
		}
		fv := rv.Field(i)
		if name == "" {
			ft := sf.Type
			fval := fv
			if fval.Kind() == reflect.Pointer {
				if fval.IsNil() {
					continue
				}
				ptr := fval.Pointer()
				if visited[ptr] {
					return ErrCyclicValue
				}
				visited[ptr] = true
				ft = fval.Type().Elem()
				fval = fval.Elem()
				if ft.Kind() == reflect.Struct {
					err := encodeStructFields(fval, ft, out, visited, depth+1)
					delete(visited, ptr)
					if err != nil {
						return err
					}
					continue
				}
				delete(visited, ptr)
				if !sf.IsExported() || !fv.CanInterface() {
					continue
				}
			} else if ft.Kind() == reflect.Struct {
				if err := encodeStructFields(fval, ft, out, visited, depth+1); err != nil {
					return err
				}
				continue
			}
		}
		if !sf.IsExported() || !fv.CanInterface() || (omitempty && isEmptyJSONValue(fv)) {
			continue
		}
		if name == "" {
			name = sf.Name
		}
		if name != "" {
			if _, exists := out[name]; exists {
				continue
			}
			enc, err := encodeBinarySafeRec(fv.Interface(), visited, depth+1)
			if err != nil {
				return err
			}
			out[name] = enc
		}
	}
	if needsBinaryLiteralEscape(out) {
		wrapped := map[string]any{inMemoryBinaryLiteralSentinelKey: out}
		for k := range out {
			delete(out, k)
		}
		for k, v := range wrapped {
			out[k] = v
		}
	}
	return nil
}

func needsBinaryLiteralEscape(m map[string]any) bool {
	if len(m) != 1 {
		return false
	}
	if _, ok := m[inMemoryBinarySentinelKey]; ok {
		return true
	}
	if _, ok := m[inMemoryBinaryLiteralSentinelKey]; ok {
		return true
	}
	return false
}

func splitComma(s string) []string {
	if s == "" {
		return []string{"", ""}
	}
	var parts []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	parts = append(parts, s[start:])
	return parts
}

func isEmitterUID(uid ServerID) bool {
	return uid == EmitterUID || strings.HasPrefix(string(uid), EmitterUID+":")
}

func isAckFuncArg(v any) bool {
	fn, ok := v.(AckFunc)
	if !ok {
		return false
	}
	return fn != nil && !reflect.ValueOf(fn).IsNil()
}

func decodeBinarySafe(v any) any {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = decodeBinarySafe(item)
		}
		return out
	case map[string]any:
		if lit, ok := x[inMemoryBinaryLiteralSentinelKey].(map[string]any); ok && len(x) == 1 {
			// User map that legitimately contained a sentinel key: decode its entries verbatim without unwrapping sentinel keys.
			out := make(map[string]any, len(lit))
			for k, val := range lit {
				if k == inMemoryBinarySentinelKey || k == inMemoryBinaryLiteralSentinelKey {
					out[k] = decodeLiteralValue(val)
				} else {
					out[k] = decodeBinarySafe(val)
				}
			}
			return out
		}
		if rawB64, ok := x[inMemoryBinarySentinelKey].(string); ok && len(x) == 1 {
			if rawB64 == "" {
				return []byte{}
			}
			decoded, err := base64.StdEncoding.Strict().DecodeString(rawB64)
			if err == nil && base64.StdEncoding.EncodeToString(decoded) == rawB64 {
				return decoded
			}
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = decodeBinarySafe(val)
		}
		return out
	}
	return v
}

func decodeLiteralValue(v any) any {
	switch x := v.(type) {
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = decodeLiteralValue(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = decodeLiteralValue(val)
		}
		return out
	default:
		return v
	}
}
