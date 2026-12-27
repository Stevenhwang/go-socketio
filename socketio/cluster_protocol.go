package socketio

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"sync"
	"time"
)

// Direct translation of socket.io/packages/socket.io-adapter/lib/cluster-adapter.ts (protocol types & codecs).

const (
	// EmitterUID mirrors official EMITTER_UID (cluster-adapter.ts:11).
	EmitterUID = "emitter"

	defaultClusterTimeout     = 5 * time.Second
	defaultHeartbeatInterval  = 5 * time.Second
	defaultHeartbeatTimeout   = 10 * time.Second
	inMemoryBinarySentinelKey = "__socketio_bin__"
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
)

// ClusterAdapterOptions mirrors official ClusterAdapterOptions (cluster-adapter.ts:32-43).
type ClusterAdapterOptions struct {
	HeartbeatInterval time.Duration // default: 5s
	HeartbeatTimeout  time.Duration // default: 10s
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
	UID  ServerID    `json:"uid"`
	NSP  string      `json:"nsp"`
	Type MessageType `json:"type"`
	Data any         `json:"data,omitempty"`
}

// BroadcastMessageData matches MessageType.BROADCAST data payload (cluster-adapter.ts:72-78).
type BroadcastMessageData struct {
	Opts      WireBroadcastOptions `json:"opts"`
	Packet    *WirePacket          `json:"packet"`
	RequestID string               `json:"requestId,omitempty"`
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
		Data: encodeBinarySafe(pkt.Data),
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
	return json.Marshal(encodeBinarySafe(v))
}

// UnmarshalValue decodes ClusterMessage.Data into dst, keeping tagged binary maps intact
// until the domain struct (such as fromWirePacket) calls decodeBinarySafe.
func UnmarshalValue(src any, dst any) error {
	var raw []byte
	switch x := src.(type) {
	case []byte:
		raw = x
	case json.RawMessage:
		raw = x
	default:
		b, err := json.Marshal(src)
		if err != nil {
			return err
		}
		raw = b
	}
	return json.Unmarshal(raw, dst)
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
func encodeBinarySafe(v any) any {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case json.RawMessage:
		return x
	case Binary:
		if x == nil {
			return nil
		}
		return map[string]any{inMemoryBinarySentinelKey: base64.StdEncoding.EncodeToString(x)}
	case []byte:
		if x == nil {
			return nil
		}
		return map[string]any{inMemoryBinarySentinelKey: base64.StdEncoding.EncodeToString(x)}
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = encodeBinarySafe(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = encodeBinarySafe(val)
		}
		return out
	case Packet:
		return toWirePacket(x)
	case WirePacket:
		return WirePacket{Type: x.Type, NSP: x.NSP, Data: encodeBinarySafe(x.Data), ID: x.ID}
	case []RemoteSocketDetails:
		out := make([]RemoteSocketDetails, len(x))
		for i, item := range x {
			itemCopy := item
			itemCopy.Data = encodeBinarySafe(item.Data)
			out[i] = itemCopy
		}
		return out
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return nil
		}
		return encodeBinarySafe(rv.Elem().Interface())
	case reflect.Slice:
		if rv.IsNil() {
			return nil
		}
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			cp := make([]byte, rv.Len())
			reflect.Copy(reflect.ValueOf(cp), rv)
			return map[string]any{inMemoryBinarySentinelKey: base64.StdEncoding.EncodeToString(cp)}
		}
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = encodeBinarySafe(rv.Index(i).Interface())
		}
		return out
	case reflect.Array:
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = encodeBinarySafe(rv.Index(i).Interface())
		}
		return out
	case reflect.Map:
		if rv.IsNil() {
			return nil
		}
		out := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			out[mapKeyToString(iter.Key())] = encodeBinarySafe(iter.Value().Interface())
		}
		return out
	case reflect.Struct:
		if canMarshalToJSON(rv) {
			if m, ok := marshalValueToAny(rv); ok {
				return encodeBinarySafe(m)
			}
			return v
		}
		out := make(map[string]any)
		encodeStructFields(rv, rv.Type(), out)
		return out
	}
	return v
}

func encodeStructFields(rv reflect.Value, t reflect.Type, out map[string]any) {
	for i := 0; i < rv.NumField(); i++ {
		sf := t.Field(i)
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
		if sf.Anonymous && name == "" {
			fval := fv
			if fval.Kind() == reflect.Pointer {
				if fval.IsNil() {
					continue
				}
				fval = fval.Elem()
			}
			if fval.Kind() == reflect.Struct {
				encodeStructFields(fval, fval.Type(), out)
				continue
			}
		}
		if !sf.IsExported() || (omitempty && isEmptyJSONValue(fv)) {
			continue
		}
		if name == "" {
			name = sf.Name
		}
		if name != "" {
			out[name] = encodeBinarySafe(fv.Interface())
		}
	}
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
		if rawB64, ok := x[inMemoryBinarySentinelKey].(string); ok && len(x) == 1 {
			if decoded, err := base64.StdEncoding.DecodeString(rawB64); err == nil {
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
