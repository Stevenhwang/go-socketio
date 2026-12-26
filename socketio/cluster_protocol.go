package socketio

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// EmitterUID is the reserved sender UID used by standalone emitters (e.g. RedisEmitter).
// Messages from EmitterUID are processed by every server node in the cluster.
const EmitterUID = "emitter"

// Default cluster timing constants matching official socket.io-adapter.
const (
	DefaultHeartbeatInterval = 5 * time.Second
	DefaultHeartbeatTimeout  = 10 * time.Second
	DefaultClusterTimeout    = 5 * time.Second
)

// Default Redis bus naming constants shared across cluster adapters and standalone emitters.
const (
	DefaultRedisChannelPrefix = "socket.io"
	DefaultRedisStreamName    = "socket.io"
	DefaultRedisStreamMaxLen  = 10000
)

// MessageType identifies the kind of cluster protocol message.
type MessageType int

const (
	MsgInitialHeartbeat     MessageType = 1
	MsgHeartbeat            MessageType = 2
	MsgBroadcast            MessageType = 3
	MsgSocketsJoin          MessageType = 4
	MsgSocketsLeave         MessageType = 5
	MsgDisconnectSockets    MessageType = 6
	MsgFetchSockets         MessageType = 7
	MsgFetchSocketsResponse MessageType = 8
	MsgServerSideEmit       MessageType = 9
	MsgServerSideEmitReply  MessageType = 10
	MsgBroadcastClientCount MessageType = 11
	MsgBroadcastAck         MessageType = 12
	MsgAdapterClose         MessageType = 13
)

// String returns a human-readable name for a MessageType.
func (t MessageType) String() string {
	switch t {
	case MsgInitialHeartbeat:
		return "INITIAL_HEARTBEAT"
	case MsgHeartbeat:
		return "HEARTBEAT"
	case MsgBroadcast:
		return "BROADCAST"
	case MsgSocketsJoin:
		return "SOCKETS_JOIN"
	case MsgSocketsLeave:
		return "SOCKETS_LEAVE"
	case MsgDisconnectSockets:
		return "DISCONNECT_SOCKETS"
	case MsgFetchSockets:
		return "FETCH_SOCKETS"
	case MsgFetchSocketsResponse:
		return "FETCH_SOCKETS_RESPONSE"
	case MsgServerSideEmit:
		return "SERVER_SIDE_EMIT"
	case MsgServerSideEmitReply:
		return "SERVER_SIDE_EMIT_RESPONSE"
	case MsgBroadcastClientCount:
		return "BROADCAST_CLIENT_COUNT"
	case MsgBroadcastAck:
		return "BROADCAST_ACK"
	case MsgAdapterClose:
		return "ADAPTER_CLOSE"
	default:
		return "UNKNOWN"
	}
}

// ClusterWireBroadcastFlags is the JSON-serializable subset of BroadcastFlags.
type ClusterWireBroadcastFlags struct {
	Volatile   bool  `json:"volatile,omitempty"`
	Compress   *bool `json:"compress,omitempty"`
	Local      bool  `json:"local,omitempty"`
	Timeout    int64 `json:"timeoutMs,omitempty"`
	TimeoutSet bool  `json:"timeoutSet,omitempty"`
}

// ClusterWireBroadcastOptions is the JSON-serializable form of BroadcastOptions.
type ClusterWireBroadcastOptions struct {
	Rooms  []string                  `json:"rooms,omitempty"`
	Except []string                  `json:"except,omitempty"`
	Flags  ClusterWireBroadcastFlags `json:"flags,omitempty"`
}

// RemoteSocketSnapshot is the JSON-serializable representation of a connected socket
// transferred across cluster nodes in FetchSockets responses.
type RemoteSocketSnapshot struct {
	ID        string         `json:"id"`
	Handshake Handshake      `json:"handshake"`
	Rooms     []string       `json:"rooms"`
	Data      map[string]any `json:"data,omitempty"`
}

// ClusterMessage is the cross-node envelope published for cluster operations and standalone emitters.
type ClusterMessage struct {
	Type MessageType `json:"type"`
	UID  string      `json:"uid"`
	NSP  string      `json:"nsp"`

	Packet         *EncodedPacket               `json:"packet,omitempty"`
	Opts           *ClusterWireBroadcastOptions `json:"opts,omitempty"`
	RequestID      string                       `json:"requestId,omitempty"`
	AckID          int                          `json:"ackId,omitempty"`
	SenderRecorded bool                         `json:"senderRecorded,omitempty"`

	Rooms          []string `json:"rooms,omitempty"`
	CloseTransport bool     `json:"close,omitempty"`

	ServerEvent string            `json:"serverEvent,omitempty"`
	ServerArgs  []json.RawMessage `json:"serverArgs,omitempty"`
	ServerBins  [][]byte          `json:"serverBins,omitempty"`

	Offset         string `json:"offset,omitempty"`
	OffsetAppended bool   `json:"offsetAppended,omitempty"`
}

// ClusterResponse is a targeted reply sent back to a specific requester UID in the cluster.
type ClusterResponse struct {
	Type        MessageType            `json:"type"`
	UID         string                 `json:"uid"`
	TargetUID   string                 `json:"targetUid,omitempty"`
	NSP         string                 `json:"nsp"`
	RequestID   string                 `json:"requestId"`
	ClientCount int                    `json:"clientCount,omitempty"`
	Ack         *AckResult             `json:"ack,omitempty"`
	Sockets     []RemoteSocketSnapshot `json:"sockets,omitempty"`
}

// ToWireBroadcastOptions converts BroadcastOptions into a JSON-safe wire representation.
func ToWireBroadcastOptions(opts BroadcastOptions) *ClusterWireBroadcastOptions {
	var comp *bool
	if opts.Flags.Compress != nil {
		v := *opts.Flags.Compress
		comp = &v
	}
	var timeoutMs int64
	if opts.Flags.Timeout > 0 {
		timeoutMs = opts.Flags.Timeout.Milliseconds()
	}
	return &ClusterWireBroadcastOptions{
		Rooms:  append([]string(nil), opts.Rooms...),
		Except: append([]string(nil), opts.Except...),
		Flags: ClusterWireBroadcastFlags{
			Volatile:   opts.Flags.Volatile,
			Compress:   comp,
			Local:      opts.Flags.Local,
			Timeout:    timeoutMs,
			TimeoutSet: opts.Flags.TimeoutSet,
		},
	}
}

// FromWireBroadcastOptions restores BroadcastOptions from its wire representation.
func FromWireBroadcastOptions(w *ClusterWireBroadcastOptions) BroadcastOptions {
	if w == nil {
		return BroadcastOptions{}
	}
	var comp *bool
	if w.Flags.Compress != nil {
		v := *w.Flags.Compress
		comp = &v
	}
	return BroadcastOptions{
		Rooms:  append([]string(nil), w.Rooms...),
		Except: append([]string(nil), w.Except...),
		Flags: BroadcastFlags{
			Volatile:   w.Flags.Volatile,
			Compress:   comp,
			Local:      w.Flags.Local,
			Timeout:    time.Duration(w.Flags.Timeout) * time.Millisecond,
			TimeoutSet: w.Flags.TimeoutSet || w.Flags.Timeout > 0,
		},
	}
}

// EncodeClusterMessage marshals a ClusterMessage to JSON bytes.
func EncodeClusterMessage(msg ClusterMessage) ([]byte, error) {
	if msg.NSP != "" {
		msg.NSP = NormalizeNamespace(msg.NSP)
	}
	return json.Marshal(msg)
}

func (t MessageType) valid() bool {
	switch t {
	case MsgInitialHeartbeat,
		MsgHeartbeat,
		MsgBroadcast,
		MsgSocketsJoin,
		MsgSocketsLeave,
		MsgDisconnectSockets,
		MsgFetchSockets,
		MsgServerSideEmit,
		MsgAdapterClose,
		MsgFetchSocketsResponse,
		MsgServerSideEmitReply,
		MsgBroadcastClientCount,
		MsgBroadcastAck:
		return true
	default:
		return false
	}
}

func (t MessageType) validResponse() bool {
	switch t {
	case MsgFetchSocketsResponse,
		MsgServerSideEmitReply,
		MsgBroadcastClientCount,
		MsgBroadcastAck:
		return true
	default:
		return false
	}
}

// DecodeClusterMessage unmarshals a ClusterMessage from JSON bytes.
func DecodeClusterMessage(data []byte) (ClusterMessage, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ClusterMessage{}, errors.New("socketio: invalid cluster message")
	}
	var msg *ClusterMessage
	if err := json.Unmarshal(trimmed, &msg); err != nil {
		return ClusterMessage{}, err
	}
	if msg == nil || !msg.Type.valid() || msg.UID == "" {
		return ClusterMessage{}, errors.New("socketio: invalid cluster message fields")
	}
	msg.NSP = NormalizeNamespace(msg.NSP)
	return *msg, nil
}

// EncodeClusterResponse marshals a ClusterResponse to JSON bytes.
func EncodeClusterResponse(resp ClusterResponse) ([]byte, error) {
	if resp.NSP != "" {
		resp.NSP = NormalizeNamespace(resp.NSP)
	}
	return json.Marshal(resp)
}

// DecodeClusterResponse unmarshals a ClusterResponse from JSON bytes.
func DecodeClusterResponse(data []byte) (ClusterResponse, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ClusterResponse{}, errors.New("socketio: invalid cluster response")
	}
	var resp *ClusterResponse
	if err := json.Unmarshal(trimmed, &resp); err != nil {
		return ClusterResponse{}, err
	}
	if resp == nil || !resp.Type.validResponse() || resp.UID == "" {
		return ClusterResponse{}, errors.New("socketio: invalid cluster response fields")
	}
	resp.NSP = NormalizeNamespace(resp.NSP)
	return *resp, nil
}

// PubSubBroadcastChannel returns the Redis Pub/Sub broadcast channel for prefix and namespace.
func PubSubBroadcastChannel(prefix, nsp string) string {
	if prefix == "" {
		prefix = DefaultRedisChannelPrefix
	}
	return prefix + "#" + NormalizeNamespace(nsp) + "#"
}

// PubSubResponseChannel returns the Redis Pub/Sub response channel for a specific node UID and namespace.
func PubSubResponseChannel(prefix, uid, nsp string) string {
	if prefix == "" {
		prefix = DefaultRedisChannelPrefix
	}
	return prefix + "-request#" + uid + "#" + NormalizeNamespace(nsp) + "#"
}

// RedisStreamKey returns the Redis Stream key for baseName and namespace.
func RedisStreamKey(baseName, nsp string) string {
	if baseName == "" {
		baseName = DefaultRedisStreamName
	}
	norm := NormalizeNamespace(nsp)
	if norm == "/" {
		return baseName
	}
	return baseName + "#" + strings.TrimPrefix(norm, "") + "#"
}

// RedisStreamResponseKey returns the dedicated Redis Stream key for targeted cluster
// responses destined to node uid on namespace nsp (mirroring PubSubResponseChannel and
// official doPublishResponse(requesterUid, response) point-to-point targeting).
func RedisStreamResponseKey(baseName, uid, nsp string) string {
	if baseName == "" {
		baseName = DefaultRedisStreamName
	}
	norm := NormalizeNamespace(nsp)
	return baseName + "-request#" + uid + "#" + norm + "#"
}

// AppendOffsetToEncodedEvent appends offset to a pre-encoded non-ack Socket.IO EVENT
// or BINARY_EVENT header string (used when a cluster receives an un-offset event while
// Connection State Recovery is enabled).
func AppendOffsetToEncodedEvent(pkt EncodedPacket, offset string, cfg ParserConfig) (EncodedPacket, error) {
	decoded, err := DecodePacket(pkt.Header, cfg)
	if err != nil {
		return pkt, err
	}
	if (decoded.Type != PacketEvent && decoded.Type != PacketBinaryEvent) || decoded.HasAckID {
		return pkt, nil
	}
	elems, ok := decodeJSONArray(decoded.Data, cfg.withDefaults().MaxPayloadElements)
	if !ok {
		return pkt, ErrInvalidPayload
	}
	offRaw, err := json.Marshal(offset)
	if err != nil {
		return pkt, err
	}
	elems = append(elems, json.RawMessage(offRaw))
	newData, err := marshalNoEscape(elems)
	if err != nil {
		return pkt, err
	}
	decoded.Data = newData
	newHeader, err := EncodePacket(decoded)
	if err != nil {
		return pkt, err
	}
	return EncodedPacket{
		Header:   newHeader,
		Binaries: pkt.Binaries,
	}, nil
}

// BuildServerSideEmitMessage constructs a ClusterMessage of type MsgServerSideEmit
// (extracting binary attachments into ServerBins so binary payloads survive JSON round-trips).
func BuildServerSideEmitMessage(nsp, uid, event, requestID string, args []any, cfg ParserConfig) (ClusterMessage, error) {
	if IsReservedServerSideEvent(event) {
		return ClusterMessage{}, ErrReservedEvent
	}
	rawArgs, bins, err := encodeServerSideArgs(event, args, cfg)
	if err != nil {
		return ClusterMessage{}, err
	}
	return ClusterMessage{
		Type:        MsgServerSideEmit,
		UID:         uid,
		NSP:         NormalizeNamespace(nsp),
		RequestID:   requestID,
		ServerEvent: event,
		ServerArgs:  rawArgs,
		ServerBins:  bins,
	}, nil
}
