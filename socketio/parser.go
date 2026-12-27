package socketio

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
)

// Direct translation of socket.io/packages/socket.io-parser/lib/index.ts.

const (
	// Protocol is the Socket.IO protocol version implemented by this package (v5).
	// Reference: socket.io-parser/lib/index.ts:37.
	Protocol = 5

	// MaxPayloadElements is the maximum number of elements in EVENT and ACK packet payloads.
	// Reference: socket.io-parser/lib/index.ts:12.
	MaxPayloadElements = 100

	// MaxBinaryDepth is the maximum depth for nested structures during binary packet reconstruction.
	// Reference: socket.io-parser/lib/index.ts:17.
	MaxBinaryDepth = 100

	// DefaultMaxAttachments is the default maximum number of binary attachments per packet.
	// Reference: socket.io-parser/lib/index.ts:145.
	DefaultMaxAttachments = 10
)

var (
	ErrUnknownPacketType  = errors.New("socketio-parser: unknown packet type")
	ErrInvalidAttachments = errors.New("socketio-parser: Illegal attachments")
	ErrTooManyAttachments = errors.New("socketio-parser: too many attachments")
	ErrInvalidPayload     = errors.New("socketio-parser: invalid payload")
	ErrPlaintextDuringBin = errors.New("socketio-parser: got plaintext data when reconstructing a packet")
	ErrBinaryWithoutRecon = errors.New("socketio-parser: got binary data when not reconstructing a packet")
)

// EncodedItem is a single unit returned by Encoder.Encode: either plaintext string OR raw binary []byte.
type EncodedItem struct {
	Text     string
	Binary   []byte
	IsBinary bool
}

// Encoder translates official socket.io-parser Encoder (socket.io-parser/lib/index.ts:45-129).
type Encoder struct{}

// Encode encodes packet into either a single text item OR [header text, binary1, binary2, ...]
// (matching official Encoder.encode, index.ts:60-77).
func (e *Encoder) Encode(obj Packet) ([]EncodedItem, error) {
	if obj.Type == PacketEvent || obj.Type == PacketAck {
		if hasBinary(obj.Data, false) {
			binType := PacketBinaryEvent
			if obj.Type == PacketAck {
				binType = PacketBinaryAck
			}
			return e.encodeAsBinary(Packet{
				Type: binType,
				NSP:  obj.NSP,
				Data: obj.Data,
				ID:   obj.ID,
			})
		}
	}
	s, err := e.encodeAsString(obj)
	if err != nil {
		return nil, err
	}
	return []EncodedItem{{Text: s}}, nil
}

func (e *Encoder) encodeAsString(obj Packet) (string, error) {
	var b strings.Builder
	b.WriteString(strconv.Itoa(int(obj.Type)))

	if obj.Type == PacketBinaryEvent || obj.Type == PacketBinaryAck {
		b.WriteString(strconv.Itoa(obj.Attachments))
		b.WriteByte('-')
	}

	if obj.NSP != "" && obj.NSP != "/" {
		b.WriteString(obj.NSP)
		b.WriteByte(',')
	}

	if obj.ID != nil {
		b.WriteString(strconv.Itoa(*obj.ID))
	}

	if obj.Data != nil {
		raw, err := json.Marshal(obj.Data)
		if err != nil {
			return "", err
		}
		b.Write(raw)
	}

	return b.String(), nil
}

func (e *Encoder) encodeAsBinary(obj Packet) ([]EncodedItem, error) {
	decon := deconstructPacket(obj)
	header, err := e.encodeAsString(decon.packet)
	if err != nil {
		return nil, err
	}
	items := make([]EncodedItem, 0, 1+len(decon.buffers))
	items = append(items, EncodedItem{Text: header})
	for _, buf := range decon.buffers {
		items = append(items, EncodedItem{Binary: buf, IsBinary: true})
	}
	return items, nil
}

// DecoderOptions translates official DecoderOptions (socket.io-parser/lib/index.ts:137-157).
type DecoderOptions struct {
	MaxAttachments     int
	MaxPayloadElements int
	MaxBinaryDepth     int
}

// Decoder translates official socket.io-parser Decoder (socket.io-parser/lib/index.ts:164-400).
type Decoder struct {
	opts          DecoderOptions
	reconstructor *binaryReconstructor
	cbMu          sync.RWMutex
	onDecoded     func(Packet)
}

// SetOnDecoded safely sets the decoded packet callback.
func (d *Decoder) SetOnDecoded(fn func(Packet)) {
	d.cbMu.Lock()
	d.onDecoded = fn
	d.cbMu.Unlock()
}

func (d *Decoder) emitDecoded(pkt Packet) {
	d.cbMu.RLock()
	fn := d.onDecoded
	d.cbMu.RUnlock()
	if fn != nil {
		fn(pkt)
	}
}

// NewDecoder creates a new Decoder with zero-value-safe defaults matching index.ts:174-182.
func NewDecoder(opts DecoderOptions) *Decoder {
	if opts.MaxAttachments <= 0 {
		opts.MaxAttachments = DefaultMaxAttachments
	}
	if opts.MaxPayloadElements <= 0 {
		opts.MaxPayloadElements = MaxPayloadElements
	}
	if opts.MaxBinaryDepth <= 0 {
		opts.MaxBinaryDepth = MaxBinaryDepth
	}
	return &Decoder{opts: opts}
}

// AddString decodes an incoming plaintext Engine.IO message into a Socket.IO packet
// (matching official Decoder.add for typeof obj === "string", index.ts:193-206).
func (d *Decoder) AddString(str string) error {
	if d.reconstructor != nil {
		return ErrPlaintextDuringBin
	}
	pkt, err := d.decodeString(str)
	if err != nil {
		return err
	}
	if pkt.Type == PacketBinaryEvent || pkt.Type == PacketBinaryAck {
		if pkt.Type == PacketBinaryEvent {
			pkt.Type = PacketEvent
		} else {
			pkt.Type = PacketAck
		}
		d.reconstructor = &binaryReconstructor{
			reconPack: pkt,
			opts:      d.opts,
		}
		return nil
	}
	d.emitDecoded(pkt)
	return nil
}

// AddBinary decodes an incoming binary Engine.IO message when reconstructing a binary packet
// (matching official Decoder.add for isBinary(obj), index.ts:207-219).
func (d *Decoder) AddBinary(data []byte) error {
	if d.reconstructor == nil {
		return ErrBinaryWithoutRecon
	}
	pkt, done, err := d.reconstructor.takeBinaryData(data)
	if err != nil {
		d.reconstructor = nil
		return err
	}
	if done {
		d.reconstructor = nil
		d.emitDecoded(pkt)
	}
	return nil
}

// Destroy releases any in-progress binary reconstruction state (matching index.ts:343-348).
func (d *Decoder) Destroy() {
	if d.reconstructor != nil {
		d.reconstructor.finishedReconstruction()
		d.reconstructor = nil
	}
}

func (d *Decoder) decodeString(str string) (Packet, error) {
	if len(str) == 0 || str[0] < '0' || str[0] > '6' {
		return Packet{}, ErrUnknownPacketType
	}
	i := 0
	p := Packet{
		Type: PacketType(str[0] - '0'),
	}

	// Look up attachments if type binary (index.ts:242-260).
	if p.Type == PacketBinaryEvent || p.Type == PacketBinaryAck {
		start := i + 1
		i++
		for i < len(str) && str[i] != '-' {
			i++
		}
		buf := str[start:i]
		if buf == "" || i >= len(str) || str[i] != '-' {
			return Packet{}, ErrInvalidAttachments
		}
		for j := 0; j < len(buf); j++ {
			if buf[j] < '0' || buf[j] > '9' {
				return Packet{}, ErrInvalidAttachments
			}
		}
		n, err := strconv.Atoi(buf)
		if err != nil || n < 1 {
			return Packet{}, ErrInvalidAttachments
		}
		if n > d.opts.MaxAttachments {
			return Packet{}, ErrTooManyAttachments
		}
		p.Attachments = n
	}

	// Look up namespace (if any) (index.ts:262-273).
	if i+1 < len(str) && str[i+1] == '/' {
		start := i + 1
		for {
			i++
			if i >= len(str) || str[i] == ',' {
				break
			}
		}
		p.NSP = str[start:i]
	} else {
		p.NSP = "/"
	}

	// Look up id (index.ts:275-290).
	if i+1 < len(str) && str[i+1] >= '0' && str[i+1] <= '9' {
		start := i + 1
		for {
			i++
			if i >= len(str) || str[i] < '0' || str[i] > '9' {
				i--
				break
			}
		}
		idStr := str[start : i+1]
		idVal, err := strconv.Atoi(idStr)
		if err != nil {
			return Packet{}, ErrInvalidPayload
		}
		p.ID = &idVal
	}

	// Look up json data (index.ts:292-295).
	i++
	rawData := ""
	if i < len(str) {
		rawData = str[i:]
		var parsed any
		if err := json.Unmarshal([]byte(rawData), &parsed); err == nil {
			p.Data = parsed
		}
	}

	// Official index.ts:319-322 rejects literal JSON null for CONNECT and DISCONNECT.
	if rawData == "null" && (p.Type == PacketConnect || p.Type == PacketDisconnect) {
		return Packet{}, ErrInvalidPayload
	}

	if !isPayloadValid(p.Type, p.Data, d.opts.MaxPayloadElements) {
		return Packet{}, ErrInvalidPayload
	}
	return p, nil
}

func isPayloadValid(pt PacketType, payload any, maxPayloadElements int) bool {
	switch pt {
	case PacketConnect:
		if payload == nil {
			return true
		}
		_, ok := payload.(map[string]any)
		return ok
	case PacketDisconnect:
		return payload == nil
	case PacketConnectError:
		if _, ok := payload.(string); ok {
			return true
		}
		_, ok := payload.(map[string]any)
		return ok
	case PacketEvent, PacketBinaryEvent:
		arr, ok := payload.([]any)
		if !ok || len(arr) == 0 || len(arr) > maxPayloadElements {
			return false
		}
		switch first := arr[0].(type) {
		case float64:
			return true
		case string:
			return !isReservedEvent(first)
		default:
			return false
		}
	case PacketAck, PacketBinaryAck:
		arr, ok := payload.([]any)
		return ok && len(arr) <= maxPayloadElements
	default:
		return false
	}
}

// IsPacketValid translates official isPacketValid (socket.io-parser/lib/index.ts:449-455).
func IsPacketValid(packet Packet) bool {
	if packet.ID != nil && *packet.ID < 0 {
		return false
	}
	return isPayloadValid(packet.Type, packet.Data, MaxPayloadElements)
}

type binaryReconstructor struct {
	reconPack Packet
	buffers   [][]byte
	opts      DecoderOptions
}

func (r *binaryReconstructor) takeBinaryData(binData []byte) (Packet, bool, error) {
	cp := make([]byte, len(binData))
	copy(cp, binData)
	r.buffers = append(r.buffers, cp)
	if len(r.buffers) == r.reconPack.Attachments {
		pkt := r.reconPack
		err := reconstructPacket(&pkt, r.buffers, r.opts.MaxBinaryDepth)
		r.finishedReconstruction()
		if err != nil {
			return Packet{}, false, err
		}
		return pkt, true, nil
	}
	return Packet{}, false, nil
}

func (r *binaryReconstructor) finishedReconstruction() {
	r.buffers = nil
}
