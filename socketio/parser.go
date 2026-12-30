package socketio

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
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
	ErrUnknownPacketType      = errors.New("socketio-parser: unknown packet type")
	ErrInvalidAttachments     = errors.New("socketio-parser: Illegal attachments")
	ErrTooManyAttachments     = errors.New("socketio-parser: too many attachments")
	ErrInvalidPayload         = errors.New("socketio-parser: invalid payload")
	ErrPlaintextDuringBin     = errors.New("socketio-parser: got plaintext data when reconstructing a packet")
	ErrBinaryWithoutRecon     = errors.New("socketio-parser: got binary data when not reconstructing a packet")
	ErrMaxBinaryDepthExceeded = errors.New("socketio-parser: maximum nesting depth exceeded")
	ErrCyclicValue            = errors.New("socketio-parser: cyclic value detected")
)

// EncodedItem is a single unit returned by Encoder.Encode: either plaintext string OR raw binary []byte.
type EncodedItem struct {
	Text     string
	Binary   []byte
	IsBinary bool
}

// Encoder translates official socket.io-parser Encoder (socket.io-parser/lib/index.ts:45-129).
type Encoder struct {
	// Replacer optionally transforms each key/value pair before JSON marshaling
	// (matching official Encoder constructor replacer, socket.io-parser/lib/index.ts:51-53).
	Replacer func(key string, value any) any
}

// NewEncoder creates a new Encoder with an optional JSON replacer function.
func NewEncoder(replacer ...func(key string, value any) any) *Encoder {
	var r func(key string, value any) any
	if len(replacer) > 0 {
		r = replacer[0]
	}
	return &Encoder{Replacer: r}
}

// Encode encodes packet into either a single text item OR [header text, binary1, binary2, ...]
// (matching official Encoder.encode, index.ts:60-77).
func (e *Encoder) Encode(obj Packet) ([]EncodedItem, error) {
	if obj.Type == PacketEvent || obj.Type == PacketAck {
		bin, err := hasBinaryChecked(obj.Data)
		if err != nil {
			return nil, err
		}
		if bin {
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

func isNilAny(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	}
	return false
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

	if !isNilAny(obj.Data) {
		val := obj.Data
		if e != nil && e.Replacer != nil {
			val = applyReplacer("", val, e.Replacer)
		}
		if !isNilAny(val) {
			raw, err := json.Marshal(val)
			if err != nil {
				return "", err
			}
			b.Write(raw)
		}
	}

	return b.String(), nil
}

func applyReplacer(key string, val any, replacer func(key string, value any) any) any {
	if replacer == nil {
		return val
	}
	val = replacer(key, val)
	if val == nil {
		return nil
	}
	return applyReplacerChildren(val, replacer)
}

func applyReplacerChildren(val any, replacer func(key string, value any) any) any {
	switch v := val.(type) {
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = applyReplacer(strconv.Itoa(i), item, replacer)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, item := range v {
			transformed := replacer(k, item)
			if transformed == nil {
				// Matching JS JSON.stringify(val, replacer): returning undefined/nil omits the key.
				continue
			}
			out[k] = applyReplacerChildren(transformed, replacer)
		}
		return out
	default:
		rv := reflect.ValueOf(val)
		if rv.Kind() == reflect.Pointer {
			if rv.IsNil() {
				return val
			}
			return applyReplacerChildren(rv.Elem().Interface(), replacer)
		}
		if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() != reflect.Uint8 {
			out := make([]any, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				out[i] = applyReplacer(strconv.Itoa(i), rv.Index(i).Interface(), replacer)
			}
			return out
		}
		if rv.Kind() == reflect.Map && rv.Type().Key().Kind() == reflect.String {
			out := make(map[string]any, rv.Len())
			iter := rv.MapRange()
			for iter.Next() {
				k := iter.Key().String()
				transformed := replacer(k, iter.Value().Interface())
				if transformed == nil {
					continue
				}
				out[k] = applyReplacerChildren(transformed, replacer)
			}
			return out
		}
		if rv.Kind() == reflect.Struct {
			out := make(map[string]any)
			applyReplacerStruct(rv, rv.Type(), out, replacer, make(map[uintptr]bool), 0)
			return out
		}
		return val
	}
}

func applyReplacerStruct(rv reflect.Value, t reflect.Type, out map[string]any, replacer func(key string, value any) any, visited map[uintptr]bool, depth int) {
	if depth > maxEncodeBinaryDepth {
		return
	}
	for i := 0; i < rv.NumField(); i++ {
		sf := t.Field(i)
		if sf.Anonymous {
			continue
		}
		tag := sf.Tag.Get("json")
		if tag == "-" || !sf.IsExported() {
			continue
		}
		parts := strings.Split(tag, ",")
		name := parts[0]
		omitempty := false
		for _, opt := range parts[1:] {
			if opt == "omitempty" {
				omitempty = true
			}
		}
		fv := rv.Field(i)
		if !fv.CanInterface() || (omitempty && isEmptyJSONValue(fv)) {
			continue
		}
		if name == "" {
			name = sf.Name
		}
		if name == "" {
			continue
		}
		transformed := replacer(name, fv.Interface())
		if transformed == nil {
			continue
		}
		out[name] = applyReplacerChildren(transformed, replacer)
	}
	for i := 0; i < rv.NumField(); i++ {
		sf := t.Field(i)
		if !sf.Anonymous {
			continue
		}
		tag := sf.Tag.Get("json")
		if tag == "-" {
			continue
		}
		parts := strings.Split(tag, ",")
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
					continue
				}
				visited[ptr] = true
				ft = fval.Type().Elem()
				fval = fval.Elem()
				if ft.Kind() == reflect.Struct {
					applyReplacerStruct(fval, ft, out, replacer, visited, depth+1)
					delete(visited, ptr)
					continue
				}
				delete(visited, ptr)
				if !sf.IsExported() || !fv.CanInterface() {
					continue
				}
			} else if ft.Kind() == reflect.Struct {
				applyReplacerStruct(fval, ft, out, replacer, visited, depth+1)
				continue
			}
		}
		if !sf.IsExported() || !fv.CanInterface() || (omitempty && isEmptyJSONValue(fv)) {
			continue
		}
		if name == "" {
			name = sf.Name
		}
		if name == "" {
			continue
		}
		if _, exists := out[name]; exists {
			continue
		}
		transformed := replacer(name, fv.Interface())
		if transformed == nil {
			continue
		}
		out[name] = applyReplacerChildren(transformed, replacer)
	}
}

func applyReviver(key string, val any, reviver func(key string, value any) any) any {
	if reviver == nil {
		return val
	}
	switch v := val.(type) {
	case []any:
		for i, item := range v {
			v[i] = applyReviver(strconv.Itoa(i), item, reviver)
		}
	case map[string]any:
		for k, item := range v {
			v[k] = applyReviver(k, item, reviver)
		}
	}
	return reviver(key, val)
}

func (e *Encoder) encodeAsBinary(obj Packet) ([]EncodedItem, error) {
	decon, err := deconstructPacket(obj)
	if err != nil {
		return nil, err
	}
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
	MaxAttachments          int
	MaxAttachmentsLimit     *int // optional explicit limit (including 0), overrides MaxAttachments when non-nil
	MaxPayloadElements      int
	MaxPayloadElementsLimit *int // optional explicit limit (including 0), overrides MaxPayloadElements when non-nil
	MaxBinaryDepth          int
	MaxBinaryDepthLimit     *int // optional explicit limit (including 0), overrides MaxBinaryDepth when non-nil
	Reviver                 func(key string, value any) any
}

// Decoder translates official socket.io-parser Decoder (socket.io-parser/lib/index.ts:164-400).
type Decoder struct {
	mu            sync.Mutex
	opts          DecoderOptions
	reviver       func(key string, value any) any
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
	if opts.MaxAttachmentsLimit != nil {
		opts.MaxAttachments = max(0, *opts.MaxAttachmentsLimit)
	} else if opts.MaxAttachments <= 0 {
		opts.MaxAttachments = DefaultMaxAttachments
	}

	if opts.MaxPayloadElementsLimit != nil {
		opts.MaxPayloadElements = max(0, *opts.MaxPayloadElementsLimit)
	} else if opts.MaxPayloadElements <= 0 {
		opts.MaxPayloadElements = MaxPayloadElements
	}

	if opts.MaxBinaryDepthLimit != nil {
		opts.MaxBinaryDepth = max(0, *opts.MaxBinaryDepthLimit)
	} else if opts.MaxBinaryDepth <= 0 {
		opts.MaxBinaryDepth = MaxBinaryDepth
	}
	return &Decoder{opts: opts, reviver: opts.Reviver}
}

// AddString decodes an incoming plaintext Engine.IO message into a Socket.IO packet
// (matching official Decoder.add for typeof obj === "string", index.ts:193-206).
func (d *Decoder) AddString(str string) error {
	d.mu.Lock()
	if d.reconstructor != nil {
		d.mu.Unlock()
		return ErrPlaintextDuringBin
	}
	pkt, err := d.decodeString(str)
	if err != nil {
		d.mu.Unlock()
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
		d.mu.Unlock()
		return nil
	}
	d.mu.Unlock()
	d.emitDecoded(pkt)
	return nil
}

// AddBinary decodes an incoming binary Engine.IO message when reconstructing a binary packet
// (matching official Decoder.add for isBinary(obj), index.ts:207-219).
func (d *Decoder) AddBinary(data []byte) error {
	d.mu.Lock()
	if d.reconstructor == nil {
		d.mu.Unlock()
		return ErrBinaryWithoutRecon
	}
	pkt, done, err := d.reconstructor.takeBinaryData(data)
	if err != nil {
		d.reconstructor = nil
		d.mu.Unlock()
		return err
	}
	if done {
		d.reconstructor = nil
		d.mu.Unlock()
		d.emitDecoded(pkt)
		return nil
	}
	d.mu.Unlock()
	return nil
}

// AddBase64 decodes a base64-encoded binary attachment and feeds it into AddBinary
// (matching official Decoder.add for obj.base64, socket.io-parser/lib/index.ts:207).
func (d *Decoder) AddBase64(b64 string) error {
	decoded, ok := decodeBase64Flexible(b64)
	if !ok {
		return ErrInvalidPayload
	}
	return d.AddBinary(decoded)
}

func decodeBase64Flexible(s string) ([]byte, bool) {
	if s == "" {
		return []byte{}, true
	}
	hasURL := strings.ContainsAny(s, "-_")
	hasStd := strings.ContainsAny(s, "+/")
	if hasURL && hasStd {
		return nil, false
	}
	firstPad := strings.IndexByte(s, '=')
	if firstPad >= 0 {
		padLen := len(s) - firstPad
		if padLen > 2 || len(s)%4 != 0 {
			return nil, false
		}
		for i := firstPad; i < len(s); i++ {
			if s[i] != '=' {
				return nil, false
			}
		}
	}
	var enc *base64.Encoding
	if hasURL {
		if firstPad >= 0 {
			enc = base64.URLEncoding.Strict()
		} else {
			enc = base64.RawURLEncoding.Strict()
		}
	} else {
		if firstPad >= 0 {
			enc = base64.StdEncoding.Strict()
		} else {
			enc = base64.RawStdEncoding.Strict()
		}
	}
	b, err := enc.DecodeString(s)
	if err != nil {
		return nil, false
	}
	return b, true
}

// Destroy releases any in-progress binary reconstruction state (matching index.ts:343-348).
func (d *Decoder) Destroy() {
	d.mu.Lock()
	if d.reconstructor != nil {
		d.reconstructor.finishedReconstruction()
		d.reconstructor = nil
	}
	d.mu.Unlock()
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
	hasData := false
	isJSONNull := false
	invalidJSON := false
	if i < len(str) {
		hasData = true
		rawData := str[i:]
		var parsed any
		if err := json.Unmarshal([]byte(rawData), &parsed); err == nil {
			if d.reviver != nil && parsed != nil {
				parsed = applyReviver("", parsed, d.reviver)
			}
			p.Data = parsed
			if parsed == nil {
				isJSONNull = true
			}
		} else {
			invalidJSON = true
		}
	}

	// Reject literal JSON null (including whitespace) or malformed JSON for CONNECT and DISCONNECT.
	if hasData && (isJSONNull || invalidJSON) && (p.Type == PacketConnect || p.Type == PacketDisconnect) {
		return Packet{}, ErrInvalidPayload
	}

	if !isPayloadValid(p.Type, p.Data, d.opts.MaxPayloadElements) {
		return Packet{}, ErrInvalidPayload
	}
	return p, nil
}

func isNumericEventName(v any) bool {
	switch v.(type) {
	case int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return true
	default:
		return false
	}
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
		arr, ok := toEventArgsSlice(payload)
		if !ok || len(arr) == 0 || len(arr) > maxPayloadElements {
			return false
		}
		if isNumericEventName(arr[0]) {
			return true
		}
		if first, ok := arr[0].(string); ok {
			return !isReservedEvent(first)
		}
		return false
	case PacketAck, PacketBinaryAck:
		arr, ok := toEventArgsSlice(payload)
		return ok && len(arr) <= maxPayloadElements
	default:
		return false
	}
}

func isJSONObject(v any) bool {
	if v == nil {
		return false
	}
	if _, ok := v.(map[string]any); ok {
		return true
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return false
		}
		rv = rv.Elem()
	}
	return rv.Kind() == reflect.Struct
}

// isPacketDataValid translates official isDataValid (socket.io-parser/lib/index.ts:426-447).
func isPacketDataValid(pt PacketType, payload any, maxPayloadElements int) bool {
	switch pt {
	case PacketConnect:
		return payload == nil || isJSONObject(payload)
	case PacketDisconnect:
		return payload == nil
	case PacketEvent:
		arr, ok := toEventArgsSlice(payload)
		if !ok || len(arr) == 0 || len(arr) > maxPayloadElements {
			return false
		}
		if isNumericEventName(arr[0]) {
			return true
		}
		if first, ok := arr[0].(string); ok {
			return !isReservedEvent(first)
		}
		return false
	case PacketAck:
		arr, ok := toEventArgsSlice(payload)
		return ok && len(arr) <= maxPayloadElements
	case PacketConnectError:
		if _, ok := payload.(string); ok {
			return true
		}
		return isJSONObject(payload)
	default:
		return false
	}
}

// IsPacketValid translates official isPacketValid (socket.io-parser/lib/index.ts:449-455).
// Note: in official socket.io-parser, BINARY_EVENT and BINARY_ACK are internal wire types and return false.
func IsPacketValid(packet Packet) bool {
	return isPacketDataValid(packet.Type, packet.Data, MaxPayloadElements)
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
