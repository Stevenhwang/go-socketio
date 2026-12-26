package socketio

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
)

// Binary wraps a byte slice to be explicitly encoded as a Socket.IO binary attachment.
// Plain []byte values passed to Emit/Ack are also automatically extracted as binary attachments.
type Binary []byte

type binaryPlaceholder struct {
	Placeholder bool `json:"_placeholder"`
	Num         int  `json:"num"`
}

// EncodeEventPacket encodes a Socket.IO EVENT or BINARY_EVENT packet, automatically
// extracting binary arguments into placeholder objects and attachment buffers.
func EncodeEventPacket(nsp string, hasAck bool, ackID int, eventName string, args []any, cfg ParserConfig) (EncodedPacket, error) {
	cfg = cfg.withDefaults()
	if IsReservedEvent(eventName) {
		return EncodedPacket{}, ErrReservedEvent
	}
	if len(args)+1 > cfg.MaxPayloadElements {
		return EncodedPacket{}, ErrInvalidPayload
	}

	all := make([]any, 0, 1+len(args))
	all = append(all, eventName)
	all = append(all, args...)

	var buffers [][]byte
	encoded, err := extractBinarySlice(all, &buffers, 0, cfg.MaxBinaryDepth)
	if err != nil {
		return EncodedPacket{}, err
	}

	rawJSON, err := marshalNoEscape(encoded)
	if err != nil {
		return EncodedPacket{}, err
	}

	pkt := Packet{
		Type:      PacketEvent,
		Namespace: NormalizeNamespace(nsp),
		HasAckID:  hasAck,
		AckID:     ackID,
		Data:      rawJSON,
	}
	if len(buffers) > 0 {
		if len(buffers) > cfg.MaxAttachments {
			return EncodedPacket{}, ErrTooManyAttachments
		}
		pkt.Type = PacketBinaryEvent
		pkt.Attachments = len(buffers)
	}

	header, err := EncodePacket(pkt)
	if err != nil {
		return EncodedPacket{}, err
	}
	return EncodedPacket{
		Header:   header,
		Binaries: buffers,
	}, nil
}

// EncodeAckPacket encodes a Socket.IO ACK or BINARY_ACK packet, automatically
// extracting binary arguments into placeholder objects and attachment buffers.
func EncodeAckPacket(nsp string, ackID int, args []any, cfg ParserConfig) (EncodedPacket, error) {
	cfg = cfg.withDefaults()
	if len(args) > cfg.MaxPayloadElements {
		return EncodedPacket{}, ErrInvalidPayload
	}

	var buffers [][]byte
	encoded, err := extractBinarySlice(args, &buffers, 0, cfg.MaxBinaryDepth)
	if err != nil {
		return EncodedPacket{}, err
	}

	rawJSON, err := marshalNoEscape(encoded)
	if err != nil {
		return EncodedPacket{}, err
	}

	pkt := Packet{
		Type:      PacketAck,
		Namespace: NormalizeNamespace(nsp),
		HasAckID:  true,
		AckID:     ackID,
		Data:      rawJSON,
	}
	if len(buffers) > 0 {
		if len(buffers) > cfg.MaxAttachments {
			return EncodedPacket{}, ErrTooManyAttachments
		}
		pkt.Type = PacketBinaryAck
		pkt.Attachments = len(buffers)
	}

	header, err := EncodePacket(pkt)
	if err != nil {
		return EncodedPacket{}, err
	}
	return EncodedPacket{
		Header:   header,
		Binaries: buffers,
	}, nil
}

func marshalNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func extractBinarySlice(items []any, buffers *[][]byte, depth, maxDepth int) ([]any, error) {
	if depth > maxDepth {
		return nil, ErrMaxDepthExceeded
	}
	out := make([]any, len(items))
	for i, item := range items {
		v, err := extractBinaryValue(item, buffers, depth+1, maxDepth)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

func extractBinaryValue(v any, buffers *[][]byte, depth, maxDepth int) (any, error) {
	if depth > maxDepth {
		return nil, ErrMaxDepthExceeded
	}
	if v == nil {
		return nil, nil
	}

	switch val := v.(type) {
	case Binary:
		if val == nil {
			return nil, nil
		}
		cp := make([]byte, len(val))
		copy(cp, val)
		num := len(*buffers)
		*buffers = append(*buffers, cp)
		return binaryPlaceholder{Placeholder: true, Num: num}, nil
	case []byte:
		if val == nil {
			return nil, nil
		}
		cp := make([]byte, len(val))
		copy(cp, val)
		num := len(*buffers)
		*buffers = append(*buffers, cp)
		return binaryPlaceholder{Placeholder: true, Num: num}, nil
	case json.RawMessage:
		var decoded any
		if err := unmarshalPreserveNumbers(val, &decoded); err != nil {
			return nil, err
		}
		return extractBinaryValue(decoded, buffers, depth+1, maxDepth)
	case []any:
		return extractBinarySlice(val, buffers, depth, maxDepth)
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make(map[string]any, len(val))
		for _, k := range keys {
			ev, err := extractBinaryValue(val[k], buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			out[k] = ev
		}
		return out, nil
	case string, bool, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, float32, float64, json.Number:
		return val, nil
	}

	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Pointer && rv.IsNil() {
		return nil, nil
	}

	// Respect custom JSON / text marshalers BEFORE dereferencing pointers so pointer-receiver
	// implementations like (*T).MarshalJSON() are preserved (matching encoding/json.Marshal).
	if _, ok := v.(json.Marshaler); ok {
		raw, err := marshalNoEscape(v)
		if err != nil {
			return nil, err
		}
		return json.RawMessage(raw), nil
	}
	if _, ok := v.(encoding.TextMarshaler); ok {
		raw, err := marshalNoEscape(v)
		if err != nil {
			return nil, err
		}
		return json.RawMessage(raw), nil
	}

	if rv.Kind() == reflect.Pointer {
		return extractBinaryValue(rv.Elem().Interface(), buffers, depth, maxDepth)
	}

	if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 {
		if rv.IsNil() {
			return nil, nil
		}
		n := rv.Len()
		cp := make([]byte, n)
		for i := 0; i < n; i++ {
			cp[i] = byte(rv.Index(i).Uint())
		}
		num := len(*buffers)
		*buffers = append(*buffers, cp)
		return binaryPlaceholder{Placeholder: true, Num: num}, nil
	}
	if rv.Kind() == reflect.Slice {
		if rv.IsNil() {
			return nil, nil
		}
		n := rv.Len()
		out := make([]any, n)
		for i := 0; i < n; i++ {
			ev, err := extractBinaryValue(rv.Index(i).Interface(), buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			out[i] = ev
		}
		return out, nil
	}
	if rv.Kind() == reflect.Map && rv.Type().Key().Kind() == reflect.String {
		if rv.IsNil() {
			return nil, nil
		}
		keys := rv.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
		out := make(map[string]any, len(keys))
		for _, k := range keys {
			ev, err := extractBinaryValue(rv.MapIndex(k).Interface(), buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			out[k.String()] = ev
		}
		return out, nil
	}
	if rv.Kind() == reflect.Array && rv.Type().Elem().Kind() == reflect.Uint8 {
		// Fixed-size byte arrays like [16]byte -> binary attachment.
		cp := make([]byte, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			cp[i] = byte(rv.Index(i).Uint())
		}
		num := len(*buffers)
		*buffers = append(*buffers, cp)
		return binaryPlaceholder{Placeholder: true, Num: num}, nil
	}
	if rv.Kind() == reflect.Struct {
		raw, err := marshalNoEscape(v)
		if err != nil {
			return nil, err
		}
		visited := make(map[reflect.Type]bool)
		if containsBinaryType(rv.Type(), visited) {
			out := make(map[string]any)
			if err := extractStructFields(rv, out, buffers, depth+1, maxDepth); err != nil {
				return nil, err
			}
			return out, nil
		}
		return json.RawMessage(raw), nil
	}

	return v, nil
}

func containsBinaryType(t reflect.Type, visited map[reflect.Type]bool) bool {
	if t == nil {
		return false
	}
	if visited[t] {
		return false
	}
	visited[t] = true

	if t == reflect.TypeOf(Binary(nil)) || (t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8) {
		return true
	}
	if t.Kind() == reflect.Interface {
		return true
	}
	if t.Kind() == reflect.Array && t.Elem().Kind() == reflect.Uint8 {
		return true
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return containsBinaryType(t.Elem(), visited)
	case reflect.Map:
		return containsBinaryType(t.Elem(), visited)
	case reflect.Struct:
		if reflect.PointerTo(t).Implements(jsonMarshalerType) || t.Implements(jsonMarshalerType) ||
			reflect.PointerTo(t).Implements(textMarshalerType) || t.Implements(textMarshalerType) {
			return false
		}
		for i := 0; i < t.NumField(); i++ {
			if containsBinaryType(t.Field(i).Type, visited) {
				return true
			}
		}
	}
	return false
}

var (
	jsonMarshalerType = reflect.TypeOf((*json.Marshaler)(nil)).Elem()
	textMarshalerType = reflect.TypeOf((*encoding.TextMarshaler)(nil)).Elem()
)

func extractStructFields(rv reflect.Value, out map[string]any, buffers *[][]byte, depth, maxDepth int) error {
	if depth > maxDepth {
		return ErrMaxDepthExceeded
	}
	t := rv.Type()
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		tag := sf.Tag.Get("json")
		if tag == "-" {
			continue
		}
		parts := splitComma(tag)
		nameTag := ""
		omitEmpty := false
		stringOpt := false
		if tag != "" {
			nameTag = parts[0]
			for _, opt := range parts[1:] {
				if opt == "omitempty" {
					omitEmpty = true
				} else if opt == "string" {
					stringOpt = true
				}
			}
		}

		fv := rv.Field(i)
		// Flatten anonymous embedded structs (both exported and unexported non-pointer structs).
		if sf.Anonymous && nameTag == "" {
			ft := sf.Type
			fval := fv
			if ft.Kind() == reflect.Pointer {
				if fval.IsNil() {
					continue
				}
				fval = fval.Elem()
				ft = fval.Type()
			}
			if ft.Kind() == reflect.Struct {
				if err := extractStructFields(fval, out, buffers, depth+1, maxDepth); err != nil {
					return err
				}
				continue
			}
		}

		if sf.PkgPath != "" { // unexported non-embedded field
			continue
		}

		name := nameTag
		if name == "" {
			name = sf.Name
		}
		if omitEmpty && isEmptyJSONValue(fv) {
			continue
		}
		if stringOpt {
			if (fv.Kind() == reflect.Pointer || fv.Kind() == reflect.Interface) && fv.IsNil() {
				out[name] = nil
				continue
			}
			raw, err := marshalNoEscape(fv.Interface())
			if err != nil {
				return err
			}
			// Match Go encoding/json Marshal's json:",string" semantics:
			// - Custom json.Marshaler / encoding.TextMarshaler and []byte keep their raw JSON representation.
			// - Strings (and non-string scalars / pointers to them) store the JSON literal as a JSON string
			//   (e.g. Text: "hello" -> "\"hello\"" so marshaling out yields "\"\\\"hello\\\"\"").
			if isCustomJSONOrTextMarshaler(fv) || isByteSliceValue(fv) {
				out[name] = json.RawMessage(raw)
			} else {
				out[name] = string(raw)
			}
			continue
		}

		ev, err := extractBinaryValue(fv.Interface(), buffers, depth+1, maxDepth)
		if err != nil {
			return err
		}
		out[name] = ev
	}
	return nil
}

func isEmptyJSONValue(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return v.Len() == 0
	case reflect.Bool:
		return !v.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return v.Uint() == 0
	case reflect.Float32, reflect.Float64:
		return v.Float() == 0
	case reflect.Interface, reflect.Pointer:
		return v.IsNil()
	}
	return false
}

func isCustomJSONOrTextMarshaler(v reflect.Value) bool {
	if !v.IsValid() || !v.CanInterface() {
		return false
	}
	if (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && v.IsNil() {
		return false
	}
	if _, ok := v.Interface().(json.Marshaler); ok {
		return true
	}
	if _, ok := v.Interface().(encoding.TextMarshaler); ok {
		return true
	}
	return false
}

func isByteSliceValue(v reflect.Value) bool {
	for v.IsValid() && v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return false
		}
		v = v.Elem()
	}
	return v.IsValid() && v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 && !v.IsNil()
}

func splitComma(s string) []string {
	parts := strings.Split(s, ",")
	return parts
}

// ReconstructPacketArgs decodes a Socket.IO JSON array payload and replaces any
// {"_placeholder":true,"num":N} objects with the corresponding binary buffers.
func ReconstructPacketArgs(rawArray json.RawMessage, buffers [][]byte, maxDepth int) ([]any, error) {
	if maxDepth <= 0 {
		maxDepth = DefaultMaxBinaryDepth
	}
	if len(buffers) == 0 {
		var plain []any
		if err := json.Unmarshal(rawArray, &plain); err != nil {
			return nil, ErrInvalidPayload
		}
		return plain, nil
	}
	var elems []json.RawMessage
	if err := json.Unmarshal(rawArray, &elems); err != nil {
		return nil, ErrInvalidPayload
	}
	out := make([]any, len(elems))
	for i, elem := range elems {
		val, err := reconstructValue(elem, buffers, 0, maxDepth)
		if err != nil {
			return nil, err
		}
		out[i] = val
	}
	return out, nil
}

func reconstructValue(raw json.RawMessage, buffers [][]byte, depth, maxDepth int) (any, error) {
	if maxDepth <= 0 {
		maxDepth = DefaultMaxBinaryDepth
	}
	if len(buffers) == 0 {
		var decoded any
		if err := unmarshalPreserveNumbers(raw, &decoded); err != nil {
			return nil, ErrInvalidPayload
		}
		return decoded, nil
	}
	if depth > maxDepth {
		return nil, ErrMaxDepthExceeded
	}
	var decoded any
	if err := unmarshalPreserveNumbers(raw, &decoded); err != nil {
		return nil, ErrInvalidPayload
	}
	return reconstructDecoded(decoded, buffers, depth, maxDepth)
}

func reconstructDecoded(v any, buffers [][]byte, depth, maxDepth int) (any, error) {
	if depth > maxDepth {
		return nil, ErrMaxDepthExceeded
	}
	switch val := v.(type) {
	case map[string]any:
		if ph, ok := val["_placeholder"].(bool); ok && ph {
			numVal, hasNum := val["num"]
			if !hasNum {
				return nil, ErrInvalidPacket
			}
			var idx int
			switch n := numVal.(type) {
			case json.Number:
				parsed, err := n.Int64()
				if err != nil {
					return nil, ErrInvalidPacket
				}
				idx = int(parsed)
			case float64:
				if n != float64(int(n)) {
					return nil, ErrInvalidPacket
				}
				idx = int(n)
			case int:
				idx = n
			default:
				return nil, ErrInvalidPacket
			}
			if idx < 0 || idx >= len(buffers) {
				return nil, ErrInvalidPacket
			}
			cp := make([]byte, len(buffers[idx]))
			copy(cp, buffers[idx])
			return cp, nil
		}
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			rv, err := reconstructDecoded(val[k], buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			val[k] = rv
		}
		return val, nil

	case []any:
		for i, elem := range val {
			rv, err := reconstructDecoded(elem, buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			val[i] = rv
		}
		return val, nil

	default:
		return val, nil
	}
}

func unmarshalPreserveNumbers(raw []byte, dst *any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

// BuildConnectErrorPayload marshals a ConnectError into Socket.IO v5 wire JSON.
func BuildConnectErrorPayload(err error) (json.RawMessage, error) {
	var ce *ConnectError
	if errors.As(err, &ce) {
		return json.Marshal(ce)
	}
	var ceVal ConnectError
	if errors.As(err, &ceVal) {
		return json.Marshal(&ceVal)
	}
	return json.Marshal(&ConnectError{Message: err.Error()})
}

func verifyBinaryReconstructable(rawArray json.RawMessage, buffers [][]byte, maxDepth int) error {
	args, err := ReconstructPacketArgs(rawArray, buffers, maxDepth)
	if err != nil {
		return err
	}
	_ = args
	return nil
}
