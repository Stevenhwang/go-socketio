package socketio

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"sort"
	"strconv"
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
	return extractBinaryReflect(reflect.ValueOf(v), buffers, depth, maxDepth)
}

func extractBinaryReflect(rv reflect.Value, buffers *[][]byte, depth, maxDepth int) (any, error) {
	if depth > maxDepth {
		return nil, ErrMaxDepthExceeded
	}
	if !rv.IsValid() {
		return nil, nil
	}
	if (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface) && rv.IsNil() {
		return nil, nil
	}
	if !rv.CanInterface() {
		return nil, nil
	}

	// Respect custom JSON / text marshalers BEFORE dereferencing pointers, matching Go's
	// encoding/json.Marshal rule: a marshaler is invoked iff rv itself implements it,
	// OR rv is addressable (rv.CanAddr()) and its pointer implements it.
	if target, ok := activeMarshalerTarget(rv); ok {
		raw, err := marshalNoEscape(target)
		if err != nil {
			return nil, err
		}
		return json.RawMessage(raw), nil
	}

	if rv.Kind() == reflect.Interface {
		return extractBinaryReflect(rv.Elem(), buffers, depth, maxDepth)
	}
	if rv.Kind() == reflect.Pointer {
		// Pass rv.Elem() directly (not .Interface()) to preserve CanAddr() for nested fields.
		return extractBinaryReflect(rv.Elem(), buffers, depth, maxDepth)
	}
	if !rv.CanInterface() && rv.Kind() != reflect.Struct {
		return nil, nil
	}

	if rv.Type() == reflect.TypeOf(Binary(nil)) || (rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8) {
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
			ev, err := extractBinaryReflect(rv.Index(i), buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			out[i] = ev
		}
		return out, nil
	}
	if rv.Kind() == reflect.Map && isJSONSupportedMapKeyType(rv.Type().Key()) {
		if rv.IsNil() {
			return nil, nil
		}
		keys := rv.MapKeys()
		type mapEntry struct {
			keyStr string
			val    reflect.Value
		}
		entries := make([]mapEntry, 0, len(keys))
		for _, k := range keys {
			ks, err := resolveJSONMapKeyName(k)
			if err != nil {
				return nil, err
			}
			entries = append(entries, mapEntry{keyStr: ks, val: rv.MapIndex(k)})
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].keyStr < entries[j].keyStr })
		out := make(map[string]any, len(entries))
		for _, entry := range entries {
			ev, err := extractBinaryReflect(entry.val, buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			out[entry.keyStr] = ev
		}
		return out, nil
	}
	if rv.Kind() == reflect.Array {
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			// Fixed-size byte arrays like [16]byte -> binary attachment.
			cp := make([]byte, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				cp[i] = byte(rv.Index(i).Uint())
			}
			num := len(*buffers)
			*buffers = append(*buffers, cp)
			return binaryPlaceholder{Placeholder: true, Num: num}, nil
		}
		n := rv.Len()
		out := make([]any, n)
		for i := 0; i < n; i++ {
			ev, err := extractBinaryReflect(rv.Index(i), buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			out[i] = ev
		}
		return out, nil
	}
	if rv.Kind() == reflect.Struct {
		visited := make(map[reflect.Type]bool)
		if valueContainsBinary(rv, visited, depth, maxDepth) {
			out := make(map[string]any)
			if err := extractStructFields(rv, out, buffers, depth+1, maxDepth); err != nil {
				return nil, err
			}
			return out, nil
		}
		raw, err := marshalNoEscape(rv.Interface())
		if err != nil {
			return nil, err
		}
		return json.RawMessage(raw), nil
	}

	return rv.Interface(), nil
}

var textMarshalerType = reflect.TypeOf((*encoding.TextMarshaler)(nil)).Elem()

// isJSONSupportedMapKeyType reports whether kt is a map key type supported by Go's
// encoding/json.Marshal (string, integer, or encoding.TextMarshaler).
func isJSONSupportedMapKeyType(kt reflect.Type) bool {
	switch kt.Kind() {
	case reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return true
	default:
		return kt.Implements(textMarshalerType)
	}
}

// resolveJSONMapKeyName converts a map key to its JSON object member name following
// Go's encoding/json rules (string kind -> direct, encoding.TextMarshaler -> MarshalText, integer -> base 10).
func resolveJSONMapKeyName(k reflect.Value) (string, error) {
	if k.Kind() == reflect.String {
		return k.String(), nil
	}
	if k.CanInterface() {
		if tm, ok := k.Interface().(encoding.TextMarshaler); ok {
			if k.Kind() == reflect.Pointer && k.IsNil() {
				return "", nil
			}
			buf, err := tm.MarshalText()
			if err != nil {
				return "", err
			}
			return string(buf), nil
		}
	}
	switch k.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(k.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(k.Uint(), 10), nil
	}
	return "", ErrInvalidPayload
}

// activeMarshalerTarget returns the exact value (either rv.Addr().Interface() for an
// addressable value with a pointer-receiver marshaler, or rv.Interface() for a direct
// marshaler) that Go's encoding/json.Marshal will invoke, or (nil, false) if none applies.
func activeMarshalerTarget(rv reflect.Value) (any, bool) {
	if !rv.IsValid() || !rv.CanInterface() {
		return nil, false
	}
	if (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface) && rv.IsNil() {
		return nil, false
	}
	if rv.Kind() != reflect.Pointer && rv.CanAddr() && rv.Addr().CanInterface() {
		addr := rv.Addr().Interface()
		if _, ok := addr.(json.Marshaler); ok {
			return addr, true
		}
		if _, ok := addr.(encoding.TextMarshaler); ok {
			return addr, true
		}
	}
	val := rv.Interface()
	if _, ok := val.(json.Marshaler); ok {
		return val, true
	}
	if _, ok := val.(encoding.TextMarshaler); ok {
		return val, true
	}
	return nil, false
}

// valueContainsBinary reports whether rv (given its runtime pointerness and addressability)
// will contain any binary attachment when encoded without a custom marshaler.
func valueContainsBinary(rv reflect.Value, visited map[reflect.Type]bool, depth, maxDepth int) bool {
	if depth > maxDepth {
		return false
	}
	if !rv.IsValid() {
		return false
	}
	if (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface) && rv.IsNil() {
		return false
	}
	if _, ok := activeMarshalerTarget(rv); ok {
		return false
	}
	if rv.Kind() == reflect.Interface {
		return valueContainsBinary(rv.Elem(), visited, depth+1, maxDepth)
	}
	if rv.Kind() == reflect.Pointer {
		return valueContainsBinary(rv.Elem(), visited, depth+1, maxDepth)
	}
	t := rv.Type()
	if t == reflect.TypeOf(Binary(nil)) || (t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8) {
		return !rv.IsNil()
	}
	if t.Kind() == reflect.Array && t.Elem().Kind() == reflect.Uint8 {
		return rv.Len() > 0
	}
	if t.Kind() == reflect.Struct {
		if visited[t] {
			return false
		}
		visited[t] = true
		defer delete(visited, t)
		for i := 0; i < rv.NumField(); i++ {
			sf := t.Field(i)
			if sf.Tag.Get("json") == "-" {
				continue
			}
			// Embedded anonymous structs are flattened even if unexported.
			if sf.Anonymous && sf.Tag.Get("json") == "" {
				fv := rv.Field(i)
				if fv.Kind() == reflect.Pointer {
					if fv.IsNil() {
						continue
					}
					fv = fv.Elem()
				}
				if fv.Kind() == reflect.Struct {
					if valueContainsBinary(fv, visited, depth+1, maxDepth) {
						return true
					}
					continue
				}
			}
			if sf.PkgPath != "" {
				continue
			}
			if valueContainsBinary(rv.Field(i), visited, depth+1, maxDepth) {
				return true
			}
		}
		return false
	}
	if !rv.CanInterface() {
		return false
	}
	if t.Kind() == reflect.Slice || t.Kind() == reflect.Array {
		for i := 0; i < rv.Len(); i++ {
			if valueContainsBinary(rv.Index(i), visited, depth+1, maxDepth) {
				return true
			}
		}
		return false
	}
	if t.Kind() == reflect.Map && isJSONSupportedMapKeyType(t.Key()) {
		iter := rv.MapRange()
		for iter.Next() {
			if valueContainsBinary(iter.Value(), visited, depth+1, maxDepth) {
				return true
			}
		}
		return false
	}
	return false
}

func extractStructFields(rv reflect.Value, out map[string]any, buffers *[][]byte, depth, maxDepth int) error {
	return extractStructFieldsShadowed(rv, out, buffers, depth, maxDepth, nil)
}

func extractStructFieldsShadowed(rv reflect.Value, out map[string]any, buffers *[][]byte, depth, maxDepth int, shadowed map[string]struct{}) error {
	if depth > maxDepth {
		return ErrMaxDepthExceeded
	}
	t := rv.Type()

	// Pre-collect direct (non-embedded) exported JSON field names at this struct level so
	// outer fields shadow conflicting fields in anonymous embedded structs (matching encoding/json).
	localNames := make(map[string]struct{}, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if sf.Anonymous && sf.Tag.Get("json") == "" {
			continue
		}
		if sf.PkgPath != "" || sf.Tag.Get("json") == "-" {
			continue
		}
		nameTag := splitComma(sf.Tag.Get("json"))[0]
		name := nameTag
		if name == "" {
			name = sf.Name
		}
		localNames[name] = struct{}{}
	}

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
				if err := extractStructFieldsShadowed(fval, out, buffers, depth+1, maxDepth, localNames); err != nil {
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
		if shadowed != nil {
			if _, isShadowed := shadowed[name]; isShadowed {
				continue
			}
		}
		if omitEmpty && isEmptyJSONValue(fv) {
			continue
		}
		if stringOpt && supportsJSONStringOption(fv) {
			if (fv.Kind() == reflect.Pointer || fv.Kind() == reflect.Interface) && fv.IsNil() {
				out[name] = nil
				continue
			}
			target := fv
			if mt, ok := activeMarshalerTarget(fv); ok {
				if mv := reflect.ValueOf(mt); mv.IsValid() && mv.CanInterface() {
					target = mv
				}
			}
			raw, err := marshalNoEscape(target.Interface())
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

		ev, err := extractBinaryReflect(fv, buffers, depth+1, maxDepth)
		if err != nil {
			return err
		}
		out[name] = ev
	}
	return nil
}

// supportsJSONStringOption matches Go's encoding/json rule: ",string" applies only to
// strings, floats, integers, booleans, pointers to them, []byte, or custom marshalers.
func supportsJSONStringOption(v reflect.Value) bool {
	if !v.IsValid() {
		return false
	}
	if isCustomJSONOrTextMarshaler(v) || isByteSliceValue(v) {
		return true
	}
	for v.IsValid() && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) {
		if v.IsNil() {
			return true
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Bool,
		reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64:
		return true
	}
	return false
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
	_, ok := activeMarshalerTarget(v)
	return ok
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
				parsed, ok := parseExactNonNegInt(n)
				if !ok {
					return nil, ErrInvalidPacket
				}
				idx = parsed
			case float64:
				if n != float64(int(n)) || int(n) < 0 {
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

// parseExactNonNegInt parses a json.Number (including forms like "1.0" accepted by
// JavaScript's Number.isInteger) into an exact non-negative int.
func parseExactNonNegInt(n json.Number) (int, bool) {
	if iv, err := n.Int64(); err == nil {
		if iv < 0 {
			return 0, false
		}
		return int(iv), true
	}
	fv, err := n.Float64()
	if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) || fv < 0 || fv != math.Trunc(fv) {
		return 0, false
	}
	if fv > float64(math.MaxInt) {
		return 0, false
	}
	return int(fv), true
}

// BuildConnectErrorPayload marshals a ConnectError into Socket.IO v5 wire JSON.
func BuildConnectErrorPayload(err error) (json.RawMessage, error) {
	var ce *ConnectError
	if errors.As(err, &ce) {
		if ce != nil {
			return json.Marshal(ce)
		}
		return json.Marshal(&ConnectError{Message: "connect error"})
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
