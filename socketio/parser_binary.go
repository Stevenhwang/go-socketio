package socketio

import (
	"encoding"
	"fmt"
	"reflect"
	"strconv"
	"strings"
)

// Direct translation of socket.io/packages/socket.io-parser/lib/binary.ts.

type deconstructedPacket struct {
	packet  Packet
	buffers [][]byte
}

// deconstructPacket replaces every binary payload in packet with {"_placeholder":true,"num":i}
// and collects the raw byte slices (matching official binary.ts:12-51).
func deconstructPacket(packet Packet) (deconstructedPacket, error) {
	var buffers [][]byte
	pack := packet
	visited := make(map[uintptr]bool)
	data, err := deconstructValue(packet.Data, &buffers, false, visited, 0)
	if err != nil {
		return deconstructedPacket{}, err
	}
	pack.Data = data
	pack.Attachments = len(buffers)
	return deconstructedPacket{packet: pack, buffers: buffers}, nil
}

func deconstructValue(data any, buffers *[][]byte, marshaled bool, visited map[uintptr]bool, depth int) (any, error) {
	if data == nil {
		return nil, nil
	}
	if depth > maxEncodeBinaryDepth {
		return nil, ErrMaxBinaryDepthExceeded
	}
	if b, ok := extractBinaryBytes(reflect.ValueOf(data)); ok {
		cp := make([]byte, len(b))
		copy(cp, b)
		idx := len(*buffers)
		*buffers = append(*buffers, cp)
		return map[string]any{
			"_placeholder": true,
			"num":          idx,
		}, nil
	}
	rv := reflect.ValueOf(data)
	return deconstructReflect(rv, buffers, marshaled, visited, depth)
}

func deconstructReflect(rv reflect.Value, buffers *[][]byte, marshaled bool, visited map[uintptr]bool, depth int) (any, error) {
	if !rv.IsValid() {
		return nil, nil
	}
	if depth > maxEncodeBinaryDepth {
		return nil, ErrMaxBinaryDepthExceeded
	}
	if rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return nil, nil
		}
		return deconstructReflect(rv.Elem(), buffers, marshaled, visited, depth+1)
	}
	if !marshaled && canMarshalToJSON(rv) {
		if m, ok := marshalValueToAny(rv); ok {
			return deconstructValue(m, buffers, true, visited, depth+1)
		}
	}
	if b, ok := extractBinaryBytes(rv); ok {
		cp := make([]byte, len(b))
		copy(cp, b)
		idx := len(*buffers)
		*buffers = append(*buffers, cp)
		return map[string]any{
			"_placeholder": true,
			"num":          idx,
		}, nil
	}

	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return nil, nil
		}
		ptr := rv.Pointer()
		if visited[ptr] {
			return nil, ErrCyclicValue
		}
		visited[ptr] = true
		val, err := deconstructReflect(rv.Elem(), buffers, marshaled, visited, depth+1)
		delete(visited, ptr)
		return val, err
	case reflect.Slice:
		if rv.IsNil() {
			return nil, nil
		}
		if rv.Len() > 0 {
			ptr := rv.Pointer()
			if visited[ptr] {
				return nil, ErrCyclicValue
			}
			visited[ptr] = true
			defer delete(visited, ptr)
		}
		n := rv.Len()
		out := make([]any, n)
		for i := range n {
			elem, err := deconstructReflect(rv.Index(i), buffers, marshaled, visited, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = elem
		}
		return out, nil
	case reflect.Array:
		n := rv.Len()
		out := make([]any, n)
		for i := range n {
			elem, err := deconstructReflect(rv.Index(i), buffers, marshaled, visited, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = elem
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
			key := mapKeyToString(iter.Key())
			val, err := deconstructReflect(iter.Value(), buffers, marshaled, visited, depth+1)
			if err != nil {
				return nil, err
			}
			out[key] = val
		}
		return out, nil
	case reflect.Struct:
		t := rv.Type()
		out := make(map[string]any)
		if err := collectStructFields(rv, t, out, buffers, marshaled, visited, depth+1); err != nil {
			return nil, err
		}
		return out, nil
	default:
		if !rv.CanInterface() {
			return nil, nil
		}
		return rv.Interface(), nil
	}
}

func collectStructFields(rv reflect.Value, t reflect.Type, out map[string]any, buffers *[][]byte, marshaled bool, visited map[uintptr]bool, depth int) error {
	if depth > maxEncodeBinaryDepth {
		return ErrMaxBinaryDepthExceeded
	}
	// Pass 1: direct non-anonymous exported fields (so outer fields always shadow embedded fields).
	for i := 0; i < rv.NumField(); i++ {
		sf := t.Field(i)
		if sf.Anonymous {
			continue
		}
		tag := sf.Tag.Get("json")
		if tag == "-" {
			continue
		}
		if !sf.IsExported() {
			continue
		}
		parts := strings.Split(tag, ",")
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
		if !fv.CanInterface() {
			continue
		}
		if omitempty && isEmptyJSONValue(fv) {
			continue
		}
		if name == "" {
			name = sf.Name
		}
		if name == "" {
			continue
		}
		val, err := deconstructReflect(fv, buffers, marshaled, visited, depth+1)
		if err != nil {
			return err
		}
		if _, exists := out[name]; exists {
			continue
		}
		if stringOpt && val != nil {
			if s, ok := formatJSONStringOption(val); ok {
				val = s
			}
		}
		out[name] = val
	}
	// Pass 2: anonymous embedded structs (including unexported embedded structs, matching encoding/json).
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
					err := collectStructFields(fval, ft, out, buffers, marshaled, visited, depth+1)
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
				if err := collectStructFields(fval, ft, out, buffers, marshaled, visited, depth+1); err != nil {
					return err
				}
				continue
			}
		}
		if !sf.IsExported() || !fv.CanInterface() {
			continue
		}
		if omitempty && isEmptyJSONValue(fv) {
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
		val, err := deconstructReflect(fv, buffers, marshaled, visited, depth+1)
		if err != nil {
			return err
		}
		if stringOpt && val != nil {
			if s, ok := formatJSONStringOption(val); ok {
				val = s
			}
		}
		out[name] = val
	}
	return nil
}

func formatJSONStringOption(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case bool:
		return strconv.FormatBool(x), true
	case int:
		return strconv.Itoa(x), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case uint:
		return strconv.FormatUint(uint64(x), 10), true
	case uint64:
		return strconv.FormatUint(x, 10), true
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), true
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32), true
	default:
		return "", false
	}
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

func mapKeyToString(k reflect.Value) string {
	if tm, ok := reflect.TypeAssert[encoding.TextMarshaler](k); ok {
		if b, err := tm.MarshalText(); err == nil {
			return string(b)
		}
	}
	switch k.Kind() {
	case reflect.String:
		return k.String()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(k.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(k.Uint(), 10)
	default:
		return fmt.Sprint(k.Interface())
	}
}

func extractBinaryBytes(rv reflect.Value) ([]byte, bool) {
	if !rv.IsValid() {
		return nil, false
	}
	if rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return nil, false
		}
		return extractBinaryBytes(rv.Elem())
	}
	t := rv.Type()
	if t == binaryType {
		b := rv.Bytes()
		cp := make([]byte, len(b))
		copy(cp, b)
		return cp, true
	}
	if rv.Kind() == reflect.Slice && !rv.IsNil() && t.Elem().Kind() == reflect.Uint8 && t != rawJSONType {
		b := rv.Bytes()
		cp := make([]byte, len(b))
		copy(cp, b)
		return cp, true
	}
	if rv.Kind() == reflect.Array && t.Elem().Kind() == reflect.Uint8 && t != rawJSONType {
		b := make([]byte, rv.Len())
		for i := range rv.Len() {
			b[i] = byte(rv.Index(i).Uint())
		}
		return b, true
	}
	return nil, false
}

// reconstructPacket replaces every {"_placeholder":true,"num":i} with buffers[i]
// respecting maxDepth (matching official binary.ts:63-106).
func reconstructPacket(packet *Packet, buffers [][]byte, maxDepth int) error {
	rebuilt, err := reconstructValue(packet.Data, buffers, 0, maxDepth)
	if err != nil {
		return err
	}
	packet.Data = rebuilt
	packet.Attachments = 0
	return nil
}

func reconstructValue(data any, buffers [][]byte, depth int, maxDepth int) (any, error) {
	if data == nil {
		return nil, nil
	}
	if depth > maxDepth {
		return nil, fmt.Errorf("maximum nesting depth exceeded")
	}

	switch v := data.(type) {
	case []any:
		for i := range v {
			elem, err := reconstructValue(v[i], buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			v[i] = elem
		}
		return v, nil

	case map[string]any:
		if isPlaceholder, ok := v["_placeholder"].(bool); ok && isPlaceholder {
			idx, ok := parseInteger(v["num"])
			if !ok || idx < 0 || idx >= len(buffers) {
				return nil, fmt.Errorf("illegal attachments")
			}
			cp := make([]byte, len(buffers[idx]))
			copy(cp, buffers[idx])
			return cp, nil
		}
		for k, val := range v {
			elem, err := reconstructValue(val, buffers, depth+1, maxDepth)
			if err != nil {
				return nil, err
			}
			v[k] = elem
		}
		return v, nil
	}

	return data, nil
}

func parseInteger(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		i := int(n)
		if float64(i) == n {
			return i, true
		}
		return 0, false
	default:
		return 0, false
	}
}
