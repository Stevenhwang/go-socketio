package socketio

import (
	"encoding"
	"encoding/json"
	"reflect"
	"strings"
)

// Direct translation of socket.io/packages/socket.io-parser/lib/is-binary.ts.

// Binary explicitly wraps bytes that should always be encoded as a Socket.IO binary attachment
// (distinct from plain JSON fields, mirroring Node.js Buffer / Uint8Array).
type Binary []byte

var (
	binaryType       = reflect.TypeOf(Binary(nil))
	bytesType        = reflect.TypeOf([]byte(nil))
	rawJSONType      = reflect.TypeOf(json.RawMessage(nil))
	jsonMarshalerTyp = reflect.TypeOf((*json.Marshaler)(nil)).Elem()
	textMarshalerTyp = reflect.TypeOf((*encoding.TextMarshaler)(nil)).Elem()
)

const maxEncodeBinaryDepth = 100

// isBinary reports whether value is a binary payload (Buffer / Uint8Array / Binary / []byte).
func isBinary(v any) bool {
	if v == nil {
		return false
	}
	if _, ok := v.(Binary); ok {
		return true
	}
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Slice && !rv.IsNil() && rv.Type().Elem().Kind() == reflect.Uint8 && rv.Type() != rawJSONType
}

// hasBinary reports whether obj contains any binary payload (matching official is-binary.ts:33-62).
func hasBinary(obj any, marshaled bool) bool {
	bin, _ := hasBinaryCheckedWithMarshaled(obj, marshaled)
	return bin
}

func hasBinaryChecked(obj any) (bool, error) {
	return hasBinaryCheckedWithMarshaled(obj, false)
}

func hasBinaryCheckedWithMarshaled(obj any, marshaled bool) (bool, error) {
	if obj == nil {
		return false, nil
	}
	rv := reflect.ValueOf(obj)
	visited := make(map[uintptr]bool)
	return hasBinaryValue(rv, marshaled, visited, 0)
}

func hasBinaryValue(rv reflect.Value, marshaled bool, visited map[uintptr]bool, depth int) (bool, error) {
	if !rv.IsValid() {
		return false, nil
	}
	if depth > maxEncodeBinaryDepth {
		return false, ErrMaxBinaryDepthExceeded
	}
	if rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return false, nil
		}
		return hasBinaryValue(rv.Elem(), marshaled, visited, depth+1)
	}
	if !marshaled && canMarshalToJSON(rv) {
		marshaledVal, ok := marshalValueToAny(rv)
		if !ok {
			return false, nil
		}
		return hasBinaryValue(reflect.ValueOf(marshaledVal), true, visited, depth+1)
	}

	t := rv.Type()
	if t == binaryType {
		if rv.IsNil() {
			return false, nil
		}
		return true, nil
	}
	if rv.Kind() == reflect.Slice && !rv.IsNil() && t.Elem().Kind() == reflect.Uint8 && t != rawJSONType {
		return true, nil
	}

	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return false, nil
		}
		ptr := rv.Pointer()
		if visited[ptr] {
			return false, ErrCyclicValue
		}
		visited[ptr] = true
		bin, err := hasBinaryValue(rv.Elem(), marshaled, visited, depth+1)
		delete(visited, ptr)
		return bin, err
	case reflect.Slice:
		if rv.IsNil() {
			return false, nil
		}
		if rv.Len() > 0 {
			ptr := rv.Pointer()
			if visited[ptr] {
				return false, ErrCyclicValue
			}
			visited[ptr] = true
			defer delete(visited, ptr)
		}
		for i := 0; i < rv.Len(); i++ {
			bin, err := hasBinaryValue(rv.Index(i), marshaled, visited, depth+1)
			if err != nil || bin {
				return bin, err
			}
		}
		return false, nil
	case reflect.Array:
		for i := 0; i < rv.Len(); i++ {
			bin, err := hasBinaryValue(rv.Index(i), marshaled, visited, depth+1)
			if err != nil || bin {
				return bin, err
			}
		}
		return false, nil
	case reflect.Map:
		if rv.IsNil() {
			return false, nil
		}
		ptr := rv.Pointer()
		if visited[ptr] {
			return false, ErrCyclicValue
		}
		visited[ptr] = true
		defer delete(visited, ptr)
		iter := rv.MapRange()
		for iter.Next() {
			bin, err := hasBinaryValue(iter.Value(), marshaled, visited, depth+1)
			if err != nil || bin {
				return bin, err
			}
		}
		return false, nil
	case reflect.Struct:
		return hasBinaryStruct(rv, t, marshaled, visited, depth+1)
	default:
		return false, nil
	}
}

func hasBinaryStruct(rv reflect.Value, t reflect.Type, marshaled bool, visited map[uintptr]bool, depth int) (bool, error) {
	if depth > maxEncodeBinaryDepth {
		return false, ErrMaxBinaryDepthExceeded
	}
	// Pass 1: direct non-anonymous exported fields.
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
		omitempty := hasJSONOmitemptyTag(tag)
		fv := rv.Field(i)
		if !fv.CanInterface() {
			continue
		}
		if omitempty && isEmptyJSONValue(fv) {
			continue
		}
		bin, err := hasBinaryValue(fv, marshaled, visited, depth+1)
		if err != nil || bin {
			return bin, err
		}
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
		name := strings.Split(tag, ",")[0]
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
					return false, ErrCyclicValue
				}
				visited[ptr] = true
				ft = fval.Type().Elem()
				fval = fval.Elem()
				if ft.Kind() == reflect.Struct {
					bin, err := hasBinaryStruct(fval, ft, marshaled, visited, depth+1)
					delete(visited, ptr)
					if err != nil || bin {
						return bin, err
					}
					continue
				}
				delete(visited, ptr)
				if !sf.IsExported() || !fv.CanInterface() {
					continue
				}
			} else if ft.Kind() == reflect.Struct {
				bin, err := hasBinaryStruct(fval, ft, marshaled, visited, depth+1)
				if err != nil || bin {
					return bin, err
				}
				continue
			}
		}
		if !sf.IsExported() || !fv.CanInterface() {
			continue
		}
		omitempty := hasJSONOmitemptyTag(tag)
		if omitempty && isEmptyJSONValue(fv) {
			continue
		}
		bin, err := hasBinaryValue(fv, marshaled, visited, depth+1)
		if err != nil || bin {
			return bin, err
		}
	}
	return false, nil
}

func hasJSONOmitemptyTag(tag string) bool {
	if tag == "" {
		return false
	}
	parts := strings.Split(tag, ",")
	for _, opt := range parts[1:] {
		if opt == "omitempty" {
			return true
		}
	}
	return false
}

func canMarshalToJSON(rv reflect.Value) bool {
	if !rv.IsValid() {
		return false
	}
	t := rv.Type()
	if t == binaryType || (rv.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8 && t != rawJSONType) {
		return false
	}
	if rv.Kind() == reflect.Pointer && rv.IsNil() {
		return false
	}
	if t.Implements(jsonMarshalerTyp) || t.Implements(textMarshalerTyp) {
		return true
	}
	if rv.CanAddr() {
		pt := reflect.PointerTo(t)
		if pt.Implements(jsonMarshalerTyp) || pt.Implements(textMarshalerTyp) {
			return true
		}
	}
	return false
}

func marshalValueToAny(rv reflect.Value) (any, bool) {
	var target any
	if rv.CanAddr() {
		target = rv.Addr().Interface()
	} else if rv.Kind() == reflect.Pointer {
		target = rv.Interface()
	} else {
		// Copy into addressable value for pointer-receiver json.Marshaler / TextMarshaler.
		cp := reflect.New(rv.Type())
		cp.Elem().Set(rv)
		target = cp.Interface()
	}
	raw, err := json.Marshal(target)
	if err != nil {
		return nil, false
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, false
	}
	return out, true
}
