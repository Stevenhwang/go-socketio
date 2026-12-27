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

// isBinary reports whether value is a binary payload (Buffer / Uint8Array / Binary / []byte).
func isBinary(v any) bool {
	if v == nil {
		return false
	}
	if _, ok := v.(Binary); ok {
		return true
	}
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 && rv.Type() != rawJSONType
}

// hasBinary reports whether obj contains any binary payload (matching official is-binary.ts:33-62).
func hasBinary(obj any, marshaled bool) bool {
	if obj == nil {
		return false
	}
	rv := reflect.ValueOf(obj)
	return hasBinaryValue(rv, marshaled)
}

func hasBinaryValue(rv reflect.Value, marshaled bool) bool {
	if !rv.IsValid() {
		return false
	}
	if rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return false
		}
		return hasBinaryValue(rv.Elem(), marshaled)
	}
	if !marshaled && canMarshalToJSON(rv) {
		marshaledVal, ok := marshalValueToAny(rv)
		if !ok {
			return false
		}
		return hasBinaryValue(reflect.ValueOf(marshaledVal), true)
	}

	t := rv.Type()
	if t == binaryType || (rv.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8 && t != rawJSONType) {
		return true
	}

	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return false
		}
		return hasBinaryValue(rv.Elem(), marshaled)
	case reflect.Slice, reflect.Array:
		for i := 0; i < rv.Len(); i++ {
			if hasBinaryValue(rv.Index(i), marshaled) {
				return true
			}
		}
		return false
	case reflect.Map:
		if rv.IsNil() {
			return false
		}
		iter := rv.MapRange()
		for iter.Next() {
			if hasBinaryValue(iter.Value(), marshaled) {
				return true
			}
		}
		return false
	case reflect.Struct:
		return hasBinaryStruct(rv, t, marshaled)
	default:
		return false
	}
}

func hasBinaryStruct(rv reflect.Value, t reflect.Type, marshaled bool) bool {
	for i := 0; i < rv.NumField(); i++ {
		sf := t.Field(i)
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
		if sf.Anonymous && name == "" {
			ft := sf.Type
			fval := fv
			if fval.Kind() == reflect.Pointer {
				if fval.IsNil() {
					continue
				}
				fval = fval.Elem()
				ft = fval.Type()
			}
			if ft.Kind() == reflect.Struct {
				if hasBinaryStruct(fval, ft, marshaled) {
					return true
				}
				continue
			}
		}
		if !sf.IsExported() {
			continue
		}
		if omitempty && isEmptyJSONValue(fv) {
			continue
		}
		if hasBinaryValue(fv, marshaled) {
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
