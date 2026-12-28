package socketio

import (
	"context"
	"fmt"
)

// EmitWithAckAs emits event to s and decodes the first ACK argument as T.
// If the peer acknowledges with no arguments (nil), it returns the zero value of T and nil error.
// If the acknowledged value is non-nil and does not match T, it returns a type mismatch error.
func EmitWithAckAs[T any](ctx context.Context, s *Socket, event string, args ...any) (T, error) {
	var zero T
	if s == nil {
		return zero, fmt.Errorf("socketio: nil socket")
	}
	raw, err := s.EmitWithAck(ctx, event, args...)
	if err != nil {
		return zero, err
	}
	if raw == nil {
		return zero, nil
	}
	v, ok := raw.(T)
	if !ok {
		return zero, fmt.Errorf("socketio: ack value of type %T cannot be asserted as %T", raw, zero)
	}
	return v, nil
}

// EmitWithAckArgsAs emits event to s and decodes all ACK arguments as []T.
// A nil ACK element decodes to the zero value of T.
func EmitWithAckArgsAs[T any](ctx context.Context, s *Socket, event string, args ...any) ([]T, error) {
	if s == nil {
		return nil, fmt.Errorf("socketio: nil socket")
	}
	rawArgs, err := s.EmitWithAckArgs(ctx, event, args...)
	if err != nil {
		return nil, err
	}
	out := make([]T, len(rawArgs))
	for i, item := range rawArgs {
		if item == nil {
			continue
		}
		v, ok := item.(T)
		if !ok {
			var zero T
			return nil, fmt.Errorf("socketio: ack arg[%d] of type %T cannot be asserted as %T", i, item, zero)
		}
		out[i] = v
	}
	return out, nil
}

// SocketDataAs extracts the user data attached to s and asserts it as type T.
// Returns (zero, false) if s is nil, no data has been set, or the attached value is not of type T.
func SocketDataAs[T any](s *Socket) (T, bool) {
	var zero T
	if s == nil {
		return zero, false
	}
	v, ok := s.Data().(T)
	if !ok {
		return zero, false
	}
	return v, true
}

// RemoteSocketDataAs extracts the user data attached to rs and asserts it as type T.
// Returns (zero, false) if rs is nil, no data has been set, or the attached value is not of type T.
func RemoteSocketDataAs[T any](rs *RemoteSocket) (T, bool) {
	var zero T
	if rs == nil {
		return zero, false
	}
	v, ok := rs.Data.(T)
	if !ok {
		return zero, false
	}
	return v, true
}
