package socketio

import (
	"context"
	"fmt"
)

// RemoteEmitWithAckAs emits event to rs and decodes the first ACK argument as T.
func RemoteEmitWithAckAs[T any](ctx context.Context, rs *RemoteSocket, event string, args ...any) (T, error) {
	var zero T
	if rs == nil {
		return zero, fmt.Errorf("socketio: nil remote socket")
	}
	raw, err := rs.EmitWithAck(ctx, event, args...)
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

// RemoteEmitWithAckArgsAs emits event to rs and decodes all ACK arguments as []T.
func RemoteEmitWithAckArgsAs[T any](ctx context.Context, rs *RemoteSocket, event string, args ...any) ([]T, error) {
	if rs == nil {
		return nil, fmt.Errorf("socketio: nil remote socket")
	}
	rawArgs, err := rs.EmitWithAckArgs(ctx, event, args...)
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

// BroadcastEmitWithAckAs emits event via op and decodes each acknowledgement argument as T.
func BroadcastEmitWithAckAs[T any](ctx context.Context, op *BroadcastOperator, event string, args ...any) ([]T, error) {
	if op == nil {
		return nil, fmt.Errorf("socketio: nil broadcast operator")
	}
	rawArgs, err := op.EmitWithAck(ctx, event, args...)
	if err != nil {
		out := make([]T, 0, len(rawArgs))
		for _, item := range rawArgs {
			if item == nil {
				var zero T
				out = append(out, zero)
				continue
			}
			v, ok := item.(T)
			if !ok {
				var zero T
				return nil, fmt.Errorf("socketio: broadcast ack value of type %T cannot be asserted as %T", item, zero)
			}
			out = append(out, v)
		}
		return out, err
	}
	out := make([]T, len(rawArgs))
	for i, item := range rawArgs {
		if item == nil {
			continue
		}
		v, ok := item.(T)
		if !ok {
			var zero T
			return nil, fmt.Errorf("socketio: broadcast ack[%d] of type %T cannot be asserted as %T", i, item, zero)
		}
		out[i] = v
	}
	return out, nil
}

// ServerEmitWithAckAs emits event to all clients on s's root namespace and decodes each acknowledgement as T.
func ServerEmitWithAckAs[T any](ctx context.Context, s *Server, event string, args ...any) ([]T, error) {
	if s == nil {
		return nil, fmt.Errorf("socketio: nil server")
	}
	return BroadcastEmitWithAckAs[T](ctx, newBroadcastOperator(s.sockets.getAdapter(), nil, nil, BroadcastFlags{}, false), event, args...)
}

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
