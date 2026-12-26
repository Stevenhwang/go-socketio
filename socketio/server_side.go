package socketio

import (
	"context"
	"encoding/json"
	"sync/atomic"
)

// ServerSideEvent represents a server-to-server event received via ServerSideEmit.
type ServerSideEvent struct {
	Name      string
	Args      []json.RawMessage
	Binaries  [][]byte
	SourceUID string
	HasAck    bool

	ackCalled *atomic.Bool
	ackFn     func(args ...any) error
	maxDepth  int
}

// Ack sends a one-shot acknowledgement response back to the emitting cluster node.
// Calling Ack more than once is a safe no-op. Returns ErrNoAckExpected if the
// event did not expect an acknowledgement.
func (e *ServerSideEvent) Ack(args ...any) error {
	if !e.HasAck || e.ackFn == nil {
		return ErrNoAckExpected
	}
	if e.ackCalled == nil {
		var b atomic.Bool
		e.ackCalled = &b
	}
	if !e.ackCalled.CompareAndSwap(false, true) {
		return nil
	}
	if err := e.ackFn(args...); err != nil {
		e.ackCalled.Store(false)
		return err
	}
	return nil
}

// Decode unmarshals positional arguments into dst elements, substituting any binary attachments.
func (e *ServerSideEvent) Decode(dst ...any) error {
	for i, target := range dst {
		if i >= len(e.Args) {
			break
		}
		if target == nil {
			continue
		}
		if len(e.Binaries) > 0 {
			val, err := reconstructValue(e.Args[i], e.Binaries, 0, e.maxDepth)
			if err != nil {
				return err
			}
			raw, err := json.Marshal(val)
			if err != nil {
				return err
			}
			if err := json.Unmarshal(raw, target); err != nil {
				return err
			}
			continue
		}
		if err := json.Unmarshal(e.Args[i], target); err != nil {
			return err
		}
	}
	return nil
}

// ReconstructedArgs decodes all event arguments and substitutes any binary
// placeholders with their corresponding []byte buffers in Binaries.
func (e *ServerSideEvent) ReconstructedArgs() ([]any, error) {
	maxDepth := e.maxDepth
	if maxDepth <= 0 {
		maxDepth = DefaultMaxBinaryDepth
	}
	out := make([]any, len(e.Args))
	for i, raw := range e.Args {
		val, err := reconstructValue(raw, e.Binaries, 0, maxDepth)
		if err != nil {
			return nil, err
		}
		out[i] = val
	}
	return out, nil
}

type serverSideListener struct {
	fn   func(ServerSideEvent)
	once bool
}

func encodeServerSideArgs(event string, args []any, cfg ParserConfig) ([]json.RawMessage, [][]byte, error) {
	enc, err := EncodeEventPacket("/", false, 0, event, args, cfg)
	if err != nil {
		return nil, nil, err
	}
	pkt, err := DecodePacket(enc.Header, cfg)
	if err != nil {
		return nil, nil, err
	}
	_, rawArgs, ok := extractEventName(pkt.Data)
	if !ok {
		return nil, nil, ErrInvalidPayload
	}
	bins := make([][]byte, len(enc.Binaries))
	for i, b := range enc.Binaries {
		cp := make([]byte, len(b))
		copy(cp, b)
		bins[i] = cp
	}
	return rawArgs, bins, nil
}

func decodeServerSideAck(res AckResult, dst ...any) error {
	return res.Decode(dst...)
}

func emitServerSideEmit(a Adapter, event string, args []any) error {
	if IsReservedServerSideEvent(event) {
		return ErrReservedEvent
	}
	se, ok := a.(ServerSideEmitter)
	if !ok {
		return ErrUnsupported
	}
	return se.ServerSideEmit(event, args)
}

func emitServerSideEmitWithAck(ctx context.Context, a Adapter, event string, args []any) ([]AckResult, error) {
	if IsReservedServerSideEvent(event) {
		return nil, ErrReservedEvent
	}
	se, ok := a.(ServerSideEmitter)
	if !ok {
		return nil, ErrUnsupported
	}
	return se.ServerSideEmitWithAck(ctx, event, args)
}
