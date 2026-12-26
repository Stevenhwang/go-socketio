package socketio

import (
	"bytes"
	"encoding/json"
	"sync"
	"sync/atomic"
)

type eventAckState struct {
	mu     sync.Mutex
	called atomic.Bool
	fn     func(args ...any) error
}

// Event represents a decoded incoming Socket.IO v5 event packet.
type Event struct {
	Name     string
	Args     []json.RawMessage
	Binaries [][]byte
	HasAck   bool // true even when AckID == 0
	AckID    int

	ackState *eventAckState
	maxDepth int
}

// Ack sends a one-shot acknowledgement response echoing AckID back to the peer.
// Calling Ack more than once is a safe no-op. Returns ErrNoAckExpected if the
// incoming event did not request an acknowledgement.
func (e *Event) Ack(args ...any) error {
	if !e.HasAck {
		return ErrNoAckExpected
	}
	if e.ackState == nil {
		e.ackState = &eventAckState{}
	}
	st := e.ackState
	st.mu.Lock()
	fn := st.fn
	st.mu.Unlock()
	if fn == nil {
		return ErrNoAckExpected
	}
	if !st.called.CompareAndSwap(false, true) {
		return nil
	}
	if err := fn(args...); err != nil {
		st.called.Store(false)
		return err
	}
	return nil
}

// Decode unmarshals positional JSON arguments into dst elements.
// When binary attachments are present, binary placeholders are substituted before unmarshaling.
// Extra event arguments beyond len(dst) are ignored.
func (e *Event) Decode(dst ...any) error {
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
// Non-binary events (len(Binaries) == 0) are decoded directly without placeholder substitution.
func (e *Event) ReconstructedArgs() ([]any, error) {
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

// Binary returns a copy of the binary attachment at index, or an error if out of range.
func (e *Event) Binary(index int) ([]byte, error) {
	if index < 0 || index >= len(e.Binaries) {
		return nil, ErrInvalidPacket
	}
	cp := make([]byte, len(e.Binaries[index]))
	copy(cp, e.Binaries[index])
	return cp, nil
}

// AckResult holds the arguments received in a Socket.IO ACK / BINARY_ACK packet.
type AckResult struct {
	Args     []json.RawMessage
	Binaries [][]byte
	maxDepth int
}

// Decode unmarshals positional ACK arguments into dst elements.
// When binary attachments are present, binary placeholders are substituted before unmarshaling.
func (a AckResult) Decode(dst ...any) error {
	for i, target := range dst {
		if i >= len(a.Args) {
			break
		}
		if target == nil {
			continue
		}
		if len(a.Binaries) > 0 {
			val, err := reconstructValue(a.Args[i], a.Binaries, 0, a.maxDepth)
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
		if err := json.Unmarshal(a.Args[i], target); err != nil {
			return err
		}
	}
	return nil
}

// ReconstructedArgs decodes all ACK arguments and substitutes any binary
// placeholders with their corresponding []byte buffers in Binaries.
func (a AckResult) ReconstructedArgs() ([]any, error) {
	maxDepth := a.maxDepth
	if maxDepth <= 0 {
		maxDepth = DefaultMaxBinaryDepth
	}
	out := make([]any, len(a.Args))
	for i, raw := range a.Args {
		val, err := reconstructValue(raw, a.Binaries, 0, maxDepth)
		if err != nil {
			return nil, err
		}
		out[i] = val
	}
	return out, nil
}

// Binary returns a copy of the binary attachment at index, or an error if out of range.
func (a AckResult) Binary(index int) ([]byte, error) {
	if index < 0 || index >= len(a.Binaries) {
		return nil, ErrInvalidPacket
	}
	cp := make([]byte, len(a.Binaries[index]))
	copy(cp, a.Binaries[index])
	return cp, nil
}

// extractEventName splits a validated EVENT/BINARY_EVENT JSON array into the event name
// (string or numeric string) and the remaining argument slices.
func extractEventName(data json.RawMessage) (name string, args []json.RawMessage, ok bool) {
	var elems []json.RawMessage
	if err := json.Unmarshal(data, &elems); err != nil || len(elems) == 0 {
		return "", nil, false
	}
	first := bytes.TrimSpace(elems[0])
	if len(first) == 0 {
		return "", nil, false
	}
	if first[0] == '"' {
		if err := json.Unmarshal(first, &name); err != nil {
			return "", nil, false
		}
	} else {
		name = string(first)
	}
	if len(elems) > 1 {
		args = elems[1:]
	}
	return name, args, true
}

func extractAckArgs(data json.RawMessage) ([]json.RawMessage, bool) {
	var elems []json.RawMessage
	if err := json.Unmarshal(data, &elems); err != nil || elems == nil {
		return nil, false
	}
	return elems, true
}
