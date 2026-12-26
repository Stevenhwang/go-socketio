package socketio

import (
	"bytes"
	"encoding/json"
	"math"
	"strconv"
	"strings"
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
		num, ok := parseJSONEventNumber(first)
		if !ok {
			return "", nil, false
		}
		// Match official Socket.IO event dispatch (socket.io-component-emitter: '$' + event),
		// where JS coerces numbers via ECMAScript Number::toString (radix 10).
		name = formatJSNumber(num)
	}
	if len(elems) > 1 {
		args = elems[1:]
	}
	return name, args, true
}

// parseJSONEventNumber validates that raw is a genuine JSON number literal (rejecting null,
// booleans, strings, arrays, and objects) and returns its IEEE-754 float64 value.
func parseJSONEventNumber(raw []byte) (float64, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0, false
	}
	c := trimmed[0]
	if c != '-' && (c < '0' || c > '9') {
		return 0, false
	}
	var num float64
	if err := json.Unmarshal(trimmed, &num); err != nil {
		return 0, false
	}
	if math.IsNaN(num) || math.IsInf(num, 0) {
		return 0, false
	}
	return num, true
}

// formatJSNumber formats a finite float64 identically to ECMAScript Number::toString(10).
func formatJSNumber(f float64) string {
	if f == 0 {
		// Covers both +0 and -0.
		return "0"
	}
	if f < 0 {
		return "-" + formatJSNumber(-f)
	}

	// FormatFloat(..., 'e', -1, 64) yields the shortest round-trip scientific form "d[.ddd]e±dd".
	sci := strconv.FormatFloat(f, 'e', -1, 64)
	eIdx := strings.IndexByte(sci, 'e')
	mantissa := sci[:eIdx]
	exp, err := strconv.Atoi(sci[eIdx+1:])
	if err != nil {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}

	var digits string
	if dotIdx := strings.IndexByte(mantissa, '.'); dotIdx >= 0 {
		digits = mantissa[:dotIdx] + mantissa[dotIdx+1:]
	} else {
		digits = mantissa
	}

	// Strip any trailing zeros from mantissa digits (e.g. "1.0" -> "1").
	digits = strings.TrimRight(digits, "0")
	if digits == "" {
		return "0"
	}

	// ECMAScript Number::toString(x, 10): value = 0.<digits> * 10^n, where n = exp + 1.
	n := exp + 1
	k := len(digits)
	switch {
	case k <= n && n <= 21:
		return digits + strings.Repeat("0", n-k)
	case 0 < n && n <= 21:
		return digits[:n] + "." + digits[n:]
	case -6 < n && n <= 0:
		return "0." + strings.Repeat("0", -n) + digits
	default:
		outExp := n - 1
		if outExp >= 0 {
			if k == 1 {
				return digits + "e+" + strconv.Itoa(outExp)
			}
			return digits[:1] + "." + digits[1:] + "e+" + strconv.Itoa(outExp)
		}
		if k == 1 {
			return digits + "e" + strconv.Itoa(outExp)
		}
		return digits[:1] + "." + digits[1:] + "e" + strconv.Itoa(outExp)
	}
}

func extractAckArgs(data json.RawMessage) ([]json.RawMessage, bool) {
	var elems []json.RawMessage
	if err := json.Unmarshal(data, &elems); err != nil || elems == nil {
		return nil, false
	}
	return elems, true
}
