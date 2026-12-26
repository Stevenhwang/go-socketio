package socketio

import (
	"context"
	"errors"
	"sync"
	"time"
)

// BroadcastOperator builds immutable room-targeted broadcast operations.
type BroadcastOperator struct {
	nsp           *Namespace
	rooms         []string
	except        []string
	flags         BroadcastFlags
	timeout       time.Duration
	hasTimeout    bool
	sessionOffset string
}

func newBroadcastOperator(nsp *Namespace, opts BroadcastOptions) *BroadcastOperator {
	return &BroadcastOperator{
		nsp:    nsp,
		rooms:  append([]string(nil), opts.Rooms...),
		except: append([]string(nil), opts.Except...),
		flags:  opts.Flags,
	}
}

func (op *BroadcastOperator) clone() *BroadcastOperator {
	var comp *bool
	if op.flags.Compress != nil {
		v := *op.flags.Compress
		comp = &v
	}
	return &BroadcastOperator{
		nsp:    op.nsp,
		rooms:  append([]string(nil), op.rooms...),
		except: append([]string(nil), op.except...),
		flags: BroadcastFlags{
			Volatile:   op.flags.Volatile,
			Compress:   comp,
			Local:      op.flags.Local,
			Timeout:    op.flags.Timeout,
			TimeoutSet: op.flags.TimeoutSet,
		},
		timeout:       op.timeout,
		hasTimeout:    op.hasTimeout,
		sessionOffset: op.sessionOffset,
	}
}

func (op *BroadcastOperator) opts() BroadcastOptions {
	return BroadcastOptions{
		Rooms:                 append([]string(nil), op.rooms...),
		Except:                append([]string(nil), op.except...),
		Flags:                 op.flags,
		SessionOffset:         op.sessionOffset,
		SessionOffsetAppended: op.sessionOffset != "",
	}
}

// To targets one or more rooms.
func (op *BroadcastOperator) To(rooms ...string) *BroadcastOperator {
	cp := op.clone()
	cp.rooms = append(cp.rooms, rooms...)
	return cp
}

// In is an alias for To.
func (op *BroadcastOperator) In(rooms ...string) *BroadcastOperator {
	return op.To(rooms...)
}

// Except excludes sockets in the given rooms (or by socket ID).
func (op *BroadcastOperator) Except(rooms ...string) *BroadcastOperator {
	cp := op.clone()
	cp.except = append(cp.except, rooms...)
	return cp
}

// Local restricts delivery to sockets connected to the current server instance.
func (op *BroadcastOperator) Local() *BroadcastOperator {
	cp := op.clone()
	cp.flags.Local = true
	return cp
}

// Volatile drops the packet without buffering if a target transport is not writable.
func (op *BroadcastOperator) Volatile() *BroadcastOperator {
	cp := op.clone()
	cp.flags.Volatile = true
	return cp
}

// Compress configures per-message HTTP long-polling compression for emitted packets.
// On WebSocket connections using github.com/coder/websocket, compression is controlled
// per connection by Engine.Config.PerMessageDeflate rather than per frame.
func (op *BroadcastOperator) Compress(compress bool) *BroadcastOperator {
	cp := op.clone()
	v := compress
	cp.flags.Compress = &v
	return cp
}

// Timeout sets an acknowledgement timeout duration for EmitWithAck and FetchSockets.
// Passing 0 configures an immediate timeout.
func (op *BroadcastOperator) Timeout(d time.Duration) *BroadcastOperator {
	cp := op.clone()
	cp.timeout = d
	cp.hasTimeout = true
	cp.flags.Timeout = d
	cp.flags.TimeoutSet = true
	return cp
}

// Emit sends an event packet to all matching sockets.
// When Connection State Recovery is enabled and the broadcast is not volatile,
// a recovery offset is appended to the event data array and recorded by the adapter.
func (op *BroadcastOperator) Emit(event string, args ...any) error {
	adapter := op.nsp.getAdapter()
	if op.nsp.server.rc.recoveryEnabled && !op.flags.Volatile {
		offset := op.nsp.server.nextOffset()
		withOffset := make([]any, len(args)+1)
		copy(withOffset, args)
		withOffset[len(args)] = offset
		enc, err := EncodeEventPacket(op.nsp.Name(), false, 0, event, withOffset, op.nsp.server.rc.parserCfg)
		if err != nil {
			return err
		}
		opts := op.opts()
		opts.SessionOffset = offset
		opts.SessionOffsetAppended = true
		// Match official SessionAwareAdapter (in-memory-adapter.ts:461-498): Local().Emit()
		// does not broadcast across nodes, but still records its offset in the shared SessionStore
		// so reconnects to any node can recover using the received offset.
		if store, ok := adapter.(SessionStore); ok {
			_ = store.RecordPacket(offset, enc, opts)
		} else if mem := op.nsp.localMemoryAdapter(); mem != nil {
			_ = mem.RecordPacket(offset, enc, opts)
		}
		return adapter.Broadcast(enc, opts)
	}
	enc, err := EncodeEventPacket(op.nsp.Name(), false, 0, event, args, op.nsp.server.rc.parserCfg)
	if err != nil {
		return err
	}
	return adapter.Broadcast(enc, op.opts())
}

// EmitWithAck sends an event packet expecting an acknowledgement from every matching socket
// and waits until all responses arrive, target sockets disconnect, or ctx/Timeout expires.
func (op *BroadcastOperator) EmitWithAck(ctx context.Context, event string, args ...any) ([]AckResult, error) {
	parentCtx := ctx
	if err := parentCtx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && op.hasTimeout {
			return []AckResult{}, ErrAckTimeout
		}
		return []AckResult{}, err
	}
	if op.hasTimeout {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, op.timeout)
		defer cancel()
	}

	adapter := op.nsp.getAdapter()
	ackID := op.nsp.nextAckID()
	enc, err := EncodeEventPacket(op.nsp.Name(), true, ackID, event, args, op.nsp.server.rc.parserCfg)
	if err != nil {
		return nil, err
	}

	ackCtx, cancelAck := context.WithCancel(ctx)
	defer cancelAck()

	var mu sync.Mutex
	expectedServerCount := -1
	actualServerCount := 0
	expectedClientCount := 0
	pendingDecrements := 0
	done := false
	responses := make([]AckResult, 0)
	doneCh := make(chan struct{})

	checkCompletenessLocked := func() {
		if !done && expectedServerCount >= 0 && actualServerCount >= expectedServerCount && len(responses) >= expectedClientCount {
			done = true
			close(doneCh)
		}
	}

	opts := op.opts()
	opts.Flags.Timeout = op.timeout
	opts.Flags.TimeoutSet = op.hasTimeout

	onClientCount := func(count int) {
		mu.Lock()
		if !done {
			if count < 0 {
				dec := -count
				if expectedClientCount > len(responses) {
					avail := expectedClientCount - len(responses)
					if dec > avail {
						dec = avail
					}
					expectedClientCount -= dec
					pendingDecrements += (-count) - dec
				} else {
					// Out-of-order -1 arriving before initial positive ClientCount from this server.
					pendingDecrements += dec
				}
			} else {
				netAdd := count
				if pendingDecrements > 0 {
					if pendingDecrements >= netAdd {
						pendingDecrements -= netAdd
						netAdd = 0
					} else {
						netAdd -= pendingDecrements
						pendingDecrements = 0
					}
				}
				expectedClientCount += netAdd
				actualServerCount++
			}
			checkCompletenessLocked()
		}
		mu.Unlock()
	}
	onAck := func(res AckResult) {
		mu.Lock()
		if !done {
			responses = append(responses, res)
			checkCompletenessLocked()
		}
		mu.Unlock()
	}
	onTargetGone := func() {
		mu.Lock()
		if !done {
			if expectedClientCount > len(responses) {
				expectedClientCount--
			}
			checkCompletenessLocked()
		}
		mu.Unlock()
	}
	onServerGone := func() {
		mu.Lock()
		if !done {
			if expectedServerCount > actualServerCount {
				expectedServerCount--
			}
			checkCompletenessLocked()
		}
		mu.Unlock()
	}
	onExpectedServers := func(total int) {
		mu.Lock()
		if !done && expectedServerCount < 0 && total >= 1 {
			expectedServerCount = total
			checkCompletenessLocked()
		}
		mu.Unlock()
	}

	if ca, ok := adapter.(ClusterAckAdapter); ok {
		err = ca.BroadcastWithAckEx(ackCtx, enc, ackID, opts, onClientCount, onAck, onTargetGone, onServerGone, onExpectedServers)
	} else {
		err = adapter.BroadcastWithAck(ackCtx, enc, ackID, opts, onClientCount, onAck, onTargetGone)
	}
	if err != nil {
		return nil, err
	}

	serverCount := 1
	if !op.flags.Local {
		serverCount = adapter.ServerCount()
		if serverCount < 1 {
			serverCount = 1
		}
	}
	mu.Lock()
	if expectedServerCount < 0 {
		expectedServerCount = serverCount
	}
	checkCompletenessLocked()
	mu.Unlock()

	select {
	case <-doneCh:
		mu.Lock()
		out := append([]AckResult(nil), responses...)
		mu.Unlock()
		return out, nil
	case <-ctx.Done():
		mu.Lock()
		out := append([]AckResult(nil), responses...)
		mu.Unlock()
		if op.hasTimeout && parentCtx.Err() == nil && ctx.Err() == context.DeadlineExceeded {
			return out, ErrAckTimeout
		}
		return out, ctx.Err()
	}
}

// Send emits a "message" event to all matching sockets.
func (op *BroadcastOperator) Send(args ...any) error {
	return op.Emit("message", args...)
}

// Write is an alias for Send.
func (op *BroadcastOperator) Write(args ...any) error {
	return op.Send(args...)
}

// SendWithAck emits a "message" event with acknowledgement to all matching sockets.
func (op *BroadcastOperator) SendWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return op.EmitWithAck(ctx, "message", args...)
}

// WriteWithAck is an alias for SendWithAck.
func (op *BroadcastOperator) WriteWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return op.SendWithAck(ctx, args...)
}

// emitSingleWithAck sends an event with ack to a single targeted socket and returns the first AckResult.
func (op *BroadcastOperator) emitSingleWithAck(ctx context.Context, event string, args ...any) (AckResult, error) {
	results, err := op.EmitWithAck(ctx, event, args...)
	if err != nil {
		if len(results) > 0 {
			return results[0], err
		}
		return AckResult{}, err
	}
	if len(results) == 0 {
		return AckResult{}, ErrSocketClosed
	}
	return results[0], nil
}

// SocketsJoin makes all matching sockets join the specified rooms.
func (op *BroadcastOperator) SocketsJoin(rooms ...string) error {
	return op.nsp.getAdapter().AddSockets(op.opts(), rooms...)
}

// SocketsLeave makes all matching sockets leave the specified rooms.
func (op *BroadcastOperator) SocketsLeave(rooms ...string) error {
	return op.nsp.getAdapter().DelSockets(op.opts(), rooms...)
}

// DisconnectSockets disconnects all matching sockets. When closeTransport is false,
// only the namespace connection is closed while keeping the underlying Engine.IO session alive.
func (op *BroadcastOperator) DisconnectSockets(closeTransport bool) error {
	return op.nsp.getAdapter().DisconnectSockets(op.opts(), closeTransport)
}

// FetchSockets returns snapshots of all matching sockets.
func (op *BroadcastOperator) FetchSockets(ctx context.Context) ([]*RemoteSocket, error) {
	remotes, err := op.nsp.getAdapter().FetchSockets(ctx, op.opts())
	if err != nil {
		return nil, err
	}
	if op.hasTimeout {
		for _, r := range remotes {
			r.timeout = op.timeout
			r.hasTimeout = true
			if r.target != nil {
				r.target = r.target.Timeout(op.timeout)
			}
		}
	}
	return remotes, nil
}
