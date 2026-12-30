package socketio

import (
	"reflect"
	"sync"
)

// Direct translation of @socket.io/component-emitter
// (socket.io/packages/socket.io-component-emitter/lib/esm/index.js).

type eventListenerEntry struct {
	id    int64
	fn    func(args ...any)
	fnPtr uintptr
}

// eventEmitter translates @socket.io/component-emitter with mutex protection for Go concurrency.
type eventEmitter struct {
	mu        sync.RWMutex
	callbacks map[string][]eventListenerEntry
	nextID    int64
}

func (e *eventEmitter) on(event string, fn func(args ...any)) int64 {
	return e.onMode(event, fn, reflect.ValueOf(fn).Pointer(), false)
}

func (e *eventEmitter) onWithPtr(event string, fn func(args ...any), origPtr uintptr) int64 {
	return e.onMode(event, fn, origPtr, false)
}

func (e *eventEmitter) prependWithPtr(event string, fn func(args ...any), origPtr uintptr) int64 {
	return e.onMode(event, fn, origPtr, true)
}

func (e *eventEmitter) onMode(event string, fn func(args ...any), origPtr uintptr, front bool) int64 {
	if fn == nil {
		return 0
	}
	e.mu.Lock()
	if e.callbacks == nil {
		e.callbacks = make(map[string][]eventListenerEntry)
	}
	e.nextID++
	id := e.nextID
	key := "$" + event
	entry := eventListenerEntry{id: id, fn: fn, fnPtr: origPtr}
	if front {
		e.callbacks[key] = append([]eventListenerEntry{entry}, e.callbacks[key]...)
	} else {
		e.callbacks[key] = append(e.callbacks[key], entry)
	}
	e.mu.Unlock()
	return id
}

func (e *eventEmitter) offByID(event string, id int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	key := "$" + event
	list := e.callbacks[key]
	for i, item := range list {
		if item.id == id {
			copy(list[i:], list[i+1:])
			list[len(list)-1] = eventListenerEntry{}
			list = list[:len(list)-1]
			if len(list) == 0 {
				delete(e.callbacks, key)
			} else {
				e.callbacks[key] = list
			}
			return
		}
	}
}

func (e *eventEmitter) offByPtr(event string, ptr uintptr) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	key := "$" + event
	list := e.callbacks[key]
	for i, item := range list {
		if item.fnPtr == ptr {
			copy(list[i:], list[i+1:])
			list[len(list)-1] = eventListenerEntry{}
			list = list[:len(list)-1]
			if len(list) == 0 {
				delete(e.callbacks, key)
			} else {
				e.callbacks[key] = list
			}
			return true
		}
	}
	return false
}

func (e *eventEmitter) offEvent(event string) {
	e.mu.Lock()
	delete(e.callbacks, "$"+event)
	e.mu.Unlock()
}

func (e *eventEmitter) offAll() {
	e.mu.Lock()
	e.callbacks = nil
	e.mu.Unlock()
}

func (e *eventEmitter) emit(event string, args ...any) {
	e.mu.RLock()
	list := e.callbacks["$"+event]
	if len(list) == 0 {
		e.mu.RUnlock()
		return
	}
	fns := make([]func(args ...any), len(list))
	for i, item := range list {
		fns[i] = item.fn
	}
	e.mu.RUnlock()

	for _, fn := range fns {
		fn(args...)
	}
}

func (e *eventEmitter) listeners(event string) int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.callbacks["$"+event])
}

func (e *eventEmitter) hasListeners(event string) bool {
	return e.listeners(event) > 0
}

func (e *eventEmitter) eventNames() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if len(e.callbacks) == 0 {
		return nil
	}
	out := make([]string, 0, len(e.callbacks))
	for k, list := range e.callbacks {
		if len(list) > 0 && len(k) > 0 && k[0] == '$' {
			out = append(out, k[1:])
		}
	}
	return out
}
