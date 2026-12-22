package failpoint

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type Event interface {
	event()
}

type Decision struct {
	KeyName string
	// RulePattern is the key pattern of the rule that decided, empty for a registered failpoint.
	RulePattern string
}

// Activation reports whether a rule activated a key name.
type Activation struct {
	Decision
	Active bool
}

// Fire reports an execution that fired.
type Fire struct {
	Decision
	// ExecutionNumber counts executions per rule and key. Registered failpoints leave it zero.
	ExecutionNumber uint64
	Action          Action
	// Err is the error selected for injection by a fire.
	Err error
	// Delay is the selected duration of a timed hold. The hold can end early.
	Delay time.Duration
}

func (Activation) event() {}
func (Fire) event()       {}

// OnEvent adds fn as a handler of rule activations and of the fires of rules and registered
// failpoints, and returns a function that removes it. A handler in an already loaded snapshot may
// still run after removal. The registry calls fn on the execution's goroutine with its context.
// Switch.Trip supplies context.Background(). Calls can run concurrently, so fn must be safe for
// concurrent use, be fast, and avoid blocking or calling back into the registry.
func (r *Registry) OnEvent(fn func(context.Context, Event)) (remove func()) {
	if fn == nil {
		//nolint:forbidigo // a nil handler is a programming error
		panic("failpoint: nil event handler")
	}
	return r.handlers.add(fn)
}

// eventHandlers is the handlers that OnEvent added.
type eventHandlers struct {
	mu sync.Mutex
	// list is an immutable snapshot, nil without handlers.
	list atomic.Pointer[handlerList]
}

func (h *eventHandlers) add(fn func(context.Context, Event)) func() {
	h.mu.Lock()
	list := handlerList{&fn}
	if old := h.list.Load(); old != nil {
		list = append(slices.Clone(*old), &fn)
	}
	h.list.Store(&list)
	h.mu.Unlock()
	return sync.OnceFunc(func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		list := slices.DeleteFunc(slices.Clone(*h.list.Load()), func(x *func(context.Context, Event)) bool { return x == &fn })
		if len(list) == 0 {
			h.list.Store(nil)
		} else {
			h.list.Store(&list)
		}
	})
}

func (h *eventHandlers) snapshot() *handlerList {
	return h.list.Load()
}

// handlerList is a snapshot of the handlers. Adding or removing a handler makes a new one.
type handlerList []*func(context.Context, Event)

// sendActivation calls every handler. A nil list has none.
func (l *handlerList) sendActivation(ctx context.Context, e Activation) {
	if l != nil {
		l.dispatch(ctx, e)
	}
}

// sendFire calls every handler. A nil list has none.
func (l *handlerList) sendFire(ctx context.Context, e Fire) {
	if l != nil {
		l.dispatch(ctx, e)
	}
}

func (l *handlerList) dispatch(ctx context.Context, e Event) {
	for _, fn := range *l {
		(*fn)(ctx, e)
	}
}
