package failpoint

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Event is a decision of the registry: an Activation or a Fire.
type Event interface {
	event()
}

// Decision is the key that an event is about and, if a rule decided, that rule.
type Decision struct {
	Name string
	// Rule reports whether a rule decided. Pattern and ScopeMatch identify that rule.
	Rule       bool
	Pattern    string
	ScopeMatch string
}

// Activation reports whether a rule activated a key name.
type Activation struct {
	Decision
	Active bool
}

// Fire reports an execution that fired.
type Fire struct {
	Decision
	// Scope is the call site's scope as comma-separated dimension=value pairs.
	Scope string
	// Execution counts executions per rule and key. Registered failpoints leave it zero.
	Execution uint64
	Action    Action
	// Err is the error selected for injection by a fire.
	Err error
	// Delay is the selected duration of a timed hold. The hold can end early.
	Delay time.Duration
}

func (Activation) event() {}
func (Fire) event()       {}

// OnEvent adds fn as a handler of rule activations and of the fires of rules and registered
// failpoints, and returns a function that removes it. The registry calls fn on the goroutine of the
// execution, with that execution's context, so fn must be fast and must not block or call back into
// the registry. Without a handler an event costs one atomic load. OnEvent panics if fn is nil.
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

// sendActivation describes the rule that decided in e and calls every handler. A nil list has none.
func (l *handlerList) sendActivation(ctx context.Context, e Activation, rule *Rule) {
	if l == nil {
		return
	}
	e.setRule(rule)
	l.dispatch(ctx, e)
}

// sendFire describes the scope and the rule that decided in e and calls every handler. A nil list has none.
func (l *handlerList) sendFire(ctx context.Context, e Fire, scope Scope, rule *Rule) {
	if l == nil {
		return
	}
	var sb strings.Builder
	for i, v := range scope {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(v.String())
	}
	e.Scope = sb.String()
	e.setRule(rule)
	l.dispatch(ctx, e)
}

func (l *handlerList) dispatch(ctx context.Context, e Event) {
	for _, fn := range *l {
		(*fn)(ctx, e)
	}
}

// setRule marks the decision as the one of rule, if there is a rule.
func (d *Decision) setRule(rule *Rule) {
	if rule == nil {
		return
	}
	d.Rule = true
	d.Pattern = string(rule.Key)
	if rule.Scope.specificity() > 0 {
		d.ScopeMatch = rule.Scope.String()
	}
}
