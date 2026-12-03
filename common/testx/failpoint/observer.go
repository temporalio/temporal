package failpoint

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// EventKind is what an Event reports.
type EventKind int32

const (
	// EventActivation reports whether a rule activated a key name.
	EventActivation EventKind = iota
	// EventFire reports an execution that fired.
	EventFire
	// EventDropped reports events that the observer's queue had no room for, see Registry.Observe.
	EventDropped
)

// Event is a decision of the registry.
type Event struct {
	Kind EventKind
	// Name is the name of the key. It is empty for EventDropped.
	Name string
	// Rule is true if a rule decided, and false if a registered failpoint did. A failpoint
	// only produces EventFire.
	Rule bool
	// Active is the decision of an EventActivation.
	Active bool
	// Pattern is the Key of the rule that an EventActivation or an EventFire of a rule is for, and
	// ScopeMatch its Scope, empty if the rule applies to every scope.
	Pattern    string
	ScopeMatch string
	// Scope is what the call site reported for an EventFire, as "dimension=value" pairs separated
	// by commas, without the pairs that scope derivers add.
	Scope string
	// Execution is the number of the execution in its scope, for an EventFire of a rule. It is 0
	// for a failpoint. Each rule numbers the executions of a key in a scope on its own, so the
	// numbers order the fires of one rule and scope, and say nothing about the fires of others.
	Execution uint64
	// Action is what an EventFire did.
	Action Action
	// Dropped is the number of events that an EventDropped stands for.
	Dropped int
}

// observerQueueSize bounds the events that an observer has not received yet.
const observerQueueSize = 4096

// Observe adds fn as an observer of the activation and fire decisions of the registry, of rules
// and of registered failpoints; it doesn't replace other observers. It receives the events
// decided after it was added, one at a time, on a goroutine of its own, so fn is never called
// concurrently and can execute keys. It panics if fn is nil. A panic of fn is not recovered.
//
// Without observers the registry pays one atomic load per fire. With them the executions never
// wait for fn: an event is queued, and if the queue of an observer is full (a bounded number of
// events) it is dropped for that observer. Before it delivers the next event, the observer
// receives an EventDropped with the number of events that it missed, and the rest at stop. The
// count includes every kind of event, so also fires of registered failpoints, which TraceTo does
// not print.
//
// Ordering: the events that one goroutine causes arrive in the order that it caused them. Across
// goroutines they arrive in the order that they were queued, which can differ from the order of
// the decisions: the Execution of the fires of a key in one scope under one rule gives that order. The activation
// of a name arrives before every fire of the name under the same rules, because the first
// execution of a name activates it under a lock that the other executions wait for. That holds
// while SetRules does not replace the rules: executions that still run on the replaced list can
// fire after the activations of the new one. An observer added later does not see the activations
// that happened before.
//
// The returned stop removes the observer, delivers the queued events and returns nil, or, if ctx
// ends first, abandons them and returns the error of ctx. Events that executions queue while stop
// runs can be missed. It is safe to call more than once.
func (r *Registry) Observe(fn func(Event)) (stop func(context.Context) error) {
	if fn == nil {
		//nolint:forbidigo // a nil observer is a programming error
		panic("failpoint: nil observer")
	}
	o := &observer{
		fn: fn, events: make(chan Event, observerQueueSize),
		quit: make(chan struct{}), abort: make(chan struct{}), done: make(chan struct{}),
	}
	go o.run()
	r.observersMu.Lock()
	r.setObservers(append(slices.Clone(r.observerList()), o))
	r.observersMu.Unlock()
	return func(ctx context.Context) error {
		r.observersMu.Lock()
		r.setObservers(slices.DeleteFunc(slices.Clone(r.observerList()), func(x *observer) bool { return x == o }))
		r.observersMu.Unlock()
		o.quitOnce.Do(func() { close(o.quit) })
		select {
		case <-o.done:
			return nil
		case <-ctx.Done():
			o.abortOnce.Do(func() { close(o.abort) })
			return ctx.Err()
		}
	}
}

func (r *Registry) observerList() []*observer {
	if l := r.observers.Load(); l != nil {
		return *l
	}
	return nil
}

func (r *Registry) setObservers(l []*observer) {
	if len(l) == 0 {
		r.observers.Store(nil)
		return
	}
	r.observers.Store(&l)
}

// emitFire reports a fire to the observers. It costs one atomic load without observers.
// rule is the rule that decided, nil for a registered failpoint.
func (r *Registry) emitFire(name string, scope Scope, execution uint64, rule *Rule, action Action) {
	if r.observers.Load() == nil {
		return
	}
	var sb strings.Builder
	for i, v := range scope {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(v.dimension.name + "=" + v.value)
	}
	e := Event{Kind: EventFire, Name: name, Scope: sb.String(), Execution: execution, Action: action}
	if rule != nil {
		e.Rule, e.Pattern, e.ScopeMatch = true, string(rule.Key), rule.scopeMatch()
	}
	r.emit(e)
}

func (r *Registry) emitActivation(name string, rule Rule, active bool) {
	if r.observers.Load() == nil {
		return
	}
	r.emit(Event{Kind: EventActivation, Name: name, Rule: true, Active: active, Pattern: string(rule.Key), ScopeMatch: rule.scopeMatch()})
}

// scopeMatch formats the scope of the rule for an Event, empty if it applies to every scope.
func (r Rule) scopeMatch() string {
	if r.Scope.any() {
		return ""
	}
	return r.Scope.dimension.name + "=" + r.Scope.value
}

func (r *Registry) emit(e Event) {
	if l := r.observers.Load(); l != nil {
		for _, o := range *l {
			o.push(e)
		}
	}
}

// observer delivers events to fn on one goroutine, in queue order.
type observer struct {
	fn     func(Event)
	events chan Event
	// dropped counts the events that did not fit in events and were not reported yet.
	dropped atomic.Int64
	// quit asks run to deliver what is queued and return; abort asks it to return at once.
	quit, abort chan struct{}
	quitOnce    sync.Once
	abortOnce   sync.Once
	done        chan struct{}
}

func (o *observer) push(e Event) {
	select {
	case o.events <- e:
	default:
		o.dropped.Add(1)
	}
}

func (o *observer) deliver(e Event) bool {
	select {
	case <-o.abort:
		return false
	default:
	}
	if n := o.dropped.Swap(0); n > 0 {
		o.fn(Event{Kind: EventDropped, Dropped: int(n)})
	}
	o.fn(e)
	return true
}

func (o *observer) run() {
	defer close(o.done)
	for {
		select {
		case e := <-o.events:
			if !o.deliver(e) {
				return
			}
		case <-o.abort:
			return
		case <-o.quit:
			for {
				select {
				case e := <-o.events:
					if !o.deliver(e) {
						return
					}
				default:
					if n := o.dropped.Swap(0); n > 0 {
						o.fn(Event{Kind: EventDropped, Dropped: int(n)})
					}
					return
				}
			}
		}
	}
}
