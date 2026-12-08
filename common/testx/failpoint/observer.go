package failpoint

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// EventKind is what an Event reports.
type EventKind int32

const (
	// EventActivation reports whether a rule activated a key name.
	EventActivation EventKind = iota
	// EventFire reports an execution that fired.
	EventFire
	// EventDropped reports events that did not fit in the observer's queue.
	EventDropped
)

// Event is a decision of the registry or a count of dropped decisions.
type Event struct {
	Kind EventKind
	Name string
	// Rule reports whether a rule decided. Pattern and ScopeMatch identify that rule.
	Rule       bool
	Pattern    string
	ScopeMatch string
	// Active is the decision of an EventActivation.
	Active bool
	// Scope is the call site's scope as comma-separated dimension=value pairs.
	Scope string
	// Execution counts executions per rule, key, and scope. Registered failpoints leave it zero.
	Execution uint64
	Action    Action
	// Err is the error selected for injection by a fire.
	Err error
	// Delay is the selected duration of a timed hold. The hold can end early.
	Delay   time.Duration
	Dropped int
}

const observerQueueSize = 4096

// Observe adds fn as an observer of rule activations and fires of rules and registered failpoints.
// Each observer runs on its own goroutine and sees decisions made after it was added. Observe
// panics if fn is nil. A panic in fn is not recovered.
//
// A fire costs one atomic load without observers. Each observer has a bounded queue that
// executions never wait for. If the queue is full, the observer receives an EventDropped count
// before the next queued event or when it stops.
//
// Events queued by one goroutine arrive in order. Across goroutines, the execution number gives
// the decision order for one rule, key, and scope. Until SetRules replaces the rules, a key's
// activation events are queued before its rule fires.
//
// Stop removes the observer and waits for it to drain its queue. If ctx ends first, stop returns
// its error and abandons queued events. A callback already running may finish after stop returns.
// Events queued concurrently with stop may be missed. Stop may be called more than once.
func (r *Registry) Observe(fn func(Event)) (stop func(context.Context) error) {
	if fn == nil {
		//nolint:forbidigo // a nil observer is a programming error
		panic("failpoint: nil observer")
	}
	return r.observers.add(func(_ context.Context, e Event) { fn(e) })
}

// ObserveWithContext is Observe with the context of the call that produced the event.
// Events without a caller context, including dropped-event counts, use context.Background.
func (r *Registry) ObserveWithContext(fn func(context.Context, Event)) (stop func(context.Context) error) {
	if fn == nil {
		//nolint:forbidigo // a nil observer is a programming error
		panic("failpoint: nil observer")
	}
	return r.observers.add(fn)
}

type observerHub struct {
	mu sync.Mutex
	// list is an immutable snapshot, nil without observers.
	list atomic.Pointer[observerList]
}

func (h *observerHub) add(fn func(context.Context, Event)) func(context.Context) error {
	o := &observer{
		fn:     fn,
		events: make(chan queuedEvent, observerQueueSize),
		quit:   make(chan struct{}),
		abort:  make(chan struct{}),
		done:   make(chan struct{}),
	}
	go o.run()
	h.mu.Lock()
	old := h.list.Load()
	list := observerList{o}
	if old != nil {
		list = append(slices.Clone(*old), o)
	}
	h.list.Store(&list)
	h.mu.Unlock()

	remove := sync.OnceFunc(func() {
		h.mu.Lock()
		list := slices.DeleteFunc(slices.Clone(*h.list.Load()), func(x *observer) bool { return x == o })
		if len(list) == 0 {
			h.list.Store(nil)
		} else {
			h.list.Store(&list)
		}
		h.mu.Unlock()
		close(o.quit)
	})
	abort := sync.OnceFunc(func() { close(o.abort) })
	return func(ctx context.Context) error {
		remove()
		select {
		case <-o.done:
			return nil
		case <-ctx.Done():
			abort()
			return ctx.Err()
		}
	}
}

func (h *observerHub) snapshot() *observerList {
	return h.list.Load()
}

type observerList []*observer

func (l *observerList) enqueue(ctx context.Context, e Event, scope Scope, rule *Rule) {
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
	if rule != nil {
		e.Rule = true
		e.Pattern = string(rule.Key)
		if rule.Scope.specificity() > 0 {
			e.ScopeMatch = rule.Scope.String()
		}
	}
	for _, o := range *l {
		o.push(queuedEvent{ctx: ctx, event: e})
	}
}

type queuedEvent struct {
	ctx   context.Context
	event Event
}

type observer struct {
	fn      func(context.Context, Event)
	events  chan queuedEvent
	dropped atomic.Int64
	quit    chan struct{}
	abort   chan struct{}
	done    chan struct{}
}

func (o *observer) push(e queuedEvent) {
	select {
	case o.events <- e:
	default:
		o.dropped.Add(1)
	}
}

func (o *observer) deliver(e queuedEvent) bool {
	select {
	case <-o.abort:
		return false
	default:
		o.fn(e.ctx, e.event)
		return true
	}
}

func (o *observer) reportDropped() bool {
	if n := o.dropped.Swap(0); n > 0 {
		return o.deliver(queuedEvent{
			ctx:   context.Background(),
			event: Event{Kind: EventDropped, Dropped: int(n)},
		})
	}
	return true
}

func (o *observer) next() (queuedEvent, bool) {
	select {
	case e := <-o.events:
		return e, true
	case <-o.abort:
	case <-o.quit:
		select {
		case e := <-o.events:
			return e, true
		default:
		}
	}
	return queuedEvent{}, false
}

func (o *observer) run() {
	defer close(o.done)
	for {
		e, ok := o.next()
		if !ok {
			o.reportDropped()
			return
		}
		if !o.reportDropped() || !o.deliver(e) {
			return
		}
	}
}
