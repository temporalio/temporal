package syncreplication

import (
	"sync"
	"time"
)

// Held queue tasks retry with the queue's backoff (3s x1.5, capped at minutes). Once the passive
// confirms anything for a namespace that has held tasks, the others are very likely confirmable
// too, so every registered engine reschedules that namespace's backed-off tasks right away
// instead of leaving each to wait out its own backoff. Debounced per namespace.

const rescheduleDebounce = time.Second

type taskRescheduler struct {
	mu           sync.Mutex
	fns          map[any]func(namespaceID string)
	held         map[string]bool
	last         map[string]time.Time
	now          func() time.Time
	async        bool
	rescheduleCt int
}

var rescheduler = newTaskRescheduler()

func newTaskRescheduler() *taskRescheduler {
	return &taskRescheduler{
		fns:   make(map[any]func(string)),
		held:  make(map[string]bool),
		last:  make(map[string]time.Time),
		now:   time.Now,
		async: true,
	}
}

// RegisterTaskRescheduler registers fn (typically rescheduling every queue of one shard's engine
// for a namespace) under owner. UnregisterTaskRescheduler removes it.
func RegisterTaskRescheduler(owner any, fn func(namespaceID string)) {
	rescheduler.mu.Lock()
	defer rescheduler.mu.Unlock()
	rescheduler.fns[owner] = fn
}

// UnregisterTaskRescheduler removes the rescheduler registered under owner.
func UnregisterTaskRescheduler(owner any) {
	rescheduler.mu.Lock()
	defer rescheduler.mu.Unlock()
	delete(rescheduler.fns, owner)
}

func (r *taskRescheduler) noteHeld(namespaceID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.held[namespaceID] = true
}

// confirmed is called after the passive confirmed a transition of namespaceID.
func (r *taskRescheduler) confirmed(namespaceID string) {
	r.mu.Lock()
	if !r.held[namespaceID] {
		r.mu.Unlock()
		return
	}
	now := r.now()
	if last, ok := r.last[namespaceID]; ok && now.Sub(last) < rescheduleDebounce {
		r.mu.Unlock()
		return
	}
	delete(r.held, namespaceID)
	r.last[namespaceID] = now
	r.rescheduleCt++
	fns := make([]func(string), 0, len(r.fns))
	for _, fn := range r.fns {
		fns = append(fns, fn)
	}
	async := r.async
	r.mu.Unlock()
	run := func() {
		for _, fn := range fns {
			fn(namespaceID)
		}
	}
	if async {
		go run()
	} else {
		run()
	}
}
