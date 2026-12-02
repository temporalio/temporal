package failpointrules

import (
	"sync"

	"go.temporal.io/server/common/dynamicconfig"
)

// configWatcher applies the value of one dynamic config setting at start and after each change. It
// subscribes if the client is a dynamicconfig.NotifyingClient, and reads the value that has no
// constraints.
type configWatcher struct {
	client        dynamicconfig.Client
	key           dynamicconfig.Key
	apply         func(raw any) error
	onUpdateError func(error)

	// mu serializes applies and guards the rest.
	mu      sync.Mutex
	stopped bool
	cancel  func()
}

// newConfigWatcher returns a configWatcher of key. apply receives the raw value, nil if the setting has none, and
// returns an error if it is invalid. onUpdateError receives the error of an apply after a change;
// the previous value stays.
func newConfigWatcher(client dynamicconfig.Client, key dynamicconfig.Key, apply func(raw any) error, onUpdateError func(error)) *configWatcher {
	return &configWatcher{client: client, key: key, apply: apply, onUpdateError: onUpdateError}
}

// Start subscribes and applies the current value. If apply fails, Start unsubscribes, stops the
// configWatcher, and returns the error, so that nothing applies later.
func (w *configWatcher) Start() error {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return nil
	}
	if notifying, ok := w.client.(dynamicconfig.NotifyingClient); ok {
		// The callback may run under the client's lock, so it only schedules the update.
		w.cancel = notifying.Subscribe(func(changed map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue) {
			if _, ok := changed[w.key]; ok {
				go w.notified()
			}
		})
	}
	err := w.apply(w.read())
	var cancel func()
	if err != nil {
		// Stopped before the lock is released, so no queued update applies after a failed start.
		w.stopped = true
		cancel, w.cancel = w.cancel, nil
	}
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return err
}

// Stop unsubscribes and ignores later updates. It waits for an apply that is running, and is
// idempotent.
func (w *configWatcher) Stop() {
	w.mu.Lock()
	w.stopped = true
	cancel := w.cancel
	w.cancel = nil
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Update applies the current value now, serialized with the applies of changes, and returns the
// error of apply. It does nothing after Stop. A change triggers it, whichever one: callbacks can
// arrive out of order, so no change carries its value.
func (w *configWatcher) Update() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return nil
	}
	return w.apply(w.read())
}

func (w *configWatcher) notified() {
	if err := w.Update(); err != nil {
		w.onUpdateError(err)
	}
}

func (w *configWatcher) read() any {
	for _, cv := range w.client.GetValue(w.key) {
		if cv.Constraints == (dynamicconfig.Constraints{}) {
			return cv.Value
		}
	}
	return nil
}
