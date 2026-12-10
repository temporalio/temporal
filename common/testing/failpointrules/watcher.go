package failpointrules

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"time"

	"go.temporal.io/server/common/dynamicconfig"
)

// configWatcher applies one dynamic config setting's value at start and after each change. It
// subscribes if the client is a dynamicconfig.NotifyingClient, polls it if it is not, and reads the
// value that has no constraints.
type configWatcher struct {
	client        dynamicconfig.Client
	key           dynamicconfig.Key
	apply         func(raw any) error
	onUpdateError func(error)

	// pollInterval is how often a client that cannot notify is read again.
	pollInterval time.Duration

	// mu serializes applies and guards the rest.
	mu      sync.Mutex
	stopped bool
	cancel  func()
	lastRaw any
	// polling waits for the poller of a client that cannot notify.
	polling sync.WaitGroup
}

// newConfigWatcher returns a configWatcher for key. apply receives the raw value, nil if the
// setting has none, and returns an error if it is invalid. onUpdateError receives the error of an
// apply after a change; the previous value stays.
func newConfigWatcher(client dynamicconfig.Client, key dynamicconfig.Key, apply func(raw any) error, onUpdateError func(error)) *configWatcher {
	return &configWatcher{
		client:        client,
		key:           key,
		apply:         apply,
		onUpdateError: onUpdateError,
		pollInterval:  dynamicconfig.DefaultSubscriptionPollInterval,
	}
}

// Start subscribes, or polls if the client cannot notify, and applies the current value. If apply
// fails, Start unsubscribes, stops the configWatcher and returns the error, so nothing applies later.
func (w *configWatcher) Start() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return nil
	}
	notifying, canNotify := w.client.(dynamicconfig.NotifyingClient)
	if canNotify {
		// The callback may run under the client's lock, so it only schedules the update.
		w.cancel = notifying.Subscribe(func(changed map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue) {
			if _, ok := changed[w.key]; ok {
				go w.refresh(false)
			}
		})
	}
	err := w.applyCurrent(false)
	if err != nil {
		// Stopped before the lock is released, so no queued update applies after a failed start.
		w.stopLocked()
		return err
	}
	if !canNotify {
		ctx, cancel := context.WithCancel(context.Background())
		w.cancel = cancel
		w.polling.Add(1)
		go w.poll(ctx)
	}
	return nil
}

// poll reads the setting again at every interval until ctx ends, so that a client that cannot notify
// still delivers changes and removals.
func (w *configWatcher) poll(ctx context.Context) {
	defer w.polling.Done()
	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.refresh(true)
		}
	}
}

// Stop unsubscribes and ignores later updates. It waits for a running apply and for the poller, and
// calling it again is harmless.
func (w *configWatcher) Stop() {
	w.mu.Lock()
	w.stopLocked()
	w.mu.Unlock()
	// The poller applies under mu, so it is waited for after mu is released.
	w.polling.Wait()
}

func (w *configWatcher) stopLocked() {
	w.stopped = true
	if w.cancel != nil {
		w.cancel()
		w.cancel = nil
	}
}

// Update applies the current value now, serialized with the applies for changes, and returns
// apply's error. It does nothing after Stop. Any change triggers it: callbacks can arrive out of
// order, so no change carries its value.
func (w *configWatcher) Update() error {
	return w.update(false)
}

func (w *configWatcher) update(onlyIfChanged bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return nil
	}
	return w.applyCurrent(onlyIfChanged)
}

func (w *configWatcher) applyCurrent(onlyIfChanged bool) error {
	raw, err := w.read()
	if err != nil {
		return err
	}
	if onlyIfChanged && reflect.DeepEqual(raw, w.lastRaw) {
		return nil
	}
	if err := w.apply(raw); err != nil {
		return err
	}
	w.lastRaw = raw
	return nil
}

func (w *configWatcher) refresh(onlyIfChanged bool) {
	if err := w.update(onlyIfChanged); err != nil {
		w.onUpdateError(err)
	}
}

// read returns the value that has no constraints, nil if the setting has no values. A setting that
// has only constrained values is an error: the apply would read it as absent.
func (w *configWatcher) read() (any, error) {
	cvs := w.client.GetValue(w.key)
	for _, cv := range cvs {
		if cv.Constraints == (dynamicconfig.Constraints{}) {
			return cv.Value, nil
		}
	}
	if len(cvs) > 0 {
		return nil, fmt.Errorf("%s takes no constraints, but only constrained values are set; limit a rule to a namespace with its scope", w.key)
	}
	return nil, nil
}
