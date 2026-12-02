package failpointrules

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/await"
)

var key = dynamicconfig.MakeKey("testing.watcher")

// client is a NotifyingClient with one setting, whose callbacks the test fires.
type client struct {
	mu        sync.Mutex
	values    []dynamicconfig.ConstrainedValue
	callbacks map[int]dynamicconfig.ClientUpdateFunc
	next      int
	cancels   atomic.Int32
}

func (c *client) GetValue(k dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
	c.mu.Lock()
	defer c.mu.Unlock()
	if k != key {
		return nil
	}
	return c.values
}

func (c *client) Subscribe(f dynamicconfig.ClientUpdateFunc) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.callbacks == nil {
		c.callbacks = map[int]dynamicconfig.ClientUpdateFunc{}
	}
	id := c.next
	c.next++
	c.callbacks[id] = f
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.callbacks, id)
		c.cancels.Add(1)
	}
}

// notify delivers a notification without changing the value, as a late callback does.
func (c *client) notify() {
	c.mu.Lock()
	var callbacks []dynamicconfig.ClientUpdateFunc
	for _, f := range c.callbacks {
		callbacks = append(callbacks, f)
	}
	c.mu.Unlock()
	for _, f := range callbacks {
		f(map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue{key: nil})
	}
}

// set changes the value and notifies the subscribers, as the dynamic config client does.
func (c *client) set(value any) {
	c.mu.Lock()
	c.values = []dynamicconfig.ConstrainedValue{{Value: value}}
	var callbacks []dynamicconfig.ClientUpdateFunc
	for _, f := range c.callbacks {
		callbacks = append(callbacks, f)
	}
	c.mu.Unlock()
	for _, f := range callbacks {
		f(map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue{key: nil})
	}
}

func (c *client) subscribers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.callbacks)
}

// plainClient does not notify.
type plainClient struct{ value any }

func (c plainClient) GetValue(dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
	return []dynamicconfig.ConstrainedValue{
		{Value: "constrained", Constraints: dynamicconfig.Constraints{Namespace: "ns"}},
		{Value: c.value},
	}
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	await.RequireTrue(t, cond, 5*time.Second, time.Millisecond)
}

func TestWatcher(t *testing.T) {
	t.Run("applies the value at start and after each change", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "a"}}}
		var mu sync.Mutex
		var got []any
		w := newConfigWatcher(c, key, func(raw any) error {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, raw)
			return nil
		}, func(error) { t.Error("unexpected error") })
		require.NoError(t, w.Start())
		c.set("b")
		eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 2 })
		require.Equal(t, []any{"a", "b"}, got)
		w.Stop()
		require.Zero(t, c.subscribers())
	})

	t.Run("applies nil for a setting without a value", func(t *testing.T) {
		got := "unset"
		w := newConfigWatcher(&client{}, key, func(raw any) error { got = "set"; require.Nil(t, raw); return nil }, nil)
		require.NoError(t, w.Start())
		require.Equal(t, "set", got)
	})

	t.Run("only constrained values fail the start", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "x", Constraints: dynamicconfig.Constraints{Namespace: "ns"}}}}
		w := newConfigWatcher(c, key, func(any) error { t.Error("applied"); return nil }, func(error) {})
		err := w.Start()
		require.ErrorContains(t, err, "takes no constraints")
		require.ErrorContains(t, err, "scope")
		require.Zero(t, c.subscribers())
	})

	t.Run("only constrained values are an update error", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "a"}}}
		var applied atomic.Int32
		w := newConfigWatcher(c, key, func(any) error { applied.Add(1); return nil }, func(error) {})
		require.NoError(t, w.Start())
		c.values = []dynamicconfig.ConstrainedValue{{Value: "x", Constraints: dynamicconfig.Constraints{Namespace: "ns"}}}
		require.ErrorContains(t, w.Update(), "takes no constraints")
		require.Equal(t, int32(1), applied.Load())
		w.Stop()
	})

	t.Run("an invalid value at start fails it and unsubscribes", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "bad"}}}
		var applied atomic.Int32
		w := newConfigWatcher(c, key, func(any) error { applied.Add(1); return errors.New("invalid") }, func(error) {})
		require.ErrorContains(t, w.Start(), "invalid")
		require.Zero(t, c.subscribers())
		require.Equal(t, int32(1), c.cancels.Load())
		c.set("good") // Nobody is subscribed, so nothing is scheduled.
		require.Equal(t, int32(1), applied.Load())
	})

	t.Run("an invalid update is reported and the next valid one applies", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "ok"}}}
		var mu sync.Mutex
		var current any
		var errs []error
		w := newConfigWatcher(c, key, func(raw any) error {
			if raw == "bad" {
				return errors.New("invalid")
			}
			mu.Lock()
			defer mu.Unlock()
			current = raw
			return nil
		}, func(err error) { mu.Lock(); defer mu.Unlock(); errs = append(errs, err) })
		require.NoError(t, w.Start())
		c.set("bad")
		eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(errs) == 1 })
		mu.Lock()
		require.Equal(t, "ok", current)
		mu.Unlock()
		c.set("next")
		eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return current == "next" })
		w.Stop()
	})

	t.Run("ignores an update after stop", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "a"}}}
		var applied atomic.Int32
		w := newConfigWatcher(c, key, func(any) error { applied.Add(1); return nil }, func(error) {})
		require.NoError(t, w.Start())
		// A callback that was already scheduled when the configWatcher stopped.
		w.Stop()
		_ = w.Update()
		require.Equal(t, int32(1), applied.Load())
		w.Stop() // is idempotent
		require.Equal(t, int32(1), c.cancels.Load())
	})

	t.Run("stop waits for an update that is running, and no apply follows", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "a"}}}
		inUpdate := make(chan struct{})
		release := make(chan struct{})
		var running, applies atomic.Int32
		w := newConfigWatcher(c, key, func(any) error {
			if applies.Add(1) == 1 {
				return nil
			}
			running.Store(1)
			close(inUpdate)
			<-release
			running.Store(0)
			return nil
		}, func(error) {})
		require.NoError(t, w.Start())
		c.set("b")
		<-inUpdate
		stopped := make(chan struct{})
		go func() { w.Stop(); close(stopped) }()
		select {
		case <-stopped:
			t.Fatal("Stop returned while an apply was running")
		case <-time.After(20 * time.Millisecond):
		}
		require.Equal(t, int32(1), running.Load())
		close(release)
		<-stopped
		_ = w.Update()
		require.Equal(t, int32(2), applies.Load())
	})

	t.Run("serializes applies", func(t *testing.T) {
		c := &client{}
		var active, overlap, applies atomic.Int32
		w := newConfigWatcher(c, key, func(any) error {
			if active.Add(1) > 1 {
				overlap.Add(1)
			}
			runtime.Gosched()
			active.Add(-1)
			applies.Add(1)
			return nil
		}, func(error) {})
		require.NoError(t, w.Start())
		for i := range 10 {
			c.set(i)
		}
		eventually(t, func() bool { return applies.Load() == 11 })
		require.Zero(t, overlap.Load())
		w.Stop()
	})

	t.Run("a client that does not notify applies once, from the value without constraints", func(t *testing.T) {
		var got any
		w := newConfigWatcher(plainClient{value: "plain"}, key, func(raw any) error { got = raw; return nil }, nil)
		require.NoError(t, w.Start())
		require.Equal(t, "plain", got)
		w.Stop()
	})

	t.Run("a change published while the first apply runs applies afterwards", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "a"}}}
		inFirst := make(chan struct{})
		release := make(chan struct{})
		var mu sync.Mutex
		var got []any
		w := newConfigWatcher(c, key, func(raw any) error {
			mu.Lock()
			first := len(got) == 0
			got = append(got, raw)
			mu.Unlock()
			if first {
				close(inFirst)
				<-release
			}
			return nil
		}, func(error) {})
		started := make(chan error)
		go func() { started <- w.Start() }()
		<-inFirst
		c.set("b") // The first apply read "a" and is blocked: only a subscription before the read sees this.
		close(release)
		require.NoError(t, <-started)
		eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 2 })
		require.Equal(t, []any{"a", "b"}, got)
		w.Stop()
	})

	t.Run("a stale notification applies the newer value", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "v0"}}}
		var mu sync.Mutex
		var got []any
		w := newConfigWatcher(c, key, func(raw any) error {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, raw)
			return nil
		}, func(error) {})
		require.NoError(t, w.Start())
		c.set("v1")
		c.set("v2")
		eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return got[len(got)-1] == "v2" })
		before := func() int { mu.Lock(); defer mu.Unlock(); return len(got) }()
		c.notify() // The callback of the change to v1, delivered late.
		eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) > before })
		mu.Lock()
		require.Equal(t, "v2", got[len(got)-1])
		mu.Unlock()
		w.Stop()
	})

	t.Run("a valid update queued during a failing start never applies", func(t *testing.T) {
		c := &client{values: []dynamicconfig.ConstrainedValue{{Value: "bad"}}}
		inFirst := make(chan struct{})
		release := make(chan struct{})
		var applies atomic.Int32
		w := newConfigWatcher(c, key, func(raw any) error {
			if applies.Add(1) == 1 {
				close(inFirst)
				<-release
				return errors.New("invalid")
			}
			return nil
		}, func(error) {})
		started := make(chan error)
		go func() { started <- w.Start() }()
		<-inFirst
		c.set("good") // Its update waits for the lock that the failing start holds.
		for range 1000 {
			runtime.Gosched() // Lets the update reach the lock.
		}
		close(release)
		require.Error(t, <-started)
		for range 1000 {
			runtime.Gosched()
		}
		require.Equal(t, int32(1), applies.Load())
	})
}
