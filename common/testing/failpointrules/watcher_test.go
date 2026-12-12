package failpointrules

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/testx/parallelsuite"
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
	c.mu.Unlock()
	c.notify()
}

func (c *client) subscribers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.callbacks)
}

// pollingClient does not notify, and has the value that a test sets, or none.
type pollingClient struct {
	mu    sync.Mutex
	value any
	set   bool
}

func (c *pollingClient) GetValue(dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.set {
		return nil
	}
	return []dynamicconfig.ConstrainedValue{{Value: c.value}}
}

func (c *pollingClient) update(value any, set bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.value, c.set = value, set
}

// plainClient does not notify.
type plainClient struct{ value any }

func (c plainClient) GetValue(dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
	return []dynamicconfig.ConstrainedValue{
		{Value: "constrained", Constraints: dynamicconfig.Constraints{Namespace: "ns"}},
		{Value: c.value},
	}
}

func values(v ...any) []dynamicconfig.ConstrainedValue {
	var cvs []dynamicconfig.ConstrainedValue
	for _, value := range v {
		cvs = append(cvs, dynamicconfig.ConstrainedValue{Value: value})
	}
	return cvs
}

func constrained(value any) []dynamicconfig.ConstrainedValue {
	return []dynamicconfig.ConstrainedValue{{Value: value, Constraints: dynamicconfig.Constraints{Namespace: "ns"}}}
}

type watcherSuite struct {
	parallelsuite.Suite[*watcherSuite]
}

func TestWatcherSuite(t *testing.T) {
	parallelsuite.Run(t, &watcherSuite{})
}

// recorded returns an apply function that sends each value it applies on the channel.
func recorded() (apply func(any) error, applied chan any) {
	applied = make(chan any, 100)
	return func(raw any) error { applied <- raw; return nil }, applied
}

func (s *watcherSuite) TestApplies() {
	s.Run("the value at start and after each change", func(s *watcherSuite) {
		c := &client{values: values("a")}
		apply, applied := recorded()
		w := newConfigWatcher(c, key, apply, func(error) { s.Fail("unexpected error") })
		s.NoError(w.Start())
		s.Equal("a", s.Rcv(applied))
		c.set("b")
		s.Equal("b", s.Rcv(applied))
		w.Stop()
		s.Zero(c.subscribers())
	})

	s.Run("nil for a setting without a value", func(s *watcherSuite) {
		apply, applied := recorded()
		w := newConfigWatcher(&client{}, key, apply, nil)
		s.NoError(w.Start())
		s.Nil(s.Rcv(applied))
	})

	s.Run("once, from the value without constraints, for a client that does not notify", func(s *watcherSuite) {
		apply, applied := recorded()
		w := newConfigWatcher(plainClient{value: "plain"}, key, apply, nil)
		s.NoError(w.Start())
		s.Equal("plain", s.Rcv(applied))
		w.Stop()
	})

	s.Run("a change or a removal at the next interval, for a client that does not notify", func(s *watcherSuite) {
		s.Synctest(func(s *watcherSuite) {
			c := &pollingClient{}
			c.update("a", true)
			apply, applied := recorded()
			w := newConfigWatcher(c, key, apply, func(error) { s.Fail("unexpected error") })
			w.pollInterval = 10 * time.Second
			s.NoError(w.Start())
			s.Equal("a", s.Rcv(applied))

			c.update("b", true)
			time.Sleep(10 * time.Second) //nolint:forbidigo // advances the fake clock of synctest
			synctest.Wait()
			s.Equal("b", s.Rcv(applied))

			c.update(nil, false)
			time.Sleep(10 * time.Second) //nolint:forbidigo // advances the fake clock of synctest
			synctest.Wait()
			s.Nil(s.Rcv(applied))

			w.Stop()
			c.update("c", true)
			time.Sleep(time.Minute) //nolint:forbidigo // advances the fake clock of synctest
			synctest.Wait()
			s.Empty(applied, "nothing applies after Stop")
		})
	})

	s.Run("a change published while the first apply runs, afterwards", func(s *watcherSuite) {
		c := &client{values: values("a")}
		applied := make(chan any, 100)
		inFirst, release := make(chan struct{}), make(chan struct{})
		w := newConfigWatcher(c, key, func(raw any) error {
			applied <- raw
			if raw == "a" {
				close(inFirst)
				<-release
			}
			return nil
		}, func(error) {})
		started := make(chan error)
		go func() { started <- w.Start() }()
		s.Rcv(inFirst)
		c.set("b") // The first apply read "a" and is blocked: only a subscription before the read sees this.
		close(release)
		s.NoError(s.Rcv(started))
		s.Equal("a", s.Rcv(applied))
		s.Equal("b", s.Rcv(applied))
		w.Stop()
	})

	s.Run("the newer value for a stale notification", func(s *watcherSuite) {
		c := &client{values: values("v0")}
		apply, applied := recorded()
		w := newConfigWatcher(c, key, apply, func(error) {})
		s.NoError(w.Start())
		c.set("v1")
		c.set("v2")
		for s.Rcv(applied) != "v2" {
		}
		c.notify() // The callback of the change to v1, delivered late.
		s.Equal("v2", s.Rcv(applied))
		w.Stop()
	})

	s.Run("one at a time", func(s *watcherSuite) {
		var active, overlap atomic.Int32
		applied := make(chan any, 100)
		c := &client{}
		w := newConfigWatcher(c, key, func(raw any) error {
			if active.Add(1) > 1 {
				overlap.Add(1)
			}
			runtime.Gosched()
			active.Add(-1)
			applied <- raw
			return nil
		}, func(error) {})
		s.NoError(w.Start())
		for i := range 10 {
			c.set(i)
		}
		for range 11 {
			s.Rcv(applied)
		}
		s.Zero(overlap.Load())
		w.Stop()
	})
}

func (s *watcherSuite) TestInvalidValues() {
	s.Run("only constrained values fail the start", func(s *watcherSuite) {
		c := &client{values: constrained("x")}
		w := newConfigWatcher(c, key, func(any) error { s.Fail("applied"); return nil }, func(error) {})
		err := w.Start()
		s.ErrorContains(err, "takes no constraints")
		s.ErrorContains(err, "scope")
		s.Zero(c.subscribers())
	})

	s.Run("only constrained values are an update error", func(s *watcherSuite) {
		c := &client{values: values("a")}
		apply, applied := recorded()
		w := newConfigWatcher(c, key, apply, func(error) {})
		s.NoError(w.Start())
		c.values = constrained("x")
		s.ErrorContains(w.Update(), "takes no constraints")
		s.Equal("a", s.Rcv(applied))
		s.Empty(applied)
		w.Stop()
	})

	s.Run("an invalid value at start fails it and unsubscribes", func(s *watcherSuite) {
		c := &client{values: values("bad")}
		var applies atomic.Int32
		w := newConfigWatcher(c, key, func(any) error { applies.Add(1); return errors.New("invalid") }, func(error) {})
		s.ErrorContains(w.Start(), "invalid")
		s.Zero(c.subscribers())
		s.EqualValues(1, c.cancels.Load())
		c.set("good") // Nobody is subscribed, so nothing is scheduled.
		s.EqualValues(1, applies.Load())
	})

	s.Run("an invalid update is reported and the next valid one applies", func(s *watcherSuite) {
		c := &client{values: values("ok")}
		applied, errs := make(chan any, 100), make(chan error, 100)
		w := newConfigWatcher(c, key, func(raw any) error {
			if raw == "bad" {
				return errors.New("invalid")
			}
			applied <- raw
			return nil
		}, func(err error) { errs <- err })
		s.NoError(w.Start())
		s.Equal("ok", s.Rcv(applied))
		c.set("bad")
		s.ErrorContains(s.Rcv(errs), "invalid")
		c.set("next")
		s.Equal("next", s.Rcv(applied))
		w.Stop()
	})
}

func (s *watcherSuite) TestStop() {
	s.Run("ignores an update after stop", func(s *watcherSuite) {
		c := &client{values: values("a")}
		apply, applied := recorded()
		w := newConfigWatcher(c, key, apply, func(error) {})
		s.NoError(w.Start())
		// A callback that was already scheduled when the configWatcher stopped.
		w.Stop()
		_ = w.Update()
		s.Equal("a", s.Rcv(applied))
		s.Empty(applied)
		w.Stop() // is idempotent
		s.EqualValues(1, c.cancels.Load())
	})

	s.Run("waits for an update that is running, and no apply follows", func(s *watcherSuite) {
		c := &client{values: values("a")}
		inUpdate, release := make(chan struct{}), make(chan struct{})
		var applies atomic.Int32
		w := newConfigWatcher(c, key, func(any) error {
			if applies.Add(1) > 1 {
				close(inUpdate)
				<-release
			}
			return nil
		}, func(error) {})
		s.NoError(w.Start())
		c.set("b")
		s.Rcv(inUpdate)
		stopped := make(chan struct{})
		go func() { w.Stop(); close(stopped) }()
		select {
		case <-stopped:
			s.Fail("Stop returned while an apply was running")
		case <-time.After(20 * time.Millisecond):
		}
		close(release)
		s.Rcv(stopped)
		_ = w.Update()
		s.EqualValues(2, applies.Load())
	})

	s.Run("a valid update queued during a failing start never applies", func(s *watcherSuite) {
		c := &client{values: values("bad")}
		inFirst, release := make(chan struct{}), make(chan struct{})
		var applies atomic.Int32
		w := newConfigWatcher(c, key, func(any) error {
			if applies.Add(1) == 1 {
				close(inFirst)
				<-release
				return errors.New("invalid")
			}
			return nil
		}, func(error) {})
		started := make(chan error)
		go func() { started <- w.Start() }()
		s.Rcv(inFirst)
		c.set("good") // Its update waits for the lock that the failing start holds.
		for range 1000 {
			runtime.Gosched() // Lets the update reach the lock.
		}
		close(release)
		s.Error(s.Rcv(started))
		for range 1000 {
			runtime.Gosched()
		}
		s.EqualValues(1, applies.Load())
	})
}
