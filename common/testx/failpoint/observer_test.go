package failpoint_test

import (
	"bufio"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type observerSuite struct {
	parallelsuite.Suite[*observerSuite]
}

func TestObserverSuite(t *testing.T) {
	parallelsuite.Run(t, &observerSuite{})
}

var fireAlways = failpoint.Rule{Key: "test.*", ActivationProbability: 1, Probability: 1}

// collector returns an observer function that records events, and a function that stops the
// observer and returns them.
func (s *observerSuite) observe(registry *failpoint.Registry) (stop func() []failpoint.Event) {
	var events []failpoint.Event
	stopObserver := registry.Observe(func(e failpoint.Event) { events = append(events, e) })
	return func() []failpoint.Event {
		s.NoError(stopObserver(context.Background()))
		return events
	}
}

// The trace format is stable: a harness parses it, and recognizes it by its prefix.
func (s *observerSuite) TestTrace() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{
		fireAlways,
		{Key: "scope.*", Scope: tenant.Matches("t1"), ActivationProbability: 1, Probability: 1},
		{Key: "scope.*", ActivationProbability: 0},
	}}))
	var out strings.Builder
	stop := registry.Observe(failpoint.TraceTo(&out))

	testSwitch.Trip(registry)
	testSwitch.Trip(registry)
	scopeSwitch.Trip(registry, tenant.Is("t1"), region.Is("r1"))
	scopeSwitch.Trip(registry, tenant.Is("t2"))
	s.NoError(stop(context.Background()))

	var lines []string
	sc := bufio.NewScanner(strings.NewReader(out.String()))
	for sc.Scan() {
		s.True(strings.HasPrefix(sc.Text(), "CHAOS "), sc.Text())
		lines = append(lines, sc.Text())
	}
	s.Equal([]string{
		`CHAOS event=activation key="test.switch" rule="test.*" active=true`,
		`CHAOS event=fire key="test.switch" scope="" execution=1 action=On rule="test.*"`,
		`CHAOS event=fire key="test.switch" scope="" execution=2 action=On rule="test.*"`,
		`CHAOS event=activation key="scope.a" rule="scope.*" active=true scopematch="tenant=t1"`,
		`CHAOS event=activation key="scope.a" rule="scope.*" active=false`,
		`CHAOS event=fire key="scope.a" scope="tenant=t1,region=r1" execution=1 action=On rule="scope.*" scopematch="tenant=t1"`,
	}, lines)
}

func (s *observerSuite) TestObserverSeesRulesAndFailpoints() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}))
	fp := failpoint.New(scopeSwitch)
	registry.Set(fp, tenant.Matches("t1"))
	fp.On()
	stop := s.observe(registry)

	scopeSwitch.Trip(registry, tenant.Is("t1"))
	testSwitch.Trip(registry)

	s.Equal([]failpoint.Event{
		{Kind: failpoint.EventFire, Name: "scope.a", Scope: "tenant=t1", Action: failpoint.ActionOn},
		{Kind: failpoint.EventActivation, Name: "test.switch", Rule: true, Active: true, Pattern: "test.*"},
		{Kind: failpoint.EventFire, Name: "test.switch", Rule: true, Pattern: "test.*", Execution: 1, Action: failpoint.ActionOn},
	}, stop())
}

func (s *observerSuite) TestObserverSeesTheActionOfAFailpoint() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(intKey)
	registry.Set(fp, failpoint.AnyScope)
	stop := s.observe(registry)

	fp.Return(1)
	_, _ = intKey.Execute(registry)
	fp.Pause(time.Nanosecond)
	_, _ = intKey.Execute(registry)
	fp.Call(func() int { return 2 })
	_, _ = intKey.Execute(registry)

	var actions []failpoint.Action
	for _, e := range stop() {
		actions = append(actions, e.Action)
	}
	s.Equal([]failpoint.Action{failpoint.ActionReturn, failpoint.ActionPause, failpoint.ActionCall}, actions)
}

func (s *observerSuite) TestNoEventsWithoutFires() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "test.*", ActivationProbability: 1}}}))
	stop := s.observe(registry)
	testSwitch.Trip(registry)
	s.Len(stop(), 1, "the activation only")
	// A stopped observer receives nothing, and the registry works without observers.
	s.False(testSwitch.Trip(registry))
}

// Concurrent executions arrive with their activation first and numbered without gaps.
func (s *observerSuite) TestConcurrentExecutions() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}))
	stop := s.observe(registry)
	const goroutines, each = 8, 100
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			for range each {
				testSwitch.Trip(registry)
			}
		})
	}
	wg.Wait()
	events := stop()

	s.Len(events, goroutines*each+1)
	s.Equal(failpoint.EventActivation, events[0].Kind)
	seen := map[uint64]bool{}
	for _, e := range events[1:] {
		s.Equal(failpoint.EventFire, e.Kind)
		seen[e.Execution] = true
	}
	s.Len(seen, goroutines*each)
}

// A slow observer must not slow executions down, and what it misses is counted.
func (s *observerSuite) TestFullQueueDropsEvents() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}))
	release := make(chan struct{})
	var mu sync.Mutex
	var fires, dropped int
	stopObserver := registry.Observe(func(e failpoint.Event) {
		<-release
		mu.Lock()
		defer mu.Unlock()
		switch e.Kind {
		case failpoint.EventFire:
			fires++
		case failpoint.EventDropped:
			dropped += e.Dropped
		default:
		}
	})

	const total = failpoint.ObserverQueueSize + 100
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range total {
			testSwitch.Trip(registry)
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		s.FailNow("executions blocked on a slow observer")
	}
	close(release)
	s.NoError(stopObserver(context.Background()))

	mu.Lock()
	defer mu.Unlock()
	s.Positive(dropped)
	s.Equal(total, fires+dropped)
}

func (s *observerSuite) TestStopGivesUpAtDeadline() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}))
	release := make(chan struct{})
	stopObserver := registry.Observe(func(failpoint.Event) { <-release })
	testSwitch.Trip(registry)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	s.ErrorIs(stopObserver(ctx), context.DeadlineExceeded)
	close(release)
	s.NoError(stopObserver(context.Background()), "stop can be called again")
}

func (s *observerSuite) TestNilObserverPanics() {
	s.Panics(func() { failpoint.NewRegistry().Observe(nil) })
}

// Without an observer a fire costs nothing beyond the draw. AllocsPerRun can't run in a parallel
// test.
func TestFireWithoutObserverAllocatesNothing(t *testing.T) {
	registry := failpoint.NewRegistry()
	if err := registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}); err != nil {
		t.Fatal(err)
	}
	testSwitch.Trip(registry)
	if allocs := testing.AllocsPerRun(100, func() { testSwitch.Trip(registry, tenant.Is("t1")) }); allocs != 0 {
		t.Fatalf("a fire allocated %v times", allocs)
	}
}
