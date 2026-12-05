package failpoint_test

import (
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
		{Key: "scope.*", Scope: tenant.Matches("acme"), ActivationProbability: 1, Probability: 1},
		{Key: "scope.*", ActivationProbability: 0},
	}}))
	fp := failpoint.New(faultKey)
	registry.Set(fp, tenant.Matches("acme"))
	fp.Return(errBoom)
	var out strings.Builder
	stop := registry.Observe(failpoint.TraceTo(&out))

	testSwitch.Trip(registry)
	testSwitch.Trip(registry)
	scopeSwitch.Trip(registry, tenant.Is("acme"), region.Is("r1"))
	scopeSwitch.Trip(registry, tenant.Is("globex"))
	s.ErrorIs(faultKey.Fail(s.Context(), registry, tenant.Is("acme")), errBoom)
	s.NoError(stop(s.Context()))

	s.Equal([]string{
		`CHAOS event=activation key="test.switch" rule="test.*" active=true`,
		`CHAOS event=fire key="test.switch" scope="" execution=1 action=On rule="test.*"`,
		`CHAOS event=fire key="test.switch" scope="" execution=2 action=On rule="test.*"`,
		`CHAOS event=activation key="scope.a" rule="scope.*" active=true scopematch="tenant=acme"`,
		`CHAOS event=activation key="scope.a" rule="scope.*" active=false`,
		`CHAOS event=fire key="scope.a" scope="tenant=acme,region=r1" execution=1 action=On rule="scope.*" scopematch="tenant=acme"`,
		`CHAOS event=fire key="test.error" scope="tenant=acme" execution=0 action=Return`,
	}, strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n"))
}

func (s *observerSuite) TestFaultRuleTrace() {
	for _, tc := range []struct {
		name    string
		key     failpoint.FaultKey
		rule    failpoint.Rule
		wantErr error
		want    string
	}{
		{
			name:    "error",
			key:     errorRuleKey,
			rule:    errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1}),
			wantErr: errBoom,
			want: `CHAOS event=activation key="errrule.a" rule="errrule.a" active=true
CHAOS event=fire key="errrule.a" scope="" execution=1 action=On rule="errrule.a"
`,
		},
		{
			name: "delay",
			key:  delayKey,
			rule: failpoint.Rule{
				Key: "delayrule.normal", ActivationProbability: 1, Probability: 1,
				Delay: &failpoint.DelayRange{Min: time.Nanosecond, Max: time.Nanosecond},
			},
			want: `CHAOS event=activation key="delayrule.normal" rule="delayrule.normal" active=true
CHAOS event=fire key="delayrule.normal" scope="" execution=1 action=On rule="delayrule.normal"
`,
		},
	} {
		s.Run(tc.name, func(s *observerSuite) {
			registry := failpoint.NewRegistry()
			s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{tc.rule}}))
			var out strings.Builder
			stop := registry.Observe(failpoint.TraceTo(&out))

			err := tc.key.Fail(s.Context(), registry)
			s.NoError(stop(s.Context()))
			s.ErrorIs(err, tc.wantErr)
			s.Equal(tc.want, out.String())
		})
	}
}

func (s *observerSuite) TestObserverSeesRulesAndFailpoints() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}))
	fp := failpoint.New(scopeSwitch)
	registry.Set(fp, tenant.Matches("acme"))
	fp.On()
	stop := s.observe(registry)

	scopeSwitch.Trip(registry, tenant.Is("acme"))
	testSwitch.Trip(registry)

	s.Equal([]failpoint.Event{
		{Kind: failpoint.EventFire, Name: "scope.a", Scope: "tenant=acme", Action: failpoint.ActionOn},
		{Kind: failpoint.EventActivation, Name: "test.switch", Rule: true, Active: true, Pattern: "test.*"},
		{Kind: failpoint.EventFire, Name: "test.switch", Rule: true, Pattern: "test.*", Execution: 1, Action: failpoint.ActionOn},
	}, stop())
}

func (s *observerSuite) TestRegisteredActions() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(faultKey)
	registry.Set(fp, failpoint.AnyScope)
	stop := s.observe(registry)

	fp.Return(errBoom)
	s.ErrorIs(faultKey.Fail(s.Context(), registry), errBoom)
	fp.Pause(time.Nanosecond)
	s.NoError(faultKey.Fail(s.Context(), registry))
	fp.CallWith(func(err error) error { return err })
	s.ErrorIs(faultKey.FailWith(s.Context(), registry, errBang), errBang)

	var actions []failpoint.Action
	for _, e := range stop() {
		actions = append(actions, e.Action)
	}
	s.Equal([]failpoint.Action{failpoint.ActionReturn, failpoint.ActionPause, failpoint.ActionCall}, actions)
}

func (s *observerSuite) TestMissEmitsOnlyActivation() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "test.*", ActivationProbability: 1}}}))
	stop := s.observe(registry)
	s.False(testSwitch.Trip(registry))
	s.Equal([]failpoint.Event{
		{Kind: failpoint.EventActivation, Name: "test.switch", Rule: true, Active: true, Pattern: "test.*"},
	}, stop())
}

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
	s.WaitGroup(&wg)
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

// AllocsPerRun cannot run in parallel tests.
//
//nolint:parallelsuitelint // testing.AllocsPerRun requires a sequential test.
func TestFireWithoutObserverAllocatesNothing(t *testing.T) {
	registry := failpoint.NewRegistry()
	if err := registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}); err != nil {
		t.Fatal(err)
	}
	testSwitch.Trip(registry)
	if allocs := testing.AllocsPerRun(100, func() { testSwitch.Trip(registry, tenant.Is("acme")) }); allocs != 0 {
		t.Fatalf("a fire allocated %v times", allocs)
	}
}
