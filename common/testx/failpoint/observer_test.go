package failpoint_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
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

var fireAlways = failpoint.Rule{
	Key:                   "test.*",
	ActivationProbability: 1,
	FireProbability:       1,
	Faults:                []failpoint.Fault{{}},
}

func (s *observerSuite) observe(registry *failpoint.Registry) (stop func() []failpoint.Event) {
	var events []failpoint.Event
	stopObserver := registry.Observe(func(e failpoint.Event) { events = append(events, e) })
	s.T().Cleanup(func() { s.NoError(stopObserver(context.Background())) })
	return func() []failpoint.Event {
		s.NoError(stopObserver(s.Context()))
		return events
	}
}

// The trace format is stable: a harness parses it, and recognizes it by its prefix.
func (s *observerSuite) TestTrace() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{
		fireAlways,
		{
			Key:                   "scope.*",
			Scope:                 tenant.Matches("acme").And(region.Matches("r1")),
			ActivationProbability: 1,
			FireProbability:       1,
			Faults:                []failpoint.Fault{{}},
		},
		{Key: "scope.*", ActivationProbability: 0, Faults: []failpoint.Fault{{}}},
	}}))
	fp := failpoint.New(testFault)
	registry.Set(fp, tenant.Matches("acme"))
	injected := errors.New("boom \"quoted\"\nsecond line")
	fp.Return(injected)
	var out strings.Builder
	stop := registry.Observe(failpoint.TraceTo(&out))

	testSwitch.Trip(registry)
	testSwitch.Trip(registry)
	scopeSwitch.Trip(registry, tenant.Is("acme"), region.Is("r1"))
	scopeSwitch.Trip(registry, tenant.Is("globex"))
	s.ErrorIs(testFault.Fail(s.Context(), registry, tenant.Is("acme")), injected)
	fp.Panic("injected panic", failpoint.Once)
	s.PanicsWithValue("injected panic", func() {
		_ = testFault.Fail(s.Context(), registry, tenant.Is("acme"))
	})
	s.NoError(testFault.Fail(s.Context(), registry, tenant.Is("acme")))
	s.NoError(stop(s.Context()))

	s.Equal([]string{
		`CHAOS event=activation key="test.switch" rule="test.*" active=true`,
		`CHAOS event=fire key="test.switch" scope="" execution=1 action=On rule="test.*"`,
		`CHAOS event=fire key="test.switch" scope="" execution=2 action=On rule="test.*"`,
		`CHAOS event=activation key="scope.a" rule="scope.*" active=true scopematch="region=r1 and tenant=acme"`,
		`CHAOS event=activation key="scope.a" rule="scope.*" active=false`,
		`CHAOS event=fire key="scope.a" scope="tenant=acme,region=r1" execution=1 action=On rule="scope.*" scopematch="region=r1 and tenant=acme"`,
		`CHAOS event=fire key="test.fault" scope="tenant=acme" execution=0 action=Return error="boom \"quoted\"\nsecond line"`,
		`CHAOS event=fire key="test.fault" scope="tenant=acme" execution=0 action=Panic`,
	}, strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n"))
}

func (s *observerSuite) TestFaultRuleTrace() {
	for _, tc := range []struct {
		name    string
		key     failpoint.FaultKey
		rule    failpoint.Rule
		wantErr error
		delay   time.Duration
		action  failpoint.Action
		want    string
	}{
		{
			name: "error",
			key:  errorRuleKey,
			rule: failpoint.Rule{
				Key:                   "errrule.a",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{fault(1, errBoom)},
			},
			wantErr: errBoom,
			action:  failpoint.ActionError,
			want: `CHAOS event=activation key="errrule.a" rule="errrule.a" active=true
CHAOS event=fire key="errrule.a" scope="" execution=1 action=Error rule="errrule.a" error="boom"
`,
		},
		{
			name: "delay",
			key:  testFault,
			rule: failpoint.Rule{
				Key:                   "test.fault",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults: []failpoint.Fault{{
					Delay: &failpoint.Delay{Min: time.Second, Max: time.Second},
				}},
			},
			delay:  time.Second,
			action: failpoint.ActionDelay,
			want: `CHAOS event=activation key="test.fault" rule="test.fault" active=true
CHAOS event=fire key="test.fault" scope="" execution=1 action=Delay rule="test.fault" delay=1s
`,
		},
		{
			name: "error and delay",
			key:  errorRuleKey,
			rule: failpoint.Rule{
				Key:                   "errrule.a",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults: []failpoint.Fault{{
					Errors: []error{errBoom},
					Delay:  &failpoint.Delay{Min: time.Second, Max: time.Second},
				}},
			},
			wantErr: errBoom,
			delay:   time.Second,
			action:  failpoint.ActionError,
			want: `CHAOS event=activation key="errrule.a" rule="errrule.a" active=true
CHAOS event=fire key="errrule.a" scope="" execution=1 action=Error rule="errrule.a" error="boom" delay=1s
`,
		},
	} {
		s.Run(tc.name, func(s *observerSuite) {
			s.Synctest(func(s *observerSuite) {
				registry := failpoint.NewRegistry()
				s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{tc.rule}}))
				var out strings.Builder
				stop := registry.Observe(failpoint.TraceTo(&out))
				events := s.observe(registry)

				err := tc.key.Fail(s.Context(), registry)
				s.NoError(stop(s.Context()))
				s.ErrorIs(err, tc.wantErr)
				s.Equal(tc.want, out.String())
				s.Equal([]failpoint.Event{
					{
						Kind:    failpoint.EventActivation,
						Name:    tc.key.Name(),
						Rule:    true,
						Pattern: string(tc.rule.Key),
						Active:  true,
					},
					{
						Kind:      failpoint.EventFire,
						Name:      tc.key.Name(),
						Rule:      true,
						Pattern:   string(tc.rule.Key),
						Execution: 1,
						Action:    tc.action,
						Err:       tc.wantErr,
						Delay:     tc.delay,
					},
				}, events())
			})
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
		{Kind: failpoint.EventFire, Name: "scope.a", Scope: "tenant=acme", Action: failpoint.ActionReturn},
		{Kind: failpoint.EventActivation, Name: "test.switch", Rule: true, Active: true, Pattern: "test.*"},
		{Kind: failpoint.EventFire, Name: "test.switch", Rule: true, Pattern: "test.*", Execution: 1, Action: failpoint.ActionOn},
	}, stop())
}

func (s *observerSuite) TestObserversStopIndependently() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}))
	stopFirst := s.observe(registry)
	testSwitch.Trip(registry)

	stopSecond := s.observe(registry)
	s.Len(stopFirst(), 2)
	testSwitch.Trip(registry)

	s.Equal([]failpoint.Event{
		{Kind: failpoint.EventFire, Name: "test.switch", Rule: true, Pattern: "test.*", Execution: 2, Action: failpoint.ActionOn},
	}, stopSecond())
	s.Len(stopFirst(), 2)
}

func (s *observerSuite) TestRegisteredActions() {
	for _, tc := range []struct {
		name      string
		configure func(*failpoint.Failpoint[error])
		action    failpoint.Action
		wantErr   error
		injected  error
		delay     time.Duration
	}{
		{
			name:      "return",
			configure: func(fp *failpoint.Failpoint[error]) { fp.Return(errBoom) },
			action:    failpoint.ActionReturn,
			wantErr:   errBoom,
			injected:  errBoom,
		},
		{
			name: "call",
			configure: func(fp *failpoint.Failpoint[error]) {
				fp.CallWith(func(_ context.Context, err error) error { return err })
			},
			action:   failpoint.ActionCall,
			wantErr:  errBang,
			injected: errBang,
		},
		{
			name:      "block",
			configure: func(fp *failpoint.Failpoint[error]) { fp.Block() },
			action:    failpoint.ActionBlock,
			wantErr:   context.Canceled,
		},
		{
			name:      "pause",
			configure: func(fp *failpoint.Failpoint[error]) { fp.Pause(time.Nanosecond) },
			action:    failpoint.ActionPause,
			delay:     time.Nanosecond,
		},
	} {
		s.Run(tc.name, func(s *observerSuite) {
			registry := failpoint.NewRegistry()
			fp := failpoint.New(testFault)
			registry.Set(fp, failpoint.AnyScope)
			tc.configure(fp)
			stop := s.observe(registry)

			ctx := s.Context()
			if tc.action == failpoint.ActionBlock {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			err := testFault.FailWith(ctx, registry, errBang)
			s.ErrorIs(err, tc.wantErr)
			s.Equal([]failpoint.Event{{
				Kind:   failpoint.EventFire,
				Name:   "test.fault",
				Action: tc.action,
				Err:    tc.injected,
				Delay:  tc.delay,
			}}, stop())
		})
	}
}

func (s *observerSuite) TestMissEmitsOnlyActivation() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "test.*", ActivationProbability: 1, Faults: []failpoint.Fault{{}}}}}))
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
	for i := range goroutines {
		scope := tenant.Is(string(rune('a' + i)))
		wg.Go(func() {
			for range each {
				testSwitch.Trip(registry, scope)
			}
		})
	}
	s.WaitGroup(&wg)
	events := stop()

	s.Len(events, goroutines*each+1)
	s.Equal(failpoint.Event{Kind: failpoint.EventActivation, Name: "test.switch", Rule: true, Active: true, Pattern: "test.*"}, events[0])
	last := make(map[string]uint64)
	for _, e := range events[1:] {
		s.Equal(failpoint.EventFire, e.Kind)
		s.Equal(last[e.Scope]+1, e.Execution)
		last[e.Scope] = e.Execution
	}
	s.Len(last, goroutines)
	for _, n := range last {
		s.EqualValues(each, n)
	}
}

func (s *observerSuite) TestFullQueueDropsEvents() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(testSwitch).On()
	registry.Set(fp, failpoint.AnyScope)
	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var fires int
	var out strings.Builder
	trace := failpoint.TraceTo(&out)
	stop := registry.Observe(func(e failpoint.Event) {
		if fires == 0 {
			close(started)
			<-release
		}
		switch e.Kind {
		case failpoint.EventFire:
			fires++
		case failpoint.EventDropped:
			trace(e)
		default:
		}
	})

	const lost = 100
	done := make(chan struct{})
	go func() {
		defer close(done)
		testSwitch.Trip(registry)
		select {
		case <-started:
		case <-release:
			return
		}
		for range failpoint.ObserverQueueSize + lost {
			testSwitch.Trip(registry)
		}
	}()
	s.Rcv(started)
	select {
	case <-done:
	case <-s.Context().Done():
		s.FailNow("executions blocked on a slow observer")
	}
	unblock()
	s.NoError(stop(s.Context()))
	s.Equal(failpoint.ObserverQueueSize+1, fires)
	s.Equal("CHAOS event=dropped count=100\n", out.String())
}

func (s *observerSuite) TestStopGivesUpAtDeadline() {
	s.Synctest(func(s *observerSuite) {
		registry := failpoint.NewRegistry()
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}))
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		var kinds []failpoint.EventKind
		stop := registry.Observe(func(e failpoint.Event) {
			<-release
			kinds = append(kinds, e.Kind)
		})
		testSwitch.Trip(registry)
		synctest.Wait()

		ctx, cancel := context.WithTimeout(s.Context(), time.Second)
		defer cancel()
		s.ErrorIs(stop(ctx), context.DeadlineExceeded)
		unblock()
		s.NoError(stop(s.Context()))
		s.Equal([]failpoint.EventKind{failpoint.EventActivation}, kinds)
	})
}

func (s *observerSuite) TestNilObserverPanics() {
	s.Panics(func() { failpoint.NewRegistry().Observe(nil) })
}

// AllocsPerRun cannot run in parallel tests.
func (s *observerSuite) TestFireWithoutObserverAllocatesNothing(parallelsuite.Sequential) {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{fireAlways}}))
	testSwitch.Trip(registry)
	s.Zero(testing.AllocsPerRun(100, func() { testSwitch.Trip(registry, tenant.Is("acme")) }))
}
