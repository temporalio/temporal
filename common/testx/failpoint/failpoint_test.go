package failpoint_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
)

var _ interface {
	RecordMisses()
	MissedScopes() ([]string, bool)
} = (*failpoint.SwitchFailpoint)(nil)

type failpointSuite struct {
	parallelsuite.Suite[*failpointSuite]
}

func TestFailpointSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointSuite{})
}

func (s *failpointSuite) TestContextRegistries() {
	base := s.Context()
	s.Nil(failpoint.Registries(base))
	s.Same(base, failpoint.WithRegistry(base, nil))

	first, second, third := failpoint.NewRegistry(), failpoint.NewRegistry(), failpoint.NewRegistry()
	parent := failpoint.WithRegistry(failpoint.WithRegistry(failpoint.WithRegistry(base, first), second), third)
	left, right := failpoint.NewRegistry(), failpoint.NewRegistry()
	leftCtx := failpoint.WithRegistry(parent, left)
	rightCtx := failpoint.WithRegistry(parent, right)

	registries := failpoint.Registries(leftCtx)
	s.True(slices.Equal([]*failpoint.Registry{first, second, third, left}, registries))
	registries[0] = nil
	registries[3] = right

	s.True(slices.Equal([]*failpoint.Registry{first, second, third, left}, failpoint.Registries(leftCtx)))
	s.True(slices.Equal([]*failpoint.Registry{first, second, third, right}, failpoint.Registries(rightCtx)))
	s.True(slices.Equal([]*failpoint.Registry{first, second, third}, failpoint.Registries(parent)))
}

func (s *failpointSuite) TestFromCtxMarker() {
	marker := failpoint.FromCtx
	s.Panics(func() { failpoint.WithRegistry(s.Context(), marker) })
	s.Panics(func() { marker.Set(failpoint.New(testSwitch).On(), failpoint.AnyScope) })
	s.ErrorContains(marker.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
		Key:                   failpoint.KeyPattern(testSwitch.Name()),
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{{}},
	}}}), "cannot set rules on FromCtx")
	s.False(marker.Configured())
}

func (s *failpointSuite) TestExecuteWithoutRegistry() {
	for _, tc := range []struct {
		name     string
		registry *failpoint.Registry
		attach   bool
	}{
		{name: "FromCtx without attached registries", registry: failpoint.FromCtx},
		{name: "nil registry with attached registries", attach: true},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			ctx := s.Context()
			var observed *registryLookupContext
			if tc.attach {
				registry, fault := registryWithFailpoint(s.T(), testFault)
				fault.Return(errBoom)
				value := failpoint.New(testValue)
				value.Return(openResult{Name: "injected"})
				registry.Set(value, failpoint.AnyScope)
				registry.Set(failpoint.New(testSwitch).On(), failpoint.AnyScope)
				observed = &registryLookupContext{Context: failpoint.WithRegistry(ctx, registry)}
				ctx = observed
			}

			s.NoError(testFault.Fail(ctx, tc.registry))
			s.NoError(testFault.FailWith(ctx, tc.registry, errBoom))
			err, injected := testFault.Execute(ctx, tc.registry)
			s.NoError(err)
			s.False(injected)
			err, injected = testFault.ExecuteWith(ctx, tc.registry, errBoom)
			s.NoError(err)
			s.False(injected)
			value, injected := testValue.Execute(ctx, tc.registry)
			s.Zero(value)
			s.False(injected)
			s.False(testSwitch.Trip(ctx, tc.registry))
			if observed != nil {
				s.Zero(observed.lookups)
			}
		})
	}
}

type registryLookupContext struct {
	context.Context
	lookups int
}

func (c *registryLookupContext) Value(key any) any {
	c.lookups++
	return c.Context.Value(key)
}

func (s *failpointSuite) TestContextRegistryFault() {
	first := failpoint.NewRegistry()
	fp := failpoint.New(testFault)
	fp.Return(errBoom)
	first.Set(fp, tenant.Matches("acme"))
	last, fallback := registryWithFailpoint(s.T(), testFault)
	fallback.Return(errBang)
	ctx := failpoint.WithScope(s.Context(), tenant.Is("acme"))
	ctx = failpoint.WithRegistry(ctx, failpoint.NewRegistry())
	ctx = failpoint.WithRegistry(ctx, first)
	ctx = failpoint.WithRegistry(ctx, last)

	s.ErrorIs(testFault.Fail(ctx, failpoint.FromCtx), errBoom)

	fp.Return(nil)
	err, injected := testFault.Execute(ctx, failpoint.FromCtx)
	s.NoError(err)
	s.True(injected)

	fp.CallWith(func(_ context.Context, err error) error { return err })
	s.ErrorIs(testFault.FailWith(ctx, failpoint.FromCtx, errBoom), errBoom)
	err, injected = testFault.ExecuteWith(ctx, failpoint.FromCtx, errBoom)
	s.ErrorIs(err, errBoom)
	s.True(injected)
	s.Zero(fallback.TotalFires())

	s.ErrorIs(testFault.Fail(ctx, failpoint.FromCtx, tenant.Is("other")), errBang)
	s.ErrorIs(testFault.Fail(ctx, last), errBang)
	s.EqualValues(2, fallback.TotalFires())
}

func (s *failpointSuite) TestContextRegistryValueAndSwitch() {
	first := failpoint.NewRegistry()
	firstValue := failpoint.New(testValue)
	firstValue.Return(openResult{Name: "first"})
	first.Set(firstValue, tenant.Matches("acme"))
	first.Set(failpoint.New(testSwitch).On(failpoint.Once), tenant.Matches("acme"))
	last := failpoint.NewRegistry()
	valueFallback := failpoint.New(testValue)
	valueFallback.Return(openResult{Name: "last"})
	switchFallback := failpoint.New(testSwitch).On()
	last.Set(valueFallback, failpoint.AnyScope)
	last.Set(switchFallback, failpoint.AnyScope)
	ctx := failpoint.WithScope(s.Context(), tenant.Is("acme"))
	ctx = failpoint.WithRegistry(failpoint.WithRegistry(ctx, first), last)

	value, injected := testValue.Execute(ctx, failpoint.FromCtx)
	s.Equal(openResult{Name: "first"}, value)
	s.True(injected)
	s.True(testSwitch.Trip(ctx, failpoint.FromCtx))
	s.Zero(valueFallback.TotalFires())
	s.Zero(switchFallback.TotalFires())

	value, injected = testValue.Execute(ctx, failpoint.FromCtx, tenant.Is("other"))
	s.Equal(openResult{Name: "last"}, value)
	s.True(injected)
	s.True(testSwitch.Trip(ctx, failpoint.FromCtx))
	s.EqualValues(1, switchFallback.TotalFires())
}

func (s *failpointSuite) TestContextSwitchRuleDecidesWhenItDoesNotFire() {
	for _, tc := range []struct {
		name       string
		activation float64
		fire       float64
	}{
		{name: "inactive rule", activation: 0, fire: 1},
		{name: "active rule with no fires", activation: 1, fire: 0},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			first := failpoint.NewRegistry()
			s.NoError(first.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
				Key:                   failpoint.KeyPattern(testSwitch.Name()),
				ActivationProbability: tc.activation,
				FireProbability:       tc.fire,
				Faults:                []failpoint.Fault{{}},
			}}}))
			last := failpoint.NewRegistry()
			fallback := failpoint.New(testSwitch).On()
			last.Set(fallback, failpoint.AnyScope)
			ctx := failpoint.WithRegistry(failpoint.WithRegistry(s.Context(), first), last)

			s.False(testSwitch.Trip(ctx, failpoint.FromCtx))
			s.Zero(fallback.TotalFires())
		})
	}
}

func (s *failpointSuite) TestCanceledContextRegistryHold() {
	s.Synctest(func(s *failpointSuite) {
		first, held := registryWithFailpoint(s.T(), testFault)
		gate := held.Block()
		last, fallback := registryWithFailpoint(s.T(), testFault)
		fallback.Return(errBoom, failpoint.Once)
		ctx, cancel := context.WithCancel(failpoint.WithRegistry(failpoint.WithRegistry(s.Context(), first), last))
		defer cancel()

		type outcome struct {
			err      error
			injected bool
		}
		done := make(chan outcome, 1)
		go func() {
			err, injected := testFault.Execute(ctx, failpoint.FromCtx)
			done <- outcome{err, injected}
		}()
		s.NoError(gate.WaitBlocked(s.Context()))
		cancel()
		got := s.Rcv(done)
		s.ErrorIs(got.err, context.Canceled)
		s.False(got.injected)
		s.Zero(fallback.TotalFires())
	})
}

func (s *failpointSuite) TestOnAndDisable() {
	fp := failpoint.New(testSwitch)
	s.False(fp.IsOn())

	s.Same(fp, fp.On(), "On returns the failpoint, so it chains")
	s.True(fp.IsOn())

	fp.Disable()
	s.False(fp.IsOn())
}

func (s *failpointSuite) TestTotalFires() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(testSwitch)
	registry.Set(fp, failpoint.AnyScope)

	s.False(testSwitch.Trip(s.Context(), registry), "a switch that is off does not trip")
	s.Zero(fp.TotalFires())

	fp.On()
	s.True(testSwitch.Trip(s.Context(), registry))
	s.True(testSwitch.Trip(s.Context(), registry))
	s.EqualValues(2, fp.TotalFires())

	fp.Disable()
	s.False(testSwitch.Trip(s.Context(), registry), "a switch that was disabled does not trip")
	s.EqualValues(2, fp.TotalFires(), "disabling keeps the count")
}

func (s *failpointSuite) TestRecurrence() {
	s.Run("Once with Return and Call", func(s *failpointSuite) {
		for _, tc := range []struct {
			name      string
			configure func(*failpoint.Failpoint[error])
		}{
			{"return", func(fp *failpoint.Failpoint[error]) { fp.Return(errBoom, failpoint.Once) }},
			{"call", func(fp *failpoint.Failpoint[error]) {
				fp.Call(func(context.Context) error { return errBoom }, failpoint.Once)
			}},
			{"call with argument", func(fp *failpoint.Failpoint[error]) {
				fp.CallWith(func(_ context.Context, err error) error { return err }, failpoint.Once)
			}},
		} {
			s.Run(tc.name, func(s *failpointSuite) {
				registry, fp := registryWithFailpoint(s.T(), testFault)
				tc.configure(fp)
				s.ErrorIs(testFault.FailWith(s.Context(), registry, errBoom), errBoom)
				s.NoError(testFault.FailWith(s.Context(), registry, errBoom))
				s.EqualValues(1, fp.TotalFires())
			})
		}

		s.Run("rearm", func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			fp.Return(errBoom, failpoint.Once)
			s.ErrorIs(testFault.Fail(s.Context(), registry), errBoom)
			s.NoError(testFault.Fail(s.Context(), registry))

			fp.Return(errBang)
			s.ErrorIs(testFault.Fail(s.Context(), registry), errBang)
			s.ErrorIs(testFault.Fail(s.Context(), registry), errBang)
			s.EqualValues(3, fp.TotalFires())
		})
	})

	s.Run("Once with concurrent executions", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testSwitch)
		fp.On(failpoint.Once)
		const executions = 16
		start := make(chan struct{})
		results := make(chan bool, executions)
		var wg sync.WaitGroup
		for range executions {
			wg.Go(func() {
				<-start
				results <- testSwitch.Trip(s.Context(), registry)
			})
		}
		close(start)
		s.Join(&wg)
		close(results)

		var trips int
		for tripped := range results {
			if tripped {
				trips++
			}
		}
		s.Equal(1, trips)
		s.EqualValues(1, fp.TotalFires())
		s.False(fp.IsOn())
	})

	s.Run("Times", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testFault)
		fp.Return(errBoom, failpoint.Times(3))
		for range 3 {
			s.ErrorIs(testFault.Fail(s.Context(), registry), errBoom)
		}
		s.NoError(testFault.Fail(s.Context(), registry))
		s.EqualValues(3, fp.TotalFires())
	})

	s.Run("Once with a hold", func(s *failpointSuite) {
		for _, action := range []string{"block", "pause"} {
			s.Run(action, func(s *failpointSuite) {
				s.Synctest(func(s *failpointSuite) {
					registry, fp := registryWithFailpoint(s.T(), testFault)
					defer fp.Disable()
					var waitBlocked func(context.Context) error
					if action == "block" {
						waitBlocked = fp.Block(failpoint.Once).WaitBlocked
					} else {
						fp.Pause(time.Minute, failpoint.Once)
					}

					first, second := make(chan error, 1), make(chan error, 1)
					start := time.Now()
					s.Go(func(s *failpointSuite) { s.Snd(first, testFault.Fail(s.Context(), registry)) })
					synctest.Wait()
					if waitBlocked != nil {
						s.NoError(waitBlocked(s.Context()))
					}
					s.Empty(first)

					s.Go(func(s *failpointSuite) { s.Snd(second, testFault.Fail(s.Context(), registry)) })
					synctest.Wait()
					s.Len(second, 1)
					s.NoError(s.Rcv(second))
					s.Empty(first)
					s.EqualValues(1, fp.TotalFires())

					if action == "block" {
						fp.Disable()
						synctest.Wait()
						s.Len(first, 1)
						s.NoError(s.Rcv(first))
					} else {
						s.NoError(s.Rcv(first))
						s.Equal(time.Minute, time.Since(start))
					}
				})
			})
		}
	})
}

func (s *failpointSuite) TestWhen() {
	for _, tc := range []struct {
		name      string
		action    failpoint.Action
		configure func(*failpoint.Failpoint[error], ...failpoint.Option)
	}{
		{
			name:   "return",
			action: failpoint.ActionReturn,
			configure: func(fp *failpoint.Failpoint[error], opts ...failpoint.Option) {
				fp.Return(errBoom, opts...)
			},
		},
		{
			name:   "call",
			action: failpoint.ActionCall,
			configure: func(fp *failpoint.Failpoint[error], opts ...failpoint.Option) {
				fp.Call(func(context.Context) error { return errBoom }, opts...)
			},
		},
		{
			name:   "call with argument",
			action: failpoint.ActionCall,
			configure: func(fp *failpoint.Failpoint[error], opts ...failpoint.Option) {
				fp.CallWith(func(_ context.Context, _ int) error { return errBoom }, opts...)
			},
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			var events []failpoint.Event
			defer registry.OnEvent(func(_ context.Context, event failpoint.Event) { events = append(events, event) })()
			tc.configure(fp, failpoint.When(func(n int) bool { return n == 42 }), failpoint.Once)

			s.NoError(testFault.FailWith(s.Context(), registry, 1))
			s.NoError(testFault.FailWith(s.Context(), registry, "42"))
			s.NoError(testFault.Fail(s.Context(), registry))
			s.Zero(fp.TotalFires())
			s.ErrorIs(testFault.FailWith(s.Context(), registry, 42), errBoom)
			s.NoError(testFault.FailWith(s.Context(), registry, 42))
			s.EqualValues(1, fp.TotalFires())

			s.Equal([]failpoint.Event{
				failpoint.Fire{
					KeyName: testFault.Name(),
					Action:  tc.action,
					Err:     errBoom,
				},
			}, events)
		})
	}
}

func (s *failpointSuite) TestWhenOfActionConfiguredDuringExecution() {
	registry, fp := registryWithFailpoint(s.T(), testFault)
	fp.Return(errBoom, failpoint.Once)

	// An execution that saw an action without predicates cannot claim a replacement that has them.
	s.False(failpoint.ClaimAfter(registry, fp, 1, func() {
		fp.Return(errBoom, failpoint.When(func(n int) bool { return n == 42 }), failpoint.Once)
	}))
	s.NoError(testFault.FailWith(s.Context(), registry, 1))
	s.Zero(fp.TotalFires())
	s.ErrorIs(testFault.FailWith(s.Context(), registry, 42), errBoom)
}

func (s *failpointSuite) TestPanic() {
	value := struct{ code int }{code: 42}
	s.Run("fault key repeats until disabled", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testFault)
		fp.Panic(value)
		for range 2 {
			s.PanicsWithValue(value, func() { _ = testFault.Fail(s.Context(), registry) })
		}
		fp.Disable()
		s.NoError(testFault.Fail(s.Context(), registry))
		s.EqualValues(2, fp.TotalFires())
	})
	s.Run("switch panics once", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testSwitch)
		fp.Panic(value, failpoint.Once)
		s.PanicsWithValue(value, func() { testSwitch.Trip(s.Context(), registry) })
		s.False(testSwitch.Trip(s.Context(), registry))
		s.EqualValues(1, fp.TotalFires())
	})
	s.Run("rejected and spent panics fall through", func(s *failpointSuite) {
		registry, general := registryWithFailpoint(s.T(), testFault)
		general.Return(errBang)
		scoped := failpoint.New(testFault)
		registry.Set(scoped, tenant.Matches("acme"))
		scoped.Panic(value, failpoint.Once, failpoint.When(func(arg int) bool { return arg == 42 }))

		s.ErrorIs(testFault.FailWith(s.Context(), registry, 1, tenant.Is("acme")), errBang)
		s.Zero(scoped.TotalFires())
		s.PanicsWithValue(value, func() { _ = testFault.FailWith(s.Context(), registry, 42, tenant.Is("acme")) })
		s.ErrorIs(testFault.FailWith(s.Context(), registry, 42, tenant.Is("acme")), errBang)
		s.EqualValues(1, scoped.TotalFires())
	})
}

func (s *failpointSuite) TestFail() {
	injected := errors.New("injected")
	for _, tc := range []struct {
		name      string
		configure func(*failpoint.Failpoint[error])
		scope     string
		want      error
	}{
		{
			name:  "disabled",
			scope: "acme",
		},
		{
			name:      "return",
			configure: func(fp *failpoint.Failpoint[error]) { fp.Return(injected) },
			scope:     "acme",
			want:      injected,
		},
		{
			name:      "explicit nil",
			configure: func(fp *failpoint.Failpoint[error]) { fp.Return(nil) },
			scope:     "acme",
		},
		{
			name:      "scope does not match",
			configure: func(fp *failpoint.Failpoint[error]) { fp.Return(injected) },
			scope:     "globex",
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			fp := failpoint.New(testFault)
			registry.Set(fp, tenant.Matches("acme"))
			if tc.configure != nil {
				tc.configure(fp)
			}
			s.ErrorIs(testFault.Fail(s.Context(), registry, tenant.Is(tc.scope)), tc.want)
		})
	}
	s.Run("nil registry", func(s *failpointSuite) {
		s.NoError(testFault.Fail(s.Context(), nil))
	})
}

func (s *failpointSuite) TestCall() {
	s.Run("fault passes the execution context and ignores the argument", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testFault)
		injected := errors.New("injected")
		ctx := s.Context()
		fp.Call(func(got context.Context) error {
			s.Same(ctx, got)
			return injected
		})
		s.ErrorIs(testFault.FailWith(ctx, registry, 21), injected)
	})

	s.Run("callbacks overlap and can delete their registration", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testFault)
		injected := errors.New("injected")
		ctx := s.Context()

		// The callback reports that it started, waits for the release, and deletes the registration.
		release, cancel := context.WithCancel(ctx)
		defer cancel()
		arrived := make(chan struct{}, 2)
		fp.Call(func(context.Context) error {
			arrived <- struct{}{}
			<-release.Done()
			registry.Delete(testFault, failpoint.AnyScope)
			return injected
		})

		// Two executions run their callbacks at the same time.
		done := make(chan error, 2)
		for range 2 {
			go func() { done <- testFault.Fail(ctx, registry) }()
		}
		for range 2 {
			s.Rcv(arrived)
		}

		// Both finish after the release, although the first one to finish deleted the registration.
		cancel()
		for range 2 {
			s.ErrorIs(s.Rcv(done), injected)
		}
		s.NoError(testFault.Fail(ctx, registry), "the registration is gone")
	})
}

func (s *failpointSuite) TestCallWith() {
	for _, tc := range []struct {
		name string
		arg  any
		want string
	}{
		{
			name: "matching type",
			arg:  21,
			want: "argument 21",
		},
		{
			name: "no argument",
			want: "argument 0",
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			ctx := s.Context()
			fp.CallWith(func(got context.Context, n int) error {
				s.Same(ctx, got)
				return fmt.Errorf("argument %d", n)
			})
			if tc.arg == nil {
				s.EqualError(testFault.Fail(ctx, registry), tc.want)
				return
			}
			s.EqualError(testFault.FailWith(ctx, registry, tc.arg), tc.want)
		})
	}

	s.Run("different type panics", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testFault)
		fp.CallWith(func(context.Context, int) error { return nil })
		s.PanicsWithValue("failpoint: callback argument has type string, want int", func() {
			_ = testFault.FailWith(s.Context(), registry, "21")
		})
	})
}

func (s *failpointSuite) TestBlock() {
	s.Run("retired at configuration", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			fp := failpoint.New(testFault)
			waitBlocked := fp.Block(failpoint.Times(0)).WaitBlocked
			ctx, cancel := context.WithTimeout(s.Context(), time.Second)
			defer cancel()
			s.ErrorIs(waitBlocked(ctx), failpoint.ErrNotBlocked)
			fp.Disable()
		})
	})

	s.Run("wait before and after arrival", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			waitBlocked := fp.Block().WaitBlocked
			defer fp.Disable()

			// The wait function waits until an execution arrives.
			ctx := s.Context()
			waited := make(chan error, 1)
			go func() { waited <- waitBlocked(ctx) }()
			synctest.Wait()
			s.Empty(waited, "no execution has arrived")

			// Two executions arrive and are held by the block.
			done := make(chan error, 2)
			for range 2 {
				go func() { done <- testFault.Fail(ctx, registry) }()
			}
			synctest.Wait()

			// The arrival ends the wait, and later calls return at once.
			s.NoError(s.Rcv(waited))
			s.NoError(waitBlocked(s.Context()))
			s.Empty(done, "both executions are held")
			s.EqualValues(2, fp.TotalFires())

			// Disabling releases the held executions without an error.
			fp.Disable()
			s.NoError(s.Rcv(done))
			s.NoError(s.Rcv(done))
		})
	})

	for _, tc := range []struct {
		name    string
		release func(*failpoint.Failpoint[error], context.CancelFunc)
		want    error
	}{
		{
			name:    "disable before arrival",
			release: func(fp *failpoint.Failpoint[error], _ context.CancelFunc) { fp.Disable() },
			want:    failpoint.ErrNotBlocked,
		},
		{
			name:    "rearm before arrival",
			release: func(fp *failpoint.Failpoint[error], _ context.CancelFunc) { fp.Block() },
			want:    failpoint.ErrNotBlocked,
		},
		{
			name:    "context canceled",
			release: func(_ *failpoint.Failpoint[error], cancel context.CancelFunc) { cancel() },
			want:    context.Canceled,
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			s.Synctest(func(s *failpointSuite) {
				// A block that no execution arrives at.
				fp := failpoint.New(testFault)
				waitBlocked := fp.Block().WaitBlocked
				defer fp.Disable()

				// The wait function is called and keeps waiting.
				ctx, cancel := context.WithCancel(s.Context())
				defer cancel()
				waited := make(chan error, 1)
				go func() { waited <- waitBlocked(ctx) }()
				synctest.Wait()

				// The test case ends the wait without an arrival.
				tc.release(fp, cancel)
				s.ErrorIs(s.Rcv(waited), tc.want)
			})
		})
	}
}

func (s *failpointSuite) TestPause() {
	for _, tc := range []struct {
		name     string
		duration time.Duration
		timeout  time.Duration
		wantWait time.Duration
		wantErr  error
	}{
		{
			name:     "duration elapsed",
			duration: time.Minute,
			timeout:  time.Hour,
			wantWait: time.Minute,
		},
		{
			name:     "context ended",
			duration: time.Hour,
			timeout:  time.Minute,
			wantWait: time.Minute,
			wantErr:  context.DeadlineExceeded,
		},
		{
			name:    "zero duration",
			timeout: time.Minute,
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			s.Synctest(func(s *failpointSuite) {
				registry, fp := registryWithFailpoint(s.T(), testFault)
				fp.Pause(tc.duration)
				ctx, cancel := context.WithTimeout(s.Context(), tc.timeout)
				defer cancel()

				start := time.Now()
				s.ErrorIs(testFault.Fail(ctx, registry), tc.wantErr)
				s.Equal(tc.wantWait, time.Since(start))
			})
		})
	}

	s.Run("each execution has its own pause", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			fp.Pause(time.Minute)
			start := time.Now()

			// The first execution is paused.
			first, second := make(chan error, 1), make(chan error, 1)
			s.Go(func(s *failpointSuite) { s.Snd(first, testFault.Fail(s.Context(), registry)) })
			synctest.Wait()
			s.Empty(first)

			// A second execution starts a second later and has its own pause.
			<-time.After(time.Second)
			s.Go(func(s *failpointSuite) { s.Snd(second, testFault.Fail(s.Context(), registry)) })
			synctest.Wait()

			// Each pause lasts a minute from its own start.
			s.NoError(s.Rcv(first))
			s.Equal(time.Minute, time.Since(start))
			s.Empty(second)
			s.NoError(s.Rcv(second))
			s.Equal(time.Minute+time.Second, time.Since(start))
		})
	})
}

func (s *failpointSuite) TestValueKey() {
	injected := openResult{Name: "injected", Err: errBoom}

	s.Run("no failpoint injects nothing", func(s *failpointSuite) {
		registry, _ := registryWithFailpoint(s.T(), testValue)
		value, ok := testValue.Execute(s.Context(), registry)
		s.False(ok)
		s.Zero(value)
		value, ok = testValue.Execute(s.Context(), nil)
		s.False(ok)
		s.Zero(value)
	})

	s.Run("return and call inject a value", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testValue)
		fp.Return(injected)
		value, ok := testValue.Execute(s.Context(), registry)
		s.True(ok)
		s.Equal(injected, value)

		fp.Call(func(context.Context) openResult { return openResult{Name: "computed"} })
		value, ok = testValue.Execute(s.Context(), registry)
		s.True(ok)
		s.Equal(openResult{Name: "computed"}, value)
		s.EqualValues(2, fp.TotalFires())
	})

	s.Run("once injects once", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testValue)
		fp.Return(injected, failpoint.Once)
		_, ok := testValue.Execute(s.Context(), registry)
		s.True(ok)
		_, ok = testValue.Execute(s.Context(), registry)
		s.False(ok)
	})

	s.Run("the most specific scope decides", func(s *failpointSuite) {
		registry, general := registryWithFailpoint(s.T(), testValue)
		general.Return(openResult{Name: "general"})
		scoped := failpoint.New(testValue)
		scoped.Return(injected)
		registry.Set(scoped, tenant.Matches("acme"))
		value, ok := testValue.Execute(s.Context(), registry, tenant.Is("acme"))
		s.True(ok)
		s.Equal(injected, value)
		value, ok = testValue.Execute(s.Context(), registry, tenant.Is("other"))
		s.True(ok)
		s.Equal(openResult{Name: "general"}, value)
	})

	s.Run("a hold lets the execution go on without a value", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testValue)
			gate := fp.Block()
			done := make(chan bool, 1)
			go func() {
				_, ok := testValue.Execute(s.Context(), registry)
				done <- ok
			}()
			s.NoError(gate.WaitBlocked(s.Context()))
			gate.UnblockOne(nil)
			s.False(s.Rcv(done))

			fp.Pause(time.Second)
			_, ok := testValue.Execute(s.Context(), registry)
			s.False(ok)
		})
	})

	s.Run("a canceled context ends a hold without a value", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testValue)
			waitBlocked := fp.Block().WaitBlocked
			ctx, cancel := context.WithCancel(s.Context())
			done := make(chan bool, 1)
			go func() {
				_, ok := testValue.Execute(ctx, registry)
				done <- ok
			}()
			s.NoError(waitBlocked(s.Context()))
			cancel()
			s.False(s.Rcv(done))
		})
	})

	s.Run("a canceled hold does not consume a context fallback", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			first, held := registryWithFailpoint(s.T(), testValue)
			gate := held.Block()
			last, fallback := registryWithFailpoint(s.T(), testValue)
			fallback.Return(injected, failpoint.Once)
			ctx, cancel := context.WithCancel(failpoint.WithRegistry(failpoint.WithRegistry(s.Context(), first), last))
			defer cancel()

			done := make(chan bool, 1)
			go func() {
				_, ok := testValue.Execute(ctx, failpoint.FromCtx)
				done <- ok
			}()
			s.NoError(gate.WaitBlocked(s.Context()))
			cancel()
			s.False(s.Rcv(done))
			s.Zero(fallback.TotalFires())
		})
	})

	s.Run("a panic panics", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testValue)
		fp.Panic("boom")
		s.PanicsWithValue("boom", func() { _, _ = testValue.Execute(s.Context(), registry) })
	})

	s.Run("a rule cannot name it", func(s *failpointSuite) {
		spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{Key: testValue.Name(), ActivationProbability: new(1.0), FireProbability: new(1.0)}}}
		_, err := spec.Resolve(nil, 0)
		s.ErrorContains(err, "not declared")
		_, known, found := strings.Cut(err.Error(), "declared keys:")
		s.True(found)
		s.NotContains(known, testValue.Name())
	})

	s.Run("it is declared but neither listed nor looked up", func(s *failpointSuite) {
		for _, info := range failpoint.Keys() {
			s.NotEqual(testValue.Name(), info.Name)
		}
		_, ok := failpoint.LookupKey(testValue.Name())
		s.False(ok)
	})
}

func (s *failpointSuite) TestFaultKeyExecute() {
	s.Run("nothing injected", func(s *failpointSuite) {
		registry, _ := registryWithFailpoint(s.T(), testFault)
		err, fired := testFault.Execute(s.Context(), registry)
		s.False(fired)
		s.NoError(err)
		err, fired = testFault.Execute(s.Context(), nil)
		s.False(fired)
		s.NoError(err)
	})

	s.Run("an injected nil error is injected", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testFault)
		fp.Return(nil)
		err, fired := testFault.Execute(s.Context(), registry)
		s.True(fired)
		s.NoError(err)
		s.NoError(testFault.Fail(s.Context(), registry))
	})

	s.Run("a hold lets the call go on without an injection", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			gate := fp.Block()
			type outcome struct {
				injected bool
				err      error
			}
			done := make(chan outcome, 1)
			go func() {
				err, injected := testFault.Execute(s.Context(), registry)
				done <- outcome{injected, err}
			}()
			s.NoError(gate.WaitBlocked(s.Context()))
			gate.UnblockOne(nil)
			s.Equal(outcome{}, s.Rcv(done))

			// An error that releases the execution is the outcome of the call. Fail returns it too.
			go func() {
				err, injected := testFault.Execute(s.Context(), registry)
				done <- outcome{injected, err}
			}()
			s.NoError(gate.WaitBlocked(s.Context()))
			gate.UnblockOne(errBoom)
			got := s.Rcv(done)
			s.True(got.injected)
			s.ErrorIs(got.err, errBoom)
			failed := make(chan error, 1)
			go func() { failed <- testFault.Fail(s.Context(), registry) }()
			s.NoError(gate.WaitBlocked(s.Context()))
			gate.UnblockOne(errBoom)
			s.ErrorIs(s.Rcv(failed), errBoom)

			// A context that ends while the call is held is no injection.
			ended, cancel := context.WithCancel(s.Context())
			canceled := make(chan outcome, 1)
			go func() {
				err, injected := testFault.Execute(ended, registry)
				canceled <- outcome{injected, err}
			}()
			s.NoError(gate.WaitBlocked(s.Context()))
			cancel()
			got = s.Rcv(canceled)
			s.False(got.injected)
			s.ErrorIs(got.err, context.Canceled)

			fp.Pause(time.Second)
			err, fired := testFault.Execute(s.Context(), registry)
			s.False(fired)
			s.NoError(err)
		})
	})

	s.Run("an injected error", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testFault)
		fp.Return(errBoom, failpoint.Once)
		err, fired := testFault.Execute(s.Context(), registry)
		s.True(fired)
		s.ErrorIs(err, errBoom)
		// The spent failpoint no longer fires.
		err, fired = testFault.Execute(s.Context(), registry)
		s.False(fired)
		s.NoError(err)
	})

	s.Run("an argument for the callback", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(s.T(), testFault)
		fp.CallWith(func(_ context.Context, n int) error {
			if n == 42 {
				return errBoom
			}
			return nil
		})
		err, fired := testFault.ExecuteWith(s.Context(), registry, 42)
		s.True(fired)
		s.ErrorIs(err, errBoom)
		err, fired = testFault.ExecuteWith(s.Context(), registry, 1)
		s.True(fired)
		s.NoError(err)
	})

	s.Run("a rule", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		s.NoError(registry.SetRules(failpoint.RuleSet{
			Rules: []failpoint.Rule{{
				Key:                   failpoint.KeyPattern(testFault.Name()),
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{{Errors: []error{errBoom}}},
			}},
		}))
		err, fired := testFault.Execute(s.Context(), registry)
		s.True(fired)
		s.ErrorIs(err, errBoom)
	})
}

func (s *failpointSuite) TestGate() {
	s.Run("releases one execution at a time", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			gate := fp.Block()
			defer fp.Disable()
			events := make(chan failpoint.Event, 2)
			defer registry.OnEvent(func(_ context.Context, event failpoint.Event) { events <- event })()

			first, second := make(chan error, 1), make(chan error, 1)
			go func() { first <- testFault.Fail(s.Context(), registry) }()
			s.NoError(gate.WaitBlocked(s.Context()))
			go func() { second <- testFault.Fail(s.Context(), registry) }()
			synctest.Wait()
			s.EqualValues(2, fp.TotalFires())
			for range 2 {
				s.Equal(failpoint.Fire{KeyName: testFault.Name(), Action: failpoint.ActionBlock}, s.Rcv(events))
			}
			s.Empty(first)
			s.Empty(second)

			// The longest-waiting execution is released first, with the error that the test chose.
			gate.UnblockOne(errBoom)
			synctest.Wait()
			s.Len(first, 1)
			s.ErrorIs(s.Rcv(first), errBoom)
			s.Empty(second)
			gate.UnblockOne(nil)
			s.NoError(s.Rcv(second))
		})
	})

	s.Run("the failpoint releases and waits on its current gate", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			s.ErrorIs(fp.WaitBlocked(s.Context()), failpoint.ErrNotBlocked)
			s.Rcv(fp.Blocked())
			fp.UnblockOne(nil)

			fp.Block()
			defer fp.Disable()
			held := fp.Blocked()
			result := make(chan error, 1)
			go func() { result <- testFault.Fail(s.Context(), registry) }()
			s.NoError(fp.WaitBlocked(s.Context()))
			s.Rcv(held)
			s.Empty(result)

			fp.UnblockOne(errBoom)
			s.ErrorIs(s.Rcv(result), errBoom)

			fp.Disable()
			s.ErrorIs(fp.WaitBlocked(s.Context()), failpoint.ErrNotBlocked)
		})
	})

	s.Run("drops a canceled execution and disabling releases the rest", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			gate := fp.Block()
			defer fp.Disable()

			canceled, cancel := context.WithCancel(s.Context())
			defer cancel()
			first := make(chan error, 1)
			go func() { first <- testFault.Fail(canceled, registry) }()
			s.NoError(gate.WaitBlocked(s.Context()))
			synctest.Wait()
			s.Empty(first)
			cancel()
			s.ErrorIs(s.Rcv(first), context.Canceled)

			// The canceled execution left the gate, so a release goes to the next one.
			pending := make(chan error, 2)
			for range 2 {
				go func() { pending <- testFault.Fail(s.Context(), registry) }()
			}
			synctest.Wait()
			gate.UnblockOne(errBang)
			s.ErrorIs(s.Rcv(pending), errBang)
			s.Empty(pending)

			// Disabling releases the execution that is still held, and waiting for another ends at once.
			fp.Disable()
			s.NoError(s.Rcv(pending))
			s.ErrorIs(gate.WaitBlocked(s.Context()), failpoint.ErrNotBlocked)
		})
	})

	s.Run("skips a canceled waiter still queued when releasing one", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			gate := fp.Block(failpoint.Times(2))
			defer fp.Disable()

			firstCtx, cancelFirst := context.WithCancel(s.Context())
			defer cancelFirst()
			resumeCtx, resumeFirst := context.WithCancel(s.Context())
			defer resumeFirst()
			firstQueued := make(chan struct{})
			defer registry.OnEvent(func(ctx context.Context, _ failpoint.Event) {
				if ctx == firstCtx {
					// Pause after enqueueing so the first execution cannot remove itself on cancellation.
					close(firstQueued)
					<-resumeCtx.Done()
				}
			})()

			first, second := make(chan error, 1), make(chan error, 1)
			go func() { first <- testFault.Fail(firstCtx, registry) }()
			s.Rcv(firstQueued)
			go func() { second <- testFault.Fail(s.Context(), registry) }()
			synctest.Wait()
			s.EqualValues(2, fp.TotalFires())

			cancelFirst()
			gate.UnblockOne(errBang)
			s.ErrorIs(s.Rcv(second), errBang)
			resumeFirst()
			s.ErrorIs(s.Rcv(first), context.Canceled)
			s.ErrorIs(gate.WaitBlocked(s.Context()), failpoint.ErrNotBlocked)
		})
	})

	s.Run("tells in a select when it holds an execution", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			gate := fp.Block()
			defer fp.Disable()

			// Nothing is held, so waiting ends with the context.
			waitCtx, cancelWait := context.WithCancel(s.Context())
			cancelWait()
			s.ErrorIs(gate.WaitBlocked(waitCtx), context.Canceled)

			// Blocked waits for the next arrival while nothing is held, and is closed at once while something is.
			next := gate.Blocked()
			select {
			case <-next:
				s.FailNow("Blocked was closed with nothing held")
			default:
			}
			first, second := make(chan error, 1), make(chan error, 1)
			go func() { first <- testFault.Fail(s.Context(), registry) }()
			s.Rcv(next)
			s.Rcv(gate.Blocked())

			// After a release, the gate holds nothing again until the next arrival.
			gate.UnblockOne(nil)
			s.NoError(s.Rcv(first))
			next = gate.Blocked()
			select {
			case <-next:
				s.FailNow("Blocked was closed after the release")
			default:
			}
			go func() { second <- testFault.Fail(s.Context(), registry) }()
			s.NoError(gate.WaitBlocked(s.Context()))
			s.Rcv(next)
			fp.Disable()
			s.NoError(s.Rcv(second))

			// A gate of a disabled failpoint holds nothing for good, so waiting does not block.
			s.Rcv(gate.Blocked())
			s.ErrorIs(gate.WaitBlocked(s.Context()), failpoint.ErrNotBlocked)
		})
	})

	s.Run("falls through for an execution a When predicate rejects", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, general := registryWithFailpoint(s.T(), testFault)
			general.Return(errBang)
			scoped := failpoint.New(testFault)
			registry.Set(scoped, tenant.Matches("acme"))
			gate := scoped.Block(failpoint.Once, failpoint.When(func(arg int) bool { return arg == 42 }))
			defer scoped.Disable()

			s.ErrorIs(testFault.FailWith(s.Context(), registry, 1, tenant.Is("acme")), errBang)
			s.Zero(scoped.TotalFires())

			done := make(chan error, 1)
			go func() { done <- testFault.FailWith(s.Context(), registry, 42, tenant.Is("acme")) }()
			s.NoError(gate.WaitBlocked(s.Context()))
			s.ErrorIs(testFault.FailWith(s.Context(), registry, 42, tenant.Is("acme")), errBang)
			gate.UnblockOne(nil)
			s.NoError(s.Rcv(done))
			s.EqualValues(1, scoped.TotalFires())
		})
	})

	s.Run("an execution whose context ended before arrival leaves a once block armed", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			gate := fp.Block(failpoint.Once)
			defer fp.Disable()

			ended, cancel := context.WithCancel(s.Context())
			cancel()
			s.ErrorIs(testFault.Fail(ended, registry), context.Canceled)
			s.Zero(fp.TotalFires())

			// Nothing is held, so neither a wait nor a release finds the execution.
			s.ErrorIs(gate.WaitBlocked(ended), context.Canceled)
			next := gate.Blocked()
			select {
			case <-next:
				s.FailNow("Blocked was closed by an execution that was never held")
			default:
			}
			s.False(gate.UnblockOne(errBoom))

			done := make(chan error, 1)
			ctx := s.Context()
			go func() { done <- testFault.Fail(ctx, registry) }()
			s.NoError(gate.WaitBlocked(ctx))
			s.True(gate.UnblockOne(errBoom))
			s.ErrorIs(s.Rcv(done), errBoom)
			s.EqualValues(1, fp.TotalFires())
		})
	})

	s.Run("cancellation while held counts and retires a once block", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			gate := fp.Block(failpoint.Once)
			ctx, cancel := context.WithCancel(s.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- testFault.Fail(ctx, registry) }()
			s.NoError(gate.WaitBlocked(s.Context()))

			cancel()
			s.ErrorIs(s.Rcv(done), context.Canceled)
			s.EqualValues(1, fp.TotalFires())
			s.ErrorIs(gate.WaitBlocked(s.Context()), failpoint.ErrNotBlocked)
		})
	})

	s.Run("keeps no entry of an execution that panics before it is held", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			gate := fp.Block()
			defer fp.Disable()

			remove := registry.OnEvent(func(context.Context, failpoint.Event) { panic("handler") })
			s.PanicsWithValue("handler", func() { _ = testFault.Fail(s.Context(), registry) })
			remove()

			// The stale entry would be held, and would take the release of the next execution.
			ended, cancel := context.WithCancel(s.Context())
			cancel()
			s.ErrorIs(gate.WaitBlocked(ended), context.Canceled)
			second := make(chan error, 1)
			go func() { second <- testFault.Fail(s.Context(), registry) }()
			s.NoError(gate.WaitBlocked(s.Context()))
			gate.UnblockOne(errBoom)
			s.ErrorIs(s.Rcv(second), errBoom)
		})
	})

	s.Run("ends once a Once gate released its execution", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(s.T(), testFault)
			gate := fp.Block(failpoint.Once)
			defer fp.Disable()

			done := make(chan error, 1)
			go func() { done <- testFault.Fail(s.Context(), registry) }()
			// The failpoint fired for the last time, but its execution is still held.
			s.NoError(gate.WaitBlocked(s.Context()))
			gate.UnblockOne(nil)
			s.NoError(s.Rcv(done))

			// Nothing can arrive any more, so waiting ends instead of waiting for ever.
			s.ErrorIs(gate.WaitBlocked(s.Context()), failpoint.ErrNotBlocked)
			s.Rcv(gate.Blocked())
		})
	})
}

func (s *failpointSuite) TestRelease() {
	for _, tc := range []struct {
		name    string
		release func(*failpoint.Registry, *failpoint.Failpoint[error])
	}{
		{
			name:    "disable",
			release: func(_ *failpoint.Registry, fp *failpoint.Failpoint[error]) { fp.Disable() },
		},
		{
			name:    "reconfigure",
			release: func(_ *failpoint.Registry, fp *failpoint.Failpoint[error]) { fp.Return(errors.New("reconfigured")) },
		},
		{
			name:    "delete",
			release: func(r *failpoint.Registry, _ *failpoint.Failpoint[error]) { r.Delete(testFault, failpoint.AnyScope) },
		},
		{
			name: "replace",
			release: func(r *failpoint.Registry, _ *failpoint.Failpoint[error]) {
				r.Set(failpoint.New(testFault), failpoint.AnyScope)
			},
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			for _, action := range []struct {
				name      string
				configure func(*failpoint.Failpoint[error])
			}{
				{
					name:      "block",
					configure: func(fp *failpoint.Failpoint[error]) { fp.Block() },
				},
				{
					name:      "pause",
					configure: func(fp *failpoint.Failpoint[error]) { fp.Pause(time.Hour) },
				},
				{
					name:      "block once",
					configure: func(fp *failpoint.Failpoint[error]) { fp.Block(failpoint.Once) },
				},
				{
					name:      "pause once",
					configure: func(fp *failpoint.Failpoint[error]) { fp.Pause(time.Hour, failpoint.Once) },
				},
			} {
				s.Run(action.name, func(s *failpointSuite) {
					s.Synctest(func(s *failpointSuite) {
						registry, fp := registryWithFailpoint(s.T(), testFault)
						action.configure(fp)
						defer fp.Disable()

						// An execution is held by the block or pause.
						ctx := s.Context()
						done := make(chan error, 1)
						go func() { done <- testFault.Fail(ctx, registry) }()
						synctest.Wait()
						s.Empty(done)

						// The release ends the hold at once, without advancing time.
						tc.release(registry, fp)
						synctest.Wait()
						s.Len(done, 1, "execution released without advancing time")
						s.NoError(s.Rcv(done))
					})
				})
			}
		})
	}
}

func (s *failpointSuite) TestTrip() {
	type registration struct {
		on       bool
		matchers []failpoint.Matcher
	}
	registrationFor := func(on bool, matchers ...failpoint.Matcher) registration {
		return registration{on: on, matchers: matchers}
	}
	zone, cluster, method := failpoint.NewDimension("zone"), failpoint.NewDimension("cluster"), failpoint.NewDimension("method")
	acme, europe := tenant.Matches("acme"), region.Matches("eu")
	z1, c1 := zone.Matches("z1"), cluster.Matches("c1")
	unscoped := registrationFor(true)
	acmeOn, acmeOff := registrationFor(true, acme), registrationFor(false, acme)
	europeOn := registrationFor(true, europe)
	acmeEuropeOn, acmeEuropeOff := registrationFor(true, acme, europe), registrationFor(false, acme, europe)
	fourConditionsOn := registrationFor(true, acme.And(europe), z1.And(c1))
	fiveConditionsOn := registrationFor(true, acme.And(europe), z1.And(c1).And(method.Matches("Get")))
	acmeScope := failpoint.Scope{tenant.Is("acme")}
	otherScope := failpoint.Scope{tenant.Is("globex")}
	acmeEuropeScope := failpoint.Scope{region.Is("eu"), tenant.Is("acme")}
	acmeEuropeZoneScope := failpoint.Scope{tenant.Is("acme"), region.Is("eu"), zone.Is("z1")}

	for _, tc := range []struct {
		name       string
		registered []registration
		scope      failpoint.Scope
		want       bool
		wantPanic  string
	}{
		{
			name: "not registered",
		},
		{
			name:       "registered for any scope",
			registered: []registration{unscoped},
			want:       true,
		},
		{
			name:       "zero dimension matches any scope",
			registered: []registration{registrationFor(true, (failpoint.Dimension{}).Matches("ignored"))},
			want:       true,
		},
		{
			name:       "matching dimension",
			registered: []registration{acmeOn},
			scope:      acmeScope,
			want:       true,
		},
		{
			name:       "any scope applies to a scope that nothing matches",
			registered: []registration{unscoped, acmeOn},
			scope:      otherScope,
			want:       true,
		},
		{
			name:       "the value of the dimension differs",
			registered: []registration{acmeOn},
			scope:      otherScope,
		},
		{
			name:       "another dimension with the same value",
			registered: []registration{acmeOn},
			scope:      failpoint.Scope{region.Is("acme")},
		},
		{
			name:       "a call without scope does not see scoped failpoints",
			registered: []registration{acmeOn},
		},
		{
			name:       "the matcher matches one of several conditions",
			registered: []registration{europeOn},
			scope:      acmeEuropeScope,
			want:       true,
		},
		{
			name:       "disabled scope overrides earlier fallback",
			registered: []registration{unscoped, acmeOff},
			scope:      acmeScope,
		},
		{
			name:       "disabled scope overrides later fallback",
			registered: []registration{acmeOff, unscoped},
			scope:      acmeScope,
		},
		{
			name:       "And matches all conditions in any order",
			registered: []registration{acmeEuropeOn},
			scope:      acmeEuropeScope,
			want:       true,
		},
		{
			name:       "one condition differs",
			registered: []registration{acmeEuropeOn},
			scope:      failpoint.Scope{tenant.Is("acme"), region.Is("us")},
		},
		{
			name:       "one condition is missing",
			registered: []registration{acmeEuropeOn},
			scope:      acmeScope,
		},
		{
			name:       "two conditions override an earlier single condition",
			registered: []registration{acmeOff, acmeEuropeOn},
			scope:      acmeEuropeScope,
			want:       true,
		},
		{
			name:       "two conditions override a later single condition even if disabled",
			registered: []registration{acmeEuropeOff, acmeOn},
			scope:      acmeEuropeScope,
		},
		{
			name:       "three conditions override two",
			registered: []registration{acmeEuropeOff, registrationFor(true, acme, europe, z1)},
			scope:      acmeEuropeZoneScope,
			want:       true,
		},
		{
			name:       "first match wins a tie between two-condition matchers",
			registered: []registration{registrationFor(false, acme, z1), acmeEuropeOn},
			scope:      acmeEuropeZoneScope,
		},
		{
			name:       "first match wins a tie between single conditions",
			registered: []registration{europeOn, acmeOff},
			scope:      acmeEuropeScope,
			want:       true,
		},
		{
			name:       "single condition applies when a condition is missing",
			registered: []registration{acmeEuropeOff, acmeOn},
			scope:      acmeScope,
			want:       true,
		},
		{
			name:       "fallback applies when a condition is missing",
			registered: []registration{acmeEuropeOff, unscoped},
			scope:      acmeScope,
			want:       true,
		},
		{
			name:       "And combines two matchers with two conditions each",
			registered: []registration{fourConditionsOn},
			scope:      failpoint.Scope{tenant.Is("acme"), region.Is("eu"), zone.Is("z1"), cluster.Is("c1")},
			want:       true,
		},
		{
			name:       "And combines matchers with five conditions in total",
			registered: []registration{fiveConditionsOn},
			scope:      failpoint.Scope{tenant.Is("acme"), region.Is("eu"), zone.Is("z1"), cluster.Is("c1"), method.Is("Get")},
			want:       true,
		},
		{
			name:       "all five conditions are required",
			registered: []registration{fiveConditionsOn},
			scope:      failpoint.Scope{tenant.Is("acme"), region.Is("eu"), cluster.Is("c1"), method.Is("Get")},
		},
		{
			name:       "And rejects a repeated dimension with the same value",
			registered: []registration{registrationFor(true, acme, acme)},
			wantPanic:  `failpoint: a matcher has dimension "tenant" twice`,
		},
		{
			name:       "And rejects a repeated dimension with a different value",
			registered: []registration{registrationFor(true, acme, tenant.Matches("globex"))},
			wantPanic:  `failpoint: a matcher has dimension "tenant" twice`,
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			registerAll := func() {
				for _, reg := range tc.registered {
					matcher := failpoint.AnyScope
					for _, part := range reg.matchers {
						matcher = matcher.And(part)
					}
					fp := failpoint.New(testSwitch)
					if reg.on {
						fp.On()
					}
					registry.Set(fp, matcher)
				}
			}
			if tc.wantPanic != "" {
				s.PanicsWithValue(tc.wantPanic, registerAll)
				return
			}
			registerAll()
			s.Equal(tc.want, testSwitch.Trip(s.Context(), registry, tc.scope...))
		})
	}

	s.Run("ignores the failpoints of other keys", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		other := failpoint.New(failpoint.UndeclaredSwitch("test.other"))
		other.On()
		registry.Set(other, failpoint.AnyScope)

		s.False(testSwitch.Trip(s.Context(), registry))
	})

	s.Run("nil registry", func(s *failpointSuite) {
		s.False(testSwitch.Trip(s.Context(), nil))
	})
}

func (s *failpointSuite) TestNewDimensionPanicsOnEmptyName() {
	s.Panics(func() { failpoint.NewDimension("") })
}

func (s *failpointSuite) TestRecordMisses() {
	registerFor := func(t testing.TB, record bool) (*failpoint.Registry, *failpoint.SwitchFailpoint) {
		registry := failpointtest.NewRegistry(t)
		fp := failpoint.New(testSwitch).On()
		if record {
			fp.RecordMisses()
		}
		registry.Set(fp, tenant.Matches("acme"))
		return registry, fp
	}
	missed := func(fp *failpoint.SwitchFailpoint) []string {
		scopes, _ := fp.MissedScopes()
		return scopes
	}

	s.Run("remembers the scopes that no registration applies to, once each, in order", func(s *failpointSuite) {
		registry, fp := registerFor(s.T(), true)
		for _, id := range []string{"globex", "initech", "globex"} {
			s.False(testSwitch.Trip(s.Context(), registry, tenant.Is(id)))
		}
		s.False(testSwitch.Trip(s.Context(), registry))
		scopes, truncated := fp.MissedScopes()
		s.Equal([]string{"tenant=globex", "tenant=initech", "no scope"}, scopes)
		s.False(truncated)
	})

	s.Run("an execution that a registration applies to is not a miss", func(s *failpointSuite) {
		registry, fp := registerFor(s.T(), true)
		s.True(testSwitch.Trip(s.Context(), registry, tenant.Is("acme")))
		s.Empty(missed(fp))
	})

	s.Run("a registration without a matcher applies to every scope", func(s *failpointSuite) {
		registry, fp := registerFor(s.T(), true)
		registry.Set(failpoint.New(testSwitch).On(), failpoint.AnyScope)
		s.True(testSwitch.Trip(s.Context(), registry, tenant.Is("globex")))
		s.Empty(missed(fp))
	})

	s.Run("keeps at most 8 scopes", func(s *failpointSuite) {
		registry, fp := registerFor(s.T(), true)
		for i := range 20 {
			testSwitch.Trip(s.Context(), registry, tenant.Is(fmt.Sprintf("other-%d", i)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.Equal("tenant=other-0", got[0])
		s.Equal("tenant=other-7", got[7])
		s.True(truncated, "more distinct scopes than it keeps")
	})

	s.Run("is not truncated at exactly 8 distinct scopes", func(s *failpointSuite) {
		registry, fp := registerFor(s.T(), true)
		for i := range 16 {
			testSwitch.Trip(s.Context(), registry, tenant.Is(fmt.Sprintf("other-%d", i%8)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.False(truncated)
	})

	s.Run("records nothing unless asked", func(s *failpointSuite) {
		registry, fp := registerFor(s.T(), false)
		s.False(testSwitch.Trip(s.Context(), registry, tenant.Is("globex")))
		s.Empty(missed(fp))
	})
}

// AllocsPerRun requires a sequential test.
func (s *failpointSuite) TestTripWithoutMatchDoesNotAllocate(parallelsuite.Sequential) {
	other := failpoint.New(failpoint.UndeclaredSwitch("test.other"))
	other.On()
	populated := failpoint.NewRegistry()
	populated.Set(other, failpoint.AnyScope)

	for _, tc := range []struct {
		name     string
		registry *failpoint.Registry
	}{
		{
			name:     "nil registry",
			registry: nil,
		},
		{
			name:     "empty registry",
			registry: failpoint.NewRegistry(),
		},
		{
			name:     "only other keys registered",
			registry: populated,
		},
	} {
		s.RunSequential(tc.name, func(s *failpointSuite) {
			ctx := s.Context()
			allocs := testing.AllocsPerRun(100, func() {
				_ = testSwitch.Trip(ctx, tc.registry, tenant.Is("acme"), region.Is("eu"))
			})
			s.Zero(allocs)
		})
	}
}

func BenchmarkExecuteNilRegistry(b *testing.B) {
	ctx := b.Context()
	for b.Loop() {
		_, _ = testFault.Execute(ctx, nil)
	}
}

func BenchmarkExecuteExplicit(b *testing.B) {
	registry, fp := registryWithFailpoint(b, testFault)
	fp.Return(errBoom)
	ctx := b.Context()
	for b.Loop() {
		_, _ = testFault.Execute(ctx, registry)
	}
}

func BenchmarkExecuteFromCtx(b *testing.B) {
	registry, fp := registryWithFailpoint(b, testFault)
	fp.Return(errBoom)
	ctx := failpoint.WithRegistry(b.Context(), registry)
	for b.Loop() {
		_, _ = testFault.Execute(ctx, failpoint.FromCtx)
	}
}

func (s *failpointSuite) TestFromCtxSwitchIsDecidedByTheFirstRegistryThatApplies() {
	first, last := failpoint.NewRegistry(), failpoint.NewRegistry()
	first.Set(failpoint.New(testSwitch), failpoint.AnyScope) // applies and is off
	fallback := failpoint.New(testSwitch).On()
	last.Set(fallback, failpoint.AnyScope)
	ctx := failpoint.WithRegistry(failpoint.WithRegistry(s.Context(), first), last)

	s.False(testSwitch.Trip(ctx, failpoint.FromCtx), "a switch that applies decides, even when it is off")
	s.Zero(fallback.TotalFires())
	s.True(testSwitch.Trip(ctx, last), "the later registry alone still turns it on")
}
