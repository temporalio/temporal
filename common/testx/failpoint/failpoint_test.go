package failpoint_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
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

	s.False(testSwitch.Trip(registry), "a switch that is off does not trip")
	s.Zero(fp.TotalFires())

	fp.On()
	s.True(testSwitch.Trip(registry))
	s.True(testSwitch.Trip(registry))
	s.EqualValues(2, fp.TotalFires())

	fp.Disable()
	s.False(testSwitch.Trip(registry), "a switch that was disabled does not trip")
	s.EqualValues(2, fp.TotalFires(), "disabling keeps the count")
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
		registry, fp := registryWithFailpoint(testFault)
		injected := errors.New("injected")
		ctx := s.Context()
		fp.Call(func(got context.Context) error {
			s.Same(ctx, got)
			return injected
		})
		s.ErrorIs(testFault.FailWith(ctx, registry, 21), injected)
	})

	s.Run("callbacks overlap and can delete their registration", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(testFault)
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
			registry, fp := registryWithFailpoint(testFault)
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
		registry, fp := registryWithFailpoint(testFault)
		fp.CallWith(func(context.Context, int) error { return nil })
		s.PanicsWithValue("failpoint: callback argument has type string, want int", func() {
			_ = testFault.FailWith(s.Context(), registry, "21")
		})
	})
}

func (s *failpointSuite) TestBlock() {
	s.Run("wait before and after arrival", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := registryWithFailpoint(testFault)
			waitBlocked := fp.Block()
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

	s.Run("arrival wins over release", func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(testFault)
		ctx, cancel := context.WithCancel(s.Context())
		cancel()
		// Make arrival and release observable before the wait selects between them.
		waitCtx := waitContext{s.Context(), func() {
			s.ErrorIs(testFault.Fail(ctx, registry), context.Canceled)
			fp.Disable()
		}}
		for range 32 {
			waitBlocked := fp.Block()
			s.NoError(waitBlocked(waitCtx))
		}
	})

	for _, tc := range []struct {
		name    string
		release func(*failpoint.Failpoint[error], context.CancelFunc)
		want    error
	}{
		{
			name:    "disable before arrival",
			release: func(fp *failpoint.Failpoint[error], _ context.CancelFunc) { fp.Disable() },
			want:    failpoint.ErrNotBlocking,
		},
		{
			name:    "rearm before arrival",
			release: func(fp *failpoint.Failpoint[error], _ context.CancelFunc) { fp.Block() },
			want:    failpoint.ErrNotBlocking,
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
				waitBlocked := fp.Block()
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

type waitContext struct {
	context.Context
	beforeDone func()
}

func (c waitContext) Done() <-chan struct{} {
	c.beforeDone()
	return c.Context.Done()
}

func (s *failpointSuite) TestBlockContext() {
	s.Synctest(func(s *failpointSuite) {
		registry, fp := registryWithFailpoint(testFault)
		waitBlocked := fp.Block()
		defer fp.Disable()
		ctx, cancel := context.WithCancel(s.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- testFault.FailWith(ctx, registry, 21) }()
		s.NoError(waitBlocked(s.Context()))
		synctest.Wait()
		s.Empty(done)

		cancel()
		s.ErrorIs(s.Rcv(done), context.Canceled)
	})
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
				registry, fp := registryWithFailpoint(testFault)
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
			registry, fp := registryWithFailpoint(testFault)
			fp.Pause(time.Minute)
			start := time.Now()

			// The first execution is paused.
			first, second := make(chan error, 1), make(chan error, 1)
			go func() { first <- testFault.Fail(s.Context(), registry) }()
			synctest.Wait()
			s.Empty(first)

			// A second execution starts a second later and has its own pause.
			<-time.After(time.Second)
			go func() { second <- testFault.Fail(s.Context(), registry) }()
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
			} {
				s.Run(action.name, func(s *failpointSuite) {
					s.Synctest(func(s *failpointSuite) {
						registry, fp := registryWithFailpoint(testFault)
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
	for _, tc := range []struct {
		name       string
		registered []failpoint.Matcher
		scope      failpoint.Scope
		want       bool
	}{
		{
			name: "not registered",
		},
		{
			name:       "registered for any scope",
			registered: []failpoint.Matcher{failpoint.AnyScope},
			want:       true,
		},
		{
			name:       "matching dimension",
			registered: []failpoint.Matcher{tenant.Matches("acme")},
			scope:      failpoint.Scope{tenant.Is("acme")},
			want:       true,
		},
		{
			name:       "any scope applies to a scope that nothing matches",
			registered: []failpoint.Matcher{failpoint.AnyScope, tenant.Matches("acme")},
			scope:      failpoint.Scope{tenant.Is("globex")},
			want:       true,
		},
		{
			name:       "the value of the dimension differs",
			registered: []failpoint.Matcher{tenant.Matches("acme")},
			scope:      failpoint.Scope{tenant.Is("globex")},
		},
		{
			name:       "another dimension with the same value",
			registered: []failpoint.Matcher{tenant.Matches("x")},
			scope:      failpoint.Scope{region.Is("x")},
		},
		{
			name:       "a call without scope does not see scoped failpoints",
			registered: []failpoint.Matcher{tenant.Matches("acme")},
		},
		{
			name:       "the matcher matches one of several pairs",
			registered: []failpoint.Matcher{region.Matches("eu")},
			scope:      failpoint.Scope{tenant.Is("acme"), region.Is("eu")},
			want:       true,
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			for _, matcher := range tc.registered {
				fp := failpoint.New(testSwitch)
				fp.On()
				registry.Set(fp, matcher)
			}
			s.Equal(tc.want, testSwitch.Trip(registry, tc.scope...))
		})
	}

	s.Run("a matching failpoint takes precedence even if it is off", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		anyScope := failpoint.New(testSwitch)
		anyScope.On()
		registry.Set(anyScope, failpoint.AnyScope)
		registry.Set(failpoint.New(testSwitch), tenant.Matches("acme"))

		s.False(testSwitch.Trip(registry, tenant.Is("acme")))
		s.True(testSwitch.Trip(registry, tenant.Is("globex")))
	})

	s.Run("ignores the failpoints of other keys", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		other := failpoint.New(failpoint.UndeclaredSwitch("test.other"))
		other.On()
		registry.Set(other, failpoint.AnyScope)

		s.False(testSwitch.Trip(registry))
	})

	s.Run("nil registry", func(s *failpointSuite) {
		s.False(testSwitch.Trip(nil))
	})
}

func (s *failpointSuite) TestNewDimensionPanicsOnEmptyName() {
	s.Panics(func() { failpoint.NewDimension("") })
}

func (s *failpointSuite) TestRecordMisses() {
	registerFor := func(record bool) (*failpoint.Registry, *failpoint.SwitchFailpoint) {
		registry := failpoint.NewRegistry()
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
		registry, fp := registerFor(true)
		for _, id := range []string{"globex", "initech", "globex"} {
			s.False(testSwitch.Trip(registry, tenant.Is(id)))
		}
		s.False(testSwitch.Trip(registry))
		scopes, truncated := fp.MissedScopes()
		s.Equal([]string{"tenant=globex", "tenant=initech", "no scope"}, scopes)
		s.False(truncated)
	})

	s.Run("an execution that a registration applies to is not a miss", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		s.True(testSwitch.Trip(registry, tenant.Is("acme")))
		s.Empty(missed(fp))
	})

	s.Run("a registration without a matcher applies to every scope", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		registry.Set(failpoint.New(testSwitch).On(), failpoint.AnyScope)
		s.True(testSwitch.Trip(registry, tenant.Is("globex")))
		s.Empty(missed(fp))
	})

	s.Run("keeps at most 8 scopes", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for i := range 20 {
			testSwitch.Trip(registry, tenant.Is(fmt.Sprintf("other-%d", i)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.Equal("tenant=other-0", got[0])
		s.Equal("tenant=other-7", got[7])
		s.True(truncated, "more distinct scopes than it keeps")
	})

	s.Run("is not truncated at exactly 8 distinct scopes", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for i := range 16 {
			testSwitch.Trip(registry, tenant.Is(fmt.Sprintf("other-%d", i%8)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.False(truncated)
	})

	s.Run("records nothing unless asked", func(s *failpointSuite) {
		registry, fp := registerFor(false)
		s.False(testSwitch.Trip(registry, tenant.Is("globex")))
		s.Empty(missed(fp))
	})
}

// Not in failpointSuite because testing.AllocsPerRun cannot run in parallel with other tests.
//
//nolint:parallelsuitelint // testing.AllocsPerRun requires a sequential test.
func TestTripWithoutMatchDoesNotAllocate(t *testing.T) {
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
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(100, func() {
				_ = testSwitch.Trip(tc.registry, tenant.Is("acme"), region.Is("eu"))
			})
			require.Zero(t, allocs)
		})
	}
}
