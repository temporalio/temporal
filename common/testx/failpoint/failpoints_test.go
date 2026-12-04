package failpoint_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
)

type failpointSuite struct {
	parallelsuite.Suite[*failpointSuite]
}

func TestFailpointSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointSuite{})
}

func register[F failpointtest.Injectable[F]](key failpoint.KeyOf[F]) (*failpoint.Registry, F) {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(key)
	registry.Set(fp, failpoint.AnyScope)
	return registry, fp
}

func do(registry *failpoint.Registry) int {
	if v, ok := intKey.Execute(registry); ok {
		return v
	}
	return 66
}

// requireParked fails if the execution has returned although every goroutine of the synctest
// bubble is blocked, so a test whose execution never parks cannot pass by releasing it.
func (s *failpointSuite) requireParked(done <-chan struct{}) {
	synctest.Wait()
	select {
	case <-done:
		s.Fail("the execution returned instead of being held")
	default:
	}
}

func execute(registry *failpoint.Registry) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = intKey.Execute(registry)
	}()
	return done
}

func (s *failpointSuite) TestOnAndDisable() {
	fp := failpoint.New(testSwitch)
	s.Equal(failpoint.State{Name: "test.switch", Action: failpoint.ActionNone}, fp.State())

	s.Same(fp, fp.On(), "On returns the failpoint, so it chains")
	s.Equal(failpoint.State{Name: "test.switch", Action: failpoint.ActionOn}, fp.State())

	fp.Disable()
	s.Equal(failpoint.State{Name: "test.switch", Action: failpoint.ActionNone}, fp.State())
}

func (s *failpointSuite) TestTotalFires() {
	registry, fp := register(testSwitch)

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

func (s *failpointSuite) TestSwitchActions() {
	for _, tc := range []struct {
		name      string
		configure func(*failpoint.SwitchFailpoint, *int)
		want      bool
		wantCalls int
	}{
		{name: "on", configure: func(fp *failpoint.SwitchFailpoint, _ *int) { fp.On() }, want: true},
		{name: "call", configure: func(fp *failpoint.SwitchFailpoint, calls *int) { fp.Call(func() { *calls++ }) }, wantCalls: 1},
		{name: "pause", configure: func(fp *failpoint.SwitchFailpoint, _ *int) { fp.Pause(time.Nanosecond) }},
		{name: "off", configure: func(*failpoint.SwitchFailpoint, *int) {}},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			var calls int
			registry, fp := register(testSwitch)
			tc.configure(fp, &calls)
			s.Equal(tc.want, testSwitch.Trip(registry))
			s.Equal(tc.wantCalls, calls)
		})
	}

	s.Run("block holds the execution and then reports false", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(testSwitch)
			fp.Block()

			result := make(chan bool, 1)
			go func() { result <- testSwitch.Trip(registry) }()
			s.NoError(fp.Wait(s.Context()))
			synctest.Wait()
			s.Empty(result, "the execution is held")
			fp.Disable()
			s.False(s.Rcv(result))
		})
	})

	s.Run("on replaces a call", func(s *failpointSuite) {
		registry, fp := register(testSwitch)
		fp.Call(func() {})
		fp.On()
		s.True(testSwitch.Trip(registry))
	})
}

func (s *failpointSuite) TestReturn() {
	s.Run("always", func(s *failpointSuite) {
		registry, fp := register(intKey)
		fp.Return(43)
		for range 10 {
			s.Equal(43, do(registry))
		}
		s.EqualValues(10, fp.TotalFires())
	})

	s.Run("the zero value is a value", func(s *failpointSuite) {
		registry, fp := register(errorKey)
		fp.Return(nil)
		err, ok := errorKey.Execute(registry)
		s.NoError(err)
		s.True(ok, "a failpoint that returns nil still sets the value")
	})

	s.Run("off", func(s *failpointSuite) {
		registry, fp := register(intKey)
		s.Equal(66, do(registry))
		fp.Return(42)
		fp.Disable()
		s.Equal(66, do(registry))
	})

	s.Run("of an error key", func(s *failpointSuite) {
		injected := errors.New("injected")
		registry, fp := register(errorKey)
		fp.Return(injected)
		err, ok := errorKey.Execute(registry)
		s.True(ok)
		s.Equal(injected, err)
	})
}

func (s *failpointSuite) TestValueKeyHasNoOn() {
	_, ok := reflect.TypeFor[*failpoint.Failpoint[error]]().MethodByName("On")
	s.False(ok, "an error key is not a switch")
	_, ok = reflect.TypeFor[*failpoint.SwitchFailpoint]().MethodByName("Return")
	s.False(ok, "a switch has no value")
}

func (s *failpointSuite) TestBlock() {
	s.Run("wait returns error when not blocking", func(s *failpointSuite) {
		_, fp := register(intKey)
		s.ErrorIs(fp.Wait(s.Context()), failpoint.ErrNotBlocking)
		fp.Return(1)
		s.ErrorIs(fp.Wait(s.Context()), failpoint.ErrNotBlocking)
	})

	s.Run("wait before arrival", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Block()
			done := execute(registry)

			s.NoError(fp.Wait(s.Context()))
			s.requireParked(done)
			fp.Disable()
			s.Rcv(done)
		})
	})

	s.Run("wait after arrival", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Block()
			done := execute(registry)

			s.NoError(fp.Wait(s.Context()))
			s.requireParked(done)
			s.NoError(fp.Wait(s.Context()), "Wait still returns while the execution is held")
			fp.Disable()
			s.Rcv(done)
		})
	})

	s.Run("wait ctx cancelled", func(s *failpointSuite) {
		_, fp := register(intKey)
		fp.Block()

		ctx, cancel := context.WithCancel(s.Context())
		cancel()

		s.ErrorIs(fp.Wait(ctx), context.Canceled)
		fp.Disable()
	})

	s.Run("disable before arrival returns error", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			_, fp := register(intKey)
			fp.Block()

			waited := make(chan error, 1)
			go func() { waited <- fp.Wait(s.Context()) }()
			synctest.Wait()

			fp.Disable()
			s.ErrorIs(s.Rcv(waited), failpoint.ErrNotBlocking)
		})
	})

	s.Run("rearm before arrival returns error", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			_, fp := register(intKey)
			fp.Block()

			waited := make(chan error, 1)
			go func() { waited <- fp.Wait(s.Context()) }()
			synctest.Wait()

			fp.Block()
			s.ErrorIs(s.Rcv(waited), failpoint.ErrNotBlocking)
			fp.Disable()
		})
	})

	s.Run("block called twice wakes blocked goroutine", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Block()
			done := execute(registry)
			s.NoError(fp.Wait(s.Context()))
			s.requireParked(done)

			fp.Block()
			s.Rcv(done)

			held := execute(registry)
			s.NoError(fp.Wait(s.Context()))
			s.requireParked(held)
			fp.Disable()
			s.Rcv(held)
		})
	})

	s.Run("reconfiguring to Return releases the held execution", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Block()
			done := execute(registry)
			s.NoError(fp.Wait(s.Context()))
			s.requireParked(done)

			fp.Return(7)
			s.Rcv(done)
			s.Equal(7, do(registry))
		})
	})

	// The failpoint lock is not held while an execution is parked, so the failpoint can be used.
	s.Run("held execution does not block other users of the failpoint", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Block()
			done := execute(registry)
			s.NoError(fp.Wait(s.Context()))
			s.requireParked(done)

			s.EqualValues(1, fp.TotalFires())
			second := execute(registry)
			synctest.Wait()
			s.EqualValues(2, fp.TotalFires())
			fp.Disable()
			s.Rcv(done)
			s.Rcv(second)
		})
	})
}

func (s *failpointSuite) TestRelease() {
	// A test that is done, or code that replaces or removes a failpoint, must not strand the
	// executions that it holds.
	for _, tc := range []struct {
		name    string
		release func(registry *failpoint.Registry)
	}{
		{name: "Delete", release: func(r *failpoint.Registry) { r.Delete(intKey, failpoint.AnyScope) }},
		{name: "Set of a replacement", release: func(r *failpoint.Registry) {
			r.Set(failpoint.New(intKey), failpoint.AnyScope)
		}},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			s.Synctest(func(s *failpointSuite) {
				registry, fp := register(intKey)
				fp.Block()
				done := execute(registry)
				s.NoError(fp.Wait(s.Context()))
				s.requireParked(done)

				tc.release(registry)
				s.Rcv(done)
			})
		})
	}

	s.Run("Set of the same failpoint keeps it armed", func(s *failpointSuite) {
		registry, fp := register(intKey)
		fp.Return(5)
		registry.Set(fp, failpoint.AnyScope)
		s.Equal(5, do(registry))
	})
}

func (s *failpointSuite) TestCall() {
	s.Run("always", func(s *failpointSuite) {
		registry, fp := register(intKey)
		fp.Call(func() int { return 44 })
		for range 10 {
			s.Equal(44, do(registry))
		}
	})

	s.Run("concurrent executions overlap", func(s *failpointSuite) {
		registry, fp := register(intKey)
		arrived := make(chan struct{})
		release := make(chan struct{})
		fp.Call(func() int {
			arrived <- struct{}{}
			<-release
			return 42
		})

		results := make(chan int, 2)
		for range 2 {
			go func() {
				v, _ := intKey.Execute(registry)
				results <- v
			}()
		}
		for range 2 {
			s.Rcv(arrived)
		}
		close(release)
		s.Equal(42, s.Rcv(results))
		s.Equal(42, s.Rcv(results))
	})

	s.Run("callback calls into failpoint", func(s *failpointSuite) {
		registry, fp := register(intKey)
		fp.Call(func() int {
			fp.Disable()
			return 42
		})

		s.Equal(42, do(registry))
		s.Equal(66, do(registry))
	})

	s.Run("of an error key", func(s *failpointSuite) {
		injected := errors.New("injected")
		registry, fp := register(errorKey)
		fp.Call(func() error { return injected })
		err, ok := errorKey.Execute(registry)
		s.True(ok)
		s.Equal(injected, err)
	})
}

func (s *failpointSuite) TestPause() {
	for _, tc := range []struct {
		name    string
		release func(*failpoint.Registry, *failpoint.Failpoint[int])
	}{
		{name: "ended by disable", release: func(_ *failpoint.Registry, fp *failpoint.Failpoint[int]) { fp.Disable() }},
		{name: "ended by reconfigure", release: func(_ *failpoint.Registry, fp *failpoint.Failpoint[int]) { fp.Return(1) }},
		{name: "ended by delete", release: func(r *failpoint.Registry, _ *failpoint.Failpoint[int]) {
			r.Delete(intKey, failpoint.AnyScope)
		}},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			s.Synctest(func(s *failpointSuite) {
				registry, fp := register(intKey)
				fp.Pause(time.Hour)
				done := execute(registry)

				// Verify the execution is genuinely parked in the pause before release.
				synctest.Wait()
				select {
				case <-done:
					s.Fail("pause returned before release")
				default:
				}

				tc.release(registry, fp)
				synctest.Wait()
				s.Rcv(done)
			})
		})
	}

	s.Run("expires after duration and sets no value", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Pause(time.Minute)
			result := make(chan bool, 1)
			go func() {
				_, ok := intKey.Execute(registry)
				result <- ok
			}()

			synctest.Wait()
			//nolint:forbidigo // advances synctest fake clock
			time.Sleep(time.Minute - time.Second)
			synctest.Wait()
			select {
			case <-result:
				s.Fail("pause expired early")
			default:
			}

			//nolint:forbidigo // advances synctest fake clock
			time.Sleep(time.Second)
			synctest.Wait()
			select {
			case ok := <-result:
				s.False(ok)
			default:
				s.Fail("pause did not expire after its duration")
			}
		})
	})
}

func (s *failpointSuite) TestExecute() {
	fromAny := errors.New("any scope")
	fromScoped := errors.New("scoped")
	scoped := failpoint.Scope{tenant.Is("acme")}

	for _, tc := range []struct {
		name       string
		registered map[failpoint.Matcher]error
		scope      failpoint.Scope
		want       error
		wantOK     bool
	}{
		{name: "not registered"},
		{
			name:       "registered for any scope",
			registered: map[failpoint.Matcher]error{failpoint.AnyScope: fromAny},
			want:       fromAny,
			wantOK:     true,
		},
		{
			name:       "scope takes precedence over any scope",
			registered: map[failpoint.Matcher]error{failpoint.AnyScope: fromAny, tenant.Matches("acme"): fromScoped},
			scope:      scoped,
			want:       fromScoped,
			wantOK:     true,
		},
		{
			name:       "another scope falls back to any scope",
			registered: map[failpoint.Matcher]error{failpoint.AnyScope: fromAny, tenant.Matches("globex"): fromScoped},
			scope:      scoped,
			want:       fromAny,
			wantOK:     true,
		},
		{
			name:       "a call without scope does not see scoped failpoints",
			registered: map[failpoint.Matcher]error{tenant.Matches("acme"): fromScoped},
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			for matcher, err := range tc.registered {
				fp := failpoint.New(errorKey)
				fp.Return(err)
				registry.Set(fp, matcher)
			}
			got, ok := errorKey.Execute(registry, tc.scope...)
			s.Equal(tc.want, got)
			s.Equal(tc.wantOK, ok)
		})
	}

	s.Run("ignores a failpoint of another type", func(s *failpointSuite) {
		// Undeclared keys bypass duplicate-name validation here.
		registry := failpoint.NewRegistry()
		fp := failpoint.New(failpoint.UndeclaredKey[int]("same.name"))
		fp.Return(1)
		registry.Set(fp, failpoint.AnyScope)

		got, ok := failpoint.UndeclaredKey[error]("same.name").Execute(registry)
		s.NoError(got)
		s.False(ok)
		s.Nil(registry.Get(failpoint.UndeclaredKey[error]("same.name"), failpoint.AnyScope))
		s.Same(fp, registry.Get(failpoint.UndeclaredKey[int]("same.name"), failpoint.AnyScope))
	})

	s.Run("nil registry", func(s *failpointSuite) {
		got, ok := errorKey.Execute(nil)
		s.False(ok)
		s.NoError(got)
	})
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
		{
			name:       "every pair of the matcher is in the scope",
			registered: []failpoint.Matcher{tenant.Matches("acme").And(region.Matches("eu"))},
			scope:      failpoint.Scope{region.Is("eu"), tenant.Is("acme")},
			want:       true,
		},
		{
			name:       "one pair of the matcher is not in the scope",
			registered: []failpoint.Matcher{tenant.Matches("acme").And(region.Matches("eu"))},
			scope:      failpoint.Scope{tenant.Is("acme"), region.Is("us")},
		},
		{
			name:       "one pair of the matcher is missing from the scope",
			registered: []failpoint.Matcher{tenant.Matches("acme").And(region.Matches("eu"))},
			scope:      failpoint.Scope{tenant.Is("acme")},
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

func (s *failpointSuite) TestFailpointPrecedence() {
	byTenant, byRegion := tenant.Matches("acme"), region.Matches("eu")
	both := byTenant.And(byRegion)
	fullScope := failpoint.Scope{tenant.Is("acme"), region.Is("eu")}
	tenantScope := failpoint.Scope{tenant.Is("acme")}
	for _, tc := range []struct {
		name          string
		first, second failpoint.Matcher
		scope         failpoint.Scope
		want          int
	}{
		{"two pairs registered second", byTenant, both, fullScope, 2},
		{"two pairs registered first", both, byTenant, fullScope, 1},
		{"the first registered wins a tie", byTenant, byRegion, fullScope, 1},
		{"a failpoint with a missing pair does not apply", both, byTenant, tenantScope, 2},
		{"a matching failpoint beats the unscoped fallback", failpoint.AnyScope, both, fullScope, 2},
		{"the unscoped fallback applies when a pair is missing", both, failpoint.AnyScope, tenantScope, 2},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			for i, matcher := range []failpoint.Matcher{tc.first, tc.second} {
				fp := failpoint.New(intKey)
				fp.Return(i + 1)
				registry.Set(fp, matcher)
			}
			value, ok := intKey.Execute(registry, tc.scope...)
			s.True(ok)
			s.Equal(tc.want, value)
		})
	}
}

func (s *failpointSuite) TestNewDimensionPanicsOnEmptyName() {
	s.Panics(func() { failpoint.NewDimension("") })
}

func (s *failpointSuite) TestRecordMisses() {
	// registerFor returns a failpoint that applies to tenant acme only, in a new registry.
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

func (s *failpointSuite) TestRecordMissesOfValueFailpoint() {
	registerFor := func(record bool) (*failpoint.Registry, *failpoint.Failpoint[int]) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(intKey)
		if record {
			fp.RecordMisses()
		}
		fp.Return(7)
		registry.Set(fp, tenant.Matches("acme"))
		return registry, fp
	}

	s.Run("remembers the scopes that no registration applies to, once each, in order", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for _, id := range []string{"globex", "initech", "globex"} {
			_, ok := intKey.Execute(registry, tenant.Is(id))
			s.False(ok)
		}
		_, ok := intKey.Execute(registry)
		s.False(ok)
		scopes, truncated := fp.MissedScopes()
		s.Equal([]string{"tenant=globex", "tenant=initech", "no scope"}, scopes)
		s.False(truncated)
	})

	s.Run("an execution that a registration applies to is not a miss", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		got, ok := intKey.Execute(registry, tenant.Is("acme"))
		s.True(ok)
		s.Equal(7, got)
		scopes, _ := fp.MissedScopes()
		s.Empty(scopes)
	})

	s.Run("keeps at most 8 scopes and reports that there were more", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for i := range 20 {
			_, _ = intKey.Execute(registry, tenant.Is(fmt.Sprintf("other-%d", i)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.Equal("tenant=other-0", got[0])
		s.Equal("tenant=other-7", got[7])
		s.True(truncated)
	})

	s.Run("is not truncated at exactly 8 distinct scopes", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for i := range 16 {
			_, _ = intKey.Execute(registry, tenant.Is(fmt.Sprintf("other-%d", i%8)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.False(truncated)
	})

	s.Run("records nothing unless asked", func(s *failpointSuite) {
		registry, fp := registerFor(false)
		_, ok := intKey.Execute(registry, tenant.Is("globex"))
		s.False(ok)
		scopes, _ := fp.MissedScopes()
		s.Empty(scopes)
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
		{name: "nil registry", registry: nil},
		{name: "empty registry", registry: failpoint.NewRegistry()},
		{name: "only other keys registered", registry: populated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(100, func() {
				_ = testSwitch.Trip(tc.registry, tenant.Is("acme"), region.Is("eu"))
			})
			require.Zero(t, allocs)
		})
	}
}
