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

func executeIntOrDefault(registry *failpoint.Registry) int {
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

func startIntExecution(registry *failpoint.Registry) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = intKey.Execute(registry)
	}()
	return done
}

func (s *failpointSuite) TestTotalFires() {
	registry, fp := register(testSwitch)

	s.False(testSwitch.Trip(registry), "a switch that is off does not trip")
	s.Zero(fp.TotalFires())

	s.Same(fp, fp.On(), "On returns the failpoint, so it chains")
	s.True(testSwitch.Trip(registry))
	s.True(testSwitch.Trip(registry))
	s.EqualValues(2, fp.TotalFires())

	fp.Disable()
	s.False(testSwitch.Trip(registry), "a switch that was disabled does not trip")
	s.EqualValues(2, fp.TotalFires(), "disabling keeps the count")
}

func (s *failpointSuite) TestSwitchActions() {
	s.Run("call runs the callback and reports false", func(s *failpointSuite) {
		registry, fp := register(testSwitch)
		var calls int
		fp.Call(func() { calls++ })

		s.False(testSwitch.Trip(registry))
		s.Equal(1, calls)

		fp.On()
		s.True(testSwitch.Trip(registry))
		s.Equal(1, calls, "On replaces the callback")
	})

	s.Run("pause waits and reports false", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(testSwitch)
			fp.Pause(time.Second)
			start := time.Now()
			s.False(testSwitch.Trip(registry))
			s.Equal(time.Second, time.Since(start))
		})
	})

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
}

func (s *failpointSuite) TestPause() {
	for _, tc := range []struct {
		name    string
		release func(*failpoint.Failpoint[int])
	}{
		{"disable", (*failpoint.Failpoint[int]).Disable},
		{"reconfigure", func(fp *failpoint.Failpoint[int]) { fp.Return(1) }},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			s.Synctest(func(s *failpointSuite) {
				registry, fp := register(intKey)
				fp.Pause(time.Hour)
				done := startIntExecution(registry)
				s.requireParked(done)

				tc.release(fp)
				synctest.Wait()
				select {
				case <-done:
				default:
					s.Fail("pause is still held")
				}
			})
		})
	}

	s.Run("executions pause independently", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Pause(time.Minute)
			start := time.Now()
			first := startIntExecution(registry)
			s.requireParked(first)

			<-time.After(time.Second)
			second := startIntExecution(registry)
			s.requireParked(second)

			s.Rcv(first)
			s.Equal(time.Minute, time.Since(start))
			s.requireParked(second)
			s.Rcv(second)
			s.Equal(time.Minute+time.Second, time.Since(start))
		})
	})
}

func (s *failpointSuite) TestReturn() {
	registry, fp := register(intKey)
	s.Equal(66, executeIntOrDefault(registry))

	fp.Return(43)
	for range 10 {
		s.Equal(43, executeIntOrDefault(registry))
	}
	s.EqualValues(10, fp.TotalFires())

	fp.Disable()
	s.Equal(66, executeIntOrDefault(registry))
}

func (s *failpointSuite) TestFaultKeyHasNoOn() {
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

	s.Run("wait before and after arrival", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Block()
			waited := make(chan error, 1)
			go func() { waited <- fp.Wait(s.Context()) }()
			synctest.Wait()
			s.Empty(waited, "the execution has not arrived")

			done := startIntExecution(registry)
			s.NoError(s.Rcv(waited))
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

	for _, tc := range []struct {
		name    string
		release func(*failpoint.Failpoint[int])
	}{
		{name: "disable before arrival returns error", release: (*failpoint.Failpoint[int]).Disable},
		{name: "rearm before arrival returns error", release: (*failpoint.Failpoint[int]).Block},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			s.Synctest(func(s *failpointSuite) {
				_, fp := register(intKey)
				fp.Block()
				waited := make(chan error, 1)
				go func() { waited <- fp.Wait(s.Context()) }()
				synctest.Wait()

				tc.release(fp)
				s.ErrorIs(s.Rcv(waited), failpoint.ErrNotBlocking)
				fp.Disable()
			})
		})
	}

	s.Run("block called twice wakes blocked goroutine", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Block()
			done := startIntExecution(registry)
			s.NoError(fp.Wait(s.Context()))
			s.requireParked(done)

			fp.Block()
			s.Rcv(done)

			held := startIntExecution(registry)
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
			done := startIntExecution(registry)
			s.NoError(fp.Wait(s.Context()))
			s.requireParked(done)

			fp.Return(7)
			s.Rcv(done)
			s.Equal(7, executeIntOrDefault(registry))
		})
	})

	// The failpoint lock is not held while an execution is parked, so the failpoint can be used.
	s.Run("held execution does not block other users of the failpoint", func(s *failpointSuite) {
		s.Synctest(func(s *failpointSuite) {
			registry, fp := register(intKey)
			fp.Block()
			done := startIntExecution(registry)
			s.NoError(fp.Wait(s.Context()))
			s.requireParked(done)

			s.EqualValues(1, fp.TotalFires())
			second := startIntExecution(registry)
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
				done := startIntExecution(registry)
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
		s.Equal(5, executeIntOrDefault(registry))
	})
}

func (s *failpointSuite) TestCall() {
	s.Run("ignores the execution argument", func(s *failpointSuite) {
		registry, fp := register(intKey)
		fp.Call(func() int { return 44 })
		got, ok := intKey.ExecuteWith(registry, 21)
		s.True(ok)
		s.Equal(44, got)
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

	s.Run("callback can delete its own registration", func(s *failpointSuite) {
		registry, fp := register(intKey)
		fp.CallWith(func(int) int {
			registry.Delete(intKey, failpoint.AnyScope)
			return 42
		})

		got, ok := intKey.ExecuteWith(registry, 21)
		s.True(ok)
		s.Equal(42, got)
		s.Equal(66, executeIntOrDefault(registry))
	})
}

func (s *failpointSuite) TestCallWith() {
	for _, tc := range []struct {
		name string
		arg  any
		want int
	}{
		{name: "matching type", arg: 21, want: 42},
		{name: "different type", arg: "21"},
		{name: "no argument"},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			fp := failpoint.New(intKey)
			fp.CallWith(func(n int) int { return n * 2 })
			registry.Set(fp, tenant.Matches("acme"))

			var got int
			var ok bool
			if tc.arg == nil {
				got, ok = intKey.Execute(registry, tenant.Is("acme"))
			} else {
				got, ok = intKey.ExecuteWith(registry, tc.arg, tenant.Is("acme"))
			}
			s.True(ok)
			s.Equal(tc.want, got)
		})
	}
}

func (s *failpointSuite) TestFail() {
	injected := errors.New("injected")
	for _, tc := range []struct {
		name      string
		configure func(*failpoint.Failpoint[error])
		want      error
	}{
		{name: "disabled"},
		{name: "return", configure: func(fp *failpoint.Failpoint[error]) { fp.Return(injected) }, want: injected},
		{name: "explicit nil", configure: func(fp *failpoint.Failpoint[error]) { fp.Return(nil) }},
		{name: "call", configure: func(fp *failpoint.Failpoint[error]) {
			fp.Call(func() error { return injected })
		}, want: injected},
		{name: "call returning nil", configure: func(fp *failpoint.Failpoint[error]) {
			fp.Call(func() error { return nil })
		}},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry, fp := register(faultKey)
			if tc.configure != nil {
				tc.configure(fp)
			}

			s.Equal(tc.want, faultKey.Fail(s.Context(), registry))
			s.Equal(tc.want, faultKey.FailWith(s.Context(), registry, 1))
		})
	}

	s.Run("ignores a failpoint of another type", func(s *failpointSuite) {
		// Hook keys bypass duplicate-name validation here.
		registry := failpoint.NewRegistry()
		fp := failpoint.New(failpoint.NewHookKey[int](faultKey.Name()))
		fp.Return(1)
		registry.Set(fp, failpoint.AnyScope)

		s.NoError(faultKey.Fail(s.Context(), registry))
	})

	s.Run("nil registry", func(s *failpointSuite) {
		s.NoError(faultKey.Fail(s.Context(), nil))
	})
}

func (s *failpointSuite) TestFaultCallWith() {
	injected := errors.New("injected")
	zeroArgument := errors.New("zero argument")
	for _, tc := range []struct {
		name string
		arg  any
		want error
	}{
		{name: "matching type", arg: 21, want: injected},
		{name: "different type", arg: "21", want: zeroArgument},
		{name: "no argument", want: zeroArgument},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry, fp := register(faultKey)
			fp.CallWith(func(n int) error {
				switch n {
				case 21:
					return injected
				case 0:
					return zeroArgument
				default:
					return fmt.Errorf("unexpected argument: %d", n)
				}
			})

			if tc.arg == nil {
				s.ErrorIs(faultKey.Fail(s.Context(), registry), tc.want)
			} else {
				s.ErrorIs(faultKey.FailWith(s.Context(), registry, tc.arg), tc.want)
			}
		})
	}
}

func (s *failpointSuite) TestFaultBlock() {
	for _, tc := range []struct {
		name    string
		release func(context.CancelFunc, *failpoint.Failpoint[error])
		want    error
	}{
		{name: "cancel", release: func(cancel context.CancelFunc, _ *failpoint.Failpoint[error]) { cancel() }, want: context.Canceled},
		{name: "disable", release: func(_ context.CancelFunc, fp *failpoint.Failpoint[error]) { fp.Disable() }},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			s.Synctest(func(s *failpointSuite) {
				registry, fp := register(faultKey)
				fp.Block()
				defer fp.Disable()
				ctx, cancel := context.WithCancel(s.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- faultKey.FailWith(ctx, registry, 1) }()
				s.NoError(fp.Wait(s.Context()))
				synctest.Wait()
				s.Empty(done)

				tc.release(cancel, fp)
				synctest.Wait()
				s.Len(done, 1)
				s.ErrorIs(s.Rcv(done), tc.want)
			})
		})
	}
}

func (s *failpointSuite) TestTrip() {
	type registration struct {
		matcher failpoint.Matcher
		on      bool
	}
	unscoped := registration{failpoint.AnyScope, true}
	acme := registration{tenant.Matches("acme"), true}
	acmeOff := registration{tenant.Matches("acme"), false}
	europe := registration{region.Matches("eu"), true}
	acmeInEurope := acme.matcher.And(europe.matcher)
	acmeEuropeOn := registration{acmeInEurope, true}
	acmeEuropeOff := registration{acmeInEurope, false}
	zone := failpoint.NewDimension("zone")
	acmeZoneOff := registration{acme.matcher.And(zone.Matches("z1")), false}
	acmeEuropeZoneOn := registration{acmeInEurope.And(zone.Matches("z1")), true}
	acmeScope := failpoint.Scope{tenant.Is("acme")}
	otherScope := failpoint.Scope{tenant.Is("globex")}
	acmeEuropeScope := failpoint.Scope{tenant.Is("acme"), region.Is("eu")}
	acmeEuropeZoneScope := failpoint.Scope{tenant.Is("acme"), region.Is("eu"), zone.Is("z1")}

	for _, tc := range []struct {
		name          string
		registrations []registration
		scope         failpoint.Scope
		want          bool
	}{
		{name: "no registration"},
		{name: "unscoped registration", registrations: []registration{unscoped}, want: true},
		{name: "matching dimension", registrations: []registration{acme}, scope: acmeScope, want: true},
		{name: "fallback on miss", registrations: []registration{unscoped, acmeOff}, scope: otherScope, want: true},
		{name: "scope value differs", registrations: []registration{acme}, scope: otherScope},
		{name: "scope dimension differs", registrations: []registration{acme}, scope: failpoint.Scope{region.Is("acme")}},
		{name: "scoped registration requires scope", registrations: []registration{acme}},
		{name: "matches a pair in a larger scope", registrations: []registration{europe}, scope: acmeEuropeScope, want: true},
		{name: "disabled scope overrides earlier fallback", registrations: []registration{unscoped, acmeOff}, scope: acmeScope},
		{name: "disabled scope overrides later fallback", registrations: []registration{acmeOff, unscoped}, scope: acmeScope},
		{name: "first match wins a tie", registrations: []registration{europe, acmeOff}, scope: acmeEuropeScope, want: true},
		{name: "first match wins a tie even if disabled", registrations: []registration{acmeOff, europe}, scope: acmeEuropeScope},
		{name: "matches all pairs in any order", registrations: []registration{acmeEuropeOn}, scope: failpoint.Scope{region.Is("eu"), tenant.Is("acme")}, want: true},
		{name: "one pair differs", registrations: []registration{acmeEuropeOn}, scope: failpoint.Scope{tenant.Is("acme"), region.Is("us")}},
		{name: "one pair is missing", registrations: []registration{acmeEuropeOn}, scope: acmeScope},
		{name: "two pairs override an earlier single pair", registrations: []registration{acmeOff, acmeEuropeOn}, scope: acmeEuropeScope, want: true},
		{name: "two pairs override a later single pair even if disabled", registrations: []registration{acmeEuropeOff, acme}, scope: acmeEuropeScope},
		{name: "three pairs override two", registrations: []registration{acmeEuropeOff, acmeEuropeZoneOn}, scope: acmeEuropeZoneScope, want: true},
		{name: "first match wins a tie between two-pair matchers", registrations: []registration{acmeZoneOff, acmeEuropeOn}, scope: acmeEuropeZoneScope},
		{name: "single pair applies when a pair is missing", registrations: []registration{acmeEuropeOff, acme}, scope: acmeScope, want: true},
		{name: "two pairs override the fallback", registrations: []registration{unscoped, acmeEuropeOff}, scope: acmeEuropeScope},
		{name: "fallback applies when a pair is missing", registrations: []registration{acmeEuropeOff, unscoped}, scope: acmeScope, want: true},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			for _, reg := range tc.registrations {
				fp := failpoint.New(testSwitch)
				if reg.on {
					fp.On()
				}
				registry.Set(fp, reg.matcher)
			}
			s.Equal(tc.want, testSwitch.Trip(registry, tc.scope...))
		})
	}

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
	scopes := []failpoint.Scope{
		{tenant.Is("b")}, {tenant.Is("c")}, {tenant.Is("d")}, {tenant.Is("e")},
		{tenant.Is("f")}, {tenant.Is("g")}, {tenant.Is("h")}, {tenant.Is("i")},
		{tenant.Is("j")},
	}
	firstEight := []string{"tenant=b", "tenant=c", "tenant=d", "tenant=e", "tenant=f", "tenant=g", "tenant=h", "tenant=i"}
	for _, tc := range []struct {
		name      string
		scopes    []failpoint.Scope
		noRecord  bool
		fallback  bool
		want      []string
		truncated bool
	}{
		{
			name:   "distinct scopes in first-seen order",
			scopes: []failpoint.Scope{scopes[1], scopes[0], scopes[1], nil},
			want:   []string{"tenant=c", "tenant=b", "no scope"},
		},
		{name: "matching registration", scopes: []failpoint.Scope{{tenant.Is("acme")}}},
		{name: "matching fallback", scopes: scopes[:1], fallback: true},
		{name: "recording is opt-in", scopes: scopes[:1], noRecord: true},
		{name: "exactly eight distinct scopes", scopes: append([]failpoint.Scope{scopes[0]}, scopes[:8]...), want: firstEight},
		{name: "more than eight distinct scopes", scopes: scopes, want: firstEight, truncated: true},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			fp := failpoint.New(testSwitch).On()
			if !tc.noRecord {
				fp.RecordMisses()
			}
			registry.Set(fp, tenant.Matches("acme"))
			if tc.fallback {
				registry.Set(failpoint.New(testSwitch).On(), failpoint.AnyScope)
			}
			for _, scope := range tc.scopes {
				testSwitch.Trip(registry, scope...)
			}

			fp.Disable()
			scopes, truncated := fp.MissedScopes()
			s.Equal(tc.want, scopes)
			s.Equal(tc.truncated, truncated)
		})
	}
}

func (s *failpointSuite) TestRecordMissesOfValueFailpoint() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(intKey).RecordMisses()
	fp.Return(7)
	registry.Set(fp, tenant.Matches("acme"))

	_, ok := intKey.Execute(registry, tenant.Is("globex"))
	s.False(ok)
	value, ok := intKey.Execute(registry, tenant.Is("acme"))
	s.True(ok)
	s.Equal(7, value)

	scopes, truncated := fp.MissedScopes()
	s.Equal([]string{"tenant=globex"}, scopes)
	s.False(truncated)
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
