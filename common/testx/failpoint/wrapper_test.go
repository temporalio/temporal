package failpoint_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
)

var (
	testWrapper      = failpoint.NewWrapper("test.wrapper", "the test call")
	exactOnlyWrapper = failpoint.NewWrapper("wrapper.exactonly", "the exact-only test call", failpoint.ExactOnly)
	reservedWrapper  = failpoint.NewWrapper("wrapper.reserved", "the test call")
	errWrapperCall   = errors.New("the call failed")
	errWrapperFault  = errors.New("the injected fault")
	wrapperCallValue = 7

	// nilWrapper is declared at package level because a key can be declared only once, and a suite may run
	// more than once.
	nilScopeCalled atomic.Bool
	nilWrapper     = failpoint.NewWrapper2("wrapper.two.nil", "the call",
		func(string) []failpoint.ScopeValue { nilScopeCalled.Store(true); return nil },
		func(string) []failpoint.ScopeValue { nilScopeCalled.Store(true); return nil })

	wrapperZone = failpoint.NewDimension("wrapper-zone")
	twoWrapper  = failpoint.NewWrapper2("wrapper.two", "the two-argument test call",
		func(request string) []failpoint.ScopeValue { return []failpoint.ScopeValue{tenant.Is(request)} },
		func(zone string) []failpoint.ScopeValue { return []failpoint.ScopeValue{wrapperZone.Is(zone)} })
)

type wrapperSuite struct {
	parallelsuite.Suite[*wrapperSuite]
}

func TestWrapperSuite(t *testing.T) {
	parallelsuite.Run(t, &wrapperSuite{})
}

// counted returns a call that counts its runs.
func counted(runs *int, value int, err error) func() (int, error) {
	return func() (int, error) {
		*runs++
		return value, err
	}
}

func (s *wrapperSuite) TestKeys() {
	s.Equal("test.wrapper", testWrapper.Name())
	s.Equal("test.wrapper.before", testWrapper.Before().Name())
	s.Equal("test.wrapper.after", testWrapper.After().Name())
	s.Equal("Before the test call runs.", testWrapper.Before().Description())
	s.Equal("After the test call returned.", testWrapper.After().Description())

	_, ok := failpoint.LookupKey(testWrapper.Name())
	s.False(ok)
	for _, key := range []failpoint.FaultKey{testWrapper.Before(), testWrapper.After()} {
		info, ok := failpoint.LookupKey(key.Name())
		s.True(ok)
		s.Equal(key, info.Fault)
	}
}

func (s *wrapperSuite) TestAfterCollision() {
	name := fmt.Sprintf("wrapper.collision.%x", [16]byte(uuid.New()))
	after := failpoint.NewFaultKey(name+".after", "a test fault key")
	s.PanicsWithValue(fmt.Sprintf("failpoint: duplicate key %q", name+".after"), func() {
		failpoint.NewWrapper(name, "the test call")
	})
	info, ok := failpoint.LookupKey(after.Name())
	s.True(ok)
	s.Equal(after, info.Fault)
	_, ok = failpoint.LookupKey(name + ".before")
	s.False(ok)
	failpoint.NewFaultKey(name, "a standalone fault key")
}

func (s *wrapperSuite) TestWrapperNameCollisions() {
	s.Run("a wrapper name is already a key", func(s *wrapperSuite) {
		s.PanicsWithValue(`failpoint: wrapper name "test.fault" is already a key`, func() {
			failpoint.NewWrapper(testFault.Name(), "the test call")
		})
	})
	s.Run("a key name is already a wrapper", func(s *wrapperSuite) {
		s.PanicsWithValue(`failpoint: key "wrapper.reserved" conflicts with a wrapper name`, func() {
			failpoint.NewFaultKey(reservedWrapper.Name(), "a test fault key")
		})
	})
	s.Run("a wrapper name is already a wrapper", func(s *wrapperSuite) {
		s.PanicsWithValue(`failpoint: duplicate wrapper "test.wrapper"`, func() {
			failpoint.NewWrapper(testWrapper.Name(), "the test call")
		})
	})
}

func (s *wrapperSuite) TestNewWrapperRejectsInvalidInput() {
	for _, tc := range []struct {
		test, name, call, message string
	}{
		{test: "empty name", call: "the test call", message: "failpoint: empty key name"},
		{test: "empty call", name: "wrapper.emptycall", message: `failpoint: key "wrapper.emptycall" has no description`},
		{test: "uppercase name", name: "wrapper.Upper", call: "the test call", message: `failpoint: key "wrapper.Upper" must be lowercase and dot-separated (^[a-z0-9_]+(\.[a-z0-9_]+)*$)`},
	} {
		s.Run(tc.test, func(s *wrapperSuite) {
			s.PanicsWithValue(tc.message, func() { failpoint.NewWrapper(tc.name, tc.call) })
		})
	}
}

func (s *wrapperSuite) TestWrap() {
	s.Run("runs the call and returns what it returns", func(s *wrapperSuite) {
		for _, callErr := range []error{nil, errWrapperCall} {
			var runs int
			value, err := testWrapper.Wrap(s.Context(), failpoint.NewRegistry(), "request", counted(&runs, 7, callErr))
			s.Equal([3]any{7, callErr, 1}, [3]any{value, err, runs})
		}
	})

	s.Run("a nil registry runs the call", func(s *wrapperSuite) {
		var runs int
		value, err := testWrapper.Wrap(s.Context(), nil, "request", counted(&runs, 7, nil))
		s.Equal([3]any{7, error(nil), 1}, [3]any{value, err, runs})
	})

	s.Run("an error on the before key skips the call", func(s *wrapperSuite) {
		registry, fp := registryWithFailpoint(s.T(), testWrapper.Before())
		fp.Return(errWrapperFault)
		var runs int
		value, err := testWrapper.Wrap(s.Context(), registry, "request", counted(&runs, 7, nil))
		s.Equal([3]any{0, errWrapperFault, 0}, [3]any{value, err, runs})
	})

	s.Run("an error on the after key replaces the result of the call", func(s *wrapperSuite) {
		registry, fp := registryWithFailpoint(s.T(), testWrapper.After())
		fp.Return(errWrapperFault)
		var runs int
		value, err := testWrapper.Wrap(s.Context(), registry, "request", counted(&runs, 7, nil))
		s.Equal([3]any{0, errWrapperFault, 1}, [3]any{value, err, runs})
	})

	s.Run("the after key fires when the call failed", func(s *wrapperSuite) {
		registry, fp := registryWithFailpoint(s.T(), testWrapper.After())
		fp.Return(errWrapperFault)
		var runs int
		_, err := testWrapper.Wrap(s.Context(), registry, "request", counted(&runs, 0, errWrapperCall))
		s.ErrorIs(err, errWrapperFault)
	})

	s.Run("callbacks get the request and the result", func(s *wrapperSuite) {
		registry := failpoint.NewRegistry()
		request := failpoint.New(testWrapper.Before())
		registry.Set(request, failpoint.AnyScope)
		var gotRequest any
		request.CallWith(func(_ context.Context, got string) error {
			gotRequest = got
			return nil
		})
		response := failpoint.New(testWrapper.After())
		registry.Set(response, failpoint.AnyScope)
		var gotResult failpoint.Result[int]
		response.CallWith(func(_ context.Context, got failpoint.Result[int]) error {
			gotResult = got
			return nil
		})

		var runs int
		value, err := testWrapper.Wrap(s.Context(), registry, "request", counted(&runs, 7, errWrapperCall))

		s.Equal("request", gotRequest)
		s.Equal(failpoint.Result[int]{Request: "request", Response: 7, Err: errWrapperCall}, gotResult)
		s.Equal([2]any{7, errWrapperCall}, [2]any{value, err})
	})

	s.Run("both keys use the scope", func(s *wrapperSuite) {
		for _, key := range []failpoint.FaultKey{testWrapper.Before(), testWrapper.After()} {
			registry := failpoint.NewRegistry()
			fp := failpoint.New(key)
			registry.Set(fp, tenant.Matches("acme"))
			fp.Return(errWrapperFault)

			var runs int
			_, err := testWrapper.Wrap(s.Context(), registry, nil, counted(&runs, 7, nil), tenant.Is("acme"))
			s.ErrorIs(err, errWrapperFault)
			_, err = testWrapper.Wrap(s.Context(), registry, nil, counted(&runs, 7, nil), tenant.Is("globex"))
			s.NoError(err)
		}
	})
}

func (s *wrapperSuite) TestAfterKeyUsesRegistryAtCompletion() {
	for _, tc := range []struct {
		name  string
		after failpoint.FaultKey
		wrap  func(context.Context, *failpoint.Registry, func()) error
	}{
		{"Wrap", testWrapper.After(), func(ctx context.Context, registry *failpoint.Registry, during func()) error {
			_, err := testWrapper.Wrap(ctx, registry, "request", func() (int, error) { during(); return 7, nil })
			return err
		}},
		{"Do", testWrapper.After(), func(ctx context.Context, registry *failpoint.Registry, during func()) error {
			return testWrapper.Do(ctx, registry, "request", func() error { during(); return nil })
		}},
		{"Wrapper2.Wrap", twoWrapper.After(), func(ctx context.Context, registry *failpoint.Registry, during func()) error {
			_, err := twoWrapper.Wrap(ctx, registry, "acme", "a", func() (int, error) { during(); return 7, nil })
			return err
		}},
		{"Wrapper2.Do", twoWrapper.After(), func(ctx context.Context, registry *failpoint.Registry, during func()) error {
			return twoWrapper.Do(ctx, registry, "acme", "a", func() error { during(); return nil })
		}},
	} {
		s.Run(tc.name, func(s *wrapperSuite) {
			s.Run("registered during the call", func(s *wrapperSuite) {
				registry := failpointtest.NewRegistry(s.T())
				fp := failpoint.New(tc.after)
				fp.Return(errWrapperFault)
				s.ErrorIs(tc.wrap(s.Context(), registry, func() { registry.Set(fp, failpoint.AnyScope) }), errWrapperFault)
			})

			s.Run("replaced during the call", func(s *wrapperSuite) {
				registry, original := registryWithFailpoint(s.T(), tc.after)
				original.Return(errWrapperCall)
				replacement := failpoint.New(tc.after)
				replacement.Return(errWrapperFault)
				s.ErrorIs(tc.wrap(s.Context(), registry, func() { registry.Set(replacement, failpoint.AnyScope) }), errWrapperFault)
				s.Zero(original.TotalFires())
			})

			s.Run("removed during the call", func(s *wrapperSuite) {
				registry, fp := registryWithFailpoint(s.T(), tc.after)
				fp.Return(errWrapperFault)
				s.NoError(tc.wrap(s.Context(), registry, func() { registry.Delete(tc.after, failpoint.AnyScope) }))
				s.Zero(fp.TotalFires())
			})

			s.Run("rule installed during the call", func(s *wrapperSuite) {
				registry := failpointtest.NewRegistry(s.T())
				s.ErrorIs(tc.wrap(s.Context(), registry, func() {
					s.NoError(registry.SetRules(wrapperRules(tc.after.Name())))
				}), errWrapperDecl)
			})
		})
	}
}

func (s *wrapperSuite) TestExactOnlyWrapperRegistered() {
	for _, key := range []failpoint.FaultKey{exactOnlyWrapper.Before(), exactOnlyWrapper.After()} {
		s.Run("registered "+key.Name(), func(s *wrapperSuite) {
			registry, fp := registryWithFailpoint(s.T(), key)
			fp.Return(errWrapperFault)
			_, err := exactOnlyWrapper.Wrap(s.Context(), registry, nil, func() (int, error) { return 7, nil })
			s.ErrorIs(err, errWrapperFault)
		})
	}
}

func (s *wrapperSuite) TestDo() {
	run := func(ctx context.Context, registry *failpoint.Registry, callErr error) (int, error) {
		var runs int
		err := testWrapper.Do(ctx, registry, "request", func() error {
			runs++
			return callErr
		})
		return runs, err
	}

	s.Run("runs the call and returns its error", func(s *wrapperSuite) {
		for _, registry := range []*failpoint.Registry{nil, failpoint.NewRegistry()} {
			runs, err := run(s.Context(), registry, errWrapperCall)
			s.Equal([2]any{errWrapperCall, 1}, [2]any{err, runs})
		}
	})

	s.Run("an error on the before key skips the call", func(s *wrapperSuite) {
		registry, fp := registryWithFailpoint(s.T(), testWrapper.Before())
		fp.Return(errWrapperFault)
		runs, err := run(s.Context(), registry, nil)
		s.Equal([2]any{errWrapperFault, 0}, [2]any{err, runs})
	})

	s.Run("the after key fires when the call failed and replaces its error", func(s *wrapperSuite) {
		registry, fp := registryWithFailpoint(s.T(), testWrapper.After())
		fp.Return(errWrapperFault)
		runs, err := run(s.Context(), registry, errWrapperCall)
		s.Equal([2]any{errWrapperFault, 1}, [2]any{err, runs})
	})

	s.Run("callbacks on the after key get the request and the error", func(s *wrapperSuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testWrapper.After())
		registry.Set(fp, failpoint.AnyScope)
		var got failpoint.Result[struct{}]
		fp.CallWith(func(_ context.Context, result failpoint.Result[struct{}]) error {
			got = result
			return nil
		})
		_, _ = run(s.Context(), registry, errWrapperCall)
		s.Equal(failpoint.Result[struct{}]{Request: "request", Err: errWrapperCall}, got)
	})

}

// AllocsPerRun cannot run in a parallel test.
func (s *wrapperSuite) TestWrappersWithoutRegistryDoNotAllocate(parallelsuite.Sequential) {
	ctx := s.Context()
	call := func() error { return nil }
	scope := tenant.Is("acme")
	allocs := testing.AllocsPerRun(100, func() {
		_ = testWrapper.Do(ctx, nil, nil, call, scope)
		_ = twoWrapper.Do(ctx, nil, "acme", "a", call)
	})
	s.Zero(allocs, "a wrapper allocated for a nil registry")
}

func (s *wrapperSuite) TestWrappersIgnoreFromCtx() {
	registry := failpoint.NewRegistry()
	for _, key := range []failpoint.FaultKey{testWrapper.Before(), testWrapper.After(), twoWrapper.Before(), twoWrapper.After()} {
		fp := failpoint.New(key)
		fp.Return(errWrapperFault)
		registry.Set(fp, failpoint.AnyScope)
	}
	ctx := failpoint.WithRegistry(s.Context(), registry)
	marker := failpoint.FromCtx
	var runs int
	call := counted(&runs, wrapperCallValue, errWrapperCall)
	do := func() error {
		_, err := call()
		return err
	}

	value, err := testWrapper.Wrap(ctx, marker, nil, call)
	s.Equal([3]any{wrapperCallValue, errWrapperCall, 1}, [3]any{value, err, runs})
	err = testWrapper.Do(ctx, marker, nil, do)
	s.Equal([2]any{errWrapperCall, 2}, [2]any{err, runs})
	value, err = twoWrapper.Wrap(ctx, marker, "acme", "a", call)
	s.Equal([3]any{wrapperCallValue, errWrapperCall, 3}, [3]any{value, err, runs})
	err = twoWrapper.Do(ctx, marker, "acme", "a", do)
	s.Equal([2]any{errWrapperCall, 4}, [2]any{err, runs})
}

func (s *wrapperSuite) TestWrapperContextScope() {
	ctx := failpoint.WithScope(s.Context(), tenant.Is("globex"), region.Is("eu"))
	matcher := tenant.Matches("acme").And(region.Matches("eu"))
	for _, wrapper := range []interface {
		Before() failpoint.FaultKey
		After() failpoint.FaultKey
	}{testWrapper, twoWrapper} {
		for _, key := range []failpoint.FaultKey{wrapper.Before(), wrapper.After()} {
			s.Run(key.Name(), func(s *wrapperSuite) {
				registry := failpoint.NewRegistry()
				fp := failpoint.New(key)
				fp.Return(errWrapperFault)
				registry.Set(fp, matcher)
				call := func() (int, error) { return 7, nil }
				do := func() error { return nil }
				switch wrapper := wrapper.(type) {
				case failpoint.Wrapper:
					s.ErrorIs(wrapper.Do(ctx, registry, nil, do, tenant.Is("acme")), errWrapperFault)
					_, err := wrapper.Wrap(ctx, registry, nil, call, tenant.Is("acme"))
					s.ErrorIs(err, errWrapperFault)
				case failpoint.Wrapper2[string, string]:
					s.ErrorIs(wrapper.Do(ctx, registry, "acme", "a", do), errWrapperFault)
					_, err := wrapper.Wrap(ctx, registry, "acme", "a", call)
					s.ErrorIs(err, errWrapperFault)
				default:
					s.FailNow("unexpected wrapper type")
				}
			})
		}
	}
}

func (s *wrapperSuite) TestWrapper2() {
	s.Equal("wrapper.two", twoWrapper.Name())
	s.Equal("wrapper.two.before", twoWrapper.Before().Name())
	s.Equal("wrapper.two.after", twoWrapper.After().Name())

	for _, key := range []failpoint.FaultKey{twoWrapper.Before(), twoWrapper.After()} {
		s.Run(key.Name(), func(s *wrapperSuite) {
			registry := failpoint.NewRegistry()
			fp := failpoint.New(key)
			registry.Set(fp, tenant.Matches("acme").And(wrapperZone.Matches("a")))
			fp.Return(errWrapperFault)
			run := func(first, second string) error {
				return twoWrapper.Do(s.Context(), registry, first, second, func() error { return nil })
			}

			s.ErrorIs(run("acme", "a"), errWrapperFault)
			s.NoError(run("globex", "a"))
			s.NoError(run("acme", "b"))
		})
	}

	s.Run("Wrap returns the response and passes the arguments", func(s *wrapperSuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(twoWrapper.Before())
		registry.Set(fp, failpoint.AnyScope)
		var got failpoint.Args2[string, string]
		fp.CallWith(func(_ context.Context, args failpoint.Args2[string, string]) error {
			got = args
			return nil
		})

		value, err := twoWrapper.Wrap(s.Context(), registry, "acme", "a", func() (int, error) { return 7, nil })

		s.Equal([2]any{7, error(nil)}, [2]any{value, err})
		s.Equal(failpoint.Args2[string, string]{First: "acme", Second: "a"}, got)
	})

	s.Run("the after key gets the arguments as the request", func(s *wrapperSuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(twoWrapper.After())
		registry.Set(fp, failpoint.AnyScope)
		var got failpoint.Result[struct{}]
		fp.CallWith(func(_ context.Context, result failpoint.Result[struct{}]) error {
			got = result
			return nil
		})

		err := twoWrapper.Do(s.Context(), registry, "acme", "a", func() error { return errWrapperCall })

		s.ErrorIs(err, errWrapperCall)
		s.Equal(failpoint.Result[struct{}]{Request: failpoint.Args2[string, string]{First: "acme", Second: "a"}, Err: errWrapperCall}, got)
	})

	s.Run("a nil registry runs the call and no scope function", func(s *wrapperSuite) {
		nilScopeCalled.Store(false)
		var runs int
		s.NoError(nilWrapper.Do(s.Context(), nil, "x", "y", func() error { runs++; return nil }))
		s.Equal(1, runs)
		s.False(nilScopeCalled.Load())
	})
}
