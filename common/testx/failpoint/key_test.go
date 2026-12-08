package failpoint_test

import (
	"cmp"
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type keySuite struct {
	parallelsuite.Suite[*keySuite]
}

func TestKeySuite(t *testing.T) {
	parallelsuite.Run(t, &keySuite{})
}

func (s *keySuite) TestSwitch() {
	s.Run("accessors", func(s *keySuite) {
		s.Equal([3]string{"test.switch", "test.switch", "test key"},
			[3]string{testSwitch.Name(), testSwitch.String(), testSwitch.Description()})
		s.Empty(failpoint.UndeclaredSwitch("test.undeclared").Description())
	})
	for _, tc := range []struct {
		name, key, description string
	}{
		{name: "duplicate name", key: "test.switch", description: "test key"},
		{name: "empty name", description: "test key"},
		{name: "wildcard in the name", key: "test.*", description: "test key"},
		{name: "empty description", key: "test.undescribed"},
	} {
		s.Run(tc.name+" panics", func(s *keySuite) {
			s.Panics(func() { failpoint.NewSwitch(tc.key, tc.description) })
		})
	}
}

func (s *keySuite) TestKeys() {
	s.Equal([2]string{"Wildcard", "ExactOnly"},
		[2]string{failpoint.KeyClassWildcard.String(), failpoint.KeyClassExactOnly.String()})
	keys := failpoint.Keys()
	s.True(slices.IsSortedFunc(keys, func(a, b failpoint.KeyInfo) int { return cmp.Compare(a.Name, b.Name) }))
	for _, want := range []failpoint.KeyInfo{
		{
			Name:        "test.switch",
			Description: "test key",
			Class:       failpoint.KeyClassWildcard,
			Kind:        failpoint.KeyKindSwitch,
			Switch:      testSwitch,
		},
		{
			Name:        "test.only",
			Description: "test key",
			Class:       failpoint.KeyClassExactOnly,
			Kind:        failpoint.KeyKindSwitch,
			Switch:      exactOnlySwitch,
		},
		{
			Name:        "test.fault",
			Description: "test fault key",
			Class:       failpoint.KeyClassWildcard,
			Kind:        failpoint.KeyKindFault,
			Fault:       testFault,
		},
		{
			Name:        "errrule.exactonly",
			Description: "An ExactOnly fault key for rule tests.",
			Class:       failpoint.KeyClassExactOnly,
			Kind:        failpoint.KeyKindFault,
			Fault:       exactOnlyFault,
		},
	} {
		s.Run(want.Name, func(s *keySuite) {
			s.Contains(keys, want)
		})
	}
}

func (s *keySuite) TestFaultKey() {
	s.Run("accessors", func(s *keySuite) {
		s.Equal([3]string{"test.fault", "test.fault", "test fault key"},
			[3]string{testFault.Name(), testFault.String(), testFault.Description()})
		s.Empty(failpoint.FaultKey{}.Description())
	})
	for _, tc := range []struct {
		name, key, description string
	}{
		{name: "duplicate switch name", key: "test.switch", description: "test key"},
		{name: "duplicate fault name", key: "test.fault", description: "test key"},
		{name: "empty name", description: "test key"},
		{name: "wildcard in the name", key: "test.*", description: "test key"},
		{name: "empty description", key: "test.undescribed.fault"},
	} {
		s.Run(tc.name+" panics", func(s *keySuite) {
			s.Panics(func() { failpoint.NewFaultKey(tc.key, tc.description) })
		})
	}
}

func (s *keySuite) TestFaultRuleDelayCancellation() {
	s.Synctest(func(s *keySuite) {
		registry := failpoint.NewRegistry()
		s.NoError(registry.SetRules(failpoint.RuleSet{
			Rules: []failpoint.Rule{delayRule(failpoint.KeyPattern(testFault.Name()), &failpoint.Delay{
				Min: time.Hour,
				Max: time.Hour,
			})},
		}))
		ctx, cancel := context.WithCancel(s.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- testFault.FailWith(ctx, registry, nil) }()
		synctest.Wait()
		s.Empty(done)

		cancel()
		synctest.Wait()
		s.Len(done, 1)
		s.ErrorIs(s.Rcv(done), context.Canceled)
	})
}

func (s *keySuite) TestFaultContextScope() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(testFault)
	fp.Return(errBoom)
	registry.Set(fp, tenant.Matches("acme").And(region.Matches("eu")))
	s.NoError(registry.SetRules(failpoint.RuleSet{
		Rules: []failpoint.Rule{
			{
				Key:                   failpoint.KeyPattern(testFault.Name()),
				Scope:                 tenant.Matches("globex").And(region.Matches("eu")),
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{fault(0, errBang)},
			},
		},
	}))
	ambient := failpoint.WithScope(s.Context(), tenant.Is("acme"), region.Is("eu"))
	for _, tc := range []struct {
		name  string
		ctx   context.Context
		scope failpoint.Scope
		want  error
	}{
		{
			name: "ambient values match registration",
			ctx:  ambient,
			want: errBoom,
		},
		{
			name:  "explicit tenant overrides ambient tenant and matches rule",
			ctx:   ambient,
			scope: failpoint.Scope{tenant.Is("globex")},
			want:  errBang,
		},
		{
			name:  "unrelated context uses only explicit values",
			ctx:   s.Context(),
			scope: failpoint.Scope{tenant.Is("acme")},
		},
	} {
		s.Run(tc.name, func(s *keySuite) {
			s.ErrorIs(testFault.Fail(tc.ctx, registry, tc.scope...), tc.want)
			s.ErrorIs(testFault.FailWith(tc.ctx, registry, "arg", tc.scope...), tc.want)
		})
	}
}

//nolint:parallelsuitelint // testing.AllocsPerRun requires a sequential test.
func TestFailWithoutContextScopeDoesNotAllocate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		registry *failpoint.Registry
	}{
		{
			name: "nil registry",
		},
		{
			name:     "empty registry",
			registry: failpoint.NewRegistry(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			allocs := testing.AllocsPerRun(100, func() {
				_ = testFault.Fail(ctx, tc.registry, tenant.Is("acme"), region.Is("eu"))
			})
			require.Zero(t, allocs)
		})
	}
}
