package failpoint_test

import (
	"sync/atomic"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

var deriveSwitch = failpoint.NewSwitch("derive.a", "test key")

type deriverSuite struct {
	parallelsuite.Suite[*deriverSuite]
}

func TestDeriverSuite(t *testing.T) {
	parallelsuite.Run(t, &deriverSuite{})
}

var zone = failpoint.NewDimension("zone")

// regionOf derives the region of tenant t1, and counts the calls of its Lookup.
func regionOf(calls *atomic.Int32) failpoint.Deriver {
	return deriverOf(region, "r1", calls)
}

// deriverOf derives the dimension to, with value, for tenant t1, and counts the calls of its Lookup.
func deriverOf(to failpoint.Dimension, value string, calls *atomic.Int32) failpoint.Deriver {
	return failpoint.Deriver{From: tenant, To: to, Lookup: func(from string) (string, bool) {
		calls.Add(1)
		if from == "t1" {
			return value, true
		}
		return "", false
	}}
}

func (s *deriverSuite) TestFailpoint() {
	s.Run("a failpoint matches a pair that the call site did not have", func(s *deriverSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionOf(&calls))
		fp := failpoint.New(deriveSwitch)
		fp.On()
		registry.Set(fp, region.Matches("r1"))

		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))
		s.False(deriveSwitch.Trip(registry, tenant.Is("t2")))
		s.EqualValues(2, calls.Load())
	})

	s.Run("the derivers run only when they can matter", func(s *deriverSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionOf(&calls))

		deriveSwitch.Trip(registry, tenant.Is("t1"))
		fp := failpoint.New(deriveSwitch)
		fp.On()
		registry.Set(fp, failpoint.AnyScope)
		deriveSwitch.Trip(registry, tenant.Is("t1"))
		s.Zero(calls.Load(), "nothing has a matcher")

		other := failpoint.New(deriveSwitch)
		registry.Set(other, tenant.Matches("t1"))
		s.True(deriveSwitch.Trip(registry, tenant.Is("t2")), "falls back to the failpoint without a matcher")
		s.Zero(calls.Load(), "the scope has a tenant, so the tenant matcher needs no derivation")
	})

	s.Run("a Lookup may use the registry", func(s *deriverSuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(deriveSwitch)
		fp.On()
		registry.Set(fp, region.Matches("r1"))
		// A Lookup that ran under the lock of the registry would deadlock on the write.
		registry.AddScopeDerivers(failpoint.Deriver{From: tenant, To: region, Lookup: func(string) (string, bool) {
			registry.Set(failpoint.New(testSwitch), failpoint.AnyScope)
			return "r1", true
		}})
		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))
	})
}

func (s *deriverSuite) TestRules() {
	rule := failpoint.Rule{Key: "derive.*", Scope: region.Matches("r1"), ActivationProbability: 1, Probability: 0.5}

	s.Run("a rule matches a pair that the call site did not have", func(s *deriverSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))
		s.Equal("00000000", sequence(registry, deriveSwitch, 8, tenant.Is("t1")), "without a deriver the rule doesn't match")

		registry.AddScopeDerivers(regionOf(&calls))
		s.Contains(sequence(registry, deriveSwitch, 8, tenant.Is("t1")), "1")
		s.EqualValues(8, calls.Load())
	})

	s.Run("a call site is counted in its own scope, derived or not", func(s *deriverSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionOf(&calls))
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))

		reference := failpoint.NewRegistry()
		s.NoError(reference.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))
		want := sequence(reference, deriveSwitch, 8, region.Is("r1"))

		// One call site knows the region, the other derives it. They don't share a counter, so
		// each sees the sequence of a first execution, whatever order they run in.
		s.Equal(want, sequence(registry, deriveSwitch, 8, tenant.Is("t1")))
		s.Equal(want, sequence(registry, deriveSwitch, 8, tenant.Is("t1"), region.Is("r1")))
		s.EqualValues(8, calls.Load(), "a call site that has the dimension isn't derived")
	})

	s.Run("a rule that decides first needs no derivation", func(s *deriverSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionOf(&calls))
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{
			{Key: "derive.*", Scope: tenant.Matches("t1"), ActivationProbability: 1, Probability: 1},
			rule,
		}}))
		s.Equal("1111", sequence(registry, deriveSwitch, 4, tenant.Is("t1")))
		s.Zero(calls.Load())
	})
}

func (s *deriverSuite) TestRemove() {
	var first, second atomic.Int32
	registry := failpoint.NewRegistry()
	fp := failpoint.New(deriveSwitch)
	fp.On()
	registry.Set(fp, region.Matches("r1"))
	removeFirst := registry.AddScopeDerivers(regionOf(&first))
	removeSecond := registry.AddScopeDerivers(deriverOf(zone, "z1", &second))

	s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))
	s.EqualValues(1, first.Load())
	s.EqualValues(1, second.Load())

	removeSecond()
	s.True(deriveSwitch.Trip(registry, tenant.Is("t1")), "the other deriver stays")
	s.EqualValues(2, first.Load())
	s.EqualValues(1, second.Load())

	removeFirst()
	s.False(deriveSwitch.Trip(registry, tenant.Is("t1")))
	s.EqualValues(2, first.Load())

	s.NotPanics(func() {
		removeFirst()
		removeSecond()
	}, "removing again, after the last removal, does nothing")
}

func (s *deriverSuite) TestDeriver() {
	regionByTenant := failpoint.Deriver{From: tenant, To: region, Lookup: func(from string) (string, bool) {
		if from == "t1" {
			return "r1", true
		}
		return "", false
	}}

	for _, tc := range []struct {
		name  string
		scope failpoint.Scope
		want  failpoint.Scope
	}{
		{
			name:  "adds the pair of To",
			scope: failpoint.Scope{tenant.Is("t1")},
			want:  failpoint.Scope{tenant.Is("t1"), region.Is("r1")},
		},
		{
			name:  "keeps a pair of To that the scope has",
			scope: failpoint.Scope{tenant.Is("t1"), region.Is("r2")},
			want:  failpoint.Scope{tenant.Is("t1"), region.Is("r2")},
		},
		{
			name:  "keeps a scope without From",
			scope: failpoint.Scope{region.Is("r2")},
			want:  failpoint.Scope{region.Is("r2")},
		},
		{
			name:  "keeps a scope that Lookup has no value for",
			scope: failpoint.Scope{tenant.Is("t2")},
			want:  failpoint.Scope{tenant.Is("t2")},
		},
	} {
		s.Run(tc.name, func(s *deriverSuite) {
			s.Equal(tc.want, regionByTenant.Derive(tc.scope))
		})
	}

	s.Run("a failpoint matches the derived pair", func(s *deriverSuite) {
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionByTenant)
		fp := failpoint.New(deriveSwitch)
		fp.On()
		registry.Set(fp, region.Matches("r1"))

		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))
		s.False(deriveSwitch.Trip(registry, tenant.Is("t2")))
	})

	s.Run("derivers run in order, so one can use the pair of another", func(s *deriverSuite) {
		zone := failpoint.NewDimension("zone")
		zoneByRegion := failpoint.Deriver{From: region, To: zone, Lookup: func(string) (string, bool) { return "z1", true }}
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionByTenant, zoneByRegion)
		fp := failpoint.New(deriveSwitch)
		fp.On()
		registry.Set(fp, zone.Matches("z1"))

		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))
	})

	s.Run("remove takes them out", func(s *deriverSuite) {
		registry := failpoint.NewRegistry()
		remove := registry.AddScopeDerivers(regionByTenant)
		fp := failpoint.New(deriveSwitch)
		fp.On()
		registry.Set(fp, region.Matches("r1"))
		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))

		remove()
		s.False(deriveSwitch.Trip(registry, tenant.Is("t1")))
	})

	s.Run("a deriver must come before the ones that read the pair it adds", func(s *deriverSuite) {
		registry := failpoint.NewRegistry()
		lookup := func(string) (string, bool) { return "", false }
		regionToZone := failpoint.Deriver{From: region, To: zone, Lookup: lookup}
		tenantToRegion := failpoint.Deriver{From: tenant, To: region, Lookup: lookup}
		regionToTenant := failpoint.Deriver{From: region, To: tenant, Lookup: lookup}

		s.NotPanics(func() { registry.AddScopeDerivers(tenantToRegion, regionToZone) })
		s.Panics(func() { registry.AddScopeDerivers(regionToZone, tenantToRegion) })
		s.NotPanics(func() { registry.AddScopeDerivers(tenantToRegion, regionToTenant) }, "each other's reverse")
	})

	s.Run("a deriver must be valid", func(s *deriverSuite) {
		registry := failpoint.NewRegistry()
		lookup := func(string) (string, bool) { return "", false }
		s.Panics(func() { registry.AddScopeDerivers(failpoint.Deriver{From: tenant, To: region}) }, "no Lookup")
		s.Panics(func() { registry.AddScopeDerivers(failpoint.Deriver{From: tenant, To: tenant, Lookup: lookup}) }, "same dimension")
		s.Panics(func() { registry.AddScopeDerivers(failpoint.Deriver{To: region, Lookup: lookup}) }, "no From")
	})
}
