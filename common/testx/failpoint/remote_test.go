package failpoint_test

import (
	"slices"

	"go.temporal.io/testx/failpoint"
)

func (s *registrySuite) TestKeyRegistrations() {
	dimension := failpoint.NewDimension("tenant")
	registry := failpoint.NewRegistry()
	handle := failpoint.New(testFault)
	registered := func() []failpoint.RegistrationState {
		keys := registry.KeyRegistrations()
		i := slices.IndexFunc(keys, func(info failpoint.KeyRegistrations) bool { return info.Name == testFault.Name() })
		s.GreaterOrEqual(i, 0, "missing declared key %s", testFault.Name())
		return keys[i].Registrations
	}
	s.Empty(registered())

	remove := registry.Set(handle, dimension.Matches("acme"))
	scope := map[string]string{"tenant": "acme"}
	s.Equal([]failpoint.RegistrationState{{Scope: scope}}, registered())

	handle.Return(errBoom, failpoint.Times(2))
	for remaining := 2; remaining > 0; remaining-- {
		s.Equal([]failpoint.RegistrationState{{Scope: scope, Action: failpoint.ActionReturn, RemainingFires: remaining}}, registered())
		s.ErrorIs(testFault.Fail(s.Context(), registry, dimension.Is("acme")), errBoom)
	}
	s.Equal([]failpoint.RegistrationState{{Scope: scope, Spent: true}}, registered())

	handle.Return(errBoom, failpoint.Once)
	s.Equal([]failpoint.RegistrationState{{Scope: scope, Action: failpoint.ActionReturn, Once: true, RemainingFires: 1}}, registered())
	handle.Return(errBoom)
	s.Equal([]failpoint.RegistrationState{{Scope: scope, Action: failpoint.ActionReturn}}, registered())
	handle.Disable()
	s.Equal([]failpoint.RegistrationState{{Scope: scope}}, registered())

	remove()
	s.Empty(registered())
}
