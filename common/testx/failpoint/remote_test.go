package failpoint_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
)

func TestKeyRegistrations(t *testing.T) { //nolint:parallelsuitelint // exercises the exported remote-control entry points directly
	t.Parallel()

	key, ok := failpoint.LookupKey("test.fault")
	require.True(t, ok)
	require.Equal(t, failpoint.KeyInfo{
		Name: "test.fault", Description: "test fault key", Kind: failpoint.KeyKindFault, Fault: testFault,
	}, key)
	_, ok = failpoint.LookupKey("test.fault.unknown")
	require.False(t, ok)

	dimension := failpoint.NewDimension("tenant")
	matcher, err := failpoint.MatchScope(map[string]string{"tenant": "acme"}, map[string]failpoint.Dimension{"tenant": dimension})
	require.NoError(t, err)
	_, err = failpoint.MatchScope(map[string]string{"other": "acme"}, map[string]failpoint.Dimension{"tenant": dimension})
	require.ErrorContains(t, err, "known dimensions: tenant")

	registry := failpoint.NewRegistry()
	handle := failpoint.New(key.Fault)
	registered := func() []failpoint.RegistrationState {
		for _, info := range registry.KeyRegistrations() {
			if info.Name == key.Name {
				return info.Registrations
			}
		}
		return nil
	}
	require.Empty(t, registered())

	injected, err := failpoint.ResolveError("errrule.Boom")
	require.NoError(t, err)
	handle.Return(injected, failpoint.Once)
	remove := registry.Set(handle, matcher)
	require.Equal(t, []failpoint.RegistrationState{
		{Scope: map[string]string{"tenant": "acme"}, Action: failpoint.ActionReturn, Once: true},
	}, registered())
	require.ErrorIs(t, key.Fault.Fail(context.Background(), registry, dimension.Is("acme")), injected)
	require.Equal(t, []failpoint.RegistrationState{
		{Scope: map[string]string{"tenant": "acme"}, Action: failpoint.ActionNone},
	}, registered())

	remove()
	require.Empty(t, registered())
	_, err = failpoint.ResolveError("errrule.unknown")
	require.ErrorContains(t, err, "known errors:")
	require.ErrorContains(t, err, "errrule.Boom")
}
