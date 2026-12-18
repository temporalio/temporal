//go:build test_dep

package testonlyfailpoint_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

type namespaceID string
type namespaceName string

var (
	namespaceIDDimension   = testonlyfailpoint.NewDimension("namespaceID")
	namespaceNameDimension = testonlyfailpoint.NewDimension("namespaceName")

	legacyIDKey = testonlyfailpoint.NewKey[int, namespaceID]()
	nativeIDKey = testonlyfailpoint.NewValueKey[int]("testhooks.compat_id", "Inject an integer by namespace ID.")

	nativeGlobalKey = testonlyfailpoint.NewValueKey[func()]("testhooks.compat_global", "Inject a global callback.")
	legacyGlobalKey = testonlyfailpoint.NewGlobalKey[func()]()

	legacyNameKey = testonlyfailpoint.NewKey[bool, namespaceName]()
	nativeNameKey testonlyfailpoint.ValueKey[bool]

	legacyOnlyKey = testonlyfailpoint.NewKey[int, namespaceID]()
)

func init() {
	testonlyfailpoint.BindLegacyKey(legacyIDKey, nativeIDKey.Name(), namespaceIDDimension)
	testonlyfailpoint.BindLegacyGlobalKey(legacyGlobalKey, nativeGlobalKey.Name())
	testonlyfailpoint.BindLegacyKey(legacyNameKey, "testhooks.compat_name", namespaceNameDimension)
	nativeNameKey = testonlyfailpoint.NewValueKey[bool]("testhooks.compat_name", "Inject a boolean by namespace name.") //nolint:failpointlint // Exercise binding before declaration.
	testonlyfailpoint.BindLegacyKey(legacyOnlyKey, "testhooks.compat_undeclared", namespaceIDDimension)
}

func TestLegacyScopedRegistrationSharesNativeRegistration(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	registry := testonlyfailpoint.NewRegistry()
	scope := namespaceID("same")
	legacy := testonlyfailpoint.NewHook(legacyIDKey, 0)
	removeLegacy := legacy.Apply(registry, scope)
	t.Cleanup(removeLegacy)

	value, found := nativeIDKey.Execute(t.Context(), registry, namespaceIDDimension.Is(scope))
	require.True(t, found)
	require.Zero(t, value)
	_, found = nativeIDKey.Execute(t.Context(), registry, namespaceNameDimension.Is(namespaceName(scope)))
	require.False(t, found)

	native := testonlyfailpoint.New(nativeIDKey)
	native.Return(42)
	removeNative := registry.Set(native, namespaceIDDimension.Matches(scope))
	t.Cleanup(removeNative)
	removeLegacy()
	value, found = testonlyfailpoint.Get(registry, legacyIDKey, scope)
	require.True(t, found)
	require.Equal(t, 42, value)

	removeCurrent := testonlyfailpoint.Set(registry, legacyIDKey, 7, scope)
	t.Cleanup(removeCurrent)
	removeNative()
	value, found = nativeIDKey.Execute(t.Context(), registry, namespaceIDDimension.Is(scope))
	require.True(t, found)
	require.Equal(t, 7, value)
	removeCurrent()
	_, found = testonlyfailpoint.Get(registry, legacyIDKey, scope)
	require.False(t, found)
	_, found = nativeIDKey.Execute(t.Context(), registry, namespaceIDDimension.Is(scope))
	require.False(t, found)
	_, found = testonlyfailpoint.Get(nil, legacyIDKey, scope)
	require.False(t, found)
}

func TestLegacyGetRetriesReplacedRegistration(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	registry := testonlyfailpoint.NewRegistry()
	scope := namespaceID("replacement")
	native := testonlyfailpoint.New(nativeIDKey)
	selected := make(chan struct{})
	replaced := make(chan struct{})
	native.Return(1, testonlyfailpoint.When(func(any) bool {
		close(selected)
		select {
		case <-replaced:
			return true
		case <-t.Context().Done():
			return false
		}
	}))
	t.Cleanup(registry.Set(native, namespaceIDDimension.Matches(scope)))

	type result struct {
		value int
		found bool
	}
	results := make(chan result, 1)
	go func() {
		value, found := testonlyfailpoint.Get(registry, legacyIDKey, scope)
		results <- result{value: value, found: found}
	}()

	await.Rcv(t, selected)
	t.Cleanup(testonlyfailpoint.Set(registry, legacyIDKey, 2, scope))
	close(replaced)
	require.Equal(t, result{value: 2, found: true}, await.Rcv(t, results))
}

func TestLegacyGetKeepsCurrentRegistrationOff(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	registry := testonlyfailpoint.NewRegistry()
	scope := namespaceID("disabled")
	fallback := testonlyfailpoint.New(nativeIDKey)
	fallback.Return(1)
	t.Cleanup(registry.Set(fallback, testonlyfailpoint.AnyScope))
	t.Cleanup(registry.Set(testonlyfailpoint.New(nativeIDKey), namespaceIDDimension.Matches(scope)))

	_, found := testonlyfailpoint.Get(registry, legacyIDKey, scope)
	require.False(t, found)
}

func TestLegacyNamespaceNameAndGlobalRegistration(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	registry := testonlyfailpoint.NewRegistry()
	t.Cleanup(testonlyfailpoint.Set(registry, legacyNameKey, false, namespaceName("")))
	value, found := nativeNameKey.Execute(t.Context(), registry, namespaceNameDimension.Is(""))
	require.True(t, found)
	require.False(t, value)
	_, found = nativeNameKey.Execute(t.Context(), registry)
	require.False(t, found)

	called := false
	hook := testonlyfailpoint.NewValueHook(nativeGlobalKey, func() { called = true }, testonlyfailpoint.GlobalMatcher)
	t.Cleanup(hook.Apply(registry, testonlyfailpoint.GlobalScope))
	testonlyfailpoint.CallLegacy(registry, legacyGlobalKey, testonlyfailpoint.GlobalScope)
	require.True(t, called)
}

func TestLegacyRegistrationBeforeNativeMigration(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	registry := testonlyfailpoint.NewRegistry()
	scope := namespaceID("legacy")
	t.Cleanup(testonlyfailpoint.Set(registry, legacyOnlyKey, 11, scope))
	value, found := testonlyfailpoint.Get(registry, legacyOnlyKey, scope)
	require.True(t, found)
	require.Equal(t, 11, value)
}
