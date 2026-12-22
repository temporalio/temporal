//go:build !test_dep

package testonlyfailpoint

// BindLegacyKey has no effect without test_dep.
func BindLegacyKey[T any, S ~string](_ Key[T, S], _ string, _ Dimension) {}

// BindLegacyGlobalKey has no effect without test_dep.
func BindLegacyGlobalKey[T any](_ Key[T, globalScope], _ string) {}

func rememberLegacyValueKey[T any](_ string, _ ValueKey[T]) {}
