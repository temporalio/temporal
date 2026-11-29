package failpoint_test

import "go.temporal.io/testx/failpoint"

// Keys shared by the tests in this package. NewKey rejects duplicate names, so each key is
// declared once.
var (
	errorKey = failpoint.NewKey[error]("test.error", "test key")
	intKey   = failpoint.NewKey[int]("test.int", "test key")
)

// newRegistry returns a registry in which a failpoint is on for each of keys.
func newRegistry(keys ...failpoint.Key[int]) *failpoint.Registry {
	registry := failpoint.NewRegistry()
	for _, key := range keys {
		fp := failpoint.New[int](key)
		fp.On()
		registry.Set(fp)
	}
	return registry
}
