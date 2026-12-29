package failpoint_test

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

// Declarations shared by the tests in this package. NewSwitch rejects duplicate names, so each
// key is declared once.
var (
	testSwitch      = failpoint.NewSwitch("test.switch", "test key")
	testFault       = failpoint.NewFaultKey("test.fault", "test fault key")
	scopeSwitch     = failpoint.NewSwitch("scope.a", "test key")
	exactOnlySwitch = failpoint.NewSwitch("test.only", "test key", failpoint.ExactOnly)
	testValue       = failpoint.NewValueKey[openResult]("test.value", "test value key")

	tenant = failpoint.NewDimension("tenant")
	region = failpoint.NewDimension("region")
)

// registryWithFailpoint returns a new registry with a new failpoint for key, registered for every
// scope.
func registryWithFailpoint[F failpoint.Handle](t testing.TB, key failpoint.KeyOf[F]) (*failpoint.Registry, F) {
	registry := failpointtest.NewRegistry(t)
	fp := failpoint.New(key)
	registry.Set(fp, failpoint.AnyScope)
	return registry, fp
}

// openResult is a pair of results, as a value key injects them.
type openResult struct {
	Name string
	Err  error
}
