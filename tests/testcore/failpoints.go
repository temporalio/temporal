package testcore

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

// InjectFailpoint registers a failpoint for key, scoped to the namespace of env, in the registry
// of the test cluster. It returns the failpoint to configure. The test's cleanup removes and disables
// it, and the test fails if the failpoint never fired, unless it has the MayNotFire option.
func InjectFailpoint[T any](env *TestEnv, key failpoint.Key[T], opts ...failpointtest.Option) *failpoint.Failpoint[T] {
	return InjectFailpointIn(env.T(), env.GetTestCluster(), key.ForScope(env.NamespaceID().String()), opts...)
}

// InjectFailpointIn is like InjectFailpoint for a key that is already scoped, and a cluster that
// is not necessarily the one of a TestEnv. It fails the test for an unscoped key, which would apply
// to every namespace of a shared cluster.
func InjectFailpointIn[T any](
	t testing.TB,
	cluster *TestCluster,
	key failpoint.Key[T],
	opts ...failpointtest.Option,
) *failpoint.Failpoint[T] {
	if key.Scope() == "" {
		t.Fatalf("failpoint %s is unscoped and would apply to every namespace of a shared cluster", key)
	}
	return failpointtest.Inject(t, failpointRegistry(cluster), key, opts...)
}

// failpointRegistry returns the failpoint registry of the cluster.
// On a shared cluster it holds the failpoints of other tests too.
func failpointRegistry(cluster *TestCluster) *failpoint.Registry {
	return cluster.host.failpointRegistry
}
