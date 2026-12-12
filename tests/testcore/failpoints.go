package testcore

import (
	"slices"
	"testing"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

// InjectFailpoint registers a failpoint for key in the registry of the test cluster, limited to the
// namespace of env, and returns it for the test to configure. The test's cleanup removes and
// disables it, and the test fails if the failpoint never fired, unless it has the MayNotFire option.
func (e *TestEnv) InjectFailpoint(key failpoint.Switch, opts ...failpointtest.Option) *failpoint.SwitchFailpoint {
	return InjectFailpointIn(e.t, e.cluster, e.nsID, key, opts...)
}

// InjectFailpointIn is InjectFailpoint for a namespace and a cluster that are not necessarily the
// ones of a TestEnv. A failpoint is always limited to one namespace, because a shared cluster
// runs the tests of many namespaces. Scoped options further restrict the namespace match.
// InjectFailpointIn supplies the namespace ID matcher. Options must omit that dimension.
func InjectFailpointIn(
	t testing.TB,
	cluster *TestCluster,
	nsID namespace.ID,
	key failpoint.Switch,
	opts ...failpointtest.Option,
) *failpoint.SwitchFailpoint {
	t.Helper()
	// Build a new slice, so that the append can't write into the caller's backing array.
	scoped := append(slices.Clip(opts), failpointtest.Scoped(failpointscope.NamespaceID.Matches(nsID)))
	return failpointtest.Inject(t, cluster.host.failpointRegistry, key, scoped...)
}

// FailpointRegistry returns the cluster's failpoint registry. On a shared cluster it also holds
// other tests' failpoints.
func FailpointRegistry(cluster *TestCluster) *failpoint.Registry {
	return cluster.host.failpointRegistry
}
