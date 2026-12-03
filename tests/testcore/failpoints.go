package testcore

import (
	"slices"
	"testing"

	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

// InjectFailpoint registers a failpoint for key, a switch or a value key, in the registry of the
// test cluster, limited to the namespace of env, and returns it for the test to configure. The
// test's cleanup removes and disables it, and the test fails if the failpoint never fired, unless
// it has the MayNotFire option.
func (e *TestEnv) InjectFailpoint[F failpointtest.Injectable[F]](key failpoint.KeyOf[F], opts ...failpointtest.Option) F {
	return InjectFailpointIn(e.t, e.cluster, e.nsID, key, opts...)
}

// InjectFailpointIn is InjectFailpoint for a namespace and a cluster that are not necessarily the
// ones of a TestEnv. A failpoint is always limited to one namespace, because a shared cluster
// runs the tests of many namespaces.
func InjectFailpointIn[F failpointtest.Injectable[F]](
	t testing.TB,
	cluster *TestCluster,
	nsID namespace.ID,
	key failpoint.KeyOf[F],
	opts ...failpointtest.Option,
) F {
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

// logNeverExecutedFailpoints reports the failpoint keys that no execution reached while the cluster
// ran, if a test or chaos used failpoints on it.
func (c *temporalImpl) logNeverExecutedFailpoints() {
	if !c.failpointRegistry.Configured() {
		return
	}
	never := c.failpointRegistry.NeverExecuted()
	if len(never) == 0 {
		return
	}
	names := make([]string, len(never))
	for i, k := range never {
		names[i] = k.Name
	}
	c.logger.Info("failpoint keys never executed", tag.NewStringsTag("keys", names))
}
