package testcore

import (
	"context"
	"slices"
	"testing"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

// InjectFailpoint registers a failpoint for key in the registry of the test cluster, limited to the
// namespace of env, and returns it for the test to configure. The test's cleanup removes and
// disables it, and the test fails if the failpoint never fired, unless it has the MayNotFire option.
func (e *TestEnv) InjectFailpoint[F failpointtest.Injectable](key failpoint.KeyOf[F], opts ...failpointtest.Option) F {
	return InjectFailpointIn(e.t, e.cluster, e.nsID, key, opts...)
}

// InjectFailpointIn is InjectFailpoint for a namespace and a cluster that are not necessarily the
// ones of a TestEnv. A failpoint is always limited to one namespace, because a shared cluster
// runs the tests of many namespaces. Scoped options further restrict the namespace match.
// InjectFailpointIn supplies the namespace ID matcher. Options must omit that dimension.
func InjectFailpointIn[F failpointtest.Injectable](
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

// WithFailpoint registers a failpoint before services start on a dedicated cluster.
func WithFailpoint[F failpointtest.Injectable](
	key failpoint.KeyOf[F],
	configure func(F),
	opts ...failpointtest.Option,
) TestOption {
	return func(o *testOptions) {
		o.dedicatedCluster = true
		o.dedicatedReason = "failpoint injected at startup"
		t := o.t
		o.clusterOptions = append(o.clusterOptions, func(params *testClusterParams) {
			// Failpoints and the fault injection config are exclusive: a persistence call panics if both
			// inject faults. A nil config is the default, and it would let -enableFaultInjection add
			// random faults to a test with a configured failpoint, so an empty config replaces it.
			if fi := params.FaultInjectionConfig; fi != nil && (len(fi.Targets.DataStores) > 0 || fi.Injector != nil) { //nolint:staticcheck // Injector is deprecated but still injects faults.
				//nolint:forbidigo // a test that combines both injections is a programming error
				panic("testcore.WithFailpoint cannot be combined with a fault injection config or injector")
			}
			if params.FaultInjectionConfig == nil {
				params.FaultInjectionConfig = &config.FaultInjection{}
			}
			params.Failpoints = append(params.Failpoints, func(registry *failpoint.Registry) {
				fp := failpointtest.Inject(t, registry, key, opts...)
				// Release blocked calls before cluster teardown.
				context.AfterFunc(t.Context(), fp.Disable)
				configure(fp)
			})
		})
	}
}

// FailpointRegistry returns the cluster's failpoint registry. On a shared cluster it also holds
// other tests' failpoints.
func FailpointRegistry(cluster *TestCluster) *failpoint.Registry {
	return cluster.host.failpointRegistry
}

func (c *temporalImpl) logNeverExecutedFailpoints() {
	if !c.failpointRegistry.EverConfigured() {
		return
	}
	never := c.failpointRegistry.NeverExecuted()
	if len(never) == 0 {
		return
	}
	names := make([]string, len(never))
	for i, key := range never {
		names[i] = key.Name
	}
	c.logger.Info("failpoint keys never executed", tag.NewStringsTag("keys", names))
}
