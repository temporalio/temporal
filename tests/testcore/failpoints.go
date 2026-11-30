package testcore

import (
	"slices"
	"testing"

	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointrules"
	"go.temporal.io/server/common/testing/serverfailpoints"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

// InjectFailpoint registers a failpoint for key in the registry of the test cluster, limited to the
// namespace of env, and returns it for the test to configure. The test's cleanup removes and
// disables it, and the test fails if the failpoint never fired, unless it has the MayNotFire option.
func (e *TestEnv) InjectFailpoint(key failpoint.Switch, opts ...failpointtest.Option) *failpoint.Failpoint {
	return InjectFailpointIn(e.t, e.cluster, e.nsID, key, opts...)
}

// InjectFailpointIn is InjectFailpoint for a namespace and a cluster that are not necessarily the
// ones of a TestEnv. A failpoint is always limited to one namespace, because a shared cluster
// runs the tests of many namespaces.
func InjectFailpointIn(
	t testing.TB,
	cluster *TestCluster,
	nsID namespace.ID,
	key failpoint.Switch,
	opts ...failpointtest.Option,
) *failpoint.Failpoint {
	t.Helper()
	// Build a new slice, so that the append can't write into the caller's backing array.
	scoped := append(slices.Clip(opts), failpointtest.Scoped(serverfailpoints.NamespaceID.Matches(nsID.String())))
	return failpointtest.Inject(t, cluster.host.failpointRegistry, key, scoped...)
}

// chaosSettings lists the dynamic config settings that a test cluster with chaos randomizes, with
// the alternative values that are legal in every deployment and likely to expose bugs.
var chaosSettings = []struct {
	setting dynamicconfig.GenericSetting
	values  []int
}{
	// Small task writer batches split concurrent task appends into several writes.
	{dynamicconfig.MatchingMaxTaskBatchSize, []int{1, 2, 10}},
	// Small batches make the timer queue page through its tasks and advance its reader often.
	{dynamicconfig.TimerTaskBatchSize, []int{1, 2, 10}},
	// Small batches make the transfer queue page through its tasks and advance its reader often.
	{dynamicconfig.TransferTaskBatchSize, []int{1, 2, 10}},
}

// ChaosSettings returns the alternative values of the settings that a test cluster with chaos
// randomizes, by key.
func ChaosSettings() map[dynamicconfig.Key][]int {
	settings := make(map[dynamicconfig.Key][]int, len(chaosSettings))
	for _, c := range chaosSettings {
		settings[c.setting.Key()] = slices.Clone(c.values)
	}
	return settings
}

// WithChaos runs the test on a dedicated cluster whose servers fire the chaos rules with the seed,
// through the testing.failpointRules dynamic config setting, like a deployment would. The dynamic
// config settings of ChaosSettings are randomized too: from the seed, each is activated with a
// probability of 0.25, and then takes one of its values for the whole test. A setting that the test
// sets with WithDynamicConfig keeps the value of the test, whatever the order of the options. The
// setting is global, so the test needs a dedicated cluster.
func WithChaos(seed uint64, rules ...failpointrules.Rule) TestOption {
	return func(o *testOptions) {
		o.dedicatedReason = "chaos dynamic config"
		WithDynamicConfig(failpointrules.Setting, failpointrules.Config{Seed: &seed, Rules: rules})(o)
		for _, c := range chaosSettings {
			explicit := slices.ContainsFunc(o.dynamicConfigSettings, func(o dynamicConfigOverride) bool {
				return o.setting.Key() == c.setting.Key()
			})
			if value, ok := failpoint.Pick(seed, c.setting.Key().String(), 0.25, c.values...); ok && !explicit {
				WithDynamicConfig(c.setting, value)(o)
			}
		}
	}
}

// FailpointRegistry returns the failpoint registry of the cluster. On a shared cluster it holds the
// failpoints of other tests too.
func FailpointRegistry(cluster *TestCluster) *failpoint.Registry {
	return cluster.host.failpointRegistry
}
