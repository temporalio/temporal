package testcore

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

func TestInjectFailpointIsLimitedToTheNamespace(t *testing.T) {
	env := NewEnv(t)
	registry := env.GetTestCluster().host.failpointRegistry

	fp := env.InjectFailpoint(matching.SkipSyncMatch, failpointtest.MayNotFire())

	require.Same(t, fp, registry.Get(matching.SkipSyncMatch, failpointscope.NamespaceID.Matches(env.NamespaceID())))
	require.Nil(t, registry.Get(matching.SkipSyncMatch, failpoint.AnyScope))
}

func (s *TestEnvSuite) TestStartupFailpointReplacesTheDefaultFaultInjectionConfig() {
	opts := testOptions{t: s.T()}
	WithFailpoint(matching.SkipSyncMatch, func(*failpoint.SwitchFailpoint) {})(&opts)
	s.Len(opts.clusterOptions, 1)

	s.Run("the default config", func(s *TestEnvSuite) {
		params := testClusterParams{}
		opts.clusterOptions[0](&params)
		s.Equal(&config.FaultInjection{}, params.FaultInjectionConfig)
		s.Len(params.Failpoints, 1)
	})

	s.Run("a config that injects faults", func(s *TestEnvSuite) {
		params := testClusterParams{FaultInjectionConfig: config.DefaultFaultInjection()}
		s.Panics(func() { opts.clusterOptions[0](&params) })
	})
}
