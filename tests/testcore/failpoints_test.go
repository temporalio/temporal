package testcore

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestInjectFailpointIsLimitedToTheNamespace(t *testing.T) {
	env := NewEnv(t)
	registry := env.GetTestCluster().host.failpointRegistry

	fp := env.InjectFailpoint(matching.SkipSyncMatch, failpointtest.MayNotFire())

	require.Same(t, fp, registry.Get(matching.SkipSyncMatch, failpointscope.NamespaceID.Matches(env.NamespaceID())))
	require.Nil(t, registry.Get(matching.SkipSyncMatch, failpoint.AnyScope))
}

func TestLogNeverExecutedFailpointsAfterInjectCleanup(t *testing.T) {
	t.Parallel()
	core, recorded := observer.New(zap.InfoLevel)
	registry := failpoint.NewRegistry()
	host := &temporalImpl{
		logger:            log.NewZapLogger(zap.New(core)),
		failpointRegistry: registry,
	}
	host.logNeverExecutedFailpoints()
	require.Empty(t, recorded.All())

	t.Run("inject", func(t *testing.T) {
		failpointtest.Inject(t, registry, matching.SkipSyncMatch).On()
		require.True(t, matching.SkipSyncMatch.Trip(registry))
	})
	require.False(t, registry.Configured())

	host.logNeverExecutedFailpoints()
	entries := recorded.FilterMessage("failpoint keys never executed").All()
	require.Len(t, entries, 1)
	keys := entries[0].ContextMap()["keys"]
	require.Contains(t, keys, failpointgrpc.Call.Before().Name())
	require.NotContains(t, keys, matching.SkipSyncMatch.Name())
}
