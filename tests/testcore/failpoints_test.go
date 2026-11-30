package testcore

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/testing/serverfailpoints"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

func TestInjectFailpointIsLimitedToTheNamespace(t *testing.T) {
	env := NewEnv(t)
	registry := env.GetTestCluster().host.failpointRegistry

	fp := env.InjectFailpoint(matching.SkipSyncMatch, failpointtest.MayNotFire())

	require.Same(t, fp, registry.Get(matching.SkipSyncMatch, serverfailpoints.NamespaceID.Matches(env.NamespaceID().String())))
	require.Nil(t, registry.Get(matching.SkipSyncMatch, failpoint.AnyScope))
}
