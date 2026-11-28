package testcore

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/testshard"
)

// functionalTestShard returns the shard configured for this test binary.
func functionalTestShard(t *testing.T) testshard.Shard {
	t.Helper()
	shard, err := testshard.FromTestEnv()
	require.NoError(t, err)
	return shard
}
