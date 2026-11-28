package testcore

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/testshard"
)

var functionalTestShard = func() (testshard.Shard, error) { return testshard.Shard{}, nil }

// ConfigureFunctionalTestSharding opts the functional test binary into sharding for pkg.
func ConfigureFunctionalTestSharding(pkg string) {
	functionalTestShard = sync.OnceValues(func() (testshard.Shard, error) {
		return testshard.FromEnvForPackage(pkg)
	})
}

// FunctionalTestShard returns the shard configured for this test binary.
func FunctionalTestShard(t *testing.T) testshard.Shard {
	t.Helper()
	shard, err := functionalTestShard()
	require.NoError(t, err)
	return shard
}
