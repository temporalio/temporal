package testshard

import "go.temporal.io/testx/testshard/internal/lanes"

// FromTestEnvUncached resolves the test binary's lane after each environment change.
var FromTestEnvUncached = fromTestEnv

// Shard exposes the resolved settings for comparison in tests.
type Shard = shard

// IndexForTest reports the shard assigned to a test by its full name.
func IndexForTest(s Shard, name string) int {
	return s.plan.Shard(s.pkg, name)
}

// AlreadySelected checks selection for any test name, including names of finished tests.
var AlreadySelected = alreadySelected

// SkipUnlessInShardForTest checks selection with an explicit shard.
var SkipUnlessInShardForTest = shard.skipUnlessInShard

// ShardWith returns the shard that fromTestEnv builds for a lane with the timings.
// Tests use it to construct expected shards independently of the environment.
func ShardWith(index, total int, pkg string, timings lanes.Timings) Shard {
	return shard{index: index, total: total, pkg: pkg, plan: lanes.NewPlan(total, lanes.SplitAuto, timings)}
}
