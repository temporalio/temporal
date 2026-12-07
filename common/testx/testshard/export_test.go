package testshard

import "go.temporal.io/testx/testshard/internal/lanes"

var (
	AlreadySelected     = alreadySelected
	FromEnv             = fromEnvWithoutTimings
	FromEnvForPackage   = fromEnvForPackage
	FromTestEnvUncached = fromTestEnv
	ShouldRunTest       = Shard.shouldRunTest
	SkipUnlessInShard   = skipUnlessInShard
)

// ShardWith returns the shard that fromEnvForPackage builds for a lane with the timings.
func ShardWith(index, total int, pkg string, timings lanes.Timings) Shard {
	return Shard{index: index, total: total, pkg: pkg, assigner: lanes.NewAssigner(total, timings)}
}
