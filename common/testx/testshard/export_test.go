package testshard

import "go.temporal.io/testx/testshard/internal/lanes"

// FromEnv reads shard settings for the hash-only path.
var FromEnv = fromEnvWithoutTimings

// FromEnvForPackage reads shard settings for an explicit package in a lane.
var FromEnvForPackage = fromEnvForPackage

// FromTestEnvUncached resolves the test binary's lane after each environment change.
var FromTestEnvUncached = fromTestEnv

// ShouldRunTest checks selection for any test name, including names of finished tests.
var ShouldRunTest = Shard.shouldRunTest

// SkipUnlessInShard exercises the hash-only entry point, including its handling of invalid settings.
var SkipUnlessInShard = skipUnlessInShard

// ShardWith returns the shard that fromEnvForPackage builds for a lane with the timings.
// Tests use it to construct expected shards independently of the environment.
func ShardWith(index, total int, pkg string, timings lanes.Timings) Shard {
	return Shard{index: index, total: total, pkg: pkg, assigner: lanes.NewAssigner(total, timings)}
}
