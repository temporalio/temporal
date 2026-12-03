package testshard

var (
	Assign              = assign
	AlreadySelected     = alreadySelected
	FromTestEnvUncached = fromTestEnv
)

// ShardWith returns the shard that FromEnvForPackage builds for a lane with the timings.
func ShardWith(index, total int, pkg string, timings Timings) Shard {
	return Shard{index: index, total: total, pkg: pkg, assigner: NewAssigner(total, timings)}
}

// Assigned returns the shard of every timed unit.
func (a *Assigner) Assigned() map[string]map[string]int { return a.assigned }
