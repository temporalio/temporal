package lanes

import (
	"cmp"
	"hash/fnv"
	"slices"
)

// Plan decides which shard owns each sharding unit of a lane. Units in the timings get the
// shard that longest-processing-time scheduling gives them, heaviest first, each onto the
// least-loaded shard. Every shard process computes the same assignment from the same timings,
// so they agree without coordinating. Unknown units are spread by hashing their package
// path or test name.
type Plan struct {
	shards   int
	mode     SplitMode
	split    map[string]bool
	assigned map[string]map[string]int
}

// NewPlan schedules the timed units of a lane. Shards must be positive.
func NewPlan(shards int, mode SplitMode, timings Timings) *Plan {
	p := &Plan{shards: shards, mode: cmp.Or(mode, SplitAuto), split: make(map[string]bool)}
	var units []weightedUnit
	for pkg, timing := range timings {
		p.split[pkg] = timings.IsSplit(pkg)
		if p.Split(pkg) {
			for name, weight := range timing.Tests {
				units = append(units, weightedUnit{pkg, name, weight})
			}
		} else if weight := timing.total(); weight > 0 {
			units = append(units, weightedUnit{pkg, "", weight})
		}
	}
	p.assigned = assign(units, shards)
	return p
}

// Split reports whether the plan assigns tests of pkg independently.
func (p *Plan) Split(pkg string) bool {
	return p.mode == SplitAll || (p.mode == SplitAuto && p.split[pkg])
}

// Shard returns the zero-based shard that owns the unit.
func (p *Plan) Shard(pkg, test string) int {
	if p.Split(pkg) {
		if shard, ok := p.assigned[pkg][test]; ok {
			return shard
		}
		return Index(test, p.shards)
	}
	if shard, ok := p.assigned[pkg][""]; ok {
		return shard
	}
	return Index(pkg, p.shards)
}

// Owns reports whether shard owns the test.
func (p *Plan) Owns(shard int, pkg, test string) bool {
	return p.Shard(pkg, test) == shard
}

// RunsPackage reports whether shard runs the package's test binary.
func (p *Plan) RunsPackage(shard int, pkg string) bool {
	return p.Split(pkg) || p.Owns(shard, pkg, "")
}

// Loads returns the total duration, in milliseconds, that each shard gets from the given
// timings under this plan. An observation can hold both the package total and
// its individual test durations. Units that the plan does not know are placed by the hash.
func (p *Plan) Loads(timings Timings) []int64 {
	loads := make([]int64, p.shards)
	for pkg, timing := range timings {
		p.addLoad(loads, pkg, timing)
	}
	return loads
}

func (p *Plan) addLoad(loads []int64, pkg string, timing PackageTiming) {
	if !p.Split(pkg) {
		loads[p.Shard(pkg, "")] += timing.total()
		return
	}
	for name, weight := range timing.Tests {
		loads[p.Shard(pkg, name)] += weight
	}
	if timing.Tests != nil || timing.MS == 0 {
		return
	}
	// A whole-package observation has no individual test weights.
	shards := int64(p.shards)
	for i := range loads {
		loads[i] += timing.MS / shards
		if int64(i) < timing.MS%shards {
			loads[i]++
		}
	}
}

// Index returns the zero-based shard that a hash of a package path or test name assigns. Count must be positive.
//
// It maps the hash to a shard with its high bits, because the low bits of FNV-1a only
// depend on the low bits of the input and a plain modulo would spread similar names poorly
// when the count is a power of two.
func Index(name string, count int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	return int(uint64(h.Sum32()) * uint64(count) >> 32)
}

type weightedUnit struct {
	pkg, name string
	weight    int64
}

// assign is the longest-processing-time heuristic. Ties break by package and name, and then by
// the lowest shard index, so the result depends only on the contents of timings.
func assign(units []weightedUnit, shards int) map[string]map[string]int {
	slices.SortFunc(units, func(a, b weightedUnit) int {
		return cmp.Or(cmp.Compare(b.weight, a.weight), cmp.Compare(a.pkg, b.pkg), cmp.Compare(a.name, b.name))
	})
	loads := make([]int64, shards)
	out := make(map[string]map[string]int)
	for _, unit := range units {
		least := 0
		for i, load := range loads {
			if load < loads[least] {
				least = i
			}
		}
		loads[least] += unit.weight
		if out[unit.pkg] == nil {
			out[unit.pkg] = make(map[string]int)
		}
		out[unit.pkg][unit.name] = least
	}
	return out
}
