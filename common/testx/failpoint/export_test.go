package failpoint

import "context"

// Exports of internals for the black-box tests in package failpoint_test.

// IsOn reports whether the switch is configured to trip.
func (f *SwitchFailpoint) IsOn() bool {
	f.fp.mu.Lock()
	defer f.fp.mu.Unlock()
	return f.fp.config.action == ActionReturn && f.fp.config.value
}

// UndeclaredSwitch returns a key that no NewSwitch declared, for tests of the failpoint mechanics.
func UndeclaredSwitch(name string) Switch {
	return Switch{keyBase{name: name}}
}

// Cutoffs returns the cutoffs that the fire probability and weights make on the draw grid.
var Cutoffs = cutoffs

const (
	FaultPickSalt = faultPickSalt
	ErrorPickSalt = errorPickSalt
)

// Draw returns the grid point for the given seed, key name, and execution number.
func Draw(seed uint64, name string, n uint64) uint64 {
	return draw(seed, nameMix(name), n)
}

// ClaimAfter evaluates the predicates of the configured action for arg, runs between, and reports
// whether the execution could claim a fire without evaluating the predicates again.
func ClaimAfter[T any](registry *Registry, f *Failpoint[T], arg any, between func()) (done bool) {
	reg := registry.lookup(f.key, nil, nil)
	options, revision := f.predicates()
	matches := options.matches(arg)
	between()
	_, _, _, done, _ = f.claim(context.Background(), registry, reg, revision, matches)
	return done
}
