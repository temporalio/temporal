package failpoint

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

// MaxScopes is the number of counters that a key and a rule keep, one for each scope.
var MaxScopes = maxScopes

// Cutoffs and DrawRange are the cutoffs that probabilities make on the draw grid, and the size of the grid.
var (
	Cutoffs   = cutoffs
	DrawRange = uint64(drawRange)
)

// Cutoffs1 is the cutoff of one probability.
func Cutoffs1(p float64) uint64 {
	cuts, _ := cutoffs([]float64{p})
	return cuts[0]
}
