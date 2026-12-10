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
