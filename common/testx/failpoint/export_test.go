package failpoint

// Exports of internals for the black-box tests in package failpoint_test.

// State is the observable configuration of a failpoint.
type State struct {
	Key    Switch
	Action Action
}

// State returns the configuration of the failpoint.
func (f *SwitchFailpoint) State() State {
	f.mu.Lock()
	defer f.mu.Unlock()
	return State{
		Key:    f.key,
		Action: f.action,
	}
}

// UndeclaredSwitch returns a key that no NewSwitch declared, for tests of the failpoint mechanics.
func UndeclaredSwitch(name string) Switch {
	return Switch{name: name}
}
