package failpoint

// Exports of internals for the black-box tests in package failpoint_test.

// State is the observable configuration of a failpoint.
type State struct {
	Name   string
	Action Action
}

// State returns the configuration of the failpoint.
func (f *Failpoint[T]) State() State {
	f.mu.Lock()
	defer f.mu.Unlock()
	return State{Name: f.name, Action: f.action}
}

// State returns the configuration of the failpoint.
func (f *SwitchFailpoint) State() State {
	return f.engine.State()
}

// UndeclaredSwitch returns a key that no NewSwitch declared, for tests of the failpoint mechanics.
func UndeclaredSwitch(name string) Switch {
	return Switch{key: Key[bool]{name: name}}
}

// UndeclaredKey is UndeclaredSwitch for a value key.
func UndeclaredKey[T any](name string) Key[T] {
	return Key[T]{name: name}
}

// ObserverQueueSize is the number of events that an observer can hold.
const ObserverQueueSize = observerQueueSize
