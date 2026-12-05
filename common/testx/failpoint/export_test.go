package failpoint

// Exports of internals for the black-box tests in package failpoint_test.

// UndeclaredSwitch returns a key that no NewSwitch declared, for tests of the failpoint mechanics.
func UndeclaredSwitch(name string) Switch {
	return Switch{name: name}
}

const ObserverQueueSize = observerQueueSize
