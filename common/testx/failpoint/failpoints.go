// Package failpoint injects faults at named points in code under test.
package failpoint

import "sync"

// SwitchFailpoint switches an alternate branch on at a named key in code under test. A new failpoint
// starts off and is configured with On. Call Disable to turn it off.
type SwitchFailpoint struct {
	// mu guards the switch state.
	mu sync.Mutex

	key    Switch
	action Action

	// totalFires counts every fire of the failpoint, so tests can check that it was reached.
	totalFires int64

	missRecorder
}

// New creates a SwitchFailpoint with the given key.
func New(key Switch) *SwitchFailpoint {
	return &SwitchFailpoint{key: key}
}

// Disable turns the failpoint off.
func (f *SwitchFailpoint) Disable() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.action = ActionNone
}

// On turns the failpoint on: Trip returns true. It returns the failpoint, so a test can inject
// and turn it on in one line and keep the handle.
func (f *SwitchFailpoint) On() *SwitchFailpoint {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.action = ActionOn
	return f
}

// fire reports whether the failpoint fires, which it does if it is configured with On, and
// counts the fire if it does.
func (f *SwitchFailpoint) fire() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.action != ActionOn {
		return false
	}
	f.totalFires++
	return true
}

// TotalFires returns how often the failpoint fired in its lifetime.
func (f *SwitchFailpoint) TotalFires() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.totalFires
}
