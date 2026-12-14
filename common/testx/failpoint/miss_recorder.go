package failpoint

import (
	"slices"
	"sync"
	"sync/atomic"
)

// maxMissedScopes bounds the scopes that RecordMisses remembers.
const maxMissedScopes = 8

type missRecorder struct {
	// recording is whether RecordMisses was called. It is read without mu, so an execution that no
	// registration applies to costs a failpoint that did not ask to record one atomic load.
	recording atomic.Bool

	// mu guards missed and missedMore.
	mu         sync.Mutex
	missed     []string
	missedMore bool
}

// RecordMisses enables recording scopes where no registration for this key applies.
func (m *missRecorder) RecordMisses() {
	m.recording.Store(true)
}

// MissedScopes returns the scopes that RecordMisses remembered, in the order that they were first
// seen, each as space-separated name=value pairs, or "no scope" for an execution without one. It
// keeps the first 8 distinct scopes, and truncated reports whether there were more.
func (m *missRecorder) MissedScopes() (scopes []string, truncated bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return slices.Clone(m.missed), m.missedMore
}

// noteMiss remembers the scope of an execution that no registration of the key applied to.
func (m *missRecorder) noteMiss(scope Scope) {
	if !m.recording.Load() {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	text := formatScope(scope)
	switch {
	case slices.Contains(m.missed, text):
	case len(m.missed) >= maxMissedScopes:
		m.missedMore = true
	default:
		m.missed = append(m.missed, text)
	}
}
