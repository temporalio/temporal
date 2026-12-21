package testcore

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"go.temporal.io/server/common/testing/testlogger"
)

// sharedClusterT is the testlogger.CleanupCapableT that backs a shared
// functionalTestBase's logger. It tracks the cluster's active tests and
// routes T-shaped calls to them, so one logger can serve many tests across
// the cluster's lifetime.
type sharedClusterT struct {
	name string
	// In CI, fanout Log/Logf to every active t
	logFanout bool

	// mu guards activeTests and cleanups. Logging takes it for reading, so many
	// goroutines can log at once, while addTest and removeTest take it for writing and
	// so wait for lines in flight: a test never finishes while a line is sent to it.
	mu          sync.RWMutex
	activeTests []testlogger.CleanupCapableT
	cleanups    []func()

	failed atomic.Bool
}

var _ testlogger.CleanupCapableT = (*sharedClusterT)(nil)

func (s *sharedClusterT) addTest(t testlogger.CleanupCapableT) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.activeTests = append(s.activeTests, t)
}

// removeTest drops t from the active set and reports whether the set is now empty.
func (s *sharedClusterT) removeTest(t testlogger.CleanupCapableT) (wasLast bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := slices.Index(s.activeTests, t); i >= 0 {
		s.activeTests = slices.Delete(s.activeTests, i, i+1)
	}
	return len(s.activeTests) == 0
}

// logTargets returns the tests that should receive Log/Logf, or nil when no
// test target applies and the caller should write to stderr. The caller must
// hold s.mu, for reading at least, while using the returned slice.
func (s *sharedClusterT) logTargets() []testlogger.CleanupCapableT {
	if s.logFanout {
		if len(s.activeTests) > 0 {
			return s.activeTests
		}
		return nil
	}
	if len(s.activeTests) == 1 {
		return s.activeTests[:1]
	}
	return nil
}

func (s *sharedClusterT) Logf(format string, args ...any) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	targets := s.logTargets()
	if targets == nil {
		fmt.Fprintf(os.Stderr, format+"\n", args...)
		return
	}
	for _, t := range targets {
		t.Logf(format, args...)
	}
}

func (s *sharedClusterT) Log(args ...any) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	targets := s.logTargets()
	if targets == nil {
		fmt.Fprintln(os.Stderr, args...)
		return
	}
	for _, t := range targets {
		t.Log(args...)
	}
}

func (s *sharedClusterT) Errorf(format string, args ...any) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, t := range s.activeTests {
		t.Errorf(format, args...)
	}
}

func (s *sharedClusterT) Fail() {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, t := range s.activeTests {
		t.Fail()
	}
}

// FailNow does not forward to the underlying tests, since we do not know what test
// we are targetting or what goroutine we are calling FailNow from.
func (s *sharedClusterT) FailNow() {
	s.failed.Store(true)
}

// Fatalf does not forward to the underlying tests, since we do not know what test
// we are targetting or what goroutine we are calling Fatalf from.
func (s *sharedClusterT) Fatalf(format string, args ...any) {
	s.failed.Store(true)
	fmt.Fprintf(os.Stderr, "FATAL: "+format+"\n", args...)
}

// Fatal does not forward to the underlying tests, since we do not know what test
// we are targetting or what goroutine we are calling Fatal from.
func (s *sharedClusterT) Fatal(args ...any) {
	s.failed.Store(true)
	fmt.Fprintln(os.Stderr, append([]any{"FATAL:"}, args...)...)
}

func (s *sharedClusterT) Failed() bool {
	return s.failed.Load()
}

func (s *sharedClusterT) Helper() {}

func (s *sharedClusterT) Name() string {
	return s.name
}

func (s *sharedClusterT) Cleanup(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanups = append(s.cleanups, fn)
}

// doCleanups runs queued cleanup callbacks in LIFO order (matches *testing.T.Cleanup).
func (s *sharedClusterT) doCleanups() {
	s.mu.Lock()
	cs := s.cleanups
	s.cleanups = nil
	s.mu.Unlock()
	for _, c := range slices.Backward(cs) {
		c()
	}
}
