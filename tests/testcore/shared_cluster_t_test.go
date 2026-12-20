package testcore

import (
	"sync"
	"testing"
	"time"

	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/testlogger"
)

// heldLogT is an active test whose Logf reports when it is entered and then waits.
type heldLogT struct {
	testlogger.CleanupCapableT
	entered chan struct{}
	release chan struct{}
	// releaseAll lets every waiting Logf return; it is safe to call more than once.
	releaseAll func()
}

func newHeldLogT(buffer int) *heldLogT {
	held := &heldLogT{entered: make(chan struct{}, buffer), release: make(chan struct{})}
	held.releaseAll = sync.OnceFunc(func() { close(held.release) })
	return held
}

func (h *heldLogT) Logf(string, ...any) {
	h.entered <- struct{}{}
	<-h.release
}

type SharedClusterTSuite struct {
	parallelsuite.Suite[*SharedClusterTSuite]
}

func TestSharedClusterTSuite(t *testing.T) {
	parallelsuite.Run(t, &SharedClusterTSuite{})
}

func (s *SharedClusterTSuite) TestLogsConcurrently() {
	active := newHeldLogT(2)
	s.T().Cleanup(active.releaseAll)
	cluster := &sharedClusterT{}
	cluster.addTest(active)

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { cluster.Logf("line") })
	}
	// Both calls must be inside Logf at once: a second call must not wait for the first.
	s.Rcv(active.entered)
	s.Rcv(active.entered)
	active.releaseAll()
	s.Join(&wg)
}

func (s *SharedClusterTSuite) TestRemoveTestWaitsForLinesInFlight() {
	active := newHeldLogT(1)
	s.T().Cleanup(active.releaseAll)
	cluster := &sharedClusterT{}
	cluster.addTest(active)

	var wg sync.WaitGroup
	wg.Go(func() { cluster.Logf("line") })
	s.Rcv(active.entered)

	removed := make(chan bool, 1)
	wg.Go(func() { removed <- cluster.removeTest(active) })
	select {
	case <-removed:
		s.FailNow("removeTest returned while a line was still being sent to the test")
	case <-time.After(50 * time.Millisecond):
	}

	active.releaseAll()
	s.True(s.Rcv(removed))
	s.Join(&wg)
}
