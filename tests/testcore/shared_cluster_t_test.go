package testcore

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/testing/testlogger"
)

// heldLogT is an active test whose Logf reports when it is entered and then waits.
type heldLogT struct {
	testlogger.CleanupCapableT
	entered chan struct{}
	release chan struct{}
}

func (b *heldLogT) Logf(string, ...any) {
	b.entered <- struct{}{}
	<-b.release
}

func TestSharedClusterTLogsConcurrently(t *testing.T) {
	t.Parallel()
	active := &heldLogT{entered: make(chan struct{}, 2), release: make(chan struct{})}
	cluster := &sharedClusterT{}
	cluster.addTest(active)

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { cluster.Logf("line") })
	}
	for range 2 {
		select {
		case <-active.entered:
		case <-time.After(10 * time.Second):
			require.FailNow(t, "a second Logf call must not wait for the first")
		}
	}
	close(active.release)
	wg.Wait()
}

func TestSharedClusterTRemoveTestWaitsForLinesInFlight(t *testing.T) {
	t.Parallel()
	active := &heldLogT{entered: make(chan struct{}, 1), release: make(chan struct{})}
	cluster := &sharedClusterT{}
	cluster.addTest(active)

	logged := make(chan struct{})
	go func() {
		defer close(logged)
		cluster.Logf("line")
	}()
	<-active.entered

	removed := make(chan bool, 1)
	go func() { removed <- cluster.removeTest(active) }()
	select {
	case <-removed:
		require.FailNow(t, "removeTest returned while a line was still being sent to the test")
	case <-time.After(50 * time.Millisecond):
	}

	close(active.release)
	<-logged
	select {
	case wasLast := <-removed:
		require.True(t, wasLast)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "removeTest did not return after the line was sent")
	}
}
