package await

import (
	"sync"
	"testing"

	"go.temporal.io/testx/testcontext"
)

// WaitGroup waits for wg to finish and fails the test if its context ends first.
// The underlying waiter remains blocked until wg finishes.
func WaitGroup(tb testing.TB, wg *sync.WaitGroup) {
	tb.Helper()

	ctx := testcontext.For(tb)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		tb.Fatalf("context ended while waiting for wait group: %v", ctx.Err())
	}
}
