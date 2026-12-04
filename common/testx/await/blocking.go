package await

import (
	"sync"
	"testing"

	"go.temporal.io/testx/testcontext"
)

// Rcv waits for and returns the next value from ch.
// A closed ch yields the zero value, as with a plain receive.
// It fails the test if the context ends before ch produces a value.
func Rcv[T any](tb testing.TB, ch <-chan T) T {
	tb.Helper()

	ctx := testcontext.For(tb)
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		tb.Fatalf("context ended while waiting to receive from channel: %v", ctx.Err())
		var zero T
		return zero
	}
}

// Snd waits to send value to ch.
// It fails the test if the context ends or ch closes before accepting the value.
func Snd[T any](tb testing.TB, ch chan<- T, value T) {
	tb.Helper()

	ctx := testcontext.For(tb)
	defer func() {
		if recover() != nil {
			tb.Fatal("channel closed before sending a value")
		}
	}()

	select {
	case ch <- value:
	case <-ctx.Done():
		tb.Fatalf("context ended while waiting to send to channel: %v", ctx.Err())
	}
}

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
