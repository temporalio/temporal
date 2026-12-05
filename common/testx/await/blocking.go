package await

import (
	"sync"
	"testing"

	"go.temporal.io/testx/internal/blocking"
	"go.temporal.io/testx/testcontext"
)

// Rcv waits for and returns the next value from ch.
// A closed ch yields the zero value, as with a plain receive.
// It fails the test if the context ends before ch produces a value.
func Rcv[T any](tb testing.TB, ch <-chan T) T {
	tb.Helper()

	return blocking.Rcv(testcontext.For(tb), tb, ch)
}

// Snd waits to send value to ch.
// It fails the test if the context ends or ch closes before accepting the value.
func Snd[T any](tb testing.TB, ch chan<- T, value T) {
	tb.Helper()

	blocking.Snd(testcontext.For(tb), tb, ch, value)
}

// Join waits for wg to finish and fails the test if its context ends first.
// The underlying waiter remains blocked until wg finishes.
func Join(tb testing.TB, wg *sync.WaitGroup) {
	tb.Helper()

	blocking.Join(testcontext.For(tb), tb, wg)
}
