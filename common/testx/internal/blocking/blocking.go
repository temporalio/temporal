package blocking

import (
	"context"
	"sync"
)

type TestingT interface {
	Helper()
	Fatal(...any)
	Fatalf(string, ...any)
}

func Rcv[T any](ctx context.Context, t TestingT, ch <-chan T) T {
	t.Helper()

	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatalf("context ended while waiting to receive from channel: %v", ctx.Err())
		var zero T
		return zero
	}
}

func Snd[T any](ctx context.Context, t TestingT, ch chan<- T, value T) {
	t.Helper()

	defer func() {
		if recover() != nil {
			t.Fatal("channel closed before sending a value")
		}
	}()

	select {
	case ch <- value:
	case <-ctx.Done():
		t.Fatalf("context ended while waiting to send to channel: %v", ctx.Err())
	}
}

func Join(ctx context.Context, t TestingT, wg *sync.WaitGroup) {
	t.Helper()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("context ended while waiting for wait group: %v", ctx.Err())
	}
}
