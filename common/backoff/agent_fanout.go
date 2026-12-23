package backoff

import (
	"context"
	"errors"
	"sync"
)

// FanoutResult records a single indexed operation's outcome. Started is false
// when cancellation prevented admission.
type FanoutResult[T any] struct {
	Value T
	Err error
	Started bool
}

// CollectFanout runs independent operations with bounded concurrency and keeps
// results in input order. It is process-local, not deterministic Workflow code.
// Callbacks must cooperate with cancellation and must not panic.
func CollectFanout[T any](ctx context.Context, parallelism int, ops []func(context.Context) (T, error)) ([]FanoutResult[T], error) {
	if parallelism <= 0 || parallelism > 1024 {
		return nil, errors.New("parallelism outside 1..1024")
	}
	for _, op := range ops {
		if op == nil {
			return nil, errors.New("nil fanout operation")
		}
	}
	out := make([]FanoutResult[T], len(ops))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < min(parallelism, len(ops)); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				if err := ctx.Err(); err != nil {
					out[i].Err = err
					continue
				}
				out[i].Started = true
				out[i].Value, out[i].Err = ops[i](ctx)
			}
		}()
	}
dispatch:
	for i := range ops {
		select {
		case <-ctx.Done():
			break dispatch
		case jobs <- i:
		}
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		for i := range out {
			if !out[i].Started { out[i].Err = err }
		}
		return out, err
	}
	return out, nil
}
