package suiteselects

import (
	"context"
	"testing"
	"time"

	"go.temporal.io/testx/parallelsuite"
)

func TestSelects(t *testing.T) {
	parallelsuite.Run(t, &selectSuite{})
}

func exits(s *selectSuite, ctx context.Context, ch chan int, ticks <-chan time.Time) {
	select {
	case <-ch:
	case <-s.Done():
	}
	select {
	case <-ch:
	case <-ctx.Done():
	}
	select {
	case ch <- 1:
	case <-s.Context().Done():
	}
	select {
	case <-ch:
	case <-s.T().Context().Done():
	}
	select {
	case <-ch:
	case <-time.After(time.Second):
	}
	select {
	case <-ch:
	case _, ok := (<-ticks):
		_ = ok
	}
}

func otherDefaults(s *selectSuite, ch chan int) {
	select {
	case n := <-ch:
		s.Equal(1, n)
	default:
	}
	select {
	case <-ch:
	default:
		return
	}
	select {
	case _ = <-ch:
	default:
	}
	select {
	case ch <- 1:
	case <-ch:
	default:
	}
}

func foreignScopes(s *selectSuite, ch chan int) {
	registerWorkflow(func(context.Context) {
		select {
		case <-ch:
		}
	})
	go func() {
		select {
		case <-ch:
		}
	}()
}

func helperWithoutSuite(ch <-chan int) {
	select {
	case <-ch:
	}
}

func registerWorkflow(func(context.Context)) {}
