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

func (s *selectSuite) TestBlocking() {
	ch := make(chan int)
	select { // want "select can block forever; add a case for <-s\\.Context\\(\\)\\.Done\\(\\) or a default$"
	case <-ch:
	case ch <- 1:
	}
	select {}
	s.Run("child", func(s *selectSuite) {
		select { // want "select can block forever; add a case for <-s\\.Context\\(\\)\\.Done\\(\\) or a default$"
		case <-ch:
		}
	})
}

func exits(s *selectSuite, ctx context.Context, ch chan int, ticks <-chan time.Time) {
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
	case <-s.Done():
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

func (s *selectSuite) Done() <-chan struct{} {
	return s.Context().Done()
}

func tryOperations(s *selectSuite, ch chan int, n int) {
	select { // want "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	case ch <- (n /* offset */ + 1):
	default:
	}

	select { // want "use s\\.TryRcv\\(ch\\) instead of a select with default$"
	default:
	case (<-(ch)):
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

func withoutVisibleSuite(s *selectSuite, ch <-chan int) {
	s.Go(func(worker *selectSuite) {
		select { // want "use s\\.TryRcv\\(ch\\) instead of a select with default$"
		case <-ch:
		default:
		}
	})
	{
		s := 0
		_ = s
		select { // want "use s\\.TryRcv\\(ch\\) instead of a select with default$"
		case <-ch:
		default:
		}
	}
}

func foreignScopes(s *selectSuite, ch chan int) {
	registerWorkflow(func(context.Context) {
		select {
		case <-ch:
		}
		select {
		case ch <- 1:
		default:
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
