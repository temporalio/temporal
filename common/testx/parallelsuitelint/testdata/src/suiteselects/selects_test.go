package suiteselects

import (
	"context"
	stream "io"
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

func tryOperations(s *selectSuite, ch chan int, n int) {
	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case ch <- (n /* offset */ + 1):
	default:
	}

	// want +1 "use s\\.TryRcv\\(ch\\) instead of a select with default$"
	select {
	default:
	case (<-(ch)):
	}
}

func trySends(s *selectSuite, values chan any, bytes chan uint8, n int) {
	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case values <- n:
	default:
	}

	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case values <- nil:
	default:
	}

	const limit = 255
	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case bytes <- limit:
	default:
	}
}

func trySendToImportedInterface(s *selectSuite, ch chan stream.Reader, reader struct{ stream.Reader }) {
	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case ch <- reader:
	default:
	}
}

func tryReceiveInChild(s *selectSuite, ch <-chan int) {
	s.Run("child", func(s *selectSuite) {
		// want +1 "use s\\.TryRcv\\(ch\\) instead of a select with default$"
		select {
		case <-ch:
		default:
		}
	})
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
