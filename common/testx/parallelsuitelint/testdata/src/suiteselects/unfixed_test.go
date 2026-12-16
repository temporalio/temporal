package suiteselects

import "time"

func (s *selectSuite) TestBlocking() {
	ch := make(chan int)
	select { // want "select can block forever; add a case for <-s\\.Done\\(\\) or a default$"
	case <-ch:
	case ch <- 1:
	}
	select {} // want "select can block forever; add a case for <-s\\.Done\\(\\) or a default$"
	s.Run("child", func(s *selectSuite) {
		select { // want "select can block forever; add a case for <-s\\.Done\\(\\) or a default$"
		case <-ch:
		}
	})
}

func withoutVisibleSuite(s *selectSuite, ch <-chan int) {
	s.Go(func(worker *selectSuite) {
		// want +1 "use s\\.TryRcv\\(ch\\) instead of a select with default$"
		select {
		case <-ch:
		default:
		}
	})
	{
		s := 0
		_ = s
		// want +1 "use s\\.TryRcv\\(ch\\) instead of a select with default$"
		select {
		case <-ch:
		default:
		}
	}
}

func trySendWithEffects(s *selectSuite, ch chan int, value func() int, times <-chan time.Time) {
	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case ch <- 1 + value():
	default:
	}

	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case ch <- map[time.Time]int{}[<-times]:
	default:
	}
}

func tryOperationsWithComments(s *selectSuite, ch chan int) {
	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case ch <- 1: // Drop the value if the buffer is full.
	default:
	}
	// want +1 "use s\\.TryRcv\\(ch\\) instead of a select with default$"
	select {
	case /* Discard one buffered value. */ <-ch:
	default:
	}
}

func sealedAfterRun(s *selectSuite, ch chan int, run bool) {
	if run {
		parent := s
		parent.Run("child", func(s *selectSuite) {})
	}
	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case ch <- 1:
	default:
	}
	// want +1 "use s\\.TryRcv\\(ch\\) instead of a select with default$"
	select {
	case <-ch:
	default:
	}

	s.TrySnd(ch, 1) // want "parallelsuite receiver is sealed by Run"
	s.TryRcv(ch)    // want "parallelsuite receiver is sealed by Run"
	s.Done()        // want "parallelsuite receiver is sealed by Run"
}

func hiddenElementType(s *selectSuite, values chan any, n int) {
	type any int
	// want +1 "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	select {
	case values <- n:
	default:
	}
}
