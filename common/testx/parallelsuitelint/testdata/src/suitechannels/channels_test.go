package suitechannels

import (
	"context"
	"testing"
	"time"
)

type numbers chan int

func (s *channelSuite) TestBlocking() {
	ch := make(numbers, 1)
	<-ch                    // want "use s.Rcv.*instead of a bare channel receive$"
	n := 1 + <-(ch)         // want "use s.Rcv.*instead of a bare channel receive$"
	(ch) <- (n /* x */ + 1) // want "use s.Snd.*instead of a bare channel send$"
	s.Go(func(s *channelSuite) {
		<-ch // want "use s.Rcv.*instead of a bare channel receive$"
	})
	s.Synctest(func(s *channelSuite) {
		ch <- n // want "use s.Snd.*instead of a bare channel send$"
	})
	s.Await(func(s *channelSuite) {
		<-ch // want "use s.Rcv.*instead of a bare channel receive$"
	})
	s.AwaitTrue(func() bool {
		return <-ch == n // want "use s.Rcv.*instead of a bare channel receive$"
	})
	s.Run("child", func(s *channelSuite) {
		<-ch // want "use s.Rcv.*instead of a bare channel receive$"
		func() {
			<-ch // want "use s.Rcv.*instead of a bare channel receive$"
		}()
	})
	s.RunSequential("sequential child", func(s *channelSuite) {
		defer (func() {
			ch <- n // want "use s.Snd.*instead of a bare channel send$"
		})()
	})
}

func (s *channelSuite) TestForeignCallbacks() {
	ch := make(chan int, 1)
	register(func(ctx context.Context) {
		ch <- 1
		s.Go(func(s *channelSuite) {
			<-ch
		})
	})
	callback := func(ctx context.Context) {
		ch <- 1
	}
	register(callback)
	startWorker(s.TB(), func(*workerTask) {
		<-ch
	})
	go func() {
		ch <- 1
	}()
}

func register(func(context.Context)) {}

type workerTask struct{}

func startWorker(testing.TB, func(*workerTask)) {}

func receiveWithoutSuite(ch <-chan int) int {
	return <-ch
}

func sendFromHelper(s *channelSuite, ch chan<- int) {
	ch <- 1 // want "use s.Snd.*instead of a bare channel send$"
}

func sendWithoutNamedSuite(suite *channelSuite, ch chan<- int) {
	ch <- 1 // want "use s.Snd.*instead of a bare channel send$"
}

const delay = time.Second

func sendComputedValue(s *channelSuite, ch chan<- int) {
	ch <- func() int { return int(delay / time.Second) }() // want "use s.Snd.*instead of a bare channel send$"
	delay := "local"
	_ = delay
}

func receiveFromConstraint[C ~chan int](s *channelSuite, ch C) int {
	return <-ch // want "use s.Rcv.*instead of a bare channel receive$"
}

func (s *customSuite) receive(ch <-chan int) int {
	return <-ch // want "use s.Rcv.*instead of a bare channel receive$"
}

func plainGoroutine(s *channelSuite, ch chan int) {
	go (func(s *channelSuite) {
		<-ch
		ch <- 1
	})(s)
	go func(int) {}(<-ch) // want "use s.Rcv.*instead of a bare channel receive$"
	go s.AwaitTrue(func() bool {
		return <-ch == 1
	})
}

func goCallbackWithoutNamedSuite(s *channelSuite, ch <-chan int) {
	s.Go(func(worker *channelSuite) {
		<-ch // want "use s.Rcv.*instead of a bare channel receive$"
	})
}

func shadowedBinding(s *channelSuite, ch <-chan int) {
	{
		s := 0
		_ = s
		<-ch // want "use s.Rcv.*instead of a bare channel receive$"
	}
}

func exemptOperations(s *channelSuite, ctx context.Context, ch chan int, ticks chan time.Time) {
	<-(ctx.Done())
	<-time.After(time.Second)
	<-ticks
	n, ok := (<-ch)
	n, ok = <-ch
	_, _ = n, ok
	select { // want "select can block forever; add a case for <-s\\.Context\\(\\)\\.Done\\(\\) or a default$"
	case <-ch:
		<-ch    // want "use s.Rcv.*instead of a bare channel receive$"
		ch <- 1 // want "use s.Snd.*instead of a bare channel send$"
	case _, ok = <-ch:
	case ch <- 1:
	}
	for range ch {
	}
	close(ch)
	_, _ = len(ch), cap(ch)
}

func nestedSelectSend(s *channelSuite, ch chan int, values <-chan int) {
	select { // want "use s\\.TrySnd\\(ch, v\\) instead of a select with default$"
	case ch <- <-values: // want "use s.Rcv.*instead of a bare channel receive$"
	default:
	}
}
