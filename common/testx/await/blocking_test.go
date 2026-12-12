package await_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.temporal.io/testx/await"
	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testcontext"
)

type BlockingSuite struct {
	parallelsuite.Suite[*BlockingSuite]
}

func TestBlockingSuite(t *testing.T) {
	parallelsuite.Run(t, &BlockingSuite{})
}

func (s *BlockingSuite) TestRcv() {
	s.Run("receives value", func(s *BlockingSuite) {
		ch := make(chan string, 1)
		ch <- "value"

		value := await.Rcv(s.T(), ch) //nolint:parallelsuitelint // exercise the standalone helper directly
		s.Equal("value", value)
	})

	s.Run("returns zero value when channel closes", func(s *BlockingSuite) {
		ch := make(chan string)
		close(ch)

		value := await.Rcv(s.T(), ch) //nolint:parallelsuitelint // exercise the standalone helper directly
		s.Empty(value)
	})

	s.Run("fails when context ends", func(s *BlockingSuite) {
		ch := make(chan string)
		tb := newRecordingTB(s.Context())

		tb.run(func() {
			cancelTestContext(tb)
			await.Rcv(tb, ch)
		})

		s.Contains(tb.fatals(), "context canceled")
	})
}

func (s *BlockingSuite) TestSnd() {
	s.Run("sends value", func(s *BlockingSuite) {
		ch := make(chan string, 1)
		await.Snd(s.T(), ch, "value") //nolint:parallelsuitelint // exercise the standalone helper directly

		s.Equal("value", <-ch)
	})

	s.Run("fails instead of panicking when channel closes", func(s *BlockingSuite) {
		ch := make(chan string)
		close(ch)
		tb := newRecordingTB(s.Context())

		tb.run(func() {
			await.Snd(tb, ch, "value")
		})

		s.Contains(tb.fatals(), "channel closed before sending a value")
	})

	s.Run("fails when context ends", func(s *BlockingSuite) {
		ch := make(chan string)
		tb := newRecordingTB(s.Context())

		tb.run(func() {
			cancelTestContext(tb)
			await.Snd(tb, ch, "value")
		})

		s.Contains(tb.fatals(), "context canceled")
	})
}

func (s *BlockingSuite) TestJoin() {
	s.Run("waits until the group completes", func(s *BlockingSuite) {
		s.Synctest(func(s *BlockingSuite) {
			finished := make(chan struct{})
			var group sync.WaitGroup
			group.Add(1)
			time.AfterFunc(time.Second, func() {
				close(finished)
				group.Done()
			})
			defer group.Wait()

			await.Join(s.T(), &group) //nolint:parallelsuitelint // exercise the standalone helper directly

			select {
			case <-finished:
			default:
				s.FailNow("returned before the wait group completed")
			}
		})
	})

	s.Run("fails when context ends", func(s *BlockingSuite) {
		var group sync.WaitGroup
		group.Add(1)
		defer group.Done()

		tb := newRecordingTB(s.Context())
		tb.run(func() {
			cancelTestContext(tb)
			await.Join(tb, &group)
		})

		s.Contains(tb.fatals(), "context canceled")
	})
}

func cancelTestContext(tb testing.TB) {
	testcontext.AttachDecorator(tb, "cancel", func(ctx context.Context) context.Context {
		ctx, cancel := context.WithCancel(ctx)
		cancel()
		return ctx
	})
}
