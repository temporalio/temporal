package await_test

import (
	"context"
	"testing"

	"go.temporal.io/testx/await"
	"go.temporal.io/testx/testcontext"
)

func (s *awaitSuite) TestRcv() {
	s.Run("receives value", func(s *awaitSuite) {
		ch := make(chan string, 1)
		ch <- "value"

		s.Equal("value", await.Rcv(s.T(), ch))
	})

	s.Run("returns zero value when channel closes", func(s *awaitSuite) {
		ch := make(chan string)
		close(ch)

		s.Empty(await.Rcv(s.T(), ch))
	})

	s.Run("fails when context ends", func(s *awaitSuite) {
		ch := make(chan string)
		tb := newRecordingTB()

		tb.run(func() {
			cancelTestContext(tb)
			await.Rcv(tb, ch)
		})

		s.Contains(tb.fatals(), "context canceled")
	})
}

func (s *awaitSuite) TestSnd() {
	s.Run("sends value", func(s *awaitSuite) {
		ch := make(chan string, 1)
		await.Snd(s.T(), ch, "value")

		s.Equal("value", <-ch)
	})

	s.Run("fails instead of panicking when channel closes", func(s *awaitSuite) {
		ch := make(chan string)
		close(ch)
		tb := newRecordingTB()

		tb.run(func() {
			await.Snd(tb, ch, "value")
		})

		s.Contains(tb.fatals(), "channel closed before sending a value")
	})

	s.Run("fails when context ends", func(s *awaitSuite) {
		ch := make(chan string)
		tb := newRecordingTB()

		tb.run(func() {
			cancelTestContext(tb)
			await.Snd(tb, ch, "value")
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
