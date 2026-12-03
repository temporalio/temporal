package await_test

import (
	"sync"
	"testing"
	"time"

	"go.temporal.io/testx/await"
	"go.temporal.io/testx/parallelsuite"
)

type WaitGroupSuite struct {
	parallelsuite.Suite[*WaitGroupSuite]
}

func TestWaitGroupSuite(t *testing.T) {
	parallelsuite.Run(t, &WaitGroupSuite{})
}

func (s *WaitGroupSuite) TestWaitsUntilGroupCompletes() {
	s.Synctest(func(s *WaitGroupSuite) {
		finished := make(chan struct{})
		var group sync.WaitGroup
		group.Add(1)
		time.AfterFunc(time.Second, func() {
			close(finished)
			group.Done()
		})
		defer group.Wait()

		await.WaitGroup(s.T(), &group)

		select {
		case <-finished:
		default:
			s.FailNow("returned before the wait group completed")
		}
	})
}

func (s *WaitGroupSuite) TestFailsWhenContextEnds() {
	var group sync.WaitGroup
	group.Add(1)
	defer group.Done()

	tb := newRecordingTB()
	tb.run(func() {
		cancelTestContext(tb)
		await.WaitGroup(tb, &group)
	})

	s.Contains(tb.fatals(), "context canceled")
}
