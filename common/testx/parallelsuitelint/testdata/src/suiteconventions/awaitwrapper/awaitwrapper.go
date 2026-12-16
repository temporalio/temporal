// Package awaitwrapper exercises await-call detection through packages that alias await.T.
package awaitwrapper

import (
	"time"

	forwardawait "example.com/await"
	"example.com/otherawait"
	"go.temporal.io/testx/await"
	ps "go.temporal.io/testx/parallelsuite"
)

type testSuite struct{ ps.Suite[*testSuite] }

func awaiting(s *testSuite, ch chan int) {
	forwardawait.Require(s.Context(), s.TB(), func(*forwardawait.T) {}, await.Timeout(time.Second), await.PollFixed(time.Millisecond), await.Messagef("waiting")) // want "use suite Await instead of await.Require"
	forwardawait.Rcv[int](s.T(), ch)                                                                                                                              // want "use suite Rcv instead of await.Rcv"
	forwardawait.Snd(s.TB(), ch, 1)                                                                                                                               // want "use suite Snd instead of await.Snd"

	ready := func() bool { return true }
	forwardawait.RequireTrue(s.T(), ready, await.Messagef("waiting"))
	otherawait.RequireTrue(s.T(), ready, await.Timeout(time.Second), await.PollFixed(time.Millisecond))
}
