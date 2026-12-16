package suitechannels

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type channelSuite struct {
	parallelsuite.Suite[*channelSuite]
}

func runChannelSuite(t *testing.T, s *channelSuite) { // want runChannelSuite:"&{}"
	parallelsuite.Run(t, s)
}

type customSuite struct{ channelSuite }

func (s *customSuite) Rcv() {}

func outsideTestFile(ch chan int) {
	ch <- 1
	<-ch
}
