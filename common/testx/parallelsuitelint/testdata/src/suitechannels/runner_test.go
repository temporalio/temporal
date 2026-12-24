package suitechannels

import "testing"

func TestChannels(t *testing.T) {
	runChannelSuite(t, &channelSuite{})
}

func receiveInRunnerFile(s *channelSuite, ch <-chan int) int {
	return <-ch // want "use s.Rcv.*instead of a bare channel receive$"
}
