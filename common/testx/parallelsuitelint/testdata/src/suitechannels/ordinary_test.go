package suitechannels

import "testing"

func TestOrdinary(t *testing.T) { // want "use parallelsuite.Run for tests"
	ch := make(chan int, 1)
	ch <- 1
	<-ch
}

func helperInOrdinaryFile(s *channelSuite, ch <-chan int) int {
	return <-ch
}
