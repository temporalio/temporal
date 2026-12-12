package suitechannels

type embeddedSuite struct{ channelSuite }

var initial = <-make(chan int) // want "use s.Rcv.*instead of a bare channel receive"
