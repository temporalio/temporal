package suitechannels

type embeddedSuite struct{ channelSuite }

var initial = <-make(chan int)
