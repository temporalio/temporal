package suiteselects

func helperInOrdinaryFile(s *selectSuite, ch <-chan int) {
	select {
	case <-ch:
	}
}
