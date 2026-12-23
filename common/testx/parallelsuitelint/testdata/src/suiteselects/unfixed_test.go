package suiteselects

func (s *selectSuite) TestBlocking() {
	ch := make(chan int)
	select { // want "select can block forever; add a case for <-s\\.Done\\(\\) or a default$"
	case <-ch:
	case ch <- 1:
	}
	select {} // want "select can block forever; add a case for <-s\\.Done\\(\\) or a default$"
	s.Run("child", func(s *selectSuite) {
		select { // want "select can block forever; add a case for <-s\\.Done\\(\\) or a default$"
		case <-ch:
		}
	})
}

func sealedAfterRun(s *selectSuite, run bool) {
	if run {
		parent := s
		parent.Run("child", func(s *selectSuite) {})
	}
	s.Done() // want "parallelsuite receiver is sealed by Run"
}
