package suitegoroutine

import (
	"sync"

	ps "go.temporal.io/testx/parallelsuite"
)

type suite struct{ ps.Suite[*suite] }

func goOwnership(s *suite) {
	parent := s
	s.Go(func(worker *suite) {
		worker.Equal(1, 1)
		worker.Context()
		parent.Equal(1, 1) // want "use the callback suite inside Go; the parent uses a different assertion target and context"
		s.Context()        // want "use the callback suite inside Go; the parent uses a different assertion target and context"

		go func() {
			alias := worker
			alias.Equal(1, 1)
		}()
	})
	s.Equal(1, 1)
}

func plainGoroutine(s *suite, ch chan int, wg *sync.WaitGroup) {
	parent := s
	go (func() {
		s.Equal(1, 1)               // want "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine"
		defer parent.Context()      // want "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine"
		func() { s.NoError(nil) }() // want "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine"
		s.Rcv(ch)                   // want "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine"
		s.Snd(ch, 1)                // want "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine"
		s.Join(wg)                  // want "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine"
	})()
}

func (s *suite) helper() {}

func allowed(s *suite, done chan struct{}) {
	go func() { close(done) }()
	go func() { s.helper() }()
	go func(any) {}(s.Context())
}

func goAfterRun(s *suite) {
	s.Run("child", func(s *suite) {
		s.Go(func(s *suite) { s.Equal(1, 1) })
	})
	s.Go(func(s *suite) {}) // want "receiver is sealed"
}
