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
		defer s.Context()  // want "use the callback suite inside Go; the parent uses a different assertion target and context"
		defer worker.Context()

		go func() {
			alias := worker
			alias.Equal(1, 1)
		}()
	})
	s.Equal(1, 1)
}

func plainGoroutine(s *suite, ch chan int, wg *sync.WaitGroup) {
	parent := s
	go s.FailNow("failure") // want "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine"
	go parent.Equal(1, 1)   // want "use s.Go instead of a plain goroutine: assertions are unsafe off the test goroutine"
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
	go s.helper()
	go func() { close(done) }()
	go func() { s.helper() }()
	go func(any) {}(s.Context())
}

func workerSubtests(s, body *suite) {
	s.Go(func(worker *suite) {
		worker.Run("child", func(s *suite) {}) // want "^s[.]Run cannot be used inside a Go callback; start subtests in the test body$"
		worker.Equal(1, 1)
		alias := worker
		func() {
			alias.RunSequential("child", func(s *suite) {}) // want "^s[.]RunSequential cannot be used inside a Go callback; start subtests in the test body$"
			func() {
				alias.Synctest(func(s *suite) {}) // want "^s[.]Synctest cannot be used inside a Go callback; start the bubble in the test body$"
			}()
		}()
		body.Synctest(func(s *suite) { s.Equal(1, 1) })
	})
	s.Synctest(func(s *suite) { s.Equal(1, 1) })
	s.Run("child", func(s *suite) {})
	s.RunSequential("child", func(s *suite) {})
}

func goInAwait(s *suite) {
	s.Await(func(s *suite) {
		s.Go(func(s *suite) {}) // want "^s[.]Go cannot be used inside an Await callback; start the goroutine before Await and wait for it in the body$"
		attempt := s
		s.AwaitTrue(func() bool {
			attempt.Go(func(s *suite) {}) // want "^s[.]Go cannot be used inside an Await callback; start the goroutine before Await and wait for it in the body$"
			return true
		})
	})
	s.AwaitTrue(func() bool {
		s.Go(func(s *suite) {})
		return true
	})
}

func goAfterRun(s *suite) {
	s.Run("child", func(s *suite) {
		s.Go(func(s *suite) { s.Equal(1, 1) })
	})
	s.Go(func(s *suite) {}) // want "receiver is sealed"
}
