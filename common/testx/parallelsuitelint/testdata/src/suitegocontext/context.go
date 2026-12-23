package suitegocontext

import (
	"context"

	ps "go.temporal.io/testx/parallelsuite"
)

type suite struct{ ps.Suite[*suite] }
type otherSuite struct{ *suite }
type namedContext context.Context

func rpc(...context.Context) {}

func captured(s *suite, other *otherSuite) {
	ctx := s.Context()
	var inferred = other.Context()
	var typed context.Context = s.Context()
	var named namedContext = s.Context()
	rpc(ctx, inferred, typed, named)
	s.Go(func(s *suite) {
		rpc(ctx, ctx) // want "^use the callback's s[.]Context[(][)]: a context captured from the body does not stop when the body returns$" "^use the callback's s[.]Context[(][)]: a context captured from the body does not stop when the body returns$"
		func() {
			rpc(inferred) // want "use the callback's s.Context"
		}()
		rpc(typed) // want "use the callback's s.Context"
		rpc(named) // want "use the callback's s.Context"
	})
}

func onlyCaptured(s *suite) {
	ctx := s.Context()
	s.Go(func(s *suite) {
		rpc(ctx) // want "use the callback's s.Context"
	})
}

func capturedByMultipleWorkers(s *suite) {
	var ctx = s.Context()
	s.Go(func(s *suite) {
		rpc(ctx) // want "use the callback's s.Context"
	})
	s.Go(func(s *suite) {
		rpc(ctx) // want "use the callback's s.Context"
	})
}

func noFix(s *suite) {
	ctx := s.Context()
	s.Go(func(worker *suite) {
		rpc(ctx) // want "use the callback's s.Context"
	})
	s.Go(func(s *suite) {
		func(s context.Context) {
			rpc(ctx, s) // want "use the callback's s.Context"
		}(s.Context())
	})
}

var packageContext = (&suite{}).Context()

func allowed(s *suite, param context.Context) {
	cancelable, cancel := context.WithCancel(s.Context())
	defer cancel()
	detached := context.WithoutCancel(s.Context())
	background := context.Background()
	reassigned := s.Context()
	addressTaken := s.Context()
	_ = &(addressTaken)
	body := s.Context()
	value := struct{ field context.Context }{field: s.Context()}
	var unnamed interface{ context.Context } = s.Context()
	rpc(body)
	s.Go(func(s *suite) {
		local := s.Context()
		rpc(s.Context(), local, cancelable, detached, background, param)
		rpc(reassigned, addressTaken, value.field, packageContext, unnamed)
		s.Await(func(s *suite) { rpc(body) })
		other := &suite{}
		other.Synctest(func(s *suite) { rpc(body) })
		other.Run("nested", func(s *suite) { rpc(body) })
	})
	reassigned = context.Background()
	s.Await(func(s *suite) { rpc(body) })
}
