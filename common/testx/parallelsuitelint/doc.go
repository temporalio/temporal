// Package parallelsuitelint checks parallelsuite ownership, style, channel operations and test entrypoints.
//
// Each check lives in its own file and documents the offending and expected code.
//
// Suite scope (check_suite_scope.go): after a suite starts a subtest, the parent
// receiver is sealed. Use the child callback's suite.
//
//	s.Run("child", func(s *suite) {
//		s.Equal(1, 1)
//	})
//	s.Equal(1, 1) // reported: the receiver is sealed by Run
//
// Inside a Go callback, use its suite.
//
// Goroutines (check_suite_goroutines.go). Use the suite's Go method to run
// assertions in a goroutine.
//
//	s.Go(func(s *suite) { s.Equal(1, 1) })
//
// Use s.Join(wg) to wait for a sync.WaitGroup through the suite.
//
// Call s.Context() inside a Go callback so its work stops when the test body
// returns. A suite context captured from the body stays active through the join.
//
//	s.Go(func(s *suite) { rpc(s.Context()) })
//
// Conventions (check_suite_conventions.go): suite receivers and callback
// parameters are named s, assertions go through the suite, and standalone await
// calls give way to the suite's own methods.
//
//	require.Equal(s.T(), 1, 1)        // reported: use s.Equal
//	await.RequireTrue(s.T(), f, d, i) // reported: use s.AwaitTrue
//
// Required suites (check_required_suites.go): tests delegate to
// parallelsuite.Run instead of using plain test functions or testify/suite.
//
//	func TestThing(t *testing.T) { parallelsuite.Run(t, &thingSuite{}) }
//
// The channel check (check_suite_channels.go) applies in files with a suite test.
// Use the suite's context-aware channel helpers in functions with a suite receiver
// or parameter. This includes direct suite callbacks and immediately invoked or
// deferred literals within those functions. A Go callback uses its own suite parameter.
//
//	value := <-ch    // reported: use s.Rcv(ch)
//	ch <- value      // reported: use s.Snd(ch, value)
//
// The testdata/src directory holds one package per check; its // want comments
// are the executable form of these examples.
package parallelsuitelint
