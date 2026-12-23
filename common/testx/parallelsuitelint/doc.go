// Package parallelsuitelint checks parallelsuite ownership, style, channel operations and test entrypoints.
//
// Each check lives in its own file and documents the offending and expected code.
// The testdata/src directory holds one package per check; its // want comments
// are the executable form of the examples below.
//
// # Suite scope
//
// Check: check_suite_scope.go. After a suite starts a subtest, the parent receiver
// is sealed. Use the child callback's suite. The same applies to the callbacks of
// Await and Go.
//
//	s.Run("child", func(s *suite) {
//		s.Equal(1, 1)
//	})
//	s.Equal(1, 1) // reported: the receiver is sealed by Run
//
// # Goroutines
//
// Check: check_suite_goroutines.go. Use the suite's Go method to run assertions in
// a goroutine, and s.Join(wg) to wait for a sync.WaitGroup through the suite.
//
//	go s.Equal(1, 1)                     // reported: use s.Go
//	s.Go(func(s *suite) { s.Equal(1, 1) })
//
// Call s.Context() inside a Go callback so its work stops when the test body
// returns. A context captured from the body is not canceled then, so the join
// waits for the goroutine.
//
//	s.Go(func(s *suite) { rpc(s.Context()) })
//
// # Subtests and synctest bubbles in Go callbacks
//
// Check: check_suite_goroutines.go. Call Run and RunSequential to start subtests
// in the test body. Start synctest bubbles in the test body with Synctest.
//
//	s.Go(func(s *suite) {
//		s.Run("child", func(s *suite) {}) // reported
//		s.Synctest(func(s *suite) {})     // reported
//	})
//
// # Goroutines in Await callbacks
//
// Check: check_suite_goroutines.go. Start goroutines before Await and wait for
// them in the test body. This also applies when an AwaitTrue predicate uses the
// suite from an enclosing Await callback.
//
//	s.Await(func(s *suite) {
//		s.Go(func(s *suite) {}) // reported
//	})
//
// # Conventions
//
// Check: check_suite_conventions.go. Suite receivers and callback parameters are
// named s, assertions go through the suite, and standalone await calls give way to
// the suite's own methods.
//
//	require.Equal(s.T(), 1, 1)        // reported: use s.Equal
//	await.RequireTrue(s.T(), f, d, i) // reported: use s.AwaitTrue
//
// # Required suites
//
// Check: check_required_suites.go. Tests delegate to parallelsuite.Run instead of
// using plain test functions or testify/suite.
//
//	func TestThing(t *testing.T) { parallelsuite.Run(t, &thingSuite{}) }
//
// # Channels
//
// Check: check_suite_channels.go, in files with a suite test. Use the suite's
// context-aware channel helpers in functions with a suite receiver or parameter.
// This includes direct suite callbacks and immediately invoked or deferred
// literals within those functions. A Go callback uses its own suite parameter.
//
//	value := <-ch // reported: use s.Rcv(ch)
//	ch <- value   // reported: use s.Snd(ch, value)
package parallelsuitelint
