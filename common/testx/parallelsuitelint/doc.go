// Package parallelsuitelint checks parallelsuite ownership, style, channel operations and test entrypoints.
//
// Each check lives in its own file and documents the offending and expected code.
// The testdata/src directory holds one package per check; its // want comments
// are the executable form of the examples below.
//
// # Suite scope
//
// Check: check_suite_scope.go. After a suite starts a subtest, the parent receiver
// is sealed. Use the child callback's suite.
//
//	s.Run("child", func(s *suite) {
//		s.Equal(1, 1)
//	})
//	s.Equal(1, 1) // reported: the receiver is sealed by Run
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
// # Order
//
// Check: check_suite_order.go. In a file, a suite type comes first, then its Test
// function, then its methods.
//
//	type thingSuite struct{ parallelsuite.Suite[*thingSuite] }
//	func TestThing(t *testing.T) { parallelsuite.Run(t, &thingSuite{}) }
//	func (s *thingSuite) TestOne() {}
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
