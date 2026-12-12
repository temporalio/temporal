// Package parallelsuitelint checks parallelsuite ownership, style, contexts, and test entrypoints.
//
// Each check lives in its own file, and its doc comment shows the offending code
// and the expected code.
//
// Suite scope (check_suite_scope.go): after a suite starts a subtest, the parent
// receiver is sealed. Use the child callback's suite.
//
//	s.Run("child", func(s *suite) {
//		s.Equal(1, 1)
//	})
//	s.Equal(1, 1) // reported: the receiver is sealed by Run
//
// Conventions (check_suite_conventions.go): suite receivers and callback
// parameters are named s, assertions go through the suite, and standalone await
// calls give way to the suite's own methods. Use the suite's context accessor directly.
//
//	require.Equal(s.T(), 1, 1)        // reported: use s.Equal
//	await.RequireTrue(s.T(), f, d, i) // reported: use s.AwaitTrue
//	s.T().Context()                   // reported: use s.Context()
//
// Suite contexts (check_suite_contexts.go): use the suite's context in test files
// that declare a suite type or method, or call a suite runner. Pass that context
// to helpers that need it.
//
//	context.Background() // reported: use s.Context()
//	context.TODO()       // reported: use s.Context()
//
// Required suites (check_required_suites.go): tests delegate to
// parallelsuite.Run instead of using plain test functions or testify/suite.
//
//	func TestThing(t *testing.T) { parallelsuite.Run(t, &thingSuite{}) }
//
// The testdata/src directory holds one package per check; its // want comments
// are the executable form of these examples.
package parallelsuitelint
