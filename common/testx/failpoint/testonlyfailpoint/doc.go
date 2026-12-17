// Package testonlyfailpoint stores test hooks in a failpoint registry.
// Its failpoint API follows [go.temporal.io/testx/failpoint] with build guards on the following calls.
//
//   - Without test_dep, [FaultKey.Fail], [FaultKey.FailWith], [FaultKey.Execute],
//     [FaultKey.ExecuteWith], [ValueKey.Execute], and [Switch.Trip] return zero results.
//   - Without test_dep, [WithRegistry] returns the original context.
//
// Keys are declared in the failpoint catalog in either build. [Keys], [LookupKey], and
// [Registry.KeyRegistrations] return entries containing core keys that execute in either build.
// Whole-call instrumentation uses Wrapper and Wrapper2 in the core package.
//
// Pass a registry explicitly to Fail, Execute, or Trip, or attach registries with
// [WithRegistry] and pass [FromCtx] as the registry. Core execution tries registries in
// attachment order and uses the first injected outcome. A canceled fault hold stops the
// search and returns the context error. Guard work done to build execution arguments
// with [Enabled] to compile that work away as well.
//
// Test hooks are an inherently unclean way of writing tests. They require mixing test-only
// concerns into production code. In general you should prefer other ways of writing tests
// wherever possible, and only use test hooks sparingly, as a last resort.
package testonlyfailpoint
