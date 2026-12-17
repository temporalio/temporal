// Package testonlyfailpoint stores test hooks in a failpoint registry.
// Its keys, handles, scopes, and registries use the [go.temporal.io/testx/failpoint] API,
// with a build guard on execution and support for registries attached to a context.
// Without test_dep, the guard compiles the execution methods down to zero returns.
// Keys are declared in the failpoint catalog in either build. [Keys], [LookupKey], and
// [Registry.KeyRegistrations] return entries containing core keys that execute in either build.
// Whole-call instrumentation uses Wrapper and Wrapper2 in the core package.
//
// Pass a registry explicitly to Fail, Execute, or Trip, or attach registries with
// [WithRegistry] and use FailCtx, ExecuteCtx, or TripCtx. The context methods try
// registries in attachment order and use the first injected outcome. A canceled fault
// hold stops the search and returns the context error. Guard work done to build execution
// arguments with [Enabled] to compile that work away as well.
//
// Test hooks are an inherently unclean way of writing tests. They require mixing test-only
// concerns into production code. In general you should prefer other ways of writing tests
// wherever possible, and only use test hooks sparingly, as a last resort.
package testonlyfailpoint
