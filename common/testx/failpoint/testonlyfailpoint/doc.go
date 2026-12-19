// Package testonlyfailpoint declares failpoints that exist only in test builds.
// Its failpoint API follows [go.temporal.io/testx/failpoint] with build guards on the following calls.
//
//   - Without test_dep, [FaultKey.Fail], [FaultKey.FailWith], [FaultKey.Execute],
//     [FaultKey.ExecuteWith], [ValueKey.Execute], and [Switch.Trip] return zero results.
//   - [Call] calls a test-injected callback and does nothing without test_dep.
//   - Without test_dep, [WithRegistry] returns the original context.
//
// Without test_dep, the key constructors return zero values. [DeclareError] returns
// the original error in both builds. These functions declare in the core failpoint catalog only
// with test_dep.
// [New] requires the test_dep build tag and panics without it.
// The failpoint package provides [failpoint.Keys], [failpoint.LookupKey], and
// [failpoint.Registry.KeyRegistrations] outside this guarded API.
// Whole-call instrumentation uses [failpoint.Wrapper] and [failpoint.Wrapper2] from the core
// failpoint package and is not compiled out.
//
// Pass a registry explicitly to Fail, Execute, or Trip, or attach registries with
// [WithRegistry] and pass [FromCtx] as the registry. Core execution tries registries in
// attachment order and uses the first injected outcome. A canceled fault hold stops the
// search and returns the context error. Guard work done to build execution arguments
// with [Enabled] to compile that work away as well.
//
//	// Pseudocode. Declare the key at package level.
//	var key = testonlyfailpoint.NewFaultKey("some.fault", "An illustrative fault")
//	// In production, read the registries from ctx.
//	err, injected := key.Execute(ctx, testonlyfailpoint.FromCtx)
//
//	// In the test, the first attached registry that injects an outcome wins.
//	ctx = testonlyfailpoint.WithRegistry(ctx, registryA)
//	ctx = testonlyfailpoint.WithRegistry(ctx, registryB)
//	arm(registryB, key, someError)
//	runOperation(ctx)
//
// Test-only failpoints are an inherently unclean way of writing tests. They require mixing
// test-only concerns into production code. Prefer other ways of writing tests, and use them
// sparingly, as a last resort.
package testonlyfailpoint
