// Package failpointlint provides a Go analyzer for code that uses the failpoint package and its test-only facade.
// It checks registry nil guards, guarded arguments, package-level declarations, and wrapper registries.
//
// # Running the analyzer
//
// The analyzer module is separate from the root module's build. Run these commands from the repository root.
//
//	go build -C common/testx/failpointlint -o ../../../.bin/failpointlint ./cmd/failpointlint
//	.bin/failpointlint ./...
//
// To silence a diagnostic, add a `//nolint:failpointlint // reason` comment at the affected code.
// The standalone analyzer honors this comment for declarations and wrapper registries.
// Golangci-lint also applies it to the other checks.
//
// # Registry nil checks
//
// This rule checks methods named Trip, Fail, FailWith, Execute, ExecuteWith, Wrap, or Do declared in
// go.temporal.io/testx/failpoint with a *failpoint.Registry parameter, regardless of the
// receiver type. The check skips _test.go files, the core failpoint package, and its subpackages.
//
// The registry expression must be known to be non-nil at the call. These forms establish the guard.
//
//	if r != nil && K.Trip(ctx, r) {}             // left operand of &&; also r == nil || K.Trip(ctx, r)
//	if r := x.reg; r != nil && K.Trip(ctx, r) {} // bound in the if statement
//	if r != nil { K.Trip(ctx, r) }               // enclosing if body; also if r == nil {} else { ... }
//	if r == nil || other { return }              // earlier exit in an enclosing block
//
// An early exit can be a return, a break, a continue, or a call to the predeclared panic.
//
// Wrap and Do run only their call for a nil registry, so they need no guard when every argument is
// cheap, such as a constant, a variable, a field or a function literal. Build the scope in a
// variable before the call, in a function that returns nil without a registry.
//
// The check is syntactic and conservative. The registry expression must consist of identifiers and field
// selectors, and a guard stops counting once that expression is reassigned or has its address
// taken before the call, including anywhere in an enclosing loop or in a closure that may run later.
// This includes later operands of the guard condition. A fresh nil check after a mutation can
// establish the guard again.
//
// # Wrapper registries
//
// FromCtx selects context registries for key execution. FromCtx has no effect on wrappers, which
// behave as though the registry were nil. In both ordinary and test files, failpointlint reports
// direct uses of failpoint.FromCtx or testonlyfailpoint.FromCtx as the registry argument to
// Wrapper.Wrap, Wrapper.Do, Wrapper2.Wrap, Wrapper2.Do, failpointhttp.NewWrapper, and the unary
// and stream server interceptors in failpointgrpc.
//
// # Guarded testonlyfailpoint calls
//
// The analyzer checks the arguments of testonlyfailpoint.Call and testonlyfailpoint.CallLegacy
// and the legacy Get and CallLegacy functions in the server's testhooks package. It also checks
// the receivers and arguments of the facade's guarded execution methods.
// FaultKey has Fail, FailWith, Execute, and ExecuteWith. ValueKey has Execute. Switch has Trip.
// The check skips _test.go files.
//
// Without test_dep, the compiler removes the checked calls, but evaluating a receiver or argument
// can still do work or panic. Plain expressions include constants, variables, fields read without
// pointer indirection, unary operations that neither dereference a pointer nor receive from a
// channel, and conversions that require no length check. Their operands must also be plain.
// Dimension.Is calls with a plain receiver and value are allowed, as is context.Background()
// as an argument. Pointer dereferences, indexing, slicing, and slice-to-array conversions that check
// the length require a guard, as do other calls.
// Use `if testonlyfailpoint.Enabled { ... }` or `testonlyfailpoint.Enabled && ...` to guard work
// needed by the call. The server's testhooks.Enabled also counts as a guard.
//
// # Declarations
//
// Calls to NewSwitch, NewFaultKey, NewValueKey, and DeclareError in both packages must be part of
// a package-level var initializer and outside any function literal. This also applies to
// failpoint.NewWrapper and failpoint.NewWrapper2. Each enabled declaration registers once during
// package initialization, so it is available when rules are configured. The facade registers
// its declarations only with test_dep.
//
// The check includes _test.go files and exempts the core failpoint package and its own tests.
// Use the suppression comment described above to allow an intentional local declaration.
package failpointlint
