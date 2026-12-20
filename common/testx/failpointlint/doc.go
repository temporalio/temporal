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
// A call is a method named Trip, Fail, FailWith, Wrap or Do, declared in
// go.temporal.io/testx/failpoint, with a *failpoint.Registry parameter. Key types do not matter.
// The check skips _test.go files and the failpoint package itself. Silence a call with
// //nolint:failpointlint and a reason; golangci-lint applies it.
//
// The registry expression must be known to be non-nil at the call, by one of:
//
//	if r != nil && K.Trip(ctx, r) {}          // left operand of &&; also r == nil || K.Trip(ctx, r)
//	if r := x.reg; r != nil && K.Trip(ctx, r) // bound in the if statement
//	if r != nil { K.Trip(ctx, r) }            // enclosing if body; "if r == nil {} else { ... }" too
//	if r == nil || other { return }      // earlier early exit in an enclosing block
//
// An early exit can be a return, a break, a continue, or a call to the predeclared panic.
//
// Wrap and Do run only their call for a nil registry, so they need no guard when every argument is
// cheap: a constant, a variable, a field, a getter or a function literal. Build the scope in a
// variable before the call, in a function that returns nil without a registry.
//
// The check is syntactic and conservative. The registry expression must be identifiers and field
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
// The analyzer also checks the arguments of Get and Call of testonlyfailpoint, and of the server's
// testhooks package that forwards to it. Without the test_dep build tag these calls are empty and
// the compiler removes them, but an argument that does work would still run on every call in
// production. An argument must be a constant, a variable, a field, a getter (a method of a
// concrete type without arguments), or a conversion of one of those. A call inside
// `if testonlyfailpoint.Enabled { ... }` may use any argument, because the compiler removes the block.
//
// # Declarations
//
// Calls to failpoint.NewSwitch and failpoint.NewFaultKey must be part of a package-level var
// initializer and outside any function literal. This registers each key once during package
// initialization, so it is available when rules are configured. The declaration check includes
// _test.go files and exempts the failpoint package and its own tests. Silence a declaration with
// //nolint:failpointlint // followed by a reason.
package failpointlint
