// Package failpointlint provides a Go analyzer that requires a nil check on the failpoint
// registry before every failpoint call.
//
//	go build -C common/testx/failpointlint -o ../../../.bin/failpointlint ./cmd/failpointlint
//	.bin/failpointlint ./...
//
// (from the repository root; the module is not part of the root module's build)
//
// A call is a method named Trip, Execute, ExecuteWith, Fail or FailWith, declared in
// go.temporal.io/testx/failpoint, with a *failpoint.Registry parameter. Key types do not matter.
// The check skips _test.go files and the failpoint package itself. Silence a call with
// //nolint:failpointlint and a reason; golangci-lint applies it.
//
// The registry expression must be known to be non-nil at the call, by one of:
//
//	if r != nil && K.Trip(r) {}          // left operand of &&; also r == nil || K.Trip(r)
//	if r := x.reg; r != nil && K.Trip(r) // bound in the if statement
//	if r != nil { K.Trip(r) }            // enclosing if body; "if r == nil {} else { ... }" too
//	if r == nil || other { return }      // earlier early exit in an enclosing block
//
// The check is syntactic and conservative. The registry expression must be identifiers and field
// selectors, and a guard stops counting once that expression is reassigned or has its address
// taken before the call, including anywhere in an enclosing loop or in a closure that may run later.
package failpointlint
