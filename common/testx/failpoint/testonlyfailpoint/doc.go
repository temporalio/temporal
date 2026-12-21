// Package testonlyfailpoint stores test hooks in a failpoint registry.
//
// Test hooks are an inherently unclean way of writing tests. They require mixing test-only
// concerns into production code. In general you should prefer other ways of writing tests
// wherever possible, and only use test hooks sparingly, as a last resort.
package testonlyfailpoint
