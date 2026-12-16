// Package nurseryjoin lets callers check for nursery state and join the
// goroutines of a test early. Package nursery sets the hooks at initialization.
package nurseryjoin

import "testing"

// Join stops the contexts of goroutines that nursery started for tb, then waits
// for those goroutines and reports any still running. It does nothing if tb has
// no nursery state.
var Join = func(testing.TB) {}

// Active reports whether tb has nursery state, without creating it.
var Active = func(testing.TB) bool { return false }
