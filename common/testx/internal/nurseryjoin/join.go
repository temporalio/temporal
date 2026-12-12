// Package nurseryjoin lets parallelsuite join the goroutines of a test early without
// nursery exposing a public join. Package nursery sets Join when it is imported.
package nurseryjoin

import "testing"

// Join stops the contexts of goroutines that nursery started for tb, then waits
// for those goroutines for at most ten seconds and reports any still running.
var Join = func(testing.TB) {}
