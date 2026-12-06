// Package nurseryjoin lets parallelsuite join the goroutines of a test early without
// nursery exposing a public join. Package nursery sets Join when it is imported.
package nurseryjoin

import "testing"

// Join waits for the goroutines that nursery started for tb, for at most ten seconds,
// and reports the ones that did not finish. It does nothing when there are none.
var Join = func(testing.TB) {}
