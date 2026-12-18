//go:build test_dep

package testonlyfailpoint

// Enabled is true with the test_dep build tag. Use `if Enabled { ... }` to guard work needed only
// by a test-only failpoint, such as building its scope. The compiler removes the block when
// Enabled is false.
const Enabled = true
