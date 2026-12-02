package failpoint

import (
	"hash/fnv"
	"io"
	"math/rand/v2"
)

// nameMix returns the hash of a key name for the draws. Callers that draw repeatedly for one name
// compute it once.
func nameMix(name string) uint64 {
	h := fnv.New64a()
	_, _ = io.WriteString(h, name)
	return h.Sum64()
}

// draw returns a number in [0, 1) that depends only on the seed, a key name's hash and n. Draw 0
// decides whether a rule activates the key. Draw n >= 1 decides whether the n-th execution of the
// key fires. The scope selects an execution's counter but is not hashed, so the same seed fires the
// same execution numbers in every scope.
func draw(seed, mix, n uint64) float64 {
	var pcg rand.PCG
	pcg.Seed(seed^mix, n)
	return float64(pcg.Uint64()>>11) / (1 << 53)
}
