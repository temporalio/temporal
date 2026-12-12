package failpoint

import (
	"hash/fnv"
	"io"
	"math/rand/v2"
)

func nameMix(name string) uint64 {
	h := fnv.New64a()
	_, _ = io.WriteString(h, name)
	return h.Sum64()
}

const (
	drawBits  = 53
	drawRange = 1 << drawBits
)

// draw returns the numerator of a number in [0, 1) on the 53-bit grid. It depends only on the seed,
// a key name's hash and n. Draw 0 decides whether a rule activates the key.
// Draw n >= 1 decides whether the n-th execution of the
// key fires. The scope selects an execution's counter but is not hashed, so the same seed fires the
// same execution numbers in every scope.
func draw(seed, mix, n uint64) uint64 {
	var pcg rand.PCG
	pcg.Seed(seed^mix, n)
	return pcg.Uint64() >> (64 - drawBits)
}
