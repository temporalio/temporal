package failpoint

import (
	"hash/fnv"
	"io"
	"math/bits"
	"math/rand/v2"
	"time"
)

func nameMix(name string) uint64 {
	h := fnv.New64a()
	_, _ = io.WriteString(h, name)
	return h.Sum64()
}

const (
	drawBits  = 53
	drawRange = 1 << drawBits

	// faultPickSalt makes the draw that picks a fault independent of the draw that decides whether to fire.
	faultPickSalt = 0x94d049bb133111eb
	// errorPickSalt does the same for the draw that picks one of the errors of a fault.
	errorPickSalt = 0xd1b54a32d192ed03
	// delaySalt does the same for the draw that samples the delay of a fault.
	delaySalt = 0x9e3779b97f4a7c15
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

// pickError returns the error of a fault for the n-th execution of a key: the only one, or one of
// several with equal odds, or nil for a fault without errors.
func pickError(errs []error, seed, mix, n uint64) error {
	switch len(errs) {
	case 0:
		return nil
	case 1:
		return errs[0]
	default:
		return errs[pickIndex(draw(seed^errorPickSalt, mix, n), len(errs))]
	}
}

// pickIndex maps a draw on the grid to an index in [0, n), as evenly as the grid allows: the high word
// of the draw, left-aligned, times n.
func pickIndex(d uint64, n int) int {
	index, _ := bits.Mul64(d<<(64-drawBits), uint64(n))
	return int(index)
}

// sampleDelay returns a duration in span for the n-th execution of a key. Its draw is independent of
// the draw that decides whether the execution fires.
func sampleDelay(span Delay, seed, mix, n uint64) time.Duration {
	var pcg rand.PCG
	pcg.Seed((seed^delaySalt)^mix, n)
	return span.Min + time.Duration(rand.New(&pcg).Uint64N(uint64(span.Max-span.Min)+1))
}
