package failpoint

import "math/big"

// maxTotal is the largest total probability of the faults of a rule: 1, with a margin for the rounding
// of decimal probabilities that add up to 1, such as 0.1, 0.2 and 0.7.
const maxTotal = 1 + 4*0x1p-52

// cutoffs returns the cutoff of each probability, in draw order: the number of points of the draw grid
// that the probabilities up to and including it cover, rounded up and never beyond the grid. A draw
// below a cutoff, and not below the one before it, belongs to that probability. The total is summed
// exactly, so a cutoff does not depend on how float64 rounds a running sum. The probabilities must be
// in [0, 1]. It also reports whether they add up to more than maxTotal.
func cutoffs(probabilities []float64) ([]uint64, bool) {
	// A total below 2 whose smallest bit is 2^-1074 is exact in 1075 bits.
	total := new(big.Float).SetPrec(1075)
	var addend, scaled big.Float
	cuts := make([]uint64, len(probabilities))
	for i, p := range probabilities {
		total.Add(total, addend.SetFloat64(p))
		scaled.SetMantExp(total, drawBits)
		cut, _ := scaled.Uint64() // truncated
		if !scaled.IsInt() {
			cut++
		}
		cuts[i] = min(cut, drawRange)
	}
	return cuts, total.Cmp(big.NewFloat(maxTotal)) > 0
}
