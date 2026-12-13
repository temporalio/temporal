package failpoint

import (
	"cmp"
	"math/big"
)

// cutoffs returns the cutoff of each fault, in draw order. Each cutoff is the number of grid
// points covered by the cumulative share of the fire probability, rounded up and capped at the
// grid size. A draw belongs to the first fault whose cutoff exceeds it. The calculation uses the
// exact rational values of the supplied float64 inputs.
func cutoffs(fireProbability float64, weights []float64) []uint64 {
	cuts := make([]uint64, len(weights))
	if len(weights) == 0 {
		return cuts
	}
	var scale, grid big.Rat
	scale.SetFloat64(fireProbability)
	scale.Mul(&scale, grid.SetInt64(drawRange))
	scale.Quo(&scale, totalWeight(weights))

	var cumulative, addend, scaled big.Rat
	var quotient, remainder big.Int
	for i, weight := range weights {
		cumulative.Add(&cumulative, addend.SetFloat64(cmp.Or(weight, 1)))
		scaled.Mul(&cumulative, &scale)
		quotient.QuoRem(scaled.Num(), scaled.Denom(), &remainder)
		cutoff := quotient.Uint64()
		if remainder.Sign() > 0 {
			cutoff++
		}
		cuts[i] = min(cutoff, drawRange)
	}
	return cuts
}

func totalWeight(weights []float64) *big.Rat {
	total := new(big.Rat)
	var addend big.Rat
	for _, weight := range weights {
		total.Add(total, addend.SetFloat64(cmp.Or(weight, 1)))
	}
	return total
}
