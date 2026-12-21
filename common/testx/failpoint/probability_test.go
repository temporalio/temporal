package failpoint_test

import (
	"math"

	"go.temporal.io/testx/failpoint"
)

func (s *rulesSuite) TestCutoffs() {
	const grid = uint64(1 << 53)

	for _, tc := range []struct {
		name            string
		fireProbability float64
		weights         []float64
		want            []uint64
	}{
		{
			name: "no weights",
			want: []uint64{},
		},
		{
			name:            "zero fire probability",
			fireProbability: 0,
			weights:         []float64{1, 3},
			want:            []uint64{0, 0},
		},
		{
			name:            "one fault",
			fireProbability: 0.5,
			weights:         []float64{7},
			want:            []uint64{grid / 2},
		},
		{
			name:            "one fault just below the full grid",
			fireProbability: 1 - 0x1p-53,
			weights:         []float64{0},
			want:            []uint64{grid - 1},
		},
		{
			name:            "cumulative weights",
			fireProbability: 0.75,
			weights:         []float64{2, 1},
			want:            []uint64{grid / 2, 3 * grid / 4},
		},
		{
			name:            "equal weights round up to the next grid point",
			fireProbability: 1,
			weights:         []float64{1, 1, 1},
			want:            []uint64{grid/3 + 1, 2*grid/3 + 1, grid},
		},
		{
			name:            "zero weight counts as one",
			fireProbability: 0.5,
			weights:         []float64{0, 3},
			want:            []uint64{grid / 8, grid / 2},
		},
		{
			name:            "tiny fire probability occupies one point on the grid",
			fireProbability: math.SmallestNonzeroFloat64,
			weights:         []float64{1, 1},
			want:            []uint64{1, 1},
		},
		{
			name:            "tiny weights are not lost to the rounding of a running sum",
			fireProbability: 1,
			weights:         []float64{1, math.SmallestNonzeroFloat64, 1},
			want:            []uint64{grid / 2, grid/2 + 1, grid},
		},
		{
			name:            "weights at opposite ends of the float64 range",
			fireProbability: 1,
			weights:         []float64{math.SmallestNonzeroFloat64, math.MaxFloat64, math.SmallestNonzeroFloat64},
			want:            []uint64{1, grid, grid},
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			s.Equal(tc.want, failpoint.Cutoffs(tc.fireProbability, tc.weights))
		})
	}
}
