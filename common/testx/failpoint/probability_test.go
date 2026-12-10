package failpoint_test

import (
	"math"
	"slices"

	"go.temporal.io/testx/failpoint"
)

func (s *rulesSuite) TestCutoffs() {
	grid := failpoint.DrawRange

	for _, tc := range []struct {
		name          string
		probabilities []float64
		want          []uint64
		wantTooMuch   bool
	}{
		{name: "none", want: []uint64{}},
		{name: "one half", probabilities: []float64{0.5}, want: []uint64{grid / 2}},
		{name: "cumulative", probabilities: []float64{0.5, 0.25}, want: []uint64{grid / 2, grid / 4 * 3}},
		{name: "a zero probability repeats the cutoff before it", probabilities: []float64{0.25, 0, 0.25}, want: []uint64{grid / 4, grid / 4, grid / 2}},
		{name: "a total of 1 ends at the full grid", probabilities: []float64{0.5, 0.5}, want: []uint64{grid / 2, grid}},
		{name: "decimals that add up to 1 end at the full grid", probabilities: []float64{0.1, 0.2, 0.7}, want: []uint64{
			failpoint.Cutoffs1(0.1), failpoint.Cutoffs1(0.1 + 0.2), grid}},
		{name: "a total above 1 is capped at the grid and reported", probabilities: []float64{0.75, 0.75}, want: []uint64{grid / 4 * 3, grid}, wantTooMuch: true},
		{name: "a total just above the rounding margin is reported", probabilities: []float64{1, 5e-10}, want: []uint64{grid, grid}, wantTooMuch: true},
		{name: "tiny probabilities are not lost to the rounding of a running sum", probabilities: []float64{1 - 0x1p-52, 0x1p-53, 0x1p-53}, want: []uint64{grid - 2, grid - 1, grid}},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			got, tooMuch := failpoint.Cutoffs(tc.probabilities)
			s.Equal(tc.want, got)
			s.Equal(tc.wantTooMuch, tooMuch)
		})
	}

	s.Run("a total of 1 minus 2^-53 leaves the last draw of the grid to no fault", func(s *rulesSuite) {
		got, tooMuch := failpoint.Cutoffs([]float64{0.5, 0.5 - 0x1p-53})
		s.False(tooMuch)
		s.Equal(failpoint.DrawRange-1, got[1])
	})

	s.Run("cutoffs never decrease and stay on the grid", func(s *rulesSuite) {
		for _, probabilities := range [][]float64{
			{0.01, 0.02, 0.03},
			{math.SmallestNonzeroFloat64, 0.5},
			{0.3333333333333333, 0.3333333333333333, 0.3333333333333333},
			{1},
			{0},
		} {
			got, _ := failpoint.Cutoffs(probabilities)
			s.True(slices.IsSorted(got), probabilities)
			for _, cutoff := range got {
				s.LessOrEqual(cutoff, failpoint.DrawRange)
			}
		}
	})
}
