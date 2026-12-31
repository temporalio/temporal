package aggregate

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMovingWindowAverageCapacity(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		size    int
		samples []int64
		want    float64
	}{
		{"single slot", 1, []int64{0, 1}, 1},
		{"exactly full", 2, []int64{1, 0}, 0.5},
		{"wrapped", 2, []int64{0, 0, 1}, 0.5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			avg := NewMovingWindowAvgImpl(time.Hour, tc.size)
			for _, sample := range tc.samples {
				avg.Record(sample)
			}
			require.InDelta(t, tc.want, avg.Average(), 1e-9)
		})
	}
}

func TestMovingWindowAverageExpiresFullBuffer(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		avg := NewMovingWindowAvgImpl(time.Minute, 2)
		avg.Record(1)
		<-time.After(30 * time.Second)
		avg.Record(3)
		<-time.After(30 * time.Second)
		require.InDelta(t, 3, avg.Average(), 1e-9)
		<-time.After(30 * time.Second)
		require.Zero(t, avg.Average())
	})
}
