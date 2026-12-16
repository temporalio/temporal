package nursery

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestJoinGrace(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		contextRemaining time.Duration
		goTestRemaining  time.Duration
		want             time.Duration
	}{
		{"FullGrace", time.Minute, time.Minute, gracePeriod},
		{"ContextDeadline", 3 * time.Second, time.Minute, 3 * time.Second},
		{"ExpiredContext", -time.Second, time.Minute, minGrace},
		{"HardDeadline", time.Minute, 2 * time.Second, 2 * time.Second},
		{"HardDeadlineBelowFloor", -time.Second, minGrace / 2, minGrace / 2},
		{"ExpiredHardDeadline", time.Minute, -time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, joinGrace(tc.contextRemaining, tc.goTestRemaining))
		})
	}
}
