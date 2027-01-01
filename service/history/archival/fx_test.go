package archival

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/service/history/configs"
	"go.uber.org/fx"
)

func TestArchivalRateLimiter(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		rps       float64
		wantBurst int
	}{
		{"paused", 0, 0},
		{"fractional rate", 0.5, 2},
		{"one request per second", 1, 2},
		{"larger burst", 42, 42},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var limiter quotas.RateLimiter
			app := fx.New(
				fx.Supply(&configs.Config{ArchivalBackendMaxRPS: func() float64 { return tc.rps }}),
				Module,
				fx.Populate(&limiter),
				fx.NopLogger,
			)
			require.NoError(t, app.Err())
			require.InDelta(t, tc.rps, limiter.Rate(), 0)

			// Archive requests both tokens together when history and visibility are enabled.
			now := time.Unix(1, 0)
			reservation := limiter.ReserveN(now, 2)
			require.Equal(t, tc.rps > 0, reservation.OK())
			require.Equal(t, tc.wantBurst, limiter.Burst())
			if reservation.OK() {
				require.Equal(t, tc.wantBurst-2, limiter.TokensAt(now))
			}
		})
	}
}
