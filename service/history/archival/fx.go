package archival

import (
	"time"

	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/service/history/configs"
	"go.uber.org/fx"
)

var Module = fx.Options(
	fx.Provide(NewArchiver),
	fx.Provide(func(config *configs.Config) quotas.RateLimiter {
		outgoing := quotas.NewDefaultOutgoingRateBurst(quotas.RateFn(config.ArchivalBackendMaxRPS))
		// Archive reserves one token per target in a single call. Allow both history
		// and visibility to fit in the bucket without unpausing a zero rate.
		burst := func() int {
			n := outgoing.Burst()
			if n == 1 {
				return 2
			}
			return n
		}
		return quotas.NewDynamicRateLimiter(quotas.NewRateBurst(outgoing.Rate, burst), time.Minute)
	}),
)
