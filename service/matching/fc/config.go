package fc

import (
	"time"

	"go.temporal.io/server/chasm/lib/flowcontrol/concurrency"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/streambatcher"
)

const defaultCancelReservationTimeout = 5 * time.Second

var ReadinessCancelReservationTimeout = dynamicconfig.NewGlobalDurationSetting(
	"matching.fc.cancelReservationTimeout",
	defaultCancelReservationTimeout,
	`Timeout for best-effort cancellation of a concurrency reservation during rollback.`,
)

type readinessConfig struct {
	cancelReservationTimeout dynamicconfig.DurationPropertyFn
	clientBatcherOptions     dynamicconfig.TypedPropertyFn[streambatcher.BatcherOptions]
}

func NewReadinessConfig(dc *dynamicconfig.Collection) readinessConfig {
	return readinessConfig{
		cancelReservationTimeout: ReadinessCancelReservationTimeout.Get(dc),
		clientBatcherOptions:     concurrency.MatchingClientBatcherOptions.Get(dc),
	}
}
