package matching

import (
	"context"
	"time"

	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/util"
	"golang.org/x/time/rate"
)

var (
	// This retry policy is currently only used for matching persistence operations
	// that, if failed, the entire task queue needs to be reloaded.
	persistenceOperationRetryPolicy = backoff.NewExponentialRetryPolicy(50 * time.Millisecond).
					WithMaximumInterval(1 * time.Second).
					WithExpirationInterval(30 * time.Second)

	// This retry policy is used for the initial metadata load and range id takeover.
	foreverRetryPolicy = backoff.NewExponentialRetryPolicy(1 * time.Second).
				WithMaximumInterval(10 * time.Second).
				WithExpirationInterval(backoff.NoInterval)
)

type (
	// backlogManagerImpl manages the backlog and persistence of a physical task queue
	backlogManager interface {
		Start()
		Stop()
		WaitUntilInitialized(context.Context) error
		SpoolTask(taskInfo *persistencespb.TaskInfo) error
		// BacklogCountHint returns the number of backlog tasks loaded in memory now.
		// It's returned as a hint to the SDK to influence polling behavior (sticky vs normal).
		BacklogCountHint() int64
		BacklogStatus() *taskqueuepb.TaskQueueStatus
		BacklogStatsByPriority() map[int32]*taskqueuepb.TaskQueueStats
		// NonNegligibleBacklogPriority returns the highest-priority backlog old enough to be
		// non-negligible. It returns 0 as a sentinel when no such backlog exists; normalized
		// priority keys start at 1.
		NonNegligibleBacklogPriority() priorityKey
		InternalStatus() []*taskqueuespb.InternalTaskQueueStatus
		// FinalGC does a final gc pass before unloading.
		// Used when unloading a draining queue that won't be reloaded.
		FinalGC()

		// TODO(pri): remove
		getDB() *taskQueueDB
	}
)

func rangeIDToTaskIDBlock(rangeID int64, rangeSize int64) taskIDBlock {
	return taskIDBlock{
		start: (rangeID-1)*rangeSize + 1,
		end:   rangeID * rangeSize,
	}
}

func newTaskRewriteLimiter(ratePerSecond func() float64) *quotas.DynamicRateLimiterImpl {
	return quotas.NewDynamicRateLimiter(quotas.NewRateBurst(func() float64 {
		if rps := ratePerSecond(); rps > 0 {
			return rps
		}
		return float64(rate.Inf)
	}, func() int { return 2 /* burst factor */ }), time.Second)
}

func rewriteTask(
	ctx context.Context,
	limiter quotas.RateLimiter,
	metricsHandler metrics.Handler,
	cause error,
	spool func() error,
	finish func(error),
) {
	if ctx.Err() != nil {
		return
	}

	rewrite := func() {
		errorType := metrics.ServiceErrorTypeTag(cause)
		throttled, attempted := false, false
		err := backoff.ThrottleRetryContext(ctx, func(context.Context) error {
			reservation := limiter.Reserve()
			if delay := reservation.Delay(); delay > 0 {
				if !throttled {
					metrics.TaskRewriteThrottles.With(metricsHandler).Record(1, errorType)
					throttled = true
				}
				if err := util.InterruptibleSleep(ctx, delay); err != nil {
					reservation.Cancel()
					return err
				}
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if !attempted {
				metrics.TaskRewrites.With(metricsHandler).Record(1, errorType)
				attempted = true
			}
			return spool()
		}, persistenceOperationRetryPolicy, common.IsPersistenceTransientError)
		if err == nil || ctx.Err() == nil {
			finish(err)
		}
	}
	if limiter.Rate() < float64(rate.Inf) {
		go rewrite()
	} else {
		rewrite()
	}
}
