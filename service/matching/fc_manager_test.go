package matching

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/service/matching/fc"
	"go.temporal.io/server/service/matching/simplelimiter"
)

func TestFCManagerInitialGrants(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		rate    float64
		granted int32
	}{
		{name: "zero rate", rate: 0, granted: 0},
		{name: "one per second", rate: 1, granted: 2},
		{name: "ten per second", rate: 10, granted: 11},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			configClient := dynamicconfig.NewMemoryClient()
			configClient.OverrideSetting(dynamicconfig.AdminMatchingNamespaceTaskqueueToPartitionDispatchRate, test.rate)
			config := newTaskQueueConfig(
				tqid.UnsafeTaskQueueFamily("test-namespace", "test-task-queue").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY),
				NewConfig(dynamicconfig.NewCollection(configClient, log.NewNoopLogger())),
				"test-namespace",
			)
			manager := newRateLimitManager(nil, config, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
			manager.Start()
			t.Cleanup(manager.Stop)
			fcManager := newGrantTestFCManager(t, manager, clock.NewEventTimeSource().Update(time.Now()))

			require.Equal(t, test.granted, fcManager.grantEagerTokens(nil, 20))
			require.Zero(t, fcManager.grantEagerTokens(nil, 1))
		})
	}
}

func TestFCManagerGrantTokens(t *testing.T) {
	t.Run("new matcher applies the whole queue limit", func(t *testing.T) {
		manager := &rateLimitManager{
			config:          &taskQueueConfig{},
			wholeQueueLimit: simplelimiter.MakeParams(2, 500*time.Millisecond),
		}

		fcManager := newGrantTestFCManager(t, manager, clock.NewEventTimeSource().Update(time.Now()))
		granted := fcManager.grantEagerTokens(nil, 5)
		require.Equal(t, int32(2), granted)
		granted = fcManager.grantEagerTokens(nil, 1)
		require.Equal(t, int32(0), granted)
	})

	t.Run("new matcher isolates fairness keys", func(t *testing.T) {
		timeSource := clock.NewEventTimeSource().Update(time.Now())
		manager := &rateLimitManager{
			config:          &taskQueueConfig{},
			wholeQueueLimit: simplelimiter.NoLimit(),
			perKeyLimit:     simplelimiter.MakeParams(1, 0),
		}

		keyOne := &commonpb.Priority{FairnessKey: "one"}
		keyTwo := &commonpb.Priority{FairnessKey: "two"}
		fcManager := newGrantTestFCManager(t, manager, timeSource)
		granted := fcManager.grantEagerTokens(keyOne, 20)
		require.Equal(t, int32(1), granted)
		granted = fcManager.grantEagerTokens(keyOne, 1)
		require.Equal(t, int32(0), granted)
		granted = fcManager.grantEagerTokens(keyTwo, 1)
		require.Equal(t, int32(1), granted)

		timeSource.Advance(time.Second)
		granted = fcManager.grantEagerTokens(keyOne, 2)
		require.Equal(t, int32(1), granted)
	})
}

func newGrantTestFCManager(t *testing.T, rateLimit *rateLimitManager, timeSource clock.TimeSource) *fcManager {
	t.Helper()
	partition := tqid.UnsafeTaskQueueFamily("test-namespace", "test-task-queue").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY).RootPartition()
	readiness := fc.NewReadiness(timeSource, nil, fc.NewReadinessConfig(dynamicconfig.NewNoopCollection()))
	t.Cleanup(readiness.Stop)
	return newFCManager(partition, rateLimit, readiness)
}

func TestEagerDispatchFairnessGrantPreservesOtherKeysCapacity(t *testing.T) {
	t.Parallel()
	manager := newGrantTestFCManager(t, &rateLimitManager{
		wholeQueueLimit: simplelimiter.MakeParams(2, 500*time.Millisecond),
		perKeyLimit:     simplelimiter.MakeParams(1, 0),
	}, clock.NewEventTimeSource().Update(time.Now()))
	first := &commonpb.Priority{FairnessKey: "first"}
	second := &commonpb.Priority{FairnessKey: "second"}
	require.Equal(t, int32(1), manager.grantEagerTokens(first, 10))
	require.Zero(t, manager.grantEagerTokens(first, 1))
	require.Equal(t, int32(1), manager.grantEagerTokens(second, 10))
	require.Zero(t, manager.grantEagerTokens(second, 1))
}

func TestEagerDispatchConcurrentGrants(t *testing.T) {
	t.Parallel()
	manager := newGrantTestFCManager(t, &rateLimitManager{
		wholeQueueLimit: simplelimiter.MakeParams(10, time.Second),
	}, clock.NewEventTimeSource().Update(time.Now()))
	const callers = 16
	results := make(chan int32, callers)
	for range callers {
		go func() { results <- manager.grantEagerTokens(nil, 5) }()
	}
	var total int32
	for range callers {
		total += <-results
	}
	require.Equal(t, int32(11), total)
}
