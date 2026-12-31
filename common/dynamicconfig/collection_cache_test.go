package dynamicconfig

import (
	"testing"
	"weak"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/await"
)

func TestCollectionConversionCachePolicy(t *testing.T) {
	t.Parallel()

	weights := map[string]any{"example": 10}
	for _, tc := range []struct {
		name   string
		key    Key
		input  any
		want   any
		get    func(*Collection) any
		cached bool
	}{
		{
			name: "bool", key: HistoryTaskDLQEnabled.Key(), input: "false", want: false,
			get: func(c *Collection) any { return HistoryTaskDLQEnabled.Get(c)() },
		},
		{
			name: "int", key: HistoryRPS.Key(), input: int64(51), want: 51,
			get: func(c *Collection) any { return HistoryRPS.Get(c)() },
		},
		{
			name: "int with constrained default", key: MatchingNumTaskqueueWritePartitions.Key(), input: 9, want: 9,
			get: func(c *Collection) any {
				return MatchingNumTaskqueueWritePartitions.Get(c)("example", "queue", enumspb.TASK_QUEUE_TYPE_WORKFLOW)
			},
		},
		{
			name: "float from int", key: OperatorRPSRatio.Key(), input: 1, want: float64(1),
			get: func(c *Collection) any { return OperatorRPSRatio.Get(c)() },
		},
		{
			name: "string", key: HistoryArchivalState.Key(), input: "enabled", want: "enabled",
			get: func(c *Collection) any { return HistoryArchivalState.Get(c)() },
		},
		{
			name: "map", key: TimerProcessorSchedulerActiveRoundRobinWeights.Key(), input: weights, want: weights,
			get: func(c *Collection) any { return TimerProcessorSchedulerActiveRoundRobinWeights.Get(c)("example") },
		},
		{
			name: "string with custom converter", key: SecondaryVisibilityWritingMode.Key(), input: "dual", want: "dual",
			get: func(c *Collection) any { return SecondaryVisibilityWritingMode.Get(c)() }, cached: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			values := []ConstrainedValue{{Value: tc.input}}
			c := NewCollection(StaticClient{tc.key: values}, log.NewNoopLogger())

			require.Equal(t, tc.want, tc.get(c))
			assertConversionCacheEntry(t, c, &values[0], tc.want, tc.cached)
		})
	}
}

func TestSubscriptionConversionCachePolicy(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		setting   GenericSetting
		subscribe func(*Collection, func(any)) (any, func())
		initial   any
		update    any
		cached    bool
	}{
		{
			name:    "built-in",
			setting: HistoryRPS,
			subscribe: func(c *Collection, callback func(any)) (any, func()) {
				return HistoryRPS.Subscribe(c)(func(v int) { callback(v) })
			},
			initial: 51,
			update:  52,
		},
		{
			name:    "built-in with constrained default",
			setting: MatchingNumTaskqueueWritePartitions,
			subscribe: func(c *Collection, callback func(any)) (any, func()) {
				return MatchingNumTaskqueueWritePartitions.Subscribe(c)(
					"example", "queue", enumspb.TASK_QUEUE_TYPE_WORKFLOW, func(v int) { callback(v) },
				)
			},
			initial: 9,
			update:  10,
		},
		{
			name:    "custom converter",
			setting: SecondaryVisibilityWritingMode,
			subscribe: func(c *Collection, callback func(any)) (any, func()) {
				return SecondaryVisibilityWritingMode.Subscribe(c)(func(v string) { callback(v) })
			},
			initial: "off",
			update:  "dual",
			cached:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			key := tc.setting.Key()
			initial := []ConstrainedValue{{Value: tc.initial}}
			c := NewCollection(StaticClient{key: initial}, log.NewNoopLogger())
			updates := make(chan any, 1)
			value, cancel := tc.subscribe(c, func(value any) { updates <- value })
			t.Cleanup(cancel)

			require.Equal(t, tc.initial, value)
			assertConversionCacheEntry(t, c, &initial[0], tc.initial, tc.cached)

			// Dispatch the changed value with the setting directly to avoid relying on the global test registry.
			changed := []ConstrainedValue{{Value: tc.update}}
			c.subscriptionLock.Lock()
			for _, sub := range c.subscriptions[key] {
				tc.setting.dispatchUpdate(c, sub, changed)
			}
			c.subscriptionLock.Unlock()

			require.Equal(t, tc.update, await.Rcv(t, updates))
			assertConversionCacheEntry(t, c, &changed[0], tc.update, tc.cached)
		})
	}
}

func assertConversionCacheEntry(t *testing.T, c *Collection, value *ConstrainedValue, want any, cached bool) {
	t.Helper()
	actual, ok := c.convertCache.Load(weak.Make(value))
	require.Equal(t, cached, ok)
	if cached {
		require.Equal(t, want, actual)
	}
}
