package dynamicconfig

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
)

// BenchmarkCollectionConversion compares conversion alone with a warm Collection cache.
// Each input must pass the setting's Validate method before either measurement starts.
func BenchmarkCollectionConversion(b *testing.B) {
	integers := []any{
		int(100), int8(100), int16(100), int32(100), int64(100),
		uint(100), uint8(100), uint16(100), uint32(100), uint64(100), uintptr(100),
	}
	benchmarkCollectionConversion(b, "bool", HistoryTaskDLQEnabled, HistoryTaskDLQEnabled.convert,
		true, "true")
	benchmarkCollectionConversion(b, "int", HistoryRPS, HistoryRPS.convert, integers...)
	benchmarkCollectionConversion(b, "float", OperatorRPSRatio, OperatorRPSRatio.convert,
		append([]any{float32(0.25), float64(0.25)}, integers...)...)
	benchmarkCollectionConversion(b, "duration", VisibilityPersistenceSlowQueryThreshold, VisibilityPersistenceSlowQueryThreshold.convert,
		append([]any{2 * time.Second, "2s", "2", float32(0.25), float64(0.25)}, integers...)...)
	benchmarkCollectionConversion(b, "string", HistoryArchivalState, HistoryArchivalState.convert, "enabled")
	benchmarkCollectionConversion(b, "map", TimerProcessorSchedulerActiveRoundRobinWeights, TimerProcessorSchedulerActiveRoundRobinWeights.convert,
		map[string]any{"example": 10})
	benchmarkCollectionConversion(b, "string_enum", SecondaryVisibilityWritingMode, SecondaryVisibilityWritingMode.convert, "dual")

	benchmarkCollectionConversion(b, "typed_slice", FrontendAllowedExperiments, FrontendAllowedExperiments.convert,
		[]any{"experiment-a", "experiment-b"}, []string{"experiment-a", "experiment-b"})
	benchmarkCollectionConversion(b, "typed_struct", HistoryHealthSignalPercentileLatencySettings, HistoryHealthSignalPercentileLatencySettings.convert,
		map[string]any{"PercentileSettings": []any{
			map[string]any{"Percentile": 0.99, "Threshold": "2s", "Enforced": true},
		}},
		LatencyHealthChecksPerPercentile{PercentileSettings: []LatencyHealthCheckSettings{
			{Percentile: 0.99, Threshold: 2 * time.Second, Enforced: true},
		}})
	benchmarkCollectionConversion(b, "wildcard_regexp", FrontendHTTPAllowedHosts, FrontendHTTPAllowedHosts.convert,
		[]any{"*.example.com", "localhost"}, []string{"*.example.com", "localhost"})
	benchmarkCollectionConversion(b, "gradual_bool", MatchingEnableFairness, MatchingEnableFairness.convert,
		true, map[string]any{"Old": false, "New": true, "Start": "2026-01-01T00:00:00Z", "End": "2026-01-02T00:00:00Z"})
	benchmarkCollectionConversion(b, "gradual_int", MatchingSpreadRoutingBatchSize, MatchingSpreadRoutingBatchSize.convert,
		100, map[string]any{"Old": 0, "New": 100, "Start": "2026-01-01T00:00:00Z", "End": "2026-01-02T00:00:00Z"})
	benchmarkCollectionConversion(b, "partition_scaler", MatchingPartitionScaler, MatchingPartitionScaler.convert,
		map[string]any{"Enabled": true, "Ups": []any{map[string]any{"Window": "2s", "TargetRate": 100}}})
	benchmarkCollectionConversion(b, "replication_rate_limiter", HistoryReplicationRateLimiter, HistoryReplicationRateLimiter.convert,
		true, map[string]any{"Enabled": true, "Scope": HistoryReplicationRateLimiterScopeAll})
	benchmarkCollectionConversion(b, "failpoint_rules", TestingFailpointRules, TestingFailpointRules.convert,
		map[string]any{"rules": []any{}})

	for _, count := range []int{1, 10} {
		rules := make([]any, count)
		for i := range rules {
			rules[i] = map[string]any{
				"ErrorPattern": "^(Workflow is busy|element iolock timeout)$",
				"Namespaces":   []any{"example"},
				"MinAttempts":  100,
				"MinDelay":     "2h",
			}
		}
		benchmarkCollectionConversion(b, fmt.Sprintf("dlq_rules_%d", count), HistoryTaskDLQErrorRules, HistoryTaskDLQErrorRules.convert, rules)
	}
}

func benchmarkCollectionConversion[T any](
	b *testing.B,
	name string,
	setting GenericSetting,
	convert func(any) (T, error),
	inputs ...any,
) {
	b.Helper()
	for _, input := range inputs {
		b.Run(fmt.Sprintf("%s/%T", name, input), func(b *testing.B) {
			require.NoError(b, setting.Validate(input))

			b.Run("direct", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := convert(input); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("cache_hit", func(b *testing.B) {
				collection := NewCollection(nil, log.NewNoopLogger())
				key := setting.Key()
				value := &ConstrainedValue{Value: input}
				_, err := convertWithCache(collection, key, convert, value)
				require.NoError(b, err)

				b.ReportAllocs()
				for b.Loop() {
					if _, err := convertWithCache(collection, key, convert, value); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
