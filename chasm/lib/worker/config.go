package worker

import (
	"time"

	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
)

var EnableDurableWorkerHeartbeats = dynamicconfig.NewNamespaceBoolSetting(
	"worker.enableDurableWorkerHeartbeats",
	false,
	`Enable forwarding worker heartbeats from Frontend to the worker state machine.`,
)

var MinWorkerHeartbeatTimeout = dynamicconfig.NewNamespaceDurationSetting(
	"worker.minHeartbeatTimeout",
	// Leave slack beyond the SDK's default one-minute heartbeat interval.
	2*time.Minute,
	`Minimum allowed worker heartbeat timeout.`,
)

var MaxBindingBytesPerWorker = dynamicconfig.NewNamespaceIntSetting(
	"worker.maxBindingBytesPerWorker", 1024*1024,
	"Maximum encoded activity binding bytes stored for one worker.",
)

var WorkerGroupRetention = dynamicconfig.NewNamespaceDurationSetting(
	"worker.groupRetention",
	24*time.Hour,
	`How long closed worker groups are kept. Non-positive values use namespace retention. Namespace minimum retention still applies.`,
)

type Config struct {
	MaxBindingBytesPerWorker dynamicconfig.IntPropertyFnWithNamespaceFilter
	MinHeartbeatTimeout      dynamicconfig.DurationPropertyFnWithNamespaceFilter
	GroupRetention           dynamicconfig.DurationPropertyFnWithNamespaceFilter
	NumHistoryShards         int32
}

type configContextKey struct{}

func configFromContext(ctx chasm.Context) *Config {
	//nolint:revive // unchecked-type-assertion: missing config indicates a library registration bug
	return ctx.Value(configContextKey{}).(*Config)
}

func configProvider(dc *dynamicconfig.Collection, persistenceConfig *config.Persistence) *Config {
	return &Config{
		NumHistoryShards:         persistenceConfig.NumHistoryShards,
		MaxBindingBytesPerWorker: MaxBindingBytesPerWorker.Get(dc),
		MinHeartbeatTimeout:      MinWorkerHeartbeatTimeout.Get(dc),
		GroupRetention:           WorkerGroupRetention.Get(dc),
	}
}
