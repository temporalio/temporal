package activity

import (
	"time"

	"go.temporal.io/server/common"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/retrypolicy"
)

var (
	Enabled = dynamicconfig.NewNamespaceBoolSetting(
		"activity.enableStandalone",
		true,
		`Toggles standalone activity functionality on the server.`,
	)

	EnableCollectionFanout = dynamicconfig.NewNamespaceBoolSetting(
		"activity.enableCollectionFanout",
		false,
		`Allows new experimental activity collections in this namespace.`,
	)

	DisableVisibility = dynamicconfig.NewNamespaceBoolSetting(
		"activity.disableVisibility",
		false,
		`Disables visibility indexing for newly started standalone activities.`,
	)

	EnableDeferredTaskStarted = dynamicconfig.NewNamespaceBoolSetting(
		"activity.enableDeferredTaskStarted",
		false,
		`Defers persisting worker pickup for eligible standalone activities during the PoC's 10-second recovery window.`,
	)

	EnableServerBatching = dynamicconfig.NewNamespaceBoolSetting(
		"activity.enableServerBatching",
		false,
		`Admits new standalone activity starts to the server batching experiment for IDs with the configured prefix.`,
	)

	ServerBatchActivityIDPrefix = dynamicconfig.NewNamespaceStringSetting(
		"activity.serverBatchActivityIDPrefix",
		"",
		`Reserves an Activity ID prefix for server batching. Keep it configured while existing batched activities are accessible.`,
	)

	ServerBatchMaxSize = dynamicconfig.NewNamespaceIntSetting(
		"activity.serverBatchMaxSize",
		4,
		`Maximum number of starts in a new Frontend batch, clamped to 1 through 16.`,
	)

	ServerBatchMaxWait = dynamicconfig.NewNamespaceDurationSetting(
		"activity.serverBatchMaxWait",
		50*time.Millisecond,
		`Maximum collection wait for a new Frontend batch, clamped to 0 through 1 second.`,
	)

	LongPollTimeout = dynamicconfig.NewNamespaceDurationSetting(
		"activity.longPollTimeout",
		common.DefaultLongPollTimeout,
		`Timeout for activity long-poll requests.`,
	)

	LongPollBuffer = dynamicconfig.NewNamespaceDurationSetting(
		"activity.longPollBuffer",
		common.DefaultLongPollBuffer,
		`A buffer used to adjust the activity long-poll timeouts.
 Specifically, activity long-poll requests are timed out at a time which leaves at least the buffer's duration
 remaining before the caller's deadline, if permitted by the caller's deadline.`,
	)

	StartDelayEnabled = dynamicconfig.NewNamespaceBoolSetting(
		"activity.startDelayEnabled",
		true,
		`Allows non-zero start_delay on StartActivityExecution requests.`,
	)

	EnableEagerStart = dynamicconfig.NewNamespaceBoolSetting(
		"activity.enableEagerStart",
		true,
		`Allows the first standalone activity task to be returned directly by StartActivityExecution.`,
	)

	EnableCallbacks = dynamicconfig.NewNamespaceBoolSetting(
		"activity.enableCallbacks",
		false,
		`Allows attaching completion callbacks to standalone activity executions.`,
	)

	EnabledCallbackKinds = dynamicconfig.NewNamespaceTypedSettingWithConverter(
		"activity.enabledCallbackKinds",
		callbacks.ConvertEnabledKinds,
		[]callbacks.Kind{callbacks.KindNexus},
		`The list of completion callback kinds that may be attached to a standalone activity execution.
Only consulted when activity.enableCallbacks is set.`,
	)

	EnableStandaloneActivityOperatorCommands = dynamicconfig.NewNamespaceBoolSetting(
		"history.enableStandaloneActivityOperatorCommands",
		false,
		`Enables reset, pause, unpause, and update options commands for standalone activities.`,
	)
)

type Config struct {
	BlobSizeLimitError                        dynamicconfig.IntPropertyFnWithNamespaceFilter
	BlobSizeLimitWarn                         dynamicconfig.IntPropertyFnWithNamespaceFilter
	BreakdownMetricsByTaskQueue               dynamicconfig.TypedPropertyFnWithTaskQueueFilter[bool]
	DisableVisibility                         dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableCallbacks                           dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableCollectionFanout                    dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableActivityEagerDispatchCheck          dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableCancelActivityWorkerCommand         dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableDeferredTaskStarted                 dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnabledCallbackKinds                      dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]callbacks.Kind]
	Enabled                                   dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableEagerStart                          dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableStandaloneActivityOperatorCommands  dynamicconfig.BoolPropertyFnWithNamespaceFilter
	LongPollBuffer                            dynamicconfig.DurationPropertyFnWithNamespaceFilter
	LongPollTimeout                           dynamicconfig.DurationPropertyFnWithNamespaceFilter
	MaxIDLengthLimit                          dynamicconfig.IntPropertyFn
	MutableStateActivityFailureSizeLimitError dynamicconfig.IntPropertyFnWithNamespaceFilter
	DefaultActivityRetryPolicy                dynamicconfig.TypedPropertyFnWithNamespaceFilter[retrypolicy.DefaultRetrySettings]
	MaxUserMetadataDetailsSize                dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxUserMetadataSummarySize                dynamicconfig.IntPropertyFnWithNamespaceFilter
	ServerBatchActivityIDPrefix               dynamicconfig.StringPropertyFnWithNamespaceFilter
	ServerBatchMaxSize                        dynamicconfig.IntPropertyFnWithNamespaceFilter
	ServerBatchMaxWait                        dynamicconfig.DurationPropertyFnWithNamespaceFilter
	EnableServerBatching                      dynamicconfig.BoolPropertyFnWithNamespaceFilter
	StartDelayEnabled                         dynamicconfig.BoolPropertyFnWithNamespaceFilter
	VisibilityMaxPageSize                     dynamicconfig.IntPropertyFnWithNamespaceFilter
}

func ConfigProvider(dc *dynamicconfig.Collection) *Config {
	return &Config{
		BlobSizeLimitError:                        dynamicconfig.BlobSizeLimitError.Get(dc),
		BlobSizeLimitWarn:                         dynamicconfig.BlobSizeLimitWarn.Get(dc),
		BreakdownMetricsByTaskQueue:               dynamicconfig.MetricsBreakdownByTaskQueue.Get(dc),
		DefaultActivityRetryPolicy:                dynamicconfig.DefaultActivityRetryPolicy.Get(dc),
		DisableVisibility:                         DisableVisibility.Get(dc),
		EnableActivityEagerDispatchCheck:          dynamicconfig.EnableActivityEagerDispatchCheck.Get(dc),
		EnableCallbacks:                           EnableCallbacks.Get(dc),
		EnableCollectionFanout:                    EnableCollectionFanout.Get(dc),
		EnableCancelActivityWorkerCommand:         dynamicconfig.EnableCancelActivityWorkerCommand.Get(dc),
		EnableDeferredTaskStarted:                 EnableDeferredTaskStarted.Get(dc),
		EnabledCallbackKinds:                      EnabledCallbackKinds.Get(dc),
		Enabled:                                   Enabled.Get(dc),
		EnableEagerStart:                          EnableEagerStart.Get(dc),
		EnableStandaloneActivityOperatorCommands:  EnableStandaloneActivityOperatorCommands.Get(dc),
		LongPollBuffer:                            LongPollBuffer.Get(dc),
		LongPollTimeout:                           LongPollTimeout.Get(dc),
		MaxIDLengthLimit:                          dynamicconfig.MaxIDLengthLimit.Get(dc),
		ServerBatchActivityIDPrefix:               ServerBatchActivityIDPrefix.Get(dc),
		ServerBatchMaxSize:                        ServerBatchMaxSize.Get(dc),
		ServerBatchMaxWait:                        ServerBatchMaxWait.Get(dc),
		EnableServerBatching:                      EnableServerBatching.Get(dc),
		StartDelayEnabled:                         StartDelayEnabled.Get(dc),
		MutableStateActivityFailureSizeLimitError: dynamicconfig.MutableStateActivityFailureSizeLimitError.Get(dc),
		MaxUserMetadataDetailsSize:                dynamicconfig.MaxUserMetadataDetailsSize.Get(dc),
		MaxUserMetadataSummarySize:                dynamicconfig.MaxUserMetadataSummarySize.Get(dc),
		VisibilityMaxPageSize:                     dynamicconfig.FrontendVisibilityMaxPageSize.Get(dc),
	}
}
