package activity

import (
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

	DeleteOnSuccess = dynamicconfig.NewNamespaceBoolSetting(
		"activity.deleteOnSuccess",
		false,
		`Deletes a standalone activity when it completes successfully, instead of persisting the completed state and
retaining it. Only applies to activities without completion callbacks that were started with
activity.disableVisibility in a single-cluster namespace.`,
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
	DeleteOnSuccess                           dynamicconfig.BoolPropertyFnWithNamespaceFilter
	DisableVisibility                         dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableCallbacks                           dynamicconfig.BoolPropertyFnWithNamespaceFilter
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
	StartDelayEnabled                         dynamicconfig.BoolPropertyFnWithNamespaceFilter
	VisibilityMaxPageSize                     dynamicconfig.IntPropertyFnWithNamespaceFilter
}

func ConfigProvider(dc *dynamicconfig.Collection) *Config {
	return &Config{
		BlobSizeLimitError:                        dynamicconfig.BlobSizeLimitError.Get(dc),
		BlobSizeLimitWarn:                         dynamicconfig.BlobSizeLimitWarn.Get(dc),
		BreakdownMetricsByTaskQueue:               dynamicconfig.MetricsBreakdownByTaskQueue.Get(dc),
		DefaultActivityRetryPolicy:                dynamicconfig.DefaultActivityRetryPolicy.Get(dc),
		DeleteOnSuccess:                           DeleteOnSuccess.Get(dc),
		DisableVisibility:                         DisableVisibility.Get(dc),
		EnableActivityEagerDispatchCheck:          dynamicconfig.EnableActivityEagerDispatchCheck.Get(dc),
		EnableCallbacks:                           EnableCallbacks.Get(dc),
		EnableCancelActivityWorkerCommand:         dynamicconfig.EnableCancelActivityWorkerCommand.Get(dc),
		EnableDeferredTaskStarted:                 EnableDeferredTaskStarted.Get(dc),
		EnabledCallbackKinds:                      EnabledCallbackKinds.Get(dc),
		Enabled:                                   Enabled.Get(dc),
		EnableEagerStart:                          EnableEagerStart.Get(dc),
		EnableStandaloneActivityOperatorCommands:  EnableStandaloneActivityOperatorCommands.Get(dc),
		LongPollBuffer:                            LongPollBuffer.Get(dc),
		LongPollTimeout:                           LongPollTimeout.Get(dc),
		MaxIDLengthLimit:                          dynamicconfig.MaxIDLengthLimit.Get(dc),
		StartDelayEnabled:                         StartDelayEnabled.Get(dc),
		MutableStateActivityFailureSizeLimitError: dynamicconfig.MutableStateActivityFailureSizeLimitError.Get(dc),
		MaxUserMetadataDetailsSize:                dynamicconfig.MaxUserMetadataDetailsSize.Get(dc),
		MaxUserMetadataSummarySize:                dynamicconfig.MaxUserMetadataSummarySize.Get(dc),
		VisibilityMaxPageSize:                     dynamicconfig.FrontendVisibilityMaxPageSize.Get(dc),
	}
}
