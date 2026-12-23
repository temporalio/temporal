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

	EnableInternalNexusOperations = dynamicconfig.NewNamespaceBoolSetting(
		"activity.enableInternalNexusOperations",
		false,
		`Enables starting standalone activities through the internal ActivityService operations on the
__temporal_system Nexus endpoint, which server components use to start and terminate standalone activities. It
gates only new starts: turning it off still lets callers terminate the activities they started.`,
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
	EnableCallbacks                           dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableActivityEagerDispatchCheck          dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableCancelActivityWorkerCommand         dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnablePrincipalPropagation                dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnabledCallbackKinds                      dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]callbacks.Kind]
	Enabled                                   dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableEagerStart                          dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableStandaloneActivityOperatorCommands  dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableInternalNexusOperations             dynamicconfig.BoolPropertyFnWithNamespaceFilter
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
		EnableActivityEagerDispatchCheck:          dynamicconfig.EnableActivityEagerDispatchCheck.Get(dc),
		EnableCallbacks:                           EnableCallbacks.Get(dc),
		EnableCancelActivityWorkerCommand:         dynamicconfig.EnableCancelActivityWorkerCommand.Get(dc),
		EnablePrincipalPropagation:                dynamicconfig.EnableStandaloneActivityPrincipalPropagation.Get(dc),
		EnabledCallbackKinds:                      EnabledCallbackKinds.Get(dc),
		Enabled:                                   Enabled.Get(dc),
		EnableEagerStart:                          EnableEagerStart.Get(dc),
		EnableStandaloneActivityOperatorCommands:  EnableStandaloneActivityOperatorCommands.Get(dc),
		EnableInternalNexusOperations:             EnableInternalNexusOperations.Get(dc),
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
