package nexusoperation

import (
	"fmt"
	"strings"
	"text/template"
	"time"

	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/rpc/interceptor"
)

var LongPollTimeout = dynamicconfig.NewNamespaceDurationSetting(
	"nexusoperation.longPollTimeout",
	common.DefaultLongPollTimeout,
	`Maximum timeout for nexus operation long-poll requests. Actual wait may be shorter to leave
longPollBuffer before the caller deadline.`,
)

var LongPollBuffer = dynamicconfig.NewNamespaceDurationSetting(
	"nexusoperation.longPollBuffer",
	common.DefaultLongPollBuffer,
	`A buffer used to adjust the nexus operation long-poll timeouts.
 Specifically, nexus operation long-poll requests are timed out at a time which leaves at least the buffer's duration
 remaining before the caller's deadline, if permitted by the caller's deadline.`,
)

var Enabled = dynamicconfig.NewNamespaceBoolSetting(
	"nexusoperation.enableStandalone",
	true,
	`Toggles standalone Nexus operation functionality on the server.`,
)

var EnabledCallbackKinds = dynamicconfig.NewNamespaceTypedSettingWithConverter(
	"nexusoperation.enabledCallbackKinds",
	callbacks.ConvertEnabledKinds,
	[]callbacks.Kind{}, // i.e. callbacks not enabled at all.
	`The list of completion callback kinds that may be attached to a standalone Nexus operation execution.`,
)

var EnableChasmWorkflowOperations = dynamicconfig.NewNamespaceBoolSetting(
	"nexusoperation.enableChasmWorkflowOperations",
	false,
	`Feature flag that controls whether the legacy HSM-based implementation (when flag is false; default) or the newer
CHASM-based implementation of Nexus will be used when scheduling new Nexus Operations.`,
)

var ChasmWorkflowOperationsRolloutPercent = dynamicconfig.NewNamespaceIntSetting(
	"nexusoperation.chasmWorkflowOperationsRolloutPercent",
	0,
	`Per-namespace percentage [0,100] of workflows whose new Nexus Operations are created on the CHASM-based
implementation instead of the legacy HSM-based implementation. This setting is only consulted when
enableChasmWorkflowOperations is true and is re-evaluated on every ScheduleNexusOperation command. Membership is
decided by a stable hash of the namespace and workflow ID, so a given workflow consistently lands on the same
implementation across all of its operations and dialing the percentage up is monotonic. Defaults to 0 (conservative
dial-up model): even when enableChasmWorkflowOperations is on, no operations are routed to CHASM until the percentage
is explicitly dialed up.`,
)

// UseChasmForWorkflow reports whether new Nexus operations for a workflow
// should be created on CHASM. Live creation and rebuild must share this
// predicate so reset keeps workflows in the same rollout bucket.
func UseChasmForWorkflow(enabled bool, rolloutPercent int, namespaceName, workflowID string) bool {
	if !enabled {
		return false
	}
	key := fmt.Appendf(nil, "%s\x00%s", namespaceName, workflowID)
	return dynamicconfig.RolloutAccepts(key, rolloutPercent)
}

var StateAccessBuffer = dynamicconfig.NewNamespaceDurationSetting(
	"nexusoperation.request.stateAccessBuffer",
	time.Second,
	`Time reserved at the end of a Nexus start or cancel task for saving the result of the request. The task executor
bounds each task with a deadline that covers loading the operation, the request, and saving the result: 11s on the
outbound queue and 3s on the transfer queue, which runs system endpoint requests. The request gets the time left until
that deadline minus this buffer, further capped by the remaining operation timeout.`,
)

var MinOutboundRequestTimeout = dynamicconfig.NewNamespaceDurationSetting(
	"nexusoperation.limit.outboundRequest.timeout.min",
	time.Millisecond*1500,
	`Minimum time remaining for a request to an external Nexus endpoint to complete for the server to make it. Does not
apply to the system endpoint, which is served in-process. If the remaining operation timeout is less than this value,
the operation fails with a non-retryable timeout error. If the time left on the task deadline minus StateAccessBuffer
is less than this value, the attempt fails with a retryable request timeout error.`,
)

var MinDispatchTaskTimeout = dynamicconfig.NewNamespaceDurationSetting(
	"nexusoperation.limit.dispatch.task.timeout.min",
	time.Second,
	`Minimum time remaining for a request to be dispatched to the handler worker. If the remaining request timeout is less
than this value, a timeout error will be returned. Working in conjunction with MinOutboundRequestTimeout, both configs help
ensure that the server has enough time to complete a Nexus request.`,
)

var MaxConcurrentOperationsPerWorkflow = dynamicconfig.NewNamespaceIntSetting(
	"nexusoperation.limit.operation.concurrencyPerWorkflow.max",
	2000,
	`Limits the maximum allowed concurrent Nexus Operations for a given workflow execution. Once the limit is reached,
ScheduleNexusOperation commands will be rejected.`,
)

var MaxServiceNameLength = dynamicconfig.NewNamespaceIntSetting(
	"nexusoperation.limit.service.name.length",
	1000,
	`Limits the maximum allowed length for a Nexus Service name. ScheduleNexusOperation commands with a service name that
exceeds this limit will be rejected.  Uses Go's len() function to determine the length.`,
)

var MaxOperationNameLength = dynamicconfig.NewNamespaceIntSetting(
	"nexusoperation.limit.operation.name.length",
	1000,
	`Limits the maximum allowed length for a Nexus Operation name. ScheduleNexusOperation commands with an operation name
that exceeds this limit will be rejected.  Uses Go's len() function to determine the length.`,
)

var MaxOperationTokenLength = dynamicconfig.NewNamespaceIntSetting(
	"nexusoperation.limit.operation.token.length",
	4096,
	`Limits the maximum allowed length for a Nexus Operation token. Tokens returned via start responses or via async
completions that exceed this limit will be rejected. Uses Go's len() function to determine the length.
Leave this limit long enough to fit a workflow ID and namespace name plus padding at minimum since that's what the SDKs
use as the token.`,
)

var MaxOperationHeaderSize = dynamicconfig.NewNamespaceIntSetting(
	"nexusoperation.limit.header.size",
	8192,
	`The maximum allowed header size for a Nexus Operation.
ScheduleNexusOperation commands with a "nexus_header" field that exceeds this limit will be rejected.
Uses Go's len() function on header keys and values to determine the total size.`,
)

var DisallowedOperationHeaders = dynamicconfig.NewGlobalTypedSettingWithConverter(
	"nexusoperation.disallowedHeaders",
	func(in any) ([]string, error) {
		keys, err := dynamicconfig.ConvertStructure[[]string](nil)(in)
		if err != nil {
			return nil, err
		}
		for i, k := range keys {
			keys[i] = strings.ToLower(k)
		}
		return keys, nil
	},
	[]string{
		"request-timeout",
		interceptor.DCRedirectionAPIHeaderName,
		interceptor.DCRedirectionSourceCellHeaderName,
		interceptor.DCRedirectionContextHeaderName,
		headers.CallerNameHeaderName,
		headers.CallerTypeHeaderName,
		headers.CallOriginHeaderName,
		headers.PrincipalTypeHeaderName,
		headers.PrincipalNameHeaderName,
		headers.PrincipalAuthContextHeaderName,
	},
	`Case insensitive list of disallowed header keys for Nexus Operations. ScheduleNexusOperation commands with a
"nexus_header" field that contains any of these disallowed keys will be rejected.`,
)

var TrackedHeaderPrefixes = dynamicconfig.NewNamespaceTypedSettingWithConverter(
	"nexusoperation.trackedHeaderPrefixes",
	convertHeaderPrefixes,
	[]string{"temporal-"},
	`Case insensitive list of Nexus header key prefixes to track. ScheduleNexusOperation commands and
StartNexusOperationExecution requests with "nexus_header" keys that start with any of these prefixes are counted via the
nexus_header_prefix_usage metric, tagged by prefix, and logged.`,
)

var RejectedHeaderPrefixes = dynamicconfig.NewNamespaceTypedSettingWithConverter(
	"nexusoperation.rejectedHeaderPrefixes",
	convertHeaderPrefixes,
	[]string(nil),
	`Case insensitive list of Nexus header key prefixes to reject. ScheduleNexusOperation commands and
StartNexusOperationExecution requests with "nexus_header" keys that start with any of these prefixes will be rejected.
Rejections are counted via the nexus_header_prefix_usage metric with rejected=true.`,
)

var EncodeUserHeadersForWorkerTargets = dynamicconfig.NewGlobalBoolSetting(
	"nexusoperation.encodeUserHeadersForWorkerTargets",
	false,
	`Encode user Nexus headers under reserved Temporal HTTP header names for worker targets. Enable only after all
handler frontends can decode the format. External Nexus endpoints continue to receive plain headers.`,
)

// convertHeaderPrefixes lower-cases the configured header prefixes and drops empty ones, which would otherwise match
// every header key.
func convertHeaderPrefixes(in any) ([]string, error) {
	prefixes, err := dynamicconfig.ConvertStructure[[]string](nil)(in)
	if err != nil {
		return nil, err
	}
	result := make([]string, 0, len(prefixes))
	for _, p := range prefixes {
		if p != "" {
			result = append(result, strings.ToLower(p))
		}
	}
	return result, nil
}

var MaxOperationScheduleToCloseTimeout = dynamicconfig.NewNamespaceDurationSetting(
	"nexusoperation.limit.scheduleToCloseTimeout",
	0,
	`Maximum allowed duration of a Nexus Operation. ScheduleOperation commands that specify no schedule-to-close timeout
or a longer timeout than permitted will have their schedule-to-close timeout capped to this value. 0 implies no limit.`,
)

var CallbackURLTemplate = dynamicconfig.NewGlobalTypedSettingWithConverter(
	"nexusoperation.callback.endpoint.template",
	func(in any) (*template.Template, error) {
		s, ok := in.(string)
		if !ok {
			return nil, fmt.Errorf("invalid config type: %T for nexusoperation.callback.endpoint.template, expected string", in)
		}
		if s == "unset" {
			return nil, nil
		}
		return template.New("NexusCallbackURL").Parse(s)
	},
	nil,
	`Controls the template for generating callback URLs included in Nexus operation requests, which are used to deliver
asynchronous completion for external endpoint targets. The template can be used to interpolate the {{.NamepaceName}}
and {{.NamespaceID}} parameters to construct a publicly accessible URL.
Must be set to call external endpoints.`,
)

type RetryPolicyConfig struct {
	InitialInterval time.Duration
	MaxInterval     time.Duration
}

func (cfg RetryPolicyConfig) build() backoff.RetryPolicy {
	return backoff.NewExponentialRetryPolicy(cfg.InitialInterval).
		WithMaximumInterval(cfg.MaxInterval).
		WithExpirationInterval(backoff.NoInterval)
}

var defaultRetryPolicyConfig = RetryPolicyConfig{
	InitialInterval: time.Second,
	MaxInterval:     time.Hour,
}

var RetryPolicy = dynamicconfig.NewGlobalTypedSettingWithConverter(
	"nexusoperation.retryPolicy",
	func(in any) (backoff.RetryPolicy, error) {
		cfg, err := dynamicconfig.ConvertStructure(defaultRetryPolicyConfig)(in)
		if err != nil {
			return nil, err
		}
		return cfg.build(), nil
	},
	defaultRetryPolicyConfig.build(),
	`The retry policy for nexus StartOperation or CancelOperation requests for a given operation.`,
)

var MetricTagConfiguration = dynamicconfig.NewGlobalTypedSetting(
	"nexusoperation.metrics.tags",
	NexusMetricTagConfig{},
	`Controls which metric tags are included with Nexus operation metrics. This configuration supports:
1. Service name tag - adds the Nexus service name as a metric dimension (IncludeServiceTag)
2. Operation name tag - adds the Nexus operation name as a metric dimension (IncludeOperationTag)
3. Backend tag - adds the HSM or CHASM backend to caller outcome and latency metrics (IncludeBackendTag).
4. Header-based tags - maps values from request headers to metric tags (HeaderTagMappings)

Note: default metric tags (like namespace, endpoint) are always included and not affected by this configuration.
Adding high-cardinality tags (like unique operation names) can significantly increase metric storage requirements and
query complexity. Consider the cardinality impact when enabling these tags.`,
)

var MaxReasonLength = dynamicconfig.NewNamespaceIntSetting(
	"nexusoperation.limit.reasonLength",
	1000,
	`Limits the maximum allowed length for a reason string in Nexus operation requests.
Uses Go's len() function to determine the length.`,
)

var UseNewFailureWireFormat = dynamicconfig.NewNamespaceBoolSetting(
	"nexusoperation.useNewFailureWireFormat",
	true,
	`Controls whether to use the new failure wire format via an HTTP header that is attached to Nexus operation requests.
Added for safety. Defaults to true. Likely to be removed in future server versions.`,
)

var EnableNexusEndpointNameFallback = dynamicconfig.NewNamespaceBoolSetting(
	"nexusoperation.enableEndpointNameFallback",
	true,
	`Controls whether Nexus operation tasks fall back to looking up Endpoints by name when lookup by ID returns
NotFound during dispatch. Defaults to true for backward compatibility when Endpoints are deleted and recreated or
manually replicated with different IDs across clusters. Set to false to require exact endpoint ID matching.`,
)

type Config struct {
	Enabled                                    dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableChasm                                dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnabledCallbackKinds                       dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]callbacks.Kind]
	EnableChasmNexusWorkflowOperations         dynamicconfig.BoolPropertyFnWithNamespaceFilter
	ChasmNexusWorkflowOperationsRolloutPercent dynamicconfig.IntPropertyFnWithNamespaceFilter
	EnablePrincipalPropagation                 dynamicconfig.BoolPropertyFnWithNamespaceFilter
	EnableNexusEndpointNameFallback            dynamicconfig.BoolPropertyFnWithNamespaceFilter
	NumHistoryShards                           int32
	LongPollBuffer                             dynamicconfig.DurationPropertyFnWithNamespaceFilter
	LongPollTimeout                            dynamicconfig.DurationPropertyFnWithNamespaceFilter
	StateAccessBuffer                          dynamicconfig.DurationPropertyFnWithNamespaceFilter
	MinOutboundRequestTimeout                  dynamicconfig.DurationPropertyFnWithNamespaceFilter
	MaxConcurrentOperationsPerWorkflow         dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxServiceNameLength                       dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxOperationNameLength                     dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxOperationTokenLength                    dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxOperationHeaderSize                     dynamicconfig.IntPropertyFnWithNamespaceFilter
	DisallowedOperationHeaders                 dynamicconfig.TypedPropertyFn[[]string]
	TrackedHeaderPrefixes                      dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]
	RejectedHeaderPrefixes                     dynamicconfig.TypedPropertyFnWithNamespaceFilter[[]string]
	EncodeUserHeadersForWorkerTargets          dynamicconfig.BoolPropertyFn
	MaxOperationScheduleToCloseTimeout         dynamicconfig.DurationPropertyFnWithNamespaceFilter
	PayloadSizeLimit                           dynamicconfig.IntPropertyFnWithNamespaceFilter
	CallbackURLTemplate                        dynamicconfig.TypedPropertyFn[*template.Template]
	PayloadSizeLimitWarn                       dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxUserMetadataSummarySize                 dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxUserMetadataDetailsSize                 dynamicconfig.IntPropertyFnWithNamespaceFilter
	UseNewFailureWireFormat                    dynamicconfig.BoolPropertyFnWithNamespaceFilter
	RecordCancelRequestCompletionEvents        dynamicconfig.BoolPropertyFn
	VisibilityMaxPageSize                      dynamicconfig.IntPropertyFnWithNamespaceFilter
	MaxIDLengthLimit                           dynamicconfig.IntPropertyFn
	MaxReasonLength                            dynamicconfig.IntPropertyFnWithNamespaceFilter
	RetryPolicy                                func() backoff.RetryPolicy
	EnableOutboundTaskThrottleController       dynamicconfig.BoolPropertyFn
	TaskThrottleControllerSettings             dynamicconfig.TypedPropertyFn[dynamicconfig.TaskThrottleControllerSettings]
}

func configProvider(dc *dynamicconfig.Collection, cfg *config.Persistence) *Config {
	return &Config{
		Enabled:                            Enabled.Get(dc),
		EnableChasm:                        dynamicconfig.EnableChasm.Get(dc),
		EnabledCallbackKinds:               EnabledCallbackKinds.Get(dc),
		EnableChasmNexusWorkflowOperations: EnableChasmWorkflowOperations.Get(dc),
		ChasmNexusWorkflowOperationsRolloutPercent: ChasmWorkflowOperationsRolloutPercent.Get(dc),
		EnablePrincipalPropagation:                 dynamicconfig.EnablePrincipalPropagation.Get(dc),
		EnableNexusEndpointNameFallback:            EnableNexusEndpointNameFallback.Get(dc),
		NumHistoryShards:                           cfg.NumHistoryShards,
		LongPollBuffer:                             LongPollBuffer.Get(dc),
		LongPollTimeout:                            LongPollTimeout.Get(dc),
		StateAccessBuffer:                          StateAccessBuffer.Get(dc),
		MinOutboundRequestTimeout:                  MinOutboundRequestTimeout.Get(dc),
		MaxConcurrentOperationsPerWorkflow:         MaxConcurrentOperationsPerWorkflow.Get(dc),
		MaxServiceNameLength:                       MaxServiceNameLength.Get(dc),
		MaxOperationNameLength:                     MaxOperationNameLength.Get(dc),
		MaxOperationTokenLength:                    MaxOperationTokenLength.Get(dc),
		MaxOperationHeaderSize:                     MaxOperationHeaderSize.Get(dc),
		DisallowedOperationHeaders:                 DisallowedOperationHeaders.Get(dc),
		TrackedHeaderPrefixes:                      TrackedHeaderPrefixes.Get(dc),
		RejectedHeaderPrefixes:                     RejectedHeaderPrefixes.Get(dc),
		EncodeUserHeadersForWorkerTargets:          EncodeUserHeadersForWorkerTargets.Get(dc),
		MaxOperationScheduleToCloseTimeout:         MaxOperationScheduleToCloseTimeout.Get(dc),
		PayloadSizeLimit:                           dynamicconfig.BlobSizeLimitError.Get(dc),
		PayloadSizeLimitWarn:                       dynamicconfig.BlobSizeLimitWarn.Get(dc),
		MaxUserMetadataSummarySize:                 dynamicconfig.MaxUserMetadataSummarySize.Get(dc),
		MaxUserMetadataDetailsSize:                 dynamicconfig.MaxUserMetadataDetailsSize.Get(dc),
		CallbackURLTemplate:                        CallbackURLTemplate.Get(dc),
		UseNewFailureWireFormat:                    UseNewFailureWireFormat.Get(dc),
		VisibilityMaxPageSize:                      dynamicconfig.FrontendVisibilityMaxPageSize.Get(dc),
		MaxIDLengthLimit:                           dynamicconfig.MaxIDLengthLimit.Get(dc),
		MaxReasonLength:                            MaxReasonLength.Get(dc),
		RetryPolicy:                                RetryPolicy.Get(dc),
		EnableOutboundTaskThrottleController:       dynamicconfig.EnableOutboundTaskThrottleController.Get(dc),
		TaskThrottleControllerSettings:             dynamicconfig.TaskThrottleController.Get(dc),
	}
}
