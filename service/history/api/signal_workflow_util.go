package api

import (
	"context"
	"slices"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
)

func ValidateSignal(
	ctx context.Context,
	shard historyi.ShardContext,
	mutableState historyi.MutableState,
	signalPayloadSize int,
	signalHeaderSize int,
	operation string,
) error {
	config := shard.GetConfig()
	namespaceEntry := mutableState.GetNamespaceEntry()
	namespaceID := namespaceEntry.ID().String()
	namespaceName := namespaceEntry.Name().String()
	workflowID := mutableState.GetExecutionInfo().WorkflowId
	runID := mutableState.GetExecutionState().RunId

	executionInfo := mutableState.GetExecutionInfo()
	maxAllowedSignals := config.MaximumSignalsPerExecution(namespaceName)
	blobSizeLimitWarn := config.BlobSizeLimitWarn(namespaceName)
	blobSizeLimitError := config.BlobSizeLimitError(namespaceName)

	metricsHandler := interceptor.GetMetricsHandlerFromContext(ctx, shard.GetLogger())
	metrics.HeaderSize.With(metricsHandler.WithTags(metrics.HeaderCallsiteTag(operation))).Record(int64(signalHeaderSize))
	if err := common.CheckEventBlobSizeLimit(
		signalPayloadSize,
		blobSizeLimitWarn,
		blobSizeLimitError,
		namespaceName,
		workflowID,
		runID,
		metricsHandler.WithTags(
			metrics.CommandTypeTag(enumspb.COMMAND_TYPE_UNSPECIFIED.String()),
		),
		shard.GetThrottledLogger(),
		operation,
	); err != nil {
		return err
	}

	if maxAllowedSignals > 0 && int(executionInfo.SignalCount) >= maxAllowedSignals {
		shard.GetLogger().Info("Execution limit reached for maximum signals",
			tag.WorkflowNamespaceID(namespaceID),
			tag.WorkflowID(workflowID),
			tag.WorkflowRunID(runID),
			tag.WorkflowSignalCount(executionInfo.SignalCount),
		)
		return consts.ErrSignalsLimitExceeded
	}

	if mutableState.IsWorkflowCloseAttempted() && mutableState.HasStartedWorkflowTask() {
		shard.GetThrottledLogger().Info("Signal rejected because workflow is closing",
			tag.WorkflowNamespaceID(namespaceID),
			tag.WorkflowID(workflowID),
			tag.WorkflowRunID(runID),
		)
		return consts.ErrWorkflowClosing
	}

	return nil
}

// ValidateSignalBufferPause returns consts.ErrSignalBufferPaused when the namespace pauses new signals for this
// workflow. Callers run it after request ID deduplication. A duplicate of a delivered signal is then acknowledged
// while signals are paused.
func ValidateSignalBufferPause(
	ctx context.Context,
	shard historyi.ShardContext,
	mutableState historyi.MutableState,
	signalName string,
) error {
	namespaceEntry := mutableState.GetNamespaceEntry()
	namespaceName := namespaceEntry.Name().String()
	reason := signalBufferPauseReason(shard.GetConfig(), namespaceName, mutableState, signalName)
	if reason == "" {
		return nil
	}

	metricsHandler := interceptor.GetMetricsHandlerFromContext(ctx, shard.GetLogger())
	metrics.SignalBufferPaused.With(metricsHandler).Record(1,
		metrics.NamespaceTag(namespaceName),
		metrics.ReasonTag(reason),
	)
	shard.GetThrottledLogger().Info("Signal paused because buffered events reached the configured limit",
		tag.WorkflowNamespaceID(namespaceEntry.ID().String()),
		tag.WorkflowID(mutableState.GetExecutionInfo().GetWorkflowId()),
		tag.WorkflowRunID(mutableState.GetExecutionState().GetRunId()),
		tag.Int("buffered-events", mutableState.NumBufferedEvents()),
		tag.Int("buffered-bytes", mutableState.SizeInBytesOfBufferedEvents()),
	)
	return consts.ErrSignalBufferPaused
}

// signalBufferPauseReason returns the threshold that pauses a new signal, or "" when the signal is accepted.
// Events are only buffered while a workflow task is started, so signals are not paused without one.
func signalBufferPauseReason(
	config *configs.Config,
	namespaceName string,
	mutableState historyi.MutableState,
	signalName string,
) metrics.ReasonString {
	if !config.SignalBufferPauseEnabled(namespaceName) || !mutableState.HasStartedWorkflowTask() {
		return ""
	}
	if slices.Contains(config.SignalBufferPauseExemptSignals(namespaceName), signalName) {
		return ""
	}
	if maxEvents := config.SignalBufferPauseMaxEvents(namespaceName); maxEvents > 0 &&
		mutableState.NumBufferedEvents() >= maxEvents {
		return "max_events"
	}
	if maxBytes := config.SignalBufferPauseMaxBytes(namespaceName); maxBytes > 0 &&
		mutableState.SizeInBytesOfBufferedEvents() >= maxBytes {
		return "max_bytes"
	}
	return ""
}
