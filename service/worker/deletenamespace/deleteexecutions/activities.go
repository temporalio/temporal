package deleteexecutions

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/searchattribute/sadefs"
	workercommon "go.temporal.io/server/service/worker/common"
)

type (
	Activities struct {
		visibilityManager manager.VisibilityManager
		historyClient     historyservice.HistoryServiceClient

		deleteActivityRPS       dynamicconfig.TypedSubscribable[int]
		useChasmDeleteExecution dynamicconfig.BoolPropertyFn

		metricsHandler metrics.Handler
		logger         log.Logger
	}

	LocalActivities struct {
		visibilityManager manager.VisibilityManager
		metricsHandler    metrics.Handler
		logger            log.Logger
	}

	GetNextPageTokenParams struct {
		Namespace     namespace.Name
		NamespaceID   namespace.ID
		PageSize      int
		NextPageToken []byte
	}

	ExecutionsPage struct {
		Executions    []*workflowpb.WorkflowExecutionInfo
		NextPageToken []byte
	}

	DeleteExecutionsActivityParams struct {
		Namespace   namespace.Name
		NamespaceID namespace.ID
		// Deprecated.
		// TODO: remove after 1.27 release.
		RPS           int
		ListPageSize  int
		NextPageToken []byte
		Page          *ExecutionsPage `json:",omitempty"`
	}

	DeleteExecutionsActivityResult struct {
		ErrorCount   int
		SuccessCount int
	}
)

func NewActivities(
	visibilityManager manager.VisibilityManager,
	historyClient historyservice.HistoryServiceClient,
	deleteActivityRPS dynamicconfig.TypedSubscribable[int],
	useChasmDeleteExecution dynamicconfig.BoolPropertyFn,
	metricsHandler metrics.Handler,
	logger log.Logger,
) *Activities {
	return &Activities{
		visibilityManager:       visibilityManager,
		historyClient:           historyClient,
		deleteActivityRPS:       deleteActivityRPS,
		useChasmDeleteExecution: useChasmDeleteExecution,
		metricsHandler:          metricsHandler,
		logger:                  logger,
	}
}

func NewLocalActivities(
	visibilityManager manager.VisibilityManager,
	metricsHandler metrics.Handler,
	logger log.Logger,
) *LocalActivities {
	return &LocalActivities{
		visibilityManager: visibilityManager,
		metricsHandler:    metricsHandler,
		logger:            logger,
	}
}

func (a *LocalActivities) GetNextPageTokenActivity(ctx context.Context, params GetNextPageTokenParams) ([]byte, error) {
	ctx = headers.SetCallerName(ctx, params.Namespace.String())

	req := &manager.ListWorkflowExecutionsRequestV2{
		NamespaceID:   params.NamespaceID,
		Namespace:     params.Namespace,
		PageSize:      params.PageSize,
		NextPageToken: params.NextPageToken,
		Query:         sadefs.QueryWithAnyNamespaceDivision(""),
	}

	resp, err := a.visibilityManager.ListWorkflowExecutions(ctx, req)
	if err != nil {
		a.logger.Error("Unable to list all workflows to get next page token.", tag.WorkflowNamespace(params.Namespace.String()), tag.WorkflowNamespaceID(params.NamespaceID.String()), tag.Error(err))
		return nil, err
	}

	return resp.NextPageToken, nil
}

// GetExecutionsPageActivity returns the executions and cursor from the same read.
// Only deletion metadata is recorded in history; memos and user search attributes
// can be arbitrarily large and are not needed to delete an execution.
func (a *LocalActivities) GetExecutionsPageActivity(ctx context.Context, params GetNextPageTokenParams) (ExecutionsPage, error) {
	ctx = headers.SetCallerName(ctx, params.Namespace.String())
	for {
		resp, err := a.visibilityManager.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
			NamespaceID: params.NamespaceID, Namespace: params.Namespace, PageSize: params.PageSize,
			NextPageToken: params.NextPageToken, Query: sadefs.QueryWithAnyNamespaceDivision(""),
		})
		if err != nil {
			return ExecutionsPage{}, err
		}
		page := ExecutionsPage{NextPageToken: resp.NextPageToken}
		for _, execution := range resp.Executions {
			entry := &workflowpb.WorkflowExecutionInfo{
				Execution: execution.GetExecution(), StartTime: execution.GetStartTime(), CloseTime: execution.GetCloseTime(),
			}
			if division := execution.GetSearchAttributes().GetIndexedFields()[sadefs.TemporalNamespaceDivision]; division != nil {
				entry.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{sadefs.TemporalNamespaceDivision: division}}
			}
			page.Executions = append(page.Executions, entry)
		}
		encoded, err := json.Marshal(page)
		if err != nil {
			return ExecutionsPage{}, err
		}
		if len(encoded) <= 512*1024 {
			return page, nil
		}
		if params.PageSize <= 1 {
			return ExecutionsPage{}, serviceerror.NewInvalidArgument("execution deletion metadata exceeds page size limit")
		}
		params.PageSize = max(1, params.PageSize/2)
	}
}

func (a *Activities) DeleteExecutionsActivity(ctx context.Context, params DeleteExecutionsActivityParams) (DeleteExecutionsActivityResult, error) {
	ctx = headers.SetCallerName(ctx, params.Namespace.String())
	logger := log.With(a.logger,
		tag.WorkflowNamespace(params.Namespace.String()),
		tag.WorkflowNamespaceID(params.NamespaceID.String()))

	progressCh := make(chan DeleteExecutionsActivityResult, 1)
	defer func() { close(progressCh) }()

	var result DeleteExecutionsActivityResult
	if activity.HasHeartbeatDetails(ctx) {
		var previousAttemptResult DeleteExecutionsActivityResult
		if err := activity.GetHeartbeatDetails(ctx, &previousAttemptResult); err != nil {
			// If heartbeat details can't be read, just log the error and continue because they are not important.
			logger.Warn("Unable to get heartbeat details from previous attempt while deleting workflow executions.", tag.Error(err))
		} else {
			// Carry over only success count because executions which gave error before,
			// either will give an error again or will be successfully deleted.
			// Errors shouldn't be double counted.
			result.SuccessCount = previousAttemptResult.SuccessCount
			// Send an initial result to heartbeat go routine.
			progressCh <- result
		}
	}

	go func() {
		heartbeatTicker := time.NewTicker(deleteWorkflowExecutionsActivityOptions.HeartbeatTimeout / 2)
		defer heartbeatTicker.Stop()

		var lastKnownProgress DeleteExecutionsActivityResult
		for {
			select {
			case progress, chOpen := <-progressCh:
				if !chOpen {
					// Stop heartbeating when a channel is closed, i.e., activity is completed.
					return
				}
				lastKnownProgress = progress
			case <-heartbeatTicker.C:
				activity.RecordHeartbeat(ctx, lastKnownProgress)
			}
		}
	}()

	var executions []*workflowpb.WorkflowExecutionInfo
	if params.Page != nil {
		executions = params.Page.Executions
	} else {
		resp, err := a.visibilityManager.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
			NamespaceID: params.NamespaceID, Namespace: params.Namespace, PageSize: params.ListPageSize,
			NextPageToken: params.NextPageToken, Query: sadefs.QueryWithAnyNamespaceDivision(""),
		})
		if err != nil {
			logger.Error("Unable to list all workflow executions.", tag.Error(err))
			return result, err
		}
		executions = resp.Executions
	}
	var err error
	var rateLimiter *quotas.RateLimiterImpl
	deleteRPS, cancelDeleteRPSWatch := a.deleteActivityRPS(func(newRPS int) {
		if rateLimiter != nil {
			rateLimiter.SetRPS(float64(newRPS))
		}
	})
	defer cancelDeleteRPSWatch()
	rateLimiter = quotas.NewRateLimiter(float64(deleteRPS), deleteRPS)

	for _, execution := range executions {
		err = rateLimiter.Wait(ctx)
		if err != nil {
			logger.Error("Workflow executions delete rate limiter error.", tag.Error(err))
			return result, fmt.Errorf("rate limiter error: %w", err)
		}

		archetypeID, err := workercommon.ArchetypeIDFromExecutionInfo(execution)
		if err != nil {
			logger.Error("Failed to extract archetype ID from execution info.", tag.Error(err))
			return result, fmt.Errorf("archetypeID extraction error: %w", err)
		}

		if archetypeID == chasm.WorkflowArchetypeID {
			// TODO: consider using ForceDeleteWorkflowExecution for workflow as well.
			_, err = a.historyClient.DeleteWorkflowExecution(ctx, &historyservice.DeleteWorkflowExecutionRequest{
				NamespaceId:       params.NamespaceID.String(),
				WorkflowExecution: execution.Execution,
			})
		} else if a.useChasmDeleteExecution() {
			_, err = a.historyClient.DeleteExecution(ctx, &historyservice.DeleteExecutionRequest{
				NamespaceId: params.NamespaceID.String(),
				Execution:   execution.Execution,
				ArchetypeId: archetypeID,
				Reason:      "Namespace delete",
			})
		} else {
			_, err = a.historyClient.ForceDeleteWorkflowExecution(ctx, &historyservice.ForceDeleteWorkflowExecutionRequest{
				NamespaceId: params.NamespaceID.String(),
				ArchetypeId: uint32(archetypeID),
				Request: &adminservice.DeleteWorkflowExecutionRequest{
					Execution: execution.Execution,
				},
			})
		}

		switch err.(type) {
		case nil:
			result.SuccessCount++
			metrics.DeleteExecutionsSuccessCount.With(a.metricsHandler.WithTags(metrics.NamespaceTag(params.Namespace.String()))).Record(1)

		case *serviceerror.NotFound:
			metrics.DeleteExecutionsNotFoundCount.With(a.metricsHandler.WithTags(metrics.NamespaceTag(params.Namespace.String()))).Record(1)
			logger.Info("Workflow execution exists in the visibility store but not in the main store.", tag.WorkflowID(execution.Execution.GetWorkflowId()), tag.WorkflowRunID(execution.Execution.GetRunId()))
			// The reasons why workflow execution doesn't exist in the main store, but exists in the visibility store might be:
			// 1. Someone else deleted the workflow execution after the last ListWorkflowExecutions call but before historyClient.DeleteWorkflowExecution call.
			// 2. Database is in inconsistent state: workflow execution was manually deleted from history store, but not from visibility store.
			// To avoid continuously getting this workflow execution from visibility store, it needs to be deleted directly from visibility store.
			s, e := a.deleteWorkflowExecutionFromVisibility(ctx, params.NamespaceID, params.Namespace, execution, logger)
			result.SuccessCount += s
			result.ErrorCount += e

		default:
			result.ErrorCount++
			metrics.DeleteExecutionsFailureCount.With(a.metricsHandler.WithTags(metrics.NamespaceTag(params.Namespace.String()))).Record(1)
			logger.Error("Unable to delete workflow execution.", tag.WorkflowID(execution.Execution.GetWorkflowId()), tag.WorkflowRunID(execution.Execution.GetRunId()), tag.Error(err))
		}
		select {
		case progressCh <- result:
			// Send the current result to heartbeat go routine.
		case <-ctx.Done():
			// Stop deletion on cancellation.
			return result, ctx.Err()
		default:
			// Don't block deletion if a progress channel is full.
		}
	}
	return result, nil
}

func (a *Activities) deleteWorkflowExecutionFromVisibility(
	ctx context.Context,
	nsID namespace.ID,
	nsName namespace.Name,
	execution *workflowpb.WorkflowExecutionInfo,
	logger log.Logger,
) (successCount int, errorCount int) {

	logger = log.With(logger, tag.WorkflowID(execution.Execution.GetWorkflowId()), tag.WorkflowRunID(execution.Execution.GetRunId()))

	logger.Info("Deleting workflow execution from visibility.")
	_, err := a.historyClient.DeleteWorkflowVisibilityRecord(ctx, &historyservice.DeleteWorkflowVisibilityRecordRequest{
		NamespaceId:       nsID.String(),
		Execution:         execution.GetExecution(),
		WorkflowStartTime: execution.StartTime,
		WorkflowCloseTime: execution.CloseTime,
	})
	switch err.(type) {
	case nil:
		// Indicates that main and visibility stores were in inconsistent state.
		metrics.DeleteExecutionsSuccessCount.With(a.metricsHandler.WithTags(metrics.NamespaceTag(nsName.String()))).Record(1)
		logger.Info("Workflow execution deleted from visibility.")
		return 1, 0
	case *serviceerror.NotFound:
		// Indicates that someone else deleted workflow execution.
		logger.Error("Workflow execution is not found in visibility store.")
		return 0, 0
	default:
		metrics.DeleteExecutionsFailureCount.With(a.metricsHandler.WithTags(metrics.NamespaceTag(nsName.String()))).Record(1)
		logger.Error("Unable to delete workflow execution from visibility store.", tag.Error(err))
		return 0, 1
	}
}
