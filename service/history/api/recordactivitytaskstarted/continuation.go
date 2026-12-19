package recordactivitytaskstarted

import (
	"bytes"
	"context"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/persistence"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow/update"
)

func ContinuationEligible(shard historyi.ShardContext, ms historyi.MutableState, registry update.Registry) bool {
	enabled := shard.GetConfig().EnableActivityCompletionWithStart
	return enabled != nil && enabled(ms.GetNamespaceEntry().Name().String()) &&
		ms.IsWorkflowExecutionRunning() && !ms.IsWorkflowExecutionStatusPaused() &&
		ms.SessionWorkerQueue() == "" &&
		ms.IsStickyTaskQueueSet() && !ms.HasPendingWorkflowTask() && !ms.HasBufferedEvents() &&
		!ms.GetQueryRegistry().HasBufferedQuery() && registry.Len() == 0 &&
		ms.GetDeploymentTransition() == nil && ms.GetAssignedBuildId() == "" &&
		!ms.GetMostRecentWorkerVersionStamp().GetUseVersioning() &&
		ms.GetEffectiveVersioningBehavior() == enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED &&
		ms.GetExecutionInfo().GetTimeSkippingInfo() == nil
}

type ContinuationOffer struct {
	branch []byte
	offer  *workflowservice.ActivityWorkflowContinuation
}

// NewContinuationOffer captures the history position while the caller holds the Workflow lease.
func NewContinuationOffer(
	ms historyi.MutableState,
	ai *persistencespb.ActivityInfo,
) *ContinuationOffer {
	previous, next := ms.GetLastCompletedWorkflowTaskStartedEventId(), ms.GetNextEventID()
	// Do not duplicate an unbounded history segment in a dispatch response.
	if previous <= 0 || next-previous > 128 {
		return nil
	}
	branch, err := ms.GetCurrentBranchToken()
	if err != nil {
		return nil
	}
	offer := &workflowservice.ActivityWorkflowContinuation{
		PreviousWorkflowTaskStartedEventId: previous,
		ExpectedNextEventId:                next,
		HistoryVersion:                     ms.GetCurrentVersion(),
		ActivityStartedEventId:             ai.GetStartedEventId(),
		HistorySizeBytes:                   ms.GetHistorySize(),
	}
	if ai.GetStartedEventId() == common.TransientEventID {
		offer.ActivityStartedEventId = next
		offer.DeferredActivityStart = &historypb.HistoryEvent{
			EventId:   next,
			EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
			EventTime: common.CloneProto(ai.GetStartedTime()),
			Version:   ms.GetCurrentVersion(),
			Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{
				ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{
					ScheduledEventId: ai.GetScheduledEventId(),
					Identity:         ai.GetStartedIdentity(),
					RequestId:        ai.GetRequestId(),
					Attempt:          ai.GetAttempt(),
					LastFailure:      common.CloneProto(ai.GetRetryLastFailure()),
				},
			},
		}
	}
	return &ContinuationOffer{branch: bytes.Clone(branch), offer: offer}
}

// Load fills in the committed history after the caller has released the Workflow lease.
func (p *ContinuationOffer) Load(ctx context.Context, shard historyi.ShardContext) *workflowservice.ActivityWorkflowContinuation {
	if p == nil {
		return nil
	}
	// Do not hold up delivery of an already-started Activity for an optional history read.
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	first := p.offer.GetPreviousWorkflowTaskStartedEventId() + 1
	next := p.offer.GetExpectedNextEventId()
	events, _, page, err := persistence.ReadFullPageEvents(ctx, shard.GetExecutionManager(),
		&persistence.ReadHistoryBranchRequest{
			BranchToken: p.branch,
			MinEventID:  first,
			MaxEventID:  next,
			PageSize:    128,
			ShardID:     shard.GetShardID(),
		})
	if err != nil || len(page) != 0 || int64(len(events)) != next-first {
		return nil
	}
	p.offer.History = &historypb.History{Events: events}
	if p.offer.Size() > 128*1024 {
		return nil
	}
	return p.offer
}
