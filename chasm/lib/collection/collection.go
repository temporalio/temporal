// Package collection groups items into a single durable CHASM execution.
package collection

import (
	"context"
	"slices"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/collection/gen/collectionpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/retrypolicy"
	"google.golang.org/protobuf/types/known/durationpb"
)

const maxChunkItems = 100

// Collection is the root execution for a group of items processed by a single activity.
type Collection struct {
	chasm.UnimplementedComponent
	*collectionpb.CollectionState

	Activity   chasm.Field[*activity.Activity]
	Visibility chasm.Field[*chasm.Visibility]
}

func (c *Collection) LifecycleState(ctx chasm.Context) chasm.LifecycleState {
	state := c.Activity.Get(ctx).LifecycleState(ctx)
	if state == chasm.LifecycleStateCompleted && c.GetNextIndex() != c.GetEndIndex() {
		return chasm.LifecycleStateFailed
	}
	return state
}

func (c *Collection) ContextMetadata(ctx chasm.Context) map[string]string {
	return c.Activity.Get(ctx).ContextMetadata(ctx)
}

func (c *Collection) Terminate(ctx chasm.MutableContext, req chasm.TerminateComponentRequest) (chasm.TerminateComponentResponse, error) {
	return c.Activity.Get(ctx).Terminate(ctx, req)
}

func (c *Collection) RecordCompleted(ctx chasm.MutableContext, apply func(chasm.MutableContext) error) error {
	if err := apply(ctx); err != nil {
		return err
	}
	if success := c.Activity.Get(ctx).Outcome.Get(ctx).GetSuccessful(); success != nil {
		success.Output = nil
	}
	return nil
}

type StartRequest struct {
	NamespaceID            string
	CollectionID           string
	RequestID              string
	ActivityType           string
	TaskQueue              string
	ScheduleToCloseTimeout time.Duration
	RetryPolicy            *commonpb.RetryPolicy
	StartIndex             int64
	EndIndex               int64
	// Input contains optional Activity arguments that follow the range bounds.
	Input *commonpb.Payloads
}

// Start creates a single-chunk Collection. The worker receives the inclusive
// start index and exclusive end index, followed by any caller-supplied arguments.
func Start(ctx context.Context, req StartRequest) (chasm.StartExecutionResult, error) {
	if req.NamespaceID == "" || req.CollectionID == "" || req.RequestID == "" || req.ActivityType == "" || req.TaskQueue == "" {
		return chasm.StartExecutionResult{}, serviceerror.NewInvalidArgument("namespace ID, collection ID, request ID, activity type, and task queue are required")
	}
	if req.ScheduleToCloseTimeout <= 0 {
		return chasm.StartExecutionResult{}, serviceerror.NewInvalidArgument("schedule-to-close timeout must be positive")
	}
	if req.StartIndex < 0 || req.EndIndex <= req.StartIndex || req.EndIndex-req.StartIndex > maxChunkItems {
		return chasm.StartExecutionResult{}, serviceerror.NewInvalidArgumentf("collection requires a nonnegative range covering 1 to %d indexes", maxChunkItems)
	}
	retryPolicy := common.CloneProto(req.RetryPolicy)
	if err := retrypolicy.Validate(retryPolicy); err != nil {
		return chasm.StartExecutionResult{}, err
	}
	input, err := payloads.Encode(req.StartIndex, req.EndIndex)
	if err != nil {
		return chasm.StartExecutionResult{}, err
	}
	input.Payloads = append(input.Payloads, common.CloneProto(req.Input).GetPayloads()...)
	key := chasm.ExecutionKey{NamespaceID: req.NamespaceID, BusinessID: req.CollectionID}
	return chasm.StartExecution(ctx, key, func(ctx chasm.MutableContext, _ chasm.NoValue) (*Collection, error) {
		a, err := activity.NewStandaloneActivity(ctx, &workflowservice.StartActivityExecutionRequest{
			ActivityType:           &commonpb.ActivityType{Name: req.ActivityType},
			TaskQueue:              &taskqueuepb.TaskQueue{Name: req.TaskQueue},
			ScheduleToCloseTimeout: durationpb.New(req.ScheduleToCloseTimeout),
			StartToCloseTimeout:    durationpb.New(req.ScheduleToCloseTimeout),
			RetryPolicy:            retryPolicy,
			Input:                  input,
		})
		if err != nil {
			return nil, err
		}
		if err := activity.TransitionScheduled.Apply(a, ctx, nil); err != nil {
			return nil, err
		}
		// The Visibility component must be a direct child of the execution root
		// for CHASM to publish the terminal state.
		c := &Collection{
			CollectionState: &collectionpb.CollectionState{
				StartIndex: req.StartIndex,
				EndIndex:   req.EndIndex,
				NextIndex:  req.StartIndex,
			},
			Activity:   chasm.NewComponentField(ctx, a),
			Visibility: a.Visibility,
		}
		a.Visibility = chasm.NewEmptyField[*chasm.Visibility]()
		return c, nil
	}, nil, chasm.WithRequestID(req.RequestID), chasm.WithBusinessIDPolicy(
		chasm.BusinessIDReusePolicyRejectDuplicate, chasm.BusinessIDConflictPolicyFail,
	))
}

type Progress struct {
	Chunk     *collectionpb.CollectionState
	Lifecycle chasm.LifecycleState
	Failure   *failurepb.Failure
}

func ReadProgress(ctx context.Context, key chasm.ExecutionKey) (Progress, error) {
	return chasm.ReadComponent(ctx, chasm.NewComponentRef[*Collection](key),
		func(c *Collection, ctx chasm.Context, _ chasm.NoValue) (Progress, error) {
			outcome := c.Activity.Get(ctx).Outcome.Get(ctx)
			return Progress{
				Chunk:     common.CloneProto(c.CollectionState),
				Lifecycle: c.LifecycleState(ctx),
				Failure:   common.CloneProto(outcome.GetFailed().GetFailure()),
			}, nil
		}, nil,
	)
}

// ReportProgress checkpoints [previous, next) after the worker commits its
// successful outputs to the sink. Failed indexes are sorted and unique.
func ReportProgress(ctx context.Context, key chasm.ExecutionKey, previous, next int64, failedIndexes []int64) error {
	if key.RunID == "" {
		return serviceerror.NewInvalidArgument("collection run ID is required for checkpointing")
	}
	_, _, err := chasm.UpdateComponent(ctx, chasm.NewComponentRef[*Collection](key),
		func(c *Collection, ctx chasm.MutableContext, _ chasm.NoValue) (chasm.NoValue, error) {
			if previous < c.GetStartIndex() || next > c.GetEndIndex() || previous >= next {
				return nil, serviceerror.NewInvalidArgument("checkpoint outside collection range")
			}
			for i, index := range failedIndexes {
				if index < previous || index >= next || (i > 0 && failedIndexes[i-1] >= index) {
					return nil, serviceerror.NewInvalidArgument("failed indexes must be sorted and unique within the checkpoint")
				}
			}
			if next <= c.GetNextIndex() {
				existing := c.GetFailedIndexes()
				first, _ := slices.BinarySearch(existing, previous)
				end, _ := slices.BinarySearch(existing, next)
				if slices.Equal(existing[first:end], failedIndexes) {
					return nil, nil
				}
			}
			if previous != c.GetNextIndex() || c.LifecycleState(ctx).IsClosed() {
				return nil, serviceerror.NewFailedPrecondition("checkpoint does not follow the current collection cursor")
			}
			c.NextIndex = next
			c.FailedIndexes = append(c.FailedIndexes, failedIndexes...)
			return nil, nil
		}, nil,
	)
	return err
}
