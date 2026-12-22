package tasktoken

import (
	"errors"

	clockspb "go.temporal.io/server/api/clock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func NewWorkflowTaskToken(
	namespaceID string,
	workflowID string,
	runID string,
	scheduledEventID int64,
	startedEventID int64,
	startedTime *timestamppb.Timestamp,
	attempt int32,
	clock *clockspb.VectorClock,
	version int64,
) *tokenspb.Task {
	return &tokenspb.Task{
		NamespaceId:      namespaceID,
		WorkflowId:       workflowID,
		RunId:            runID,
		ScheduledEventId: scheduledEventID,
		StartedEventId:   startedEventID,
		StartedTime:      startedTime,
		Attempt:          attempt,
		Clock:            clock,
		Version:          version,
	}
}

// RebuildCurrentWorkflowTaskToken rebuilds the task token given to the worker for the started workflow task.
// It assumes the workflow key and execution info contain all fields needed to reproduce the issued token,
// including the original started clock. It returns an error if a required field is missing.
// The task version is copied as-is because zero is a valid version.
func RebuildCurrentWorkflowTaskToken(key definition.WorkflowKey, info *persistencespb.WorkflowExecutionInfo) (*tokenspb.Task, error) {
	switch {
	case info.GetWorkflowTaskStartedEventId() == common.EmptyEventID:
		return nil, errors.New("workflow task has not started")
	case info.GetWorkflowTaskStartedClock() == nil:
		return nil, errors.New("workflow task started clock is missing")
	case key.NamespaceID == "" || key.WorkflowID == "" || key.RunID == "":
		return nil, errors.New("workflow task token requires a namespace ID, workflow ID, and run ID")
	case info.GetWorkflowTaskScheduledEventId() == common.EmptyEventID:
		return nil, errors.New("workflow task scheduled event ID is missing")
	case info.GetWorkflowTaskStartedTime() == nil:
		return nil, errors.New("workflow task started time is missing")
	case info.GetWorkflowTaskAttempt() <= 0:
		return nil, errors.New("workflow task attempt is missing")
	}
	return NewWorkflowTaskToken(
		key.NamespaceID,
		key.WorkflowID,
		key.RunID,
		info.GetWorkflowTaskScheduledEventId(),
		info.GetWorkflowTaskStartedEventId(),
		common.CloneProto(info.GetWorkflowTaskStartedTime()),
		info.GetWorkflowTaskAttempt(),
		common.CloneProto(info.GetWorkflowTaskStartedClock()),
		info.GetWorkflowTaskVersion(),
	), nil
}

// NewStandaloneActivityTaskToken builds a task token for a standalone activity.
func NewStandaloneActivityTaskToken(
	namespaceID string,
	activityID string,
	activityType string,
	attempt int32,
	componentRef []byte,
	activityAttemptStamp int32,
) *tokenspb.Task {
	return NewActivityTaskToken(
		namespaceID,
		"", // workflowId — not applicable for standalone activities
		"", // runId — not applicable for standalone activities
		0,  // scheduledEventId
		activityID,
		activityType,
		attempt,
		nil, // clock
		0,   // version
		0,   // startVersion
		componentRef,
		activityAttemptStamp,
	)
}

func NewActivityTaskToken(
	namespaceID string,
	workflowID string,
	runID string,
	scheduledEventID int64,
	activityId string,
	activityType string,
	attempt int32,
	clock *clockspb.VectorClock,
	version int64,
	startVersion int64,
	componentRef []byte,
	activityAttemptStamp int32,
) *tokenspb.Task {
	return &tokenspb.Task{
		NamespaceId:          namespaceID,
		WorkflowId:           workflowID,
		RunId:                runID,
		ScheduledEventId:     scheduledEventID,
		ActivityType:         activityType,
		Attempt:              attempt,
		ActivityId:           activityId,
		Clock:                clock,
		Version:              version,
		StartVersion:         startVersion,
		ComponentRef:         componentRef,
		ActivityAttemptStamp: activityAttemptStamp,
	}
}
