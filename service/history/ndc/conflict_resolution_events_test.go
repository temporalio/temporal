package ndc

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/wideevents"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

// withTestConflictEvents installs a collector regardless of config, so call-site tests can inspect
// what a commit would emit.
func withTestConflictEvents(ctx context.Context) (context.Context, *conflictEvents) {
	events := &conflictEvents{}
	return context.WithValue(ctx, conflictEventsContextKey{}, events), events
}

func requireConflictEvent(
	t *testing.T,
	payload wideevents.ReplicationLifecyclePayload,
	phase string,
	runID string,
	details map[string]any,
) {
	t.Helper()
	require.Equal(t, wideevents.ReplicationApplied, payload.Phase)
	require.Equal(t, runID, payload.RunID)
	require.Equal(t, wideevents.ConflictResolutionEventType, payload.Details["event_type"])
	require.Equal(t, phase, payload.Details["phase"])
	for key, value := range details {
		require.Equal(t, value, payload.Details[key], key)
	}
}

func newConflictEventsTestShard(
	t *testing.T,
	controller *gomock.Controller,
	enabled bool,
	eventLogger otellog.Logger,
) *historyi.MockShardContext {
	config := tests.NewDynamicConfig()
	config.EmitReplicationLifecycleEvents = dynamicconfig.GetBoolPropertyFn(enabled)
	shardContext := historyi.NewMockShardContext(controller)
	shardContext.EXPECT().GetConfig().Return(config).AnyTimes()
	shardContext.EXPECT().GetShardID().Return(int32(7)).AnyTimes()
	shardContext.EXPECT().GetEventLogger().Return(eventLogger).AnyTimes()
	return shardContext
}

func newSupersedeTestWorkflows(controller *gomock.Controller) (Workflow, Workflow) {
	newWorkflow := func(runID string) Workflow {
		mutableState := historyi.NewMockMutableState(controller)
		mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
			NamespaceId: "namespace-id",
			WorkflowId:  "workflow-id",
		}).AnyTimes()
		mutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{RunId: runID}).AnyTimes()
		mutableState.EXPECT().GetNamespaceEntry().Return(nil).AnyTimes()
		wf := NewMockWorkflow(controller)
		wf.EXPECT().GetMutableState().Return(mutableState).AnyTimes()
		return wf
	}
	return newWorkflow("winner-run-id"), newWorkflow("loser-run-id")
}

func TestConflictEvents_Disabled(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	shardContext := newConflictEventsTestShard(t, controller, false, nil)

	ctx := t.Context()
	eventsCtx, events := withConflictEvents(ctx, shardContext, wideevents.ReplTaskSyncVersionedTransition)
	require.Nil(t, events)
	require.Equal(t, ctx, eventsCtx)
	require.Nil(t, conflictEventsFor(eventsCtx))
	// No state is read without a collector.
	addRunSupersededEvent(eventsCtx, shardContext, nil, nil, wideevents.ConflictResolutionOutcomeZombie)
	events.flush(shardContext, nil)
}

func TestConflictEvents_EmittedOnlyOnCommit(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	capture := &replicationEventCapture{}
	shardContext := newConflictEventsTestShard(t, controller, true, capture)
	winner, loser := newSupersedeTestWorkflows(controller)

	ctx, events := withConflictEvents(t.Context(), shardContext, wideevents.ReplTaskSyncVersionedTransition)
	require.NotNil(t, events)
	nestedCtx, nested := withConflictEvents(ctx, shardContext, "")
	require.Same(t, events, nested, "an installed collector is reused")

	addRunSupersededEvent(nestedCtx, shardContext, winner, loser, wideevents.ConflictResolutionOutcomeZombie)
	events.flush(shardContext, errors.New("commit failed"))
	require.Empty(t, capture.records)
	require.Empty(t, events.payloads, "a failed commit drops the events")

	addRunSupersededEvent(nestedCtx, shardContext, winner, loser, wideevents.ConflictResolutionOutcomeTerminated)
	events.flush(shardContext, nil)
	require.Len(t, capture.records, 1)
	require.Empty(t, events.payloads)

	fields := make(map[string]attribute.Value)
	capture.records[0].WalkAttributes(func(kv attribute.KeyValue) bool {
		fields[string(kv.Key)] = kv.Value
		return true
	})
	require.Equal(t, wideevents.ReplicationLifecycleEventName, capture.records[0].EventName())
	require.Equal(t, wideevents.ReplTaskSyncVersionedTransition, fields["task_type"].AsString())
	require.Equal(t, "loser-run-id", fields["run_id"].AsString())
	require.JSONEq(t, `{
		"event_type": "conflict_resolution",
		"phase": "run_superseded",
		"outcome": "terminated",
		"superseding_run_id": "winner-run-id"
	}`, fields["details"].AsString())
}

func TestConflictEvents_Discard(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	capture := &replicationEventCapture{}
	shardContext := newConflictEventsTestShard(t, controller, true, capture)
	winner, loser := newSupersedeTestWorkflows(controller)

	ctx, events := withConflictEvents(t.Context(), shardContext, wideevents.ReplTaskBackfillHistoryEvents)
	addRunSupersededEvent(ctx, shardContext, winner, loser, wideevents.ConflictResolutionOutcomeZombie)
	conflictEventsFor(ctx).discard()
	events.flush(shardContext, nil)
	require.Empty(t, capture.records, "discarded events are not emitted by a later commit")

	// Without a collector there is nothing to discard.
	conflictEventsFor(t.Context()).discard()
}
