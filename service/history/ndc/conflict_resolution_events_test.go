package ndc

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/wideevents"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

// withTestConflictEvents installs a collector regardless of config, so call-site tests can inspect
// what a commit would emit.
func withTestConflictEvents(ctx context.Context, shardContext historyi.ShardContext) (context.Context, *conflictEvents) {
	events := &conflictEvents{shardContext: shardContext}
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

// expectArchetype stubs the archetype of mutableState, which every conflict event reads.
func expectArchetype(controller *gomock.Controller, mutableState *historyi.MockMutableState, archetypeID chasm.ArchetypeID) {
	tree := historyi.NewMockChasmTree(controller)
	tree.EXPECT().ArchetypeID().Return(archetypeID).AnyTimes()
	mutableState.EXPECT().ChasmTree().Return(tree).AnyTimes()
}

func newWorkflowChasmRegistry(t *testing.T) *chasm.Registry {
	registry := chasm.NewRegistry(log.NewTestLogger())
	require.NoError(t, registry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry())))
	return registry
}

func newConflictEventsTestShard(
	t *testing.T,
	controller *gomock.Controller,
	enabled bool,
	eventLogger otellog.Logger,
) *historyi.MockShardContext {
	config := tests.NewDynamicConfig()
	config.EmitConflictResolutionEvents = dynamicconfig.GetBoolPropertyFn(enabled)
	shardContext := historyi.NewMockShardContext(controller)
	shardContext.EXPECT().GetConfig().Return(config).AnyTimes()
	shardContext.EXPECT().GetShardID().Return(int32(7)).AnyTimes()
	shardContext.EXPECT().GetEventLogger().Return(eventLogger).AnyTimes()
	shardContext.EXPECT().ChasmRegistry().Return(newWorkflowChasmRegistry(t)).AnyTimes()
	return shardContext
}

func newSupersedeTestWorkflows(controller *gomock.Controller) (winner Workflow, loser Workflow) {
	newWorkflow := func(runID string) Workflow {
		mutableState := historyi.NewMockMutableState(controller)
		mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
			NamespaceId: "namespace-id",
			WorkflowId:  "workflow-id",
		}).AnyTimes()
		mutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{RunId: runID}).AnyTimes()
		mutableState.EXPECT().GetNamespaceEntry().Return(nil).AnyTimes()
		expectArchetype(controller, mutableState, chasm.WorkflowArchetypeID)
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
	addRunSupersededEvent(eventsCtx, nil, nil, wideevents.ConflictResolutionOutcomeZombie)
	events.flush(nil)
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

	addRunSupersededEvent(nestedCtx, winner, loser, wideevents.ConflictResolutionOutcomeZombie)
	events.flush(errors.New("commit failed"))
	require.Empty(t, capture.records)
	require.Empty(t, events.payloads, "a failed commit drops the events")

	addRunSupersededEvent(nestedCtx, winner, loser, wideevents.ConflictResolutionOutcomeTerminated)
	events.flush(nil)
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
	require.JSONEq(t, fmt.Sprintf(`{
		"event_type": "conflict_resolution",
		"phase": "run_superseded",
		"archetype": %q,
		"outcome": "terminated",
		"superseding_run_id": "winner-run-id"
	}`, chasm.WorkflowComponentName), fields["details"].AsString())
}

func TestConflictEvents_Discard(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	capture := &replicationEventCapture{}
	shardContext := newConflictEventsTestShard(t, controller, true, capture)
	winner, loser := newSupersedeTestWorkflows(controller)

	ctx, events := withConflictEvents(t.Context(), shardContext, wideevents.ReplTaskBackfillHistoryEvents)
	addRunSupersededEvent(ctx, winner, loser, wideevents.ConflictResolutionOutcomeZombie)
	conflictEventsFor(ctx).discard()
	events.flush(nil)
	require.Empty(t, capture.records, "discarded events are not emitted by a later commit")

	// Without a collector there is nothing to discard.
	conflictEventsFor(t.Context()).discard()
}

// Non-workflow runs carry their business ID as the workflow ID, so the archetype tells them apart.
// An archetype the registry does not know is left out.
func TestConflictEvents_ArchetypeDetail(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	shardContext := newConflictEventsTestShard(t, controller, true, nil)

	for _, tc := range []struct {
		name        string
		archetypeID chasm.ArchetypeID
		expected    string
	}{
		{name: "workflow", archetypeID: chasm.WorkflowArchetypeID, expected: chasm.WorkflowComponentName},
		{name: "unregistered", archetypeID: chasm.ArchetypeID(12345)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mutableState := historyi.NewMockMutableState(controller)
			mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{}).AnyTimes()
			mutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{}).AnyTimes()
			mutableState.EXPECT().GetNamespaceEntry().Return(nil).AnyTimes()
			expectArchetype(controller, mutableState, tc.archetypeID)

			ctx, events := withTestConflictEvents(t.Context(), shardContext)
			events.add(ctx, mutableState, wideevents.ConflictResolutionPhaseRunSuperseded, map[string]any{})
			require.Len(t, events.payloads, 1)
			archetype, ok := events.payloads[0].Details["archetype"]
			if tc.expected == "" {
				require.False(t, ok)
				return
			}
			require.Equal(t, tc.expected, archetype)
		})
	}
}

func TestConflictEvents_DiscardRun(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	shardContext := newConflictEventsTestShard(t, controller, true, nil)
	winner, loser := newSupersedeTestWorkflows(controller)

	ctx, events := withTestConflictEvents(t.Context(), shardContext)
	addRunSupersededEvent(ctx, winner, loser, wideevents.ConflictResolutionOutcomeZombie)
	addRunSupersededEvent(ctx, loser, winner, wideevents.ConflictResolutionOutcomeZombie)
	events.discardRun("loser-run-id")
	require.Len(t, events.payloads, 1)
	require.Equal(t, "winner-run-id", events.payloads[0].RunID)

	// Without a collector there is nothing to discard.
	conflictEventsFor(t.Context()).discardRun("loser-run-id")
}

// The winning run of a source-side termination is unknown, so the receiver's current run is
// recorded as current_run_id, not as the superseding run.
func TestConflictEvents_TerminatedBySource(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	shardContext := newConflictEventsTestShard(t, controller, true, nil)
	current, terminated := newSupersedeTestWorkflows(controller)

	ctx, events := withTestConflictEvents(t.Context(), shardContext)
	addRunTerminatedBySourceEvent(ctx, current, terminated)
	require.Len(t, events.payloads, 1)
	requireConflictEvent(t, events.payloads[0], wideevents.ConflictResolutionPhaseRunSuperseded, "loser-run-id", map[string]any{
		"current_run_id": "winner-run-id",
		"outcome":        wideevents.ConflictResolutionOutcomeTerminatedBySource,
	})
	require.NotContains(t, events.payloads[0].Details, "superseding_run_id")
}
