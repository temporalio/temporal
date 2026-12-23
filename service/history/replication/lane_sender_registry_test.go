package replication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/predicates"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// restoreSenderLaneRegistry restores a registry from a reader state that BuildReaderState saved.
func restoreSenderLaneRegistry(t *testing.T, state *persistencespb.QueueReaderState) *senderLaneRegistry {
	t.Helper()
	lanes, err := persistedLaneScopes(state)
	require.NoError(t, err)
	registry, err := newSenderLaneRegistry(laneDefaultCursor(state), lanes, log.NewNoopLogger())
	require.NoError(t, err)
	return registry
}

// savedLaneScopes returns the lane scopes in a reader state that BuildReaderState saved.
func savedLaneScopes(t *testing.T, state *persistencespb.QueueReaderState) []*persistencespb.QueueSliceScope {
	t.Helper()
	lanes, err := persistedLaneScopes(state)
	require.NoError(t, err)
	return lanes
}

func TestSenderLaneRegistryWithoutLanesSavesTieredScopes(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	state := registry.BuildReaderState(syncReplicationState(100, 120, 200))
	require.Equal(t, buildTieredReaderState(syncReplicationState(100, 120, 200)), state)
	require.Equal(t, int64(120), laneDefaultCursor(state))
	require.Empty(t, savedLaneScopes(t, state))
}

func TestSenderLaneRegistryPersistsLanesAsScopes(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	laneB, created, err := registry.Create("namespace:b", namespaceLaneFilter("b"), 20)
	require.NoError(t, err)
	require.True(t, created)
	laneA, created, err := registry.Create("namespace:a", namespaceLaneFilter("a"), 10)
	require.NoError(t, err)
	require.True(t, created)
	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{
		laneA.id: {InclusiveLowWatermark: 15},
		laneB.id: {InclusiveLowWatermark: 25},
	})

	state := registry.BuildReaderState(syncReplicationState(100, 120, 200))
	require.Equal(t, int64(15), state.Scopes[laneReaderOverallScopeIndex].Range.InclusiveMin.TaskId)
	require.Equal(t, int64(15), state.Scopes[laneReaderHighScopeIndex].Range.InclusiveMin.TaskId)
	// The default lane's own position follows the overall, HIGH and LOW scopes, and then each
	// lane from its resume point, in namespace ID order.
	require.Len(t, state.Scopes, 6)
	require.Equal(t, enumsspb.PREDICATE_TYPE_UNIVERSAL, state.Scopes[laneReaderDefaultLaneScopeIndex].Predicate.PredicateType)
	require.Equal(t, int64(120), laneDefaultCursor(state))
	lanes := savedLaneScopes(t, state)
	require.Equal(t, []string{"a"}, lanes[0].Predicate.GetNamespaceIdPredicateAttributes().NamespaceIds)
	require.Equal(t, int64(15), lanes[0].Range.InclusiveMin.TaskId)
	require.Equal(t, []string{"b"}, lanes[1].Predicate.GetNamespaceIdPredicateAttributes().NamespaceIds)
	require.Equal(t, int64(25), lanes[1].Range.InclusiveMin.TaskId)

	restored := restoreSenderLaneRegistry(t, state)
	require.Equal(t, int64(120), restored.DefaultReservedCursor())
	// A restored lane keeps a provisional key until the policy's lane with its filter claims it.
	_, ok := restored.SnapshotByKey("namespace:a")
	require.False(t, ok)
	require.True(t, restored.ClaimRestored("namespace:a", namespaceLaneFilter("a")))
	restoredA, ok := restored.SnapshotByKey("namespace:a")
	require.True(t, ok)
	require.Equal(t, int64(15), restoredA.cursor)
	require.NotEqual(t, laneA.id, restoredA.id)
	// A claimed lane can't be claimed again, and a filter no restored lane has claims nothing.
	require.False(t, restored.ClaimRestored("namespace:a-again", namespaceLaneFilter("a")))
	require.False(t, restored.ClaimRestored("namespace:c", namespaceLaneFilter("c")))
	_, ok = restored.SnapshotByKey(restoredLaneKeyPrefix + "b")
	require.True(t, ok)
}

func TestSenderLaneRegistryClaimsRestoredLaneByFilter(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	filter := LaneFilter{NamespaceIDs: []namespace.ID{"b", "a"}}
	_, _, err = registry.Create("account:x", filter, 10)
	require.NoError(t, err)

	restored := restoreSenderLaneRegistry(t, registry.BuildReaderState(syncReplicationState(100, 120, 200)))
	// The policy's lane claims the restored lane whatever the order of its namespaces, and the
	// restored filter is in namespace ID order.
	require.True(t, restored.ClaimRestored("account:x", filter))
	lane, ok := restored.SnapshotByKey("account:x")
	require.True(t, ok)
	require.Equal(t, LaneFilter{NamespaceIDs: []namespace.ID{"a", "b"}}, lane.filter)
	// A lane with only some of the namespaces doesn't claim it.
	restored = restoreSenderLaneRegistry(t, registry.BuildReaderState(syncReplicationState(100, 120, 200)))
	require.False(t, restored.ClaimRestored("account:y", namespaceLaneFilter("a")))
	// Neither does an empty key, or a provisional key, even another restored lane's.
	require.False(t, restored.ClaimRestored("", filter))
	require.False(t, restored.ClaimRestored(restoredLaneKeyPrefix+"b", filter))
	_, ok = restored.SnapshotByKey(restoredLaneKeyPrefix + "a")
	require.True(t, ok, "the lane keeps its provisional key")
}

func TestSenderLaneRegistryResumeFloorCarriesAckTime(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	lane, _, err := registry.Create("namespace:a", namespaceLaneFilter("a"), 10)
	require.NoError(t, err)

	// The scope floor binds before any ack: no ack time exists yet.
	floor, floorTime, ok := registry.ResumeFloor()
	require.True(t, ok)
	require.Equal(t, int64(10), floor)
	require.Zero(t, floorTime)

	ackTime := time.Date(2026, 9, 21, 12, 0, 0, 0, time.UTC)
	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{
		lane.id: {InclusiveLowWatermark: 50, InclusiveLowWatermarkTime: timestamppb.New(ackTime)},
	})
	floor, floorTime, ok = registry.ResumeFloor()
	require.True(t, ok)
	require.Equal(t, int64(50), floor)
	require.Equal(t, ackTime, floorTime)
}

func TestSenderLaneRegistryRejectsInvalidPersistence(t *testing.T) {
	_, err := newSenderLaneRegistry(0, []*persistencespb.QueueSliceScope{nil}, log.NewNoopLogger())
	require.Error(t, err)

	// A lane is restored only with a namespace filter.
	universal := queues.NewScope(
		queues.NewRange(tasks.NewImmediateKey(0), tasks.NewImmediateKey(100)),
		predicates.Universal[tasks.Task](),
	)
	_, err = newSenderLaneRegistry(0, []*persistencespb.QueueSliceScope{queues.ToPersistenceScope(universal, nil)}, log.NewNoopLogger())
	require.ErrorContains(t, err, "not a namespace filter")
	invalidRange := queues.ToPersistenceScope(laneScope(namespaceLaneFilter("a"), 100), nil)
	invalidRange.Range.ExclusiveMax = queues.ToPersistenceTaskKey(tasks.NewImmediateKey(50))
	_, err = newSenderLaneRegistry(0, []*persistencespb.QueueSliceScope{invalidRange}, log.NewNoopLogger())
	require.ErrorContains(t, err, "inverted range")
	invalidRange.Range = nil
	_, err = newSenderLaneRegistry(0, []*persistencespb.QueueSliceScope{invalidRange}, log.NewNoopLogger())
	require.ErrorContains(t, err, "missing its range")
	// Lanes are saved without a namespace ID table, so a namespace index can't be resolved.
	indexed := queues.ToPersistenceScope(laneScope(namespaceLaneFilter("a"), 100), nil)
	indexed.Predicate.GetNamespaceIdPredicateAttributes().NamespaceIds = nil
	indexed.Predicate.GetNamespaceIdPredicateAttributes().NamespaceIdIndexes = []uint32{0}
	_, err = newSenderLaneRegistry(0, []*persistencespb.QueueSliceScope{indexed}, log.NewNoopLogger())
	require.ErrorContains(t, err, "unresolvable namespace indexes")
	// Lane filters are disjoint, so two persisted lanes can't own the same namespace.
	_, err = newSenderLaneRegistry(0, []*persistencespb.QueueSliceScope{
		queues.ToPersistenceScope(laneScope(LaneFilter{NamespaceIDs: []namespace.ID{"a", "b"}}, 100), nil),
		queues.ToPersistenceScope(laneScope(namespaceLaneFilter("b"), 100), nil),
	}, log.NewNoopLogger())
	require.ErrorContains(t, err, "both own namespace")
	// Lanes follow the default lane's universal scope.
	notUniversal := buildTieredReaderState(syncReplicationState(100, 100, 100))
	notUniversal.Scopes = append(notUniversal.Scopes, queues.ToPersistenceScope(laneScope(namespaceLaneFilter("a"), 100), nil))
	_, err = persistedLaneScopes(notUniversal)
	require.ErrorContains(t, err, "not universal")
}

func TestSenderLaneRegistryAvoidsActiveLaneIDCollision(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	generated := []string{"duplicate", "duplicate", "unique"}
	registry.generateLaneID = func() string {
		id := generated[0]
		generated = generated[1:]
		return id
	}

	laneA, _, err := registry.Create("namespace:a", namespaceLaneFilter("a"), 10)
	require.NoError(t, err)
	laneB, _, err := registry.Create("namespace:b", namespaceLaneFilter("b"), 10)
	require.NoError(t, err)
	require.Equal(t, "duplicate", laneA.id)
	require.Equal(t, "unique", laneB.id)
}

func TestSenderLaneRegistryPausedLaneDoesNotRetire(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	lane, _, err := registry.Create("namespace:a", namespaceLaneFilter("a"), 10)
	require.NoError(t, err)
	changed := registry.Changed()
	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{lane.id: {
		InclusiveLowWatermark: 100,
		FlowControlCommand:    enumsspb.REPLICATION_FLOW_CONTROL_COMMAND_PAUSE,
	}})
	// A pause wakes the lane's sender.
	<-changed
	require.True(t, registry.Paused("namespace:a"))
	require.False(t, registry.RequestRetirement("namespace:a"))

	// An ack without the lane keeps its pause.
	registry.ObserveAcks(nil)
	require.True(t, registry.Paused("namespace:a"))

	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{lane.id: {
		InclusiveLowWatermark: 100,
		FlowControlCommand:    enumsspb.REPLICATION_FLOW_CONTROL_COMMAND_RESUME,
	}})
	require.False(t, registry.Paused("namespace:a"))
	require.True(t, registry.RequestRetirement("namespace:a"))
}

func TestSenderLaneRegistryRetirementWaitsForAckAndLease(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	lane, _, err := registry.Create("namespace:a", namespaceLaneFilter("a"), 10)
	require.NoError(t, err)

	leased, ok := registry.Acquire(lane.id)
	require.True(t, ok)
	require.Equal(t, lane.id, leased.id)
	_, ok = registry.Acquire(lane.id)
	require.False(t, ok)
	_, defaultAcquired := registry.AcquireDefault(100)
	require.True(t, defaultAcquired)
	require.True(t, registry.RequestRetirement(lane.logicalKey))
	require.Empty(t, registry.ReadyRetirements())
	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{
		lane.id: {InclusiveLowWatermark: 100},
	})
	require.False(t, registry.RequestRetirement(lane.logicalKey))
	registry.Release(lane.id)
	require.False(t, registry.RequestRetirement(lane.logicalKey))
	require.Len(t, registry.ReadyRetirements(), 1)
	_, ok = registry.Acquire(lane.id)
	require.False(t, ok)
	_, defaultAcquired = registry.AcquireDefault(110)
	require.True(t, defaultAcquired)

	registry.ReleaseDefault(100, true)
	registry.ReleaseDefault(110, true)
	require.Equal(t, lane.id, registry.ReadyRetirements()[0].id)
	retired, ok := registry.CompleteRetirement(lane.id)
	require.True(t, ok)
	require.Equal(t, lane.logicalKey, retired.logicalKey)
	_, ok = registry.SnapshotByKey(lane.logicalKey)
	require.False(t, ok)
}

func TestSenderLaneRegistryRetirementWaitsForInFlightLaneAck(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	lane, _, err := registry.Create("namespace:a", namespaceLaneFilter("a"), 10)
	require.NoError(t, err)

	_, acquired := registry.Acquire(lane.id)
	require.True(t, acquired)
	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{
		lane.id: {InclusiveLowWatermark: 100},
	})
	require.True(t, registry.RequestRetirement(lane.logicalKey))
	require.Empty(t, registry.ReadyRetirements())

	registry.AdvanceLaneCursor(lane.id, 200)
	registry.Release(lane.id)
	require.False(t, registry.RequestRetirement(lane.logicalKey))
	require.Empty(t, registry.ReadyRetirements())

	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{
		lane.id: {InclusiveLowWatermark: 200},
	})
	require.False(t, registry.RequestRetirement(lane.logicalKey))
	require.Len(t, registry.ReadyRetirements(), 1)
}

func TestSenderLaneRegistryCreationWaitsForDefaultLease(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)

	_, acquired := registry.AcquireDefault(200)
	require.True(t, acquired)
	lane, created, err := registry.Create("namespace:a", namespaceLaneFilter("a"), 100)
	require.NoError(t, err)
	require.True(t, created)
	_, acquired = registry.Acquire(lane.id)
	require.False(t, acquired)

	_, acquired = registry.AcquireDefault(300)
	require.False(t, acquired)
	registry.ReleaseDefault(200, true)

	lanes := registry.Snapshots()
	require.Len(t, lanes, 1)
	require.Equal(t, lane.id, lanes[0].id)
	require.Equal(t, int64(200), lanes[0].cursor)
}

func TestSenderLaneRegistryRecoversFailedDefaultLeaseBeforeHandoff(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	_, _, err = registry.Create("namespace:a", namespaceLaneFilter("a"), 100)
	require.NoError(t, err)

	_, acquired := registry.AcquireDefault(200)
	require.True(t, acquired)
	lane, created, err := registry.Create("namespace:b", namespaceLaneFilter("b"), 100)
	require.NoError(t, err)
	require.True(t, created)
	registry.ReleaseDefault(200, false)

	_, acquired = registry.Acquire(lane.id)
	require.False(t, acquired)
	laneOwner, acquired := registry.AcquireDefault(300)
	require.True(t, acquired)
	require.NotNil(t, laneOwner)
	require.Equal(t, "namespace:a", laneOwner(&tasks.HistoryReplicationTask{
		WorkflowKey: definition.NewWorkflowKey("a", "workflow-a", "run-a"),
		TaskID:      100,
	}))
	require.Empty(t, laneOwner(&tasks.HistoryReplicationTask{
		WorkflowKey: definition.NewWorkflowKey("b", "workflow-b", "run-b"),
		TaskID:      100,
	}))
	registry.ReleaseDefault(300, false)

	laneOwner, acquired = registry.AcquireDefault(400)
	require.True(t, acquired)
	require.NotNil(t, laneOwner)
	registry.ReleaseDefault(400, true)
	recovered, ok := registry.SnapshotByKey("namespace:b")
	require.True(t, ok)
	require.Equal(t, lane.id, recovered.id)
	require.Equal(t, int64(400), recovered.cursor)
}

func TestSenderLaneRegistryHandoffSurvivesCrashBeforeRetirementPersistence(t *testing.T) {
	const (
		initialCursor = int64(100)
		handoffCursor = int64(200)
		retireCursor  = int64(300)
	)
	namespaceATask := &tasks.HistoryReplicationTask{
		WorkflowKey: definition.NewWorkflowKey("a", "workflow-a", "run-a"),
		TaskID:      handoffCursor,
	}
	namespaceBTask := &tasks.HistoryReplicationTask{
		WorkflowKey: definition.NewWorkflowKey("b", "workflow-b", "run-b"),
		TaskID:      handoffCursor,
	}

	registry, err := newSenderLaneRegistry(initialCursor, nil, log.NewNoopLogger())
	require.NoError(t, err)
	sharedFilter, acquired := registry.AcquireDefault(handoffCursor)
	require.True(t, acquired)
	require.Nil(t, sharedFilter)

	lane, created, err := registry.Create("namespace:a", namespaceLaneFilter("a"), initialCursor)
	require.NoError(t, err)
	require.True(t, created)
	_, acquired = registry.Acquire(lane.id)
	require.False(t, acquired)
	registry.ReleaseDefault(handoffCursor, true)

	lane, ok := registry.SnapshotByKey(lane.logicalKey)
	require.True(t, ok)
	require.Equal(t, handoffCursor, lane.cursor)
	leasedLane, acquired := registry.Acquire(lane.id)
	require.True(t, acquired)
	require.True(t, leasedLane.scope.Contains(namespaceATask))
	require.False(t, leasedLane.scope.Contains(namespaceBTask))
	registry.AdvanceLaneCursor(lane.id, retireCursor)
	registry.Release(lane.id)
	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{
		lane.id: {InclusiveLowWatermark: handoffCursor},
	})
	durableState := registry.BuildReaderState(syncReplicationState(handoffCursor, handoffCursor, handoffCursor))
	require.Equal(t, handoffCursor, laneDefaultCursor(durableState))
	durableLanes := savedLaneScopes(t, durableState)
	require.Len(t, durableLanes, 1)
	require.Equal(t, handoffCursor, durableLanes[0].GetRange().GetInclusiveMin().GetTaskId())

	sharedFilter, acquired = registry.AcquireDefault(retireCursor)
	require.True(t, acquired)
	require.NotNil(t, sharedFilter)
	require.Equal(t, "namespace:a", sharedFilter(namespaceATask))
	require.Empty(t, sharedFilter(namespaceBTask))
	registry.ReleaseDefault(retireCursor, true)
	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{
		lane.id: {InclusiveLowWatermark: retireCursor},
	})
	require.True(t, registry.RequestRetirement(lane.logicalKey))
	require.Equal(t, lane.id, registry.ReadyRetirements()[0].id)
	_, completed := registry.CompleteRetirement(lane.id)
	require.True(t, completed)
	sharedFilter, acquired = registry.AcquireDefault(retireCursor + 1)
	require.True(t, acquired)
	require.Nil(t, sharedFilter)
	registry.ReleaseDefault(retireCursor+1, true)

	// The retirement marker is sent before the lane-free reader state is durable.
	// Restarting from the previous state must restore the lane and safely resend its range.
	restored := restoreSenderLaneRegistry(t, durableState)
	require.True(t, restored.ClaimRestored(lane.logicalKey, lane.filter))
	restoredLane, ok := restored.SnapshotByKey(lane.logicalKey)
	require.True(t, ok)
	require.NotEqual(t, lane.id, restoredLane.id)
	require.Equal(t, handoffCursor, restoredLane.cursor)

	sharedFilter, acquired = restored.AcquireDefault(retireCursor)
	require.True(t, acquired)
	require.NotNil(t, sharedFilter)
	require.Equal(t, "namespace:a", sharedFilter(namespaceATask))
	require.Empty(t, sharedFilter(namespaceBTask))
	leasedLane, acquired = restored.Acquire(restoredLane.id)
	require.True(t, acquired)
	require.Equal(t, handoffCursor, leasedLane.cursor)
	restored.AdvanceLaneCursor(restoredLane.id, retireCursor)
	restored.Release(restoredLane.id)
	restored.ReleaseDefault(retireCursor, true)
	restored.ObserveAcks(map[string]*replicationspb.ReplicationState{
		restoredLane.id: {InclusiveLowWatermark: retireCursor},
	})
	require.True(t, restored.RequestRetirement(restoredLane.logicalKey))
	require.Equal(t, restoredLane.id, restored.ReadyRetirements()[0].id)
	_, completed = restored.CompleteRetirement(restoredLane.id)
	require.True(t, completed)
	sharedFilter, acquired = restored.AcquireDefault(retireCursor + 1)
	require.True(t, acquired)
	require.Nil(t, sharedFilter)
	restored.ReleaseDefault(retireCursor+1, true)
}

func TestSenderLaneRegistryAckNeverRewinds(t *testing.T) {
	registry, err := newSenderLaneRegistry(100, nil, log.NewNoopLogger())
	require.NoError(t, err)
	lane, _, err := registry.Create("namespace:a", namespaceLaneFilter("a"), 10)
	require.NoError(t, err)
	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{lane.id: {InclusiveLowWatermark: 80}})
	registry.ObserveAcks(map[string]*replicationspb.ReplicationState{lane.id: {InclusiveLowWatermark: 40}})
	got, ok := registry.SnapshotByKey(lane.logicalKey)
	require.True(t, ok)
	require.Equal(t, int64(80), got.acked)
}

func syncReplicationState(overall, high, low int64) *replicationspb.SyncReplicationState {
	return &replicationspb.SyncReplicationState{
		InclusiveLowWatermark: overall,
		HighPriorityState: &replicationspb.ReplicationState{
			InclusiveLowWatermark:     high,
			InclusiveLowWatermarkTime: timestamppb.Now(),
		},
		LowPriorityState: &replicationspb.ReplicationState{
			InclusiveLowWatermark:     low,
			InclusiveLowWatermarkTime: timestamppb.Now(),
		},
	}
}
