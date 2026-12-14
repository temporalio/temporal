package concurrency

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	flowcontrolspb "go.temporal.io/server/api/flowcontrol/v1"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newTestComponent(limit int32) *Component {
	return &Component{
		ConcurrencyState: &fcpb.ConcurrencyState{
			Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: limit},
		},
	}
}

func TestReserveRecordsOwner(t *testing.T) {
	t.Parallel()
	now := time.Now()
	limiter := newTestComponent(2)
	owner := workflowEventOwner("wf", "run", 5)

	require.True(t, limiter.reserve("slot-1", owner, now, defaultReserveTimeout))
	protorequire.ProtoEqual(t, owner, limiter.Slots[0].GetOwner())

	// a retried Reserve (the client retries Batch on transient errors) keeps the slot and owner
	require.True(t, limiter.reserve("slot-1", owner, now, defaultReserveTimeout))
	require.Len(t, limiter.Slots, 1)
	protorequire.ProtoEqual(t, owner, limiter.Slots[0].GetOwner())

	// commit keeps the owner
	require.True(t, limiter.commit("slot-1"))
	protorequire.ProtoEqual(t, owner, limiter.Slots[0].GetOwner())

	// no owner is fine
	require.True(t, limiter.reserve("slot-2", nil, now, defaultReserveTimeout))
	require.Nil(t, limiter.Slots[1].GetOwner())
}

func TestSlotLifecycle(t *testing.T) {
	t.Parallel()
	now := time.Now()
	limiter := newTestComponent(1)

	require.True(t, limiter.reserve("slot-1", nil, now, defaultReserveTimeout))
	require.True(t, limiter.reserve("slot-1", nil, now, defaultReserveTimeout))
	require.Len(t, limiter.Slots, 1)
	require.False(t, limiter.reserve("slot-2", nil, now, defaultReserveTimeout))
	require.False(t, limiter.commit("slot-2"))

	require.True(t, limiter.commit("slot-1"))
	require.True(t, limiter.commit("slot-1"))
	require.True(t, limiter.reserve("slot-1", nil, now, defaultReserveTimeout))
	require.Nil(t, limiter.Slots[0].Expires)
	limiter.cancelReservation("slot-1")
	limiter.expire(now.Add(time.Hour))
	require.Len(t, limiter.Slots, 1)

	limiter.release("slot-2")
	require.Len(t, limiter.Slots, 1)
	limiter.release("slot-1")
	require.Empty(t, limiter.Slots)
	limiter.release("slot-1")
	require.Empty(t, limiter.Slots)
}

func TestCancelReservationFreesCapacity(t *testing.T) {
	t.Parallel()
	now := time.Now()
	limiter := newTestComponent(1)
	require.True(t, limiter.reserve("slot-1", nil, now, defaultReserveTimeout))

	// Release only affects committed slots.
	limiter.release("slot-1")
	require.False(t, limiter.reserve("slot-2", nil, now, defaultReserveTimeout))
	limiter.cancelReservation("slot-1")
	limiter.cancelReservation("slot-1")
	require.False(t, limiter.commit("slot-1"))
	require.True(t, limiter.reserve("slot-2", nil, now, defaultReserveTimeout))
}

func TestExpiredSlotIDCanBeReplaced(t *testing.T) {
	t.Parallel()
	now := time.Now()
	limiter := newTestComponent(1)

	require.True(t, limiter.reserve("expired-slot", nil, now, defaultReserveTimeout))
	limiter.expire(now.Add(defaultReserveTimeout - 2*time.Second))
	require.False(t, limiter.reserve("new-slot", nil, now, defaultReserveTimeout))
	limiter.expire(now.Add(defaultReserveTimeout + 2*time.Second))
	require.False(t, limiter.commit("expired-slot"))
	require.True(t, limiter.reserve("new-slot", nil, now.Add(defaultReserveTimeout), defaultReserveTimeout))
	require.Len(t, limiter.Slots, 1)
	require.Equal(t, "new-slot", limiter.Slots[0].GetSlotId())
}

func TestPoll_OldGeneration(t *testing.T) {
	t.Parallel()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{}, Generation: 2,
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(time.Now(), 1, 200, 1)

	require.Equal(t, int64(2), generation)
	require.Zero(t, tokens)
	require.True(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestPoll_FutureGeneration(t *testing.T) {
	t.Parallel()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1}, Generation: 2,
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(time.Now(), 3, 200, 1)

	require.Zero(t, generation)
	require.Zero(t, tokens)
	require.False(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestPoll_WakeAllReturnsAvailableCapacity(t *testing.T) {
	t.Parallel()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 3}, Generation: 2, WakeAll: true,
		Slots: []*fcpb.ConcurrencyState_Slot{{SlotId: "committed", Committed: true}},
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(time.Now(), 2, 200, 3)

	require.Equal(t, int64(2), generation)
	require.Equal(t, int32(2), tokens)
	require.True(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestPoll_WakeTokensCappedByRequest(t *testing.T) {
	t.Parallel()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 3}, Generation: 2, WakeAll: true,
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(time.Now(), 2, 200, 1)

	require.Equal(t, int64(2), generation)
	require.Equal(t, int32(1), tokens)
	require.True(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestPoll_WaitsUntilWakeStateAdvances(t *testing.T) {
	t.Parallel()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1}, Generation: 2,
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(time.Now(), 2, 200, 1)

	require.Zero(t, generation)
	require.Zero(t, tokens)
	require.False(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestPoll_ExpiredReservationWakesWithoutTransition(t *testing.T) {
	t.Parallel()
	now := time.Now()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1}, Generation: 2,
		Slots: []*fcpb.ConcurrencyState_Slot{{SlotId: "expired", Expires: timestamppb.New(now.Add(-2 * time.Second))}},
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(now, 2, 200, 1)

	require.Equal(t, int64(2), generation)
	require.Equal(t, int32(1), tokens)
	require.True(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestPoll_UnexpiredReservationKeepsWaiterBlocked(t *testing.T) {
	t.Parallel()
	now := time.Now()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1}, Generation: 2,
		Slots: []*fcpb.ConcurrencyState_Slot{{SlotId: "active", Expires: timestamppb.New(now.Add(time.Minute))}},
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(now, 2, 200, 1)

	require.Zero(t, generation)
	require.Zero(t, tokens)
	require.False(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestPoll_WokenGenerationStaysReadyAfterCapacityConsumed(t *testing.T) {
	t.Parallel()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1}, Generation: 2, WakeAll: true,
		Slots: []*fcpb.ConcurrencyState_Slot{{SlotId: "committed", Committed: true}},
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(time.Now(), 2, 200, 1)

	require.Equal(t, int64(2), generation)
	require.Zero(t, tokens)
	require.True(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestIncrementGenerationResetsWakeState(t *testing.T) {
	t.Parallel()
	c := newTestComponent(1)
	c.Generation = 3
	c.WakeUpTo = 100
	c.WakeStage = 4
	c.WakeAll = true

	c.incrementGeneration()

	require.Equal(t, int64(4), c.Generation)
	require.False(t, c.WakeAll)
	require.Zero(t, c.WakeUpTo)
	require.Zero(t, c.WakeStage)
}

func TestUpdateConfigRequiresNewerVersion(t *testing.T) {
	t.Parallel()
	c := newTestComponent(1)
	c.ConfigVersion = 2

	c.updateConfig(&taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 2}, 2)
	c.updateConfig(nil, 4)
	require.Equal(t, int32(1), c.Config.ConcurrentTasks)
	require.Equal(t, int64(2), c.ConfigVersion)

	c.updateConfig(&taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 3}, 3)
	require.Equal(t, int32(3), c.Config.ConcurrentTasks)
	require.Equal(t, int64(3), c.ConfigVersion)
}

func TestLimitDecreaseRetainsCommittedSlots(t *testing.T) {
	t.Parallel()
	now := time.Now()
	c := newTestComponent(2)
	for _, id := range []string{"first", "second"} {
		require.True(t, c.reserve(id, nil, now, defaultReserveTimeout))
		require.True(t, c.commit(id))
	}

	c.updateConfig(&taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1}, 1)

	require.Len(t, c.Slots, 2)
	require.Zero(t, c.availableSlots())
	require.False(t, c.reserve("third", nil, now, defaultReserveTimeout))
	c.release("first")
	require.Zero(t, c.availableSlots())
	c.release("second")
	require.Equal(t, int32(1), c.availableSlots())
	require.True(t, c.reserve("third", nil, now, defaultReserveTimeout))
}

func TestPoll_SelectedWaiter(t *testing.T) {
	t.Parallel()
	now := time.Now()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 3}, Generation: 2, WakeUpTo: 100,
		Slots: []*fcpb.ConcurrencyState_Slot{{SlotId: "committed", Committed: true}},
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(now, 2, 50, 3)

	require.Equal(t, int64(2), generation)
	require.Equal(t, int32(2), tokens)
	require.True(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestPoll_UnselectedWaiter(t *testing.T) {
	t.Parallel()
	now := time.Now()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1}, Generation: 2, WakeUpTo: 100,
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(now, 2, 200, 1)

	require.Zero(t, generation)
	require.Zero(t, tokens)
	require.False(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func TestPoll_ExpirationDoesNotBypassStagingWithStoredCapacity(t *testing.T) {
	t.Parallel()
	now := time.Now()
	limiter := &Component{ConcurrencyState: &fcpb.ConcurrencyState{
		Config: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 2}, Generation: 2,
		Slots: []*fcpb.ConcurrencyState_Slot{{SlotId: "expired", Expires: timestamppb.New(now.Add(-2 * time.Second))}},
	}}
	before := common.CloneProto(limiter.ConcurrencyState)

	generation, tokens, ready := limiter.poll(now, 2, 200, 2)

	require.Zero(t, generation)
	require.Zero(t, tokens)
	require.False(t, ready)
	protorequire.ProtoEqual(t, before, limiter.ConcurrencyState)
}

func workflowEventOwner(workflowID, runID string, scheduledEventID int64) *flowcontrolspb.SlotOwner {
	return &flowcontrolspb.SlotOwner{Owner: &flowcontrolspb.SlotOwner_WorkflowEvent{
		WorkflowEvent: &flowcontrolspb.SlotOwner_WorkflowEventOwner{WorkflowId: workflowID, RunId: runID, ScheduledEventId: scheduledEventID},
	}}
}
