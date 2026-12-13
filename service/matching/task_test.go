package matching

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	flowcontrolspb "go.temporal.io/server/api/flowcontrol/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/matching/fc"
	"go.temporal.io/server/service/matching/simplelimiter"
)

func TestTaskFinishResult(t *testing.T) {
	t.Parallel()

	// success
	task, tokenAvailable := newTaskWithRateLimitToken(t)
	task.finish(nil)
	got, ok := task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{}, got)
	require.False(t, tokenAvailable())

	// start error
	task, tokenAvailable = newTaskWithRateLimitToken(t)
	startErr := errors.New("start failed")
	task.finish(startErr)
	got, ok = task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{startErr: startErr}, got)
	require.True(t, tokenAvailable())

	// drop
	task, tokenAvailable = newTaskWithRateLimitToken(t)
	task.finish(dropReasonInvalid)
	got, ok = task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{dropReason: dropReasonInvalid}, got)
	require.True(t, tokenAvailable())

	// forward success
	task, tokenAvailable = newTaskWithRateLimitToken(t)
	task.finishForward("response", nil)
	got, ok = task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{forwarded: true, forwardRes: "response"}, got)
	require.False(t, tokenAvailable())
	task.fcTx.Rollback(t.Context())
	require.False(t, tokenAvailable())

	// forward error
	task, tokenAvailable = newTaskWithRateLimitToken(t)
	forwardErr := errors.New("forward failed")
	task.finishForward(nil, forwardErr)
	got, ok = task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{forwarded: true, forwardErr: forwardErr}, got)
	require.True(t, tokenAvailable())
}

func newTaskWithRateLimitToken(t *testing.T) (*internalTask, func() bool) {
	t.Helper()
	readiness := fc.NewReadiness(clock.NewEventTimeSource().Update(time.Now()), nil, fc.NewReadinessConfig(dynamicconfig.NewNoopCollection()))
	t.Cleanup(readiness.Stop)
	task := &internalTask{
		responseC: make(chan taskResponse, 1),
		limiters: []fc.Limiter{{
			Type:   enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT,
			Key:    "limiter",
			Config: &simplelimiter.Params{Interval: time.Second},
		}},
	}
	task.fcTx = readiness.NewTx("namespace", task, nil)
	require.NoError(t, task.fcTx.Check())
	return task, func() bool {
		tx := readiness.NewTx("namespace", task, nil)
		defer tx.Rollback(context.Background())
		return tx.Check() == nil
	}
}

func TestTaskFinishForwardQueryErrorRetainsToken(t *testing.T) {
	t.Parallel()
	task, tokenAvailable := newTaskWithRateLimitToken(t)
	task.query = &queryTaskInfo{}

	task.finishForward(nil, errors.New("query failed"))

	require.False(t, tokenAvailable())
}

func TestTaskFinishForwardNexusErrorRetainsToken(t *testing.T) {
	t.Parallel()
	task, tokenAvailable := newTaskWithRateLimitToken(t)
	task.nexus = &nexusTaskInfo{}

	task.finishForward(nil, errors.New("nexus failed"))

	require.False(t, tokenAvailable())
}

func TestTaskSlotOwner(t *testing.T) {
	t.Parallel()

	// activity and workflow tasks of a workflow are owned by their scheduled event
	task := newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
		Data: &persistencespb.TaskInfo{WorkflowId: "wf", RunId: "run", ScheduledEventId: 7},
	}, nil)
	for _, qt := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_ACTIVITY, enumspb.TASK_QUEUE_TYPE_WORKFLOW} {
		task.queueType = qt
		protorequire.ProtoEqual(t, &flowcontrolspb.SlotOwner{Owner: &flowcontrolspb.SlotOwner_WorkflowEvent{
			WorkflowEvent: &flowcontrolspb.WorkflowEventOwner{WorkflowId: "wf", RunId: "run", ScheduledEventId: 7},
		}}, task.SlotOwner())
	}

	// on other queue types, or when the type isn't known, there's no owner
	for _, qt := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_UNSPECIFIED, enumspb.TASK_QUEUE_TYPE_NEXUS} {
		task.queueType = qt
		require.Nil(t, task.SlotOwner())
	}

	// a task with a CHASM component ref is owned by that component; the namespace is dropped
	ref := &persistencespb.ChasmComponentRef{
		NamespaceId: "ns", BusinessId: "activity-id", RunId: "activity-run", ArchetypeId: 5,
		ExecutionVersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 3},
	}
	refBytes, err := ref.Marshal()
	require.NoError(t, err)
	task = newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
		Data: &persistencespb.TaskInfo{ComponentRef: refBytes},
	}, nil)
	ref.NamespaceId = ""
	protorequire.ProtoEqual(t, &flowcontrolspb.SlotOwner{
		Owner: &flowcontrolspb.SlotOwner_Component{Component: ref},
	}, task.SlotOwner())

	// a malformed ref gives no owner rather than a wrong one
	task.event.Data.ComponentRef = []byte{0xff}
	require.Nil(t, task.SlotOwner())

	// tasks without a persisted task info (e.g. queries) have no owner
	require.Nil(t, (&internalTask{}).SlotOwner())
}

// SlotOwner stores a task's ChasmComponentRef in every slot of the limiter's state, which is
// rewritten on every change. If this fails, a field was added to the ref: decide whether slots
// need it (if not, clear it in SlotOwner like namespace_id), then update this list.
func TestSlotOwnerComponentRefFields(t *testing.T) {
	t.Parallel()

	fields := (&persistencespb.ChasmComponentRef{}).ProtoReflect().Descriptor().Fields()
	var names []string
	for i := range fields.Len() {
		names = append(names, string(fields.Get(i).Name()))
	}
	require.ElementsMatch(t, []string{
		"namespace_id",
		"business_id",
		"run_id",
		"archetype_id",
		"execution_versioned_transition",
		"component_path",
		"component_initial_versioned_transition",
	}, names)
}
