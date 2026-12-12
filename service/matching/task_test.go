package matching

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common/testing/protorequire"
)

func TestTaskFinishResult(t *testing.T) {
	t.Parallel()

	// success
	task := &internalTask{responseC: make(chan taskResponse, 1)}
	task.finish(nil)
	got, ok := task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{}, got)

	// start error
	task = &internalTask{responseC: make(chan taskResponse, 1)}
	startErr := errors.New("start failed")
	task.finish(startErr)
	got, ok = task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{startErr: startErr}, got)

	// drop
	task = &internalTask{responseC: make(chan taskResponse, 1)}
	task.finish(dropReasonInvalid)
	got, ok = task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{dropReason: dropReasonInvalid}, got)

	// forward success
	refunded := false
	task = &internalTask{
		responseC:    make(chan taskResponse, 1),
		recycleToken: func(*internalTask) { refunded = true },
	}
	task.finishForward("response", nil)
	got, ok = task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{forwarded: true, forwardRes: "response"}, got)
	require.False(t, refunded)
	require.Nil(t, task.recycleToken)

	// forward error
	task = &internalTask{responseC: make(chan taskResponse, 1)}
	forwardErr := errors.New("forward failed")
	task.finishForward(nil, forwardErr)
	got, ok = task.getResponse()
	require.True(t, ok)
	require.Equal(t, taskResponse{forwarded: true, forwardErr: forwardErr}, got)
}

func TestTaskSlotOwner(t *testing.T) {
	t.Parallel()

	// a workflow task on an activity queue is a workflow activity
	task := newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
		Data: &persistencespb.TaskInfo{WorkflowId: "wf", RunId: "run", ScheduledEventId: 7},
	}, nil)
	task.queueType = enumspb.TASK_QUEUE_TYPE_ACTIVITY
	protorequire.ProtoEqual(t, &taskqueuespb.SlotOwner{
		BusinessId:       "wf",
		RunId:            "run",
		ScheduledEventId: 7,
		Kind:             enumsspb.SLOT_OWNER_KIND_WORKFLOW_ACTIVITY,
	}, task.SlotOwner())

	// on any other queue type, or when the type isn't known, the kind is unspecified
	for _, qt := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_UNSPECIFIED, enumspb.TASK_QUEUE_TYPE_WORKFLOW} {
		task.queueType = qt
		protorequire.ProtoEqual(t, &taskqueuespb.SlotOwner{
			BusinessId:       "wf",
			RunId:            "run",
			ScheduledEventId: 7,
		}, task.SlotOwner())
	}

	// a standalone activity's identity comes from its CHASM component ref
	ref, err := (&persistencespb.ChasmComponentRef{
		NamespaceId: "ns", BusinessId: "activity-id", RunId: "activity-run", ComponentPath: []string{"a"},
	}).Marshal()
	require.NoError(t, err)
	task = newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
		Data: &persistencespb.TaskInfo{ComponentRef: ref},
	}, nil)
	protorequire.ProtoEqual(t, &taskqueuespb.SlotOwner{
		BusinessId: "activity-id",
		RunId:      "activity-run",
		Kind:       enumsspb.SLOT_OWNER_KIND_STANDALONE_ACTIVITY,
	}, task.SlotOwner())

	// a malformed ref gives no owner rather than a wrong one
	task = newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
		Data: &persistencespb.TaskInfo{ComponentRef: []byte{0xff}},
	}, nil)
	require.Nil(t, task.SlotOwner())

	// tasks without a persisted task info (e.g. queries) have no owner
	require.Nil(t, (&internalTask{}).SlotOwner())
}
