package matching

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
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
