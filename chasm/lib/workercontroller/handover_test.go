package workercontroller

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	scalingalgorithm "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestE2E_CreateFromMigrationStateValidatesSpec(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	specs := groupUpsertSpecs("test-invoke")
	specs["h"] = specs["g"]
	var invalid *serviceerror.InvalidArgument
	require.ErrorAs(t, e.prepareSpecs(testToken, time.Minute, specs), &invalid, "two groups claim the same task type")
}

const testToken = "run-1"

func (e *e2e) prepare(token string, expireIn time.Duration) error {
	return e.prepareSpecs(token, expireIn, groupUpsertSpecs("test-invoke"))
}

func (e *e2e) prepareSpecs(token string, expireIn time.Duration, specs map[string]*workercontrollerpb.ScalingGroupSpec) error {
	_, err := e.handler.CreateFromMigrationState(e.ctx, &workercontrollerpb.CreateFromMigrationStateRequest{
		NamespaceId: testNamespaceID, InstanceId: testInstanceID,
		State: &workercontrollerpb.WorkerControllerInstanceState{
			DeploymentName: "dep", BuildId: "build",
			ScalingGroupSpecs: specs,
		},
		ScalingGroups:   map[string]*workercontrollerpb.ScalingGroupState{"g": NewScalingGroup("g").ScalingGroupState},
		PendingTaskAdds: []*workercontrollerpb.TaskAddEvent{{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}},
		MigrationToken:  token,
		ExpireTime:      timestamppb.New(e.clock.Now().Add(expireIn)),
	})
	return err
}

func (e *e2e) activate(token string, taskAdds int) error {
	return e.activateSeq(token, 0, taskAdds)
}

// activateSeq sends taskAdds queued task-adds numbered from first; 0 leaves them unnumbered.
func (e *e2e) activateSeq(token string, first int64, taskAdds int) error {
	events := make([]*workercontrollerpb.TaskAddEvent, taskAdds)
	for i := range events {
		events[i] = &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}
	}
	_, err := e.handler.ActivateMigration(e.ctx, &workercontrollerpb.ActivateMigrationRequest{
		NamespaceId: testNamespaceID, InstanceId: testInstanceID, MigrationToken: token, PendingTaskAdds: events,
		FirstTaskAddSeq: first,
	})
	return err
}

func (e *e2e) abort(token string) error {
	_, err := e.handler.AbortMigration(e.ctx, &workercontrollerpb.AbortMigrationRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID, MigrationToken: token})
	return err
}

func TestE2E_PreparedTargetIsInertAndInvisible(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	require.NoError(t, e.prepare(testToken, time.Minute))
	require.NoError(t, e.prepare(testToken, time.Minute), "a repeated prepare is a no-op")
	require.Zero(t, fake.taskAddCalls, "nothing replays at prepare")

	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION, w.Status)
	var notFound *serviceerror.NotFound
	_, err := e.describe()
	require.ErrorAs(t, err, &notFound, "the router keeps using the frozen workflow")
	require.ErrorAs(t, e.recordTaskAdd(), &notFound)

	var exists *serviceerror.AlreadyExists
	require.ErrorAs(t, e.prepare("run-2", time.Minute), &exists, "another migration cannot take over")
}

// A pending target whose deadline timer was lost would fail every later prepare; one with a new token replaces it
// once it is past its deadline.
func TestE2E_PrepareReplacesPendingTargetPastDeadline(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	require.NoError(t, e.prepare(testToken, time.Minute))
	var exists *serviceerror.AlreadyExists
	require.ErrorAs(t, e.prepare("run-2", time.Minute), &exists, "within its deadline the target holds")

	// The deadline passes without its timer running.
	e.clock.Update(e.clock.Now().Add(time.Minute + time.Second))
	capture := e.metrics.StartCapture()
	defer e.metrics.StopCapture(capture)
	before, _ := e.live(t)
	require.NoError(t, e.prepare(testToken, time.Minute), "a retried prepare of the same handover")
	after, _ := e.live(t)
	require.Equal(t, before.ActivationDeadline.AsTime(), after.ActivationDeadline.AsTime(), "is a no-op, not a replacement")
	require.NoError(t, e.prepare("run-2", time.Minute))
	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION, w.Status)
	require.Equal(t, "run-2", w.MigrationToken)
	require.ErrorIs(t, e.activate(testToken, 0), ErrMigrationNotPending, "the replaced handover can't activate")
	require.NoError(t, e.activate("run-2", 0))
	recs := capture.Snapshot()[ActivationDeadlineAbortCount.Name()]
	require.Len(t, recs, 1, "counted once, by the replacing prepare")
	require.Equal(t, deadlineTriggerPrepare, recs[0].Tags[deadlineTriggerTagName])
}

func TestE2E_ActivateCommitsAndReplaysOnce(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	require.NoError(t, e.prepare(testToken, time.Minute))
	require.ErrorIs(t, e.activate("run-2", 0), ErrMigrationNotPending, "the token must match")

	require.NoError(t, e.activate(testToken, 2))
	require.Equal(t, 2, fake.taskAddCalls, "queued task-adds replay in the activating transaction")
	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_RUNNING, w.Status)
	require.Equal(t, e.clock.Now(), w.NextPollTime.AsTime(), "polls at once to catch task-adds lost while frozen")

	require.NoError(t, e.activate(testToken, 2), "a retried activation is a no-op")
	require.Equal(t, 2, fake.taskAddCalls)
	require.ErrorIs(t, e.abort(testToken), ErrMigrationNotPending, "an activated target cannot be aborted")
}

func TestE2E_ActivationAppliesEachTaskAddOnce(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	require.NoError(t, e.prepare(testToken, time.Minute))

	require.NoError(t, e.activateSeq(testToken, 1, 2))
	require.Equal(t, 2, fake.taskAddCalls)
	require.NoError(t, e.activateSeq(testToken, 1, 3), "a retry carries the grown queue")
	require.Equal(t, 3, fake.taskAddCalls, "only the new entry applies")
	require.NoError(t, e.activateSeq(testToken, 1, 3))
	require.Equal(t, 3, fake.taskAddCalls, "a repeated retry applies nothing")
	require.NoError(t, e.activateSeq(testToken, 3, 2), "a forward after activation")
	require.Equal(t, 4, fake.taskAddCalls)

	w, _ := e.live(t)
	require.EqualValues(t, 4, w.AppliedTaskAddSeq)
}

func (e *e2e) activateStatus(t *testing.T, token string, status iface.ScalingAlgorithmStatus) error {
	t.Helper()
	payload, err := sdk.PreferProtoDataConverter.ToPayload(status)
	require.NoError(t, err)
	_, err = e.handler.ActivateMigration(e.ctx, &workercontrollerpb.ActivateMigrationRequest{
		NamespaceId: testNamespaceID, InstanceId: testInstanceID, MigrationToken: token,
		AlgorithmStatuses: map[string]*commonpb.Payload{"g": payload},
	})
	return err
}

// The source keeps scaling until it freezes at activation, so activation carries its newer statuses.
func TestE2E_ActivationAppliesStatusesOnce(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	require.NoError(t, e.prepare(testToken, time.Minute))

	require.NoError(t, e.activateStatus(t, testToken, iface.ScalingAlgorithmStatus{"v": "frozen"}))
	_, g := e.live(t)
	status, err := g.algorithmStatus()
	require.NoError(t, err)
	require.Equal(t, iface.ScalingAlgorithmStatus{"v": "frozen"}, status)

	require.NoError(t, e.activateStatus(t, testToken, iface.ScalingAlgorithmStatus{"v": "stale"}))
	_, g = e.live(t)
	status, err = g.algorithmStatus()
	require.NoError(t, err)
	require.Equal(t, iface.ScalingAlgorithmStatus{"v": "frozen"}, status, "a retry would overwrite CHASM's own decisions")
}

// The workflow's forward can land after CHASM started migrating back; its new entries join the queue for the workflow.
func TestE2E_ForwardWhileMigratingBackIsQueued(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	require.NoError(t, e.prepare(testToken, time.Minute))
	require.NoError(t, e.activateSeq(testToken, 1, 1))
	require.NoError(t, e.migrateToWorkflow())

	require.NoError(t, e.activateSeq(testToken, 1, 3))
	require.NoError(t, e.activateSeq(testToken, 1, 3), "a repeated forward queues nothing more")
	require.Equal(t, 1, fake.taskAddCalls, "nothing applies on CHASM while it hands over")
	w, _ := e.live(t)
	require.Len(t, w.MigrationTaskAdds, 1, "rolled up per task queue")
	require.EqualValues(t, 2, w.MigrationTaskAdds[0].GetNoSyncMatchSignalsSinceLast())
	require.EqualValues(t, 3, w.AppliedTaskAddSeq)

	e.runMigrateTask(t)
	require.Len(t, migrationTokenRequest(t, e.history.updates[0]).TaskAdds, 1, "sent to the workflow with the activation")
}

func TestE2E_AbortAndActivationDeadlineCloseThePendingTarget(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	capture := e.metrics.StartCapture()
	defer e.metrics.StopCapture(capture)
	require.NoError(t, e.prepare(testToken, time.Minute))
	require.NoError(t, e.abort(testToken))
	require.Empty(t, capture.Snapshot()[ActivationDeadlineAbortCount.Name()], "an explicit abort isn't a deadline abort")
	require.NoError(t, e.abort(testToken), "a repeated abort is a no-op")
	require.ErrorIs(t, e.activate(testToken, 0), ErrMigrationNotPending)
	require.NoError(t, e.prepare("run-2", time.Minute), "an aborted target does not block the next migration")

	w, _ := e.live(t)
	dropped, err := chasmtest.ExecutePureTask(e.ctx, e.engine, w, &ActivationDeadlineTaskHandler{}, chasm.TaskAttributes{}, &workercontrollerpb.ActivationDeadlineTask{Deadline: w.ActivationDeadline})
	require.NoError(t, err)
	require.False(t, dropped)
	w, _ = e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_MIGRATION_ABORTED, w.Status, "an unactivated target aborts at its deadline")
	require.ErrorIs(t, e.activate("run-2", 0), ErrMigrationNotPending)
	recs := capture.Snapshot()[ActivationDeadlineAbortCount.Name()]
	require.Len(t, recs, 1)
	require.Equal(t, deadlineTriggerTimer, recs[0].Tags[deadlineTriggerTagName])
}

// The first activation commits but its response is lost; the retry must not read as an abort,
// or the source workflow unfreezes and revives a WCI that has moved on.
func TestE2E_RetriedActivationAfterTargetMovesOn(t *testing.T) {
	tests := []struct {
		name   string
		moveOn func(*testing.T, *e2e)
		status workercontrollerpb.WciStatus
		// Task-adds applied on CHASM after the numbered retry; the first activation applied 1.
		applied int
	}{
		{name: "deleted", status: workercontrollerpb.WCI_STATUS_DELETED, moveOn: func(t *testing.T, e *e2e) {
			_, err := e.handler.DeleteWorkerControllerInstance(e.ctx, &workercontrollerpb.DeleteWorkerControllerInstanceRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
			require.NoError(t, err)
		}},
		{name: "implicitly_deleted", status: workercontrollerpb.WCI_STATUS_DELETED, moveOn: func(t *testing.T, e *e2e) {
			_, err := e.update(nil, "g")
			require.NoError(t, err)
		}},
		{name: "migrating_back", status: workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW, moveOn: func(t *testing.T, e *e2e) {
			require.NoError(t, e.migrateToWorkflow())
		}},
		{name: "migrated_back", status: workercontrollerpb.WCI_STATUS_MIGRATED, moveOn: func(t *testing.T, e *e2e) {
			require.NoError(t, e.migrateToWorkflow())
			e.runMigrateTask(t)
		}},
		// An earlier run's timed-out prepare lands after the delete and replaces the deleted execution.
		{name: "deleted_then_late_prepare", status: workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION, moveOn: func(t *testing.T, e *e2e) {
			_, err := e.handler.DeleteWorkerControllerInstance(e.ctx, &workercontrollerpb.DeleteWorkerControllerInstanceRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
			require.NoError(t, err)
			require.NoError(t, e.prepare("run-0", time.Minute))
		}},
		{name: "migration_back_aborted", status: workercontrollerpb.WCI_STATUS_RUNNING, applied: 2, moveOn: func(t *testing.T, e *e2e) {
			require.NoError(t, e.migrateToWorkflow())
			e.history.rejectActivation = &failurepb.Failure{Message: "token mismatch"}
			e.runMigrateTask(t)
		}},
		// The applied mark is carried with the token, so only the new entry applies.
		{name: "deleted_then_recreated", status: workercontrollerpb.WCI_STATUS_RUNNING, applied: 2, moveOn: func(t *testing.T, e *e2e) {
			_, err := e.handler.DeleteWorkerControllerInstance(e.ctx, &workercontrollerpb.DeleteWorkerControllerInstanceRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
			require.NoError(t, err)
			_, err = e.update(groupUpsert("test-invoke"))
			require.NoError(t, err)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newE2E(t, fakeAlgo{})
			require.NoError(t, e.prepare(testToken, time.Minute))
			require.NoError(t, e.activateSeq(testToken, 1, 1))
			tc.moveOn(t, e)
			w, _ := e.live(t)
			require.Equal(t, tc.status, w.Status)

			require.NoError(t, e.activate(testToken, 1))
			require.NoError(t, e.activateSeq(testToken, 1, 2))
			require.Equal(t, max(1, tc.applied), fake.taskAddCalls, "a running instance takes only the new entry; one that moved on takes none")
			require.ErrorIs(t, e.activate("run-2", 0), ErrMigrationNotPending)
		})
	}
}

func (e *e2e) migrateToWorkflow() error {
	_, err := e.handler.MigrateToWorkflow(e.ctx, &workercontrollerpb.MigrateToWorkflowRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
	return err
}

func (e *e2e) runMigrateTask(t *testing.T) {
	t.Helper()
	w, _ := e.live(t)
	dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, w, chasm.SideEffectTaskHandler[*WorkerControllerInstance, *workercontrollerpb.MigrateToWorkflowTask](e.lib.Handover.MigrateToWorkflow), chasm.TaskAttributes{}, &workercontrollerpb.MigrateToWorkflowTask{})
	require.NoError(t, err)
	require.False(t, dropped)
}

// Two CHASM runs freezing at the same transition count must not share a token: it is the workflow start's request
// ID and part of the activation's update ID, so a repeat would match the earlier workflow run.
func TestE2E_MigrateToWorkflowTokenIsUniqueAcrossRuns(t *testing.T) {
	token := func() string {
		e := newE2E(t, fakeAlgo{})
		_, err := e.update(groupUpsert("test-invoke"))
		require.NoError(t, err)
		require.NoError(t, e.migrateToWorkflow())
		require.NoError(t, e.migrateToWorkflow(), "a repeat keeps the token")
		w, _ := e.live(t)
		return w.MigrationToken
	}
	first, second := token(), token()
	require.NotEqual(t, first, second)
}

func TestE2E_NexusComputeRefusesMigrationToWorkflow(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	e.compute.remote = []string{"nexus"}
	upsert := groupUpsert("nexus")
	upsert["g"].Spec.Compute.NexusEndpoint = "ep"
	upsert["g"].Spec.Scaling = &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmNoSync)}
	_, err := e.update(upsert)
	require.NoError(t, err)

	require.ErrorIs(t, e.migrateToWorkflow(), ErrNexusComputeCHASMOnly)
	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_RUNNING, w.Status)
}

func TestE2E_MigrateToWorkflow(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)

	require.NoError(t, e.migrateToWorkflow())
	require.NoError(t, e.migrateToWorkflow(), "repeating while migrating is a no-op")
	desc, err := e.describe()
	require.NoError(t, err)
	require.Equal(t, "MigratingToWorkflow", desc.GetStatus(), "a migrating WCI still describes, with its status")
	e.runMigrateTask(t)

	require.Len(t, e.history.starts, 1)
	start := e.history.starts[0].GetStartRequest()
	require.Equal(t, testInstanceID, start.GetWorkflowId(), "the workflow ID is the CHASM business ID")
	require.Equal(t, iface.WorkerControllerInstanceWorkflowType, start.GetWorkflowType().GetName())
	require.Equal(t, enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL, start.GetWorkflowIdConflictPolicy())

	var args iface.WorkerControllerInstanceWorkflowArgs
	require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(start.GetInput(), &args))
	require.Equal(t, "dep", args.DeploymentName)
	require.Contains(t, args.State.Spec.ScalingGroupSpecs, "g")
	require.Equal(t, e.clock.Now(), args.State.NextPollTime.AsTime(), "the workflow polls at once after activation")

	require.NotNil(t, args.PendingMigration, "the workflow starts pending")
	require.Equal(t, args.PendingMigration.Token, start.GetRequestId(), "the token de-duplicates a retried start")
	require.Len(t, e.history.updates, 1)
	require.Equal(t, iface.UpdateActivateMigration, e.history.updates[0].GetInput().GetName())

	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_MIGRATED, w.Status)
	require.Zero(t, e.scheduled(t, "forwardTaskAdds"), "nothing queued after the activation's read")
	require.ErrorIs(t, e.recordTaskAdd(), ErrClosed, "the router falls back to the workflow")
	_, err = e.describe()
	require.ErrorIs(t, err, ErrClosed)
}

func migrationTokenRequest(t *testing.T, u *updatepb.Request) *iface.MigrationTokenRequest {
	t.Helper()
	var req iface.MigrationTokenRequest
	require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(u.GetInput().GetArgs(), &req))
	return &req
}

func (e *e2e) runForwardTask(t *testing.T) bool {
	t.Helper()
	w, _ := e.live(t)
	dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, w, chasm.SideEffectTaskHandler[*WorkerControllerInstance, *workercontrollerpb.ForwardTaskAddsTask](e.lib.Handover.ForwardTaskAdds), chasm.TaskAttributes{}, &workercontrollerpb.ForwardTaskAddsTask{})
	require.NoError(t, err)
	return dropped
}

// Task-adds reaching CHASM while it migrates are queued, sent with the activation, and the tail after it forwarded.
func TestE2E_MigrateToWorkflowQueuesTaskAdds(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.NoError(t, e.migrateToWorkflow())
	frozen, _ := e.live(t)
	token := frozen.MigrationToken
	require.NoError(t, e.recordTaskAdd(), "queued, not rejected")
	require.NoError(t, e.recordTaskAdd())
	e.history.onUpdate = func() {
		e.history.onUpdate = nil
		require.NoError(t, e.recordTaskAdd(), "arrives while the activation is in flight")
	}

	e.runMigrateTask(t)
	require.Zero(t, fake.taskAddCalls, "the workflow applies them, not CHASM")
	require.Len(t, e.history.updates, 1)
	activate := e.history.updates[0]
	require.Equal(t, iface.UpdateActivateMigration+":"+token+":1", activate.GetMeta().GetUpdateId())
	req := migrationTokenRequest(t, activate)
	require.Len(t, req.TaskAdds, 1, "rolled up per task queue")
	require.Equal(t, 2, req.TaskAdds[0].NoSyncMatchSignalsSinceLast)
	require.EqualValues(t, 1, req.FirstTaskAddSeq)

	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_MIGRATED, w.Status)
	require.ErrorIs(t, e.recordTaskAdd(), ErrClosed, "once closed, task-adds fall through to the workflow")
	require.Equal(t, 1, e.scheduled(t, "forwardTaskAdds"), "the tail queued during activation is forwarded")

	require.False(t, e.runForwardTask(t))
	require.Len(t, e.history.updates, 2)
	forward := migrationTokenRequest(t, e.history.updates[1])
	require.Len(t, forward.TaskAdds, 2, "the whole queue; the workflow skips what it has")
	require.Equal(t, 2, forward.TaskAdds[0].NoSyncMatchSignalsSinceLast, "a sent entry never changes; later adds open a new one")
	require.Zero(t, forward.TaskAdds[1].NoSyncMatchSignalsSinceLast, "a lone task-add stays as sent")
	require.EqualValues(t, 1, forward.FirstTaskAddSeq)
	require.Equal(t, iface.UpdateActivateMigration+":"+token+":2", e.history.updates[1].GetMeta().GetUpdateId())
}

// The activated workflow is gone when the tail is forwarded; the WCI may have moved back to CHASM, so the
// task-adds the activation didn't carry go to the current execution.
func TestE2E_ForwardToGoneWorkflowAppliesOnCurrent(t *testing.T) {
	tests := []struct {
		name     string
		current  func(t *testing.T, e *e2e)
		wantErr  error
		wantAdds int
	}{
		{name: "running", current: func(t *testing.T, e *e2e) {
			require.NoError(t, e.prepare("run-2", time.Minute))
			require.NoError(t, e.activate("run-2", 0))
		}, wantAdds: 2},
		{name: "migrating_to_workflow", current: func(t *testing.T, e *e2e) {
			require.NoError(t, e.prepare("run-2", time.Minute))
			require.NoError(t, e.activate("run-2", 0))
			require.NoError(t, e.migrateToWorkflow())
		}},
		{name: "pending", current: func(t *testing.T, e *e2e) {
			require.NoError(t, e.prepare("run-2", time.Minute))
		}, wantErr: errCurrentPending},
		{name: "none", current: func(*testing.T, *e2e) {}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newE2E(t, fakeAlgo{})
			tc.current(t, e)
			adds := []*iface.SignalTaskAddRequest{{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, {TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}}
			require.ErrorIs(t, e.lib.Handover.ForwardTaskAdds.applyToCurrent(e.ctx, testNamespaceID, testInstanceID, adds), tc.wantErr)
			require.Equal(t, tc.wantAdds, fake.taskAddCalls)
			if tc.name == "migrating_to_workflow" {
				w, _ := e.live(t)
				require.Len(t, w.MigrationTaskAdds, 1, "queued for the workflow, rolled up")
			}
		})
	}
}

func TestE2E_ForwardTailIsWhatActivationDidNotCarry(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.NoError(t, e.migrateToWorkflow())
	require.NoError(t, e.recordTaskAdd())
	e.history.onUpdate = func() {
		e.history.onUpdate = nil
		require.NoError(t, e.recordTaskAdd())
	}
	e.runMigrateTask(t)
	w, _ := e.live(t)
	require.Len(t, w.MigrationTaskAdds, 2)
	require.Len(t, unconfirmedTaskAdds(w), 1)
}

// With the workflow gone and this execution still current, nothing owns the WCI: the tail is dropped.
func TestE2E_ForwardToGoneWorkflowWithNoNewOwner(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.NoError(t, e.migrateToWorkflow())
	e.history.onUpdate = func() {
		e.history.onUpdate = nil
		require.NoError(t, e.recordTaskAdd())
	}
	e.runMigrateTask(t)
	e.history.updateErr = serviceerror.NewNotFound("workflow execution already completed")
	require.False(t, e.runForwardTask(t))
	require.Zero(t, fake.taskAddCalls)
}

func TestE2E_MigrateToWorkflowSendsQueueWithActivation(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.NoError(t, e.migrateToWorkflow())
	require.NoError(t, e.recordTaskAdd())

	e.runMigrateTask(t)
	require.Len(t, migrationTokenRequest(t, e.history.updates[0]).TaskAdds, 1)
	require.Zero(t, e.scheduled(t, "forwardTaskAdds"), "the activation carried the whole queue")
}

func TestE2E_MigrateToWorkflowAbortReplaysQueuedTaskAdds(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.NoError(t, e.migrateToWorkflow())
	require.NoError(t, e.recordTaskAdd())
	require.NoError(t, e.recordTaskAdd())
	e.history.rejectActivation = &failurepb.Failure{Message: "token mismatch"}

	e.runMigrateTask(t)
	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_RUNNING, w.Status)
	require.Equal(t, 1, fake.taskAddCalls, "CHASM processes what it queued, rolled up into one entry")
	require.Empty(t, w.MigrationTaskAdds)
	require.Zero(t, w.MigrationTaskAddsSent)
}

func TestE2E_MigrateToWorkflowAborts(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*fakeHistory)
	}{
		{name: "another_run_owns_the_id", setup: func(h *fakeHistory) {
			h.startErr = serviceerror.NewWorkflowExecutionAlreadyStarted("started", "req", "run")
			h.rejectActivation = &failurepb.Failure{Message: "unknown update"}
		}},
		{name: "activation_rejected", setup: func(h *fakeHistory) { h.rejectActivation = &failurepb.Failure{Message: "token mismatch"} }},
		{name: "workflow_expired", setup: func(h *fakeHistory) { h.updateErr = serviceerror.NewNotFound("workflow execution already completed") }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newE2E(t, fakeAlgo{})
			_, err := e.update(groupUpsert("test-invoke"))
			require.NoError(t, err)
			tc.setup(e.history)

			require.NoError(t, e.migrateToWorkflow())
			e.runMigrateTask(t)

			w, _ := e.live(t)
			require.Equal(t, workercontrollerpb.WCI_STATUS_RUNNING, w.Status, "CHASM keeps the WCI")
			require.Empty(t, w.MigrationToken)
			require.Equal(t, e.clock.Now(), w.NextPollTime.AsTime(), "polls at once to catch task-adds rejected while migrating")
			require.NoError(t, e.recordTaskAdd(), "scaling resumes")
		})
	}
}

// The activate response was lost and the activated run continued as new before the task retried:
// the retried start finds another run, which still accepts the activation.
func TestE2E_MigrateToWorkflowActivatedRunContinuedAsNew(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	e.history.startErr = serviceerror.NewWorkflowExecutionAlreadyStarted("started", "req", "run")

	require.NoError(t, e.migrateToWorkflow())
	e.runMigrateTask(t)

	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_MIGRATED, w.Status, "CHASM must not resume next to the workflow")
	require.Len(t, e.history.updates, 1)
	require.Equal(t, iface.UpdateActivateMigration, e.history.updates[0].GetInput().GetName())
}

func TestE2E_MigrateToWorkflowRetriesAmbiguousActivation(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	e.history.updateErr = serviceerror.NewUnavailable("shard moved")

	require.NoError(t, e.migrateToWorkflow())
	w, _ := e.live(t)
	_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, w, chasm.SideEffectTaskHandler[*WorkerControllerInstance, *workercontrollerpb.MigrateToWorkflowTask](e.lib.Handover.MigrateToWorkflow), chasm.TaskAttributes{}, &workercontrollerpb.MigrateToWorkflowTask{})
	require.Error(t, err, "the task retries")
	w, _ = e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW, w.Status, "still frozen")

	e.history.updateErr = nil
	e.runMigrateTask(t)
	w, _ = e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_MIGRATED, w.Status)
	require.Equal(t, e.history.starts[0].GetStartRequest().GetRequestId(), e.history.starts[1].GetStartRequest().GetRequestId(), "the retried start is a duplicate")
}

func TestE2E_MigrateToWorkflowOnMissing(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	var notFound *serviceerror.NotFound
	require.ErrorAs(t, e.migrateToWorkflow(), &notFound)
}

func init() {
	e2eHandover = func(history *fakeHistory, dc *dynamicconfig.Collection, metricsHandler *metricstest.CaptureHandler, staticConfig *wciconfig.StaticConfig) HandoverTaskHandlers {
		return NewHandoverTaskHandlers(MigrateToWorkflowTaskHandlerOptions{HistoryClient: history, DynamicConfig: dc, MetricsHandler: metricsHandler, StaticConfig: staticConfig})
	}
	e2eMoveHandover = func(e *e2e, at func() string) { e.lib.Handover.MigrateToWorkflow.hostRegion = at }
}

func TestMigrateToWorkflowTakesHostRegionFromDynamicConfig(t *testing.T) {
	require.Equal(t, "aws-us-west-2", NewMigrateToWorkflowTaskHandler(MigrateToWorkflowTaskHandlerOptions{DynamicConfig: regionCollection("aws-us-west-2")}).hostRegion())
}

// A freeze while the decision fetches outside the lock: its write-back must leave the frozen state alone, which the
// handover has already read.
func TestE2E_DeferredDecisionSkipsFrozenInstance(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeDeferredScalingDecision}}
	require.NoError(t, e.recordTaskAdd())
	_, g := e.live(t)
	e.frontend.onDescribe = func() {
		e.frontend.onDescribe = nil
		require.NoError(t, e.migrateToWorkflow())
	}
	require.False(t, e.runDeferred(t, g, g.DeferredDecisionTime))
	require.Nil(t, fake.seen, "the algorithm didn't run")
	w, g := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW, w.Status)
	require.NotNil(t, g.DeferredDecisionTime, "left as the handover read it")
}

// The handover's metrics carry the backend tag only when workercontroller.metrics.tags asks.
func TestE2E_HandoverMetricsBackendTag(t *testing.T) {
	for _, tc := range []struct {
		name     string
		settings dynamicconfig.StaticClient
		want     string
	}{
		{"off by default", nil, ""},
		{"on", dynamicconfig.StaticClient{wciconfig.WorkerControllerMetricTags.Key(): map[string]any{"IncludeBackendTag": true}}, backendCHASM},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newE2EWithConfig(t, fakeAlgo{}, "", tc.settings)
			capture := e.metrics.StartCapture()
			defer e.metrics.StopCapture(capture)
			_, err := e.update(groupUpsert("test-invoke"))
			require.NoError(t, err)
			require.NoError(t, e.migrateToWorkflow())
			e.runMigrateTask(t)

			recs := capture.Snapshot()[MigrateToWorkflowCount.Name()]
			require.NotEmpty(t, recs)
			require.Equal(t, migrationOutcomeSuccess, recs[0].Tags[wcimetrics.MigrationOutcomeTagName])
			require.Equal(t, tc.want, recs[0].Tags[wcimetrics.BackendTagName])
		})
	}
}

func TestE2E_RegionScopedSpecsSurviveHandover(t *testing.T) {
	const east, west = "aws-us-east-1", "aws-us-west-2"
	e := newE2EInRegion(t, fakeAlgo{}, east)
	specs := map[string]*workercontrollerpb.ScalingGroupSpec{}
	for id, u := range regionalUpserts(east, west) {
		specs[id] = u.GetSpec()
	}
	require.NoError(t, e.prepareSpecs(testToken, time.Minute, specs))
	require.NoError(t, e.activate(testToken, 0))
	resp, err := e.describe()
	require.NoError(t, err)
	require.Equal(t, []string{west}, resp.GetScalingGroupSpecs()["west"].GetRegionIds(), "region IDs survive the handover")
}

// Without a host region, region IDs could never match here, so the handover is declined.
func TestE2E_HandoverDeclinesRegionScopedSpecsWithoutHostRegion(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	spec := groupUpsert("test-invoke")["g"].GetSpec()
	spec.RegionIds = []string{"us-east-1"}
	require.ErrorIs(t, e.prepareSpecs(testToken, time.Minute, map[string]*workercontrollerpb.ScalingGroupSpec{"g": spec}), ErrRegionsNotSupportedOnCHASM)
	require.Empty(t, e.compute.calls, "rejected before any provider call")
}

func TestE2E_HandoverDeclinesSharedWorkerSet(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	e.compute.remote = []string{"gcp-cloud-run"}
	var invalid *serviceerror.InvalidArgument
	require.ErrorAs(t, e.prepareSpecs(testToken, time.Minute, sharedWorkerSetSpecs(t)), &invalid)
	require.ErrorContains(t, invalid, "both resize gcp-cloud-run worker set p/r/pool")
}
