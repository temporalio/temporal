package tests

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	chasmtaskqueuepb "go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
)

func newTaskQueueUserDataChasmEnv(t *testing.T, enabled bool, opts ...testcore.TestOption) *testcore.TestEnv {
	t.Helper()
	options := []testcore.TestOption{
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, enabled),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
	}
	return testcore.NewEnv(t, append(options, opts...)...)
}

func updateTaskQueueUserDataConfig(t *testing.T, env *testcore.TestEnv, taskQueue string, taskType enumspb.TaskQueueType, weight float32) {
	t.Helper()
	_, err := env.FrontendClient().UpdateTaskQueueConfig(testcore.NewContext(t.Context()), &workflowservice.UpdateTaskQueueConfigRequest{
		Namespace: env.Namespace().String(), TaskQueue: taskQueue, TaskQueueType: taskType,
		SetFairnessWeightOverrides: map[string]float32{"priority": weight},
	})
	require.NoError(t, err)
}

func taskQueueUserDataSnapshotRequest(env *testcore.TestEnv, taskQueue string) *chasmtaskqueuepb.GetTaskQueueUserDataRequest {
	return &chasmtaskqueuepb.GetTaskQueueUserDataRequest{NamespaceId: env.NamespaceID().String(), TaskQueue: taskQueue}
}

func readTaskQueueUserDataFromDB(t *testing.T, env *testcore.TestEnv, taskQueue string) *persistencespb.VersionedTaskQueueUserData {
	t.Helper()
	response, err := env.GetTestCluster().TestBase().TaskMgr.GetTaskQueueUserData(testcore.NewContext(t.Context()), &persistence.GetTaskQueueUserDataRequest{
		NamespaceID: env.NamespaceID().String(), TaskQueue: taskQueue,
	})
	require.NoError(t, err)
	return response.UserData
}

// unloadLoadedTaskQueueUserData stops the loaded root workflow partition, which owns the user data, so it
// cannot mirror again.
func unloadLoadedTaskQueueUserData(t *testing.T, env *testcore.TestEnv, taskQueue string) {
	t.Helper()
	response, err := env.GetTestCluster().MatchingClient().ForceUnloadTaskQueuePartition(testcore.NewContext(t.Context()), &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId:        env.NamespaceID().String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{TaskQueue: taskQueue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
	})
	require.NoError(t, err)
	require.True(t, response.GetWasLoaded())
}

func loadTaskQueueUserData(t *testing.T, env *testcore.TestEnv, taskQueue string) {
	t.Helper()
	_, err := env.GetTestCluster().MatchingClient().GetTaskQueueUserData(testcore.NewContext(t.Context()), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId: env.NamespaceID().String(), TaskQueue: taskQueue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
	})
	require.NoError(t, err)
}

func reloadTaskQueueUserData(t *testing.T, env *testcore.TestEnv, taskQueue string) {
	t.Helper()
	unloadLoadedTaskQueueUserData(t, env, taskQueue)
	loadTaskQueueUserData(t, env, taskQueue)
}

func requireTaskQueueUserDataChasmSnapshot(t *testing.T, env *testcore.TestEnv, taskQueue string, expected *chasmtaskqueuepb.GetTaskQueueUserDataResponse) {
	t.Helper()
	// Matching initialization and History shard reacquisition can finish after the triggering RPC.
	await.Require(testcore.NewContext(t.Context()), t, func(t *await.T) {
		snapshot, err := env.GetTestCluster().TaskQueueUserDataClient().GetTaskQueueUserData(t.Context(), taskQueueUserDataSnapshotRequest(env, taskQueue))
		require.NoError(t, err)
		protorequire.ProtoEqual(t, expected, snapshot)
	}, 15*time.Second, 50*time.Millisecond)
}

// awaitTaskQueueUserDataMirror waits until Matching records a pass that mirrors user data to CHASM
// with the given outcome, so a test can check CHASM after the pass rather than before it.
func awaitTaskQueueUserDataMirror(t *testing.T, capture *testcore.NamespaceMetricCapture, outcome string) {
	t.Helper()
	await.RequireTrue(t, func() bool {
		return len(capture.CollectMetric("task_queue_user_data_chasm_mirror_outcomes", func(rec *metricstest.CapturedRecording) bool {
			return rec.Tags["outcome"] == outcome
		})) > 0
	}, 15*time.Second, 50*time.Millisecond)
}

type TaskQueueUserDataChasmSuite struct {
	parallelsuite.Suite[*TaskQueueUserDataChasmSuite]
}

func TestTaskQueueUserDataChasmSuite(t *testing.T) {
	parallelsuite.Run(t, &TaskQueueUserDataChasmSuite{})
}

func (s *TaskQueueUserDataChasmSuite) TestBootstrap() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, false, testcore.WithDedicatedCluster())
	taskQueue := testvars.New(t).TaskQueue().GetName()
	ctx := testcore.NewContext(t.Context())
	client := env.GetTestCluster().TaskQueueUserDataClient()

	for _, weight := range []float32{1, 2, 3} {
		updateTaskQueueUserDataConfig(t, env, taskQueue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, weight)
	}
	db := readTaskQueueUserDataFromDB(t, env, taskQueue)
	require.Equal(t, int64(3), db.Version)
	_, err := client.GetTaskQueueUserData(ctx, taskQueueUserDataSnapshotRequest(env, taskQueue))
	require.ErrorAs(t, err, new(*serviceerror.NotFound))

	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, true)
	reloadTaskQueueUserData(t, env, taskQueue)
	expected := &chasmtaskqueuepb.GetTaskQueueUserDataResponse{Version: 1, PerType: db.Data.PerType, Clock: db.Data.Clock}
	requireTaskQueueUserDataChasmSnapshot(t, env, taskQueue, expected)

	// A new owner rewrites data CHASM already has once, so a previous owner's pending write fails.
	capture := env.StartNamespaceMetricCapture()
	reloadTaskQueueUserData(t, env, taskQueue)
	awaitTaskQueueUserDataMirror(t, capture, "wrote_fence")
	expected.Version = 2
	requireTaskQueueUserDataChasmSnapshot(t, env, taskQueue, expected)
	// A previous owner that read CHASM before the fence now writes older data at the same clock.
	// History rejects it because the version moved.
	stale := common.CloneProto(db.Data)
	stale.PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].Config = nil
	_, err = client.UpsertTaskQueueUserData(ctx, &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
		NamespaceId: env.NamespaceID().String(), TaskQueue: taskQueue, PerType: stale.PerType, Clock: stale.Clock, ExpectedVersion: 1,
	})
	require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
	requireTaskQueueUserDataChasmSnapshot(t, env, taskQueue, expected)
	env.CloseShard(env.NamespaceID().String(), taskQueue)
	requireTaskQueueUserDataChasmSnapshot(t, env, taskQueue, expected)

	emptyTaskQueue := testvars.New(t).WithTaskQueueNumber(2).TaskQueue().GetName()
	_, err = env.GetTestCluster().MatchingClient().GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId: env.NamespaceID().String(), TaskQueue: emptyTaskQueue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
	})
	require.NoError(t, err)
	_, err = client.GetTaskQueueUserData(ctx, taskQueueUserDataSnapshotRequest(env, emptyTaskQueue))
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
}

func (s *TaskQueueUserDataChasmSuite) TestDualWrite() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	taskQueue := testvars.New(t).TaskQueue().GetName()
	for index, update := range []struct {
		taskType enumspb.TaskQueueType
		weight   float32
	}{
		{enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1},
		{enumspb.TASK_QUEUE_TYPE_ACTIVITY, 2},
		{enumspb.TASK_QUEUE_TYPE_WORKFLOW, 3},
	} {
		updateTaskQueueUserDataConfig(t, env, taskQueue, update.taskType, update.weight)
		db := readTaskQueueUserDataFromDB(t, env, taskQueue)
		requireTaskQueueUserDataChasmSnapshot(t, env, taskQueue, &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
			Version: int64(index + 1), PerType: db.Data.PerType, Clock: db.Data.Clock,
		})
	}
}

func (s *TaskQueueUserDataChasmSuite) TestBootstrapClockOrdering() {
	for _, testCase := range []struct {
		name        string
		offset      int64
		wantVersion int64
		wantOutcome string
	}{
		{"DB newer", -1, 2, "wrote_db_newer"}, {"equal clocks", 0, 2, "wrote_fence"}, {"CHASM newer", 1, 1, "chasm_newer"},
	} {
		s.Run(testCase.name, func(s *TaskQueueUserDataChasmSuite) {
			t := s.T()
			env := newTaskQueueUserDataChasmEnv(t, false)
			taskQueue := testvars.New(t).TaskQueue().GetName()
			updateTaskQueueUserDataConfig(t, env, taskQueue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)
			db := readTaskQueueUserDataFromDB(t, env, taskQueue)
			clock := common.CloneProto(db.Data.Clock)
			clock.WallClock += testCase.offset
			client := env.GetTestCluster().TaskQueueUserDataClient()
			_, err := client.UpsertTaskQueueUserData(testcore.NewContext(t.Context()), &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
				NamespaceId: env.NamespaceID().String(), TaskQueue: taskQueue, PerType: db.Data.PerType, Clock: clock,
			})
			require.NoError(t, err)
			// Unload before turning mirroring on, so only the next load can mirror.
			unloadLoadedTaskQueueUserData(t, env, taskQueue)
			capture := env.StartNamespaceMetricCapture()
			env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, true)
			loadTaskQueueUserData(t, env, taskQueue)
			awaitTaskQueueUserDataMirror(t, capture, testCase.wantOutcome)
			if testCase.offset < 0 {
				clock = db.Data.Clock
			}
			requireTaskQueueUserDataChasmSnapshot(t, env, taskQueue, &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
				Version: testCase.wantVersion, PerType: db.Data.PerType, Clock: clock,
			})
		})
	}
}

// Replication merges deployment data from an older-clock event into the current user data and keeps
// the current clock. A change made that way while mirroring is off must still reach CHASM when the
// queue next loads.
func (s *TaskQueueUserDataChasmSuite) TestBootstrapSameClockChange() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	taskQueue := testvars.New(t).TaskQueue().GetName()
	ctx := testcore.NewContext(t.Context())

	updateTaskQueueUserDataConfig(t, env, taskQueue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)
	db := readTaskQueueUserDataFromDB(t, env, taskQueue)
	mirrored := &chasmtaskqueuepb.GetTaskQueueUserDataResponse{Version: 1, PerType: db.Data.PerType, Clock: db.Data.Clock}
	requireTaskQueueUserDataChasmSnapshot(t, env, taskQueue, mirrored)

	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, false)
	olderClock := common.CloneProto(db.Data.Clock)
	olderClock.WallClock--
	activityVersions := map[string]*deploymentspb.WorkerDeploymentVersionData{
		"build-1": {RevisionNumber: 1, Status: enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE},
	}
	_, err := env.GetTestCluster().MatchingClient().ApplyTaskQueueUserDataReplicationEvent(ctx, &matchingservice.ApplyTaskQueueUserDataReplicationEventRequest{
		NamespaceId: env.NamespaceID().String(), TaskQueue: taskQueue,
		UserData: &persistencespb.TaskQueueUserData{
			Clock: olderClock,
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {DeploymentData: &persistencespb.DeploymentData{
					DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{"deployment": {Versions: activityVersions}},
				}},
			},
		},
	})
	require.NoError(t, err)
	updated := readTaskQueueUserDataFromDB(t, env, taskQueue)
	require.Equal(t, db.Version+1, updated.Version)
	protorequire.ProtoEqual(t, activityVersions["build-1"],
		updated.Data.PerType[int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY)].GetDeploymentData().GetDeploymentsData()["deployment"].GetVersions()["build-1"])
	protorequire.ProtoEqual(t, db.Data.Clock, updated.Data.Clock)
	snapshot, err := env.GetTestCluster().TaskQueueUserDataClient().GetTaskQueueUserData(ctx, taskQueueUserDataSnapshotRequest(env, taskQueue))
	require.NoError(t, err)
	protorequire.ProtoEqual(t, mirrored, snapshot)

	// Unload before turning mirroring back on, so only the next load can mirror the change.
	unloadLoadedTaskQueueUserData(t, env, taskQueue)
	capture := env.StartNamespaceMetricCapture()
	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, true)
	loadTaskQueueUserData(t, env, taskQueue)
	awaitTaskQueueUserDataMirror(t, capture, "wrote_same_clock")
	requireTaskQueueUserDataChasmSnapshot(t, env, taskQueue, &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
		Version: 2, PerType: updated.Data.PerType, Clock: updated.Data.Clock,
	})
}
