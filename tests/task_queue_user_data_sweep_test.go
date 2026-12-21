package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	chasmtaskqueuepb "go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/server/tools/tdbg"
	"go.temporal.io/server/tools/tdbg/tdbgtest"
)

type TaskQueueUserDataSweepSuite struct {
	parallelsuite.Suite[*TaskQueueUserDataSweepSuite]
}

func TestTaskQueueUserDataSweepSuite(t *testing.T) {
	parallelsuite.Run(t, &TaskQueueUserDataSweepSuite{})
}

type taskQueueUserDataSweepReport struct {
	Namespace  string
	Populate   bool
	RPS        int
	Scanned    int
	Skipped    int
	Loaded     int
	Verified   int
	Failed     int
	Mismatched int
	Complete   bool
	Failure    *struct {
		TaskQueue  string
		Error      string
		Comparison struct {
			State           string
			DifferingFields []string
			NamespaceID     string
			ChasmArchetype  string
			ChasmBusinessID string
			Chasm           json.RawMessage
		}
	}
}

func runTaskQueueCommand(t *testing.T, env *testcore.TestEnv, args ...string) ([]byte, error) {
	t.Helper()
	var out bytes.Buffer
	err := tdbgtest.NewCliApp(func(params *tdbg.Params) {
		params.ClientFactory = tdbg.NewClientFactory(tdbg.WithFrontendAddress(env.FrontendGRPCAddress()))
		params.Writer = &out
		params.ErrWriter = &out
	}).RunContext(testcore.NewContext(t.Context()), append([]string{"tdbg", "taskqueue"}, args...))
	return out.Bytes(), err
}

func runTaskQueueUserDataSweep(t *testing.T, env *testcore.TestEnv, pageSize int, flags ...string) (*taskQueueUserDataSweepReport, error) {
	t.Helper()
	args := []string{"sweep-user-data", "--" + tdbg.FlagNamespace, env.Namespace().String(), "--" + tdbg.FlagPageSize, fmt.Sprint(pageSize)}
	out, err := runTaskQueueCommand(t, env, append(args, flags...)...)
	report := &taskQueueUserDataSweepReport{}
	require.NoError(t, json.Unmarshal(out, report), string(out))
	return report, err
}

func (s *TaskQueueUserDataSweepSuite) TestReportsInventoryFailure() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	out, err := runTaskQueueCommand(t, env, "sweep-user-data", "--"+tdbg.FlagNamespace, env.Namespace().String()+"-absent")
	require.Error(t, err)
	var report taskQueueUserDataSweepReport
	require.NoError(t, json.Unmarshal(out, &report))
	require.False(t, report.Complete)
	require.Equal(t, 1, report.Failed)
	require.NotNil(t, report.Failure)
	require.Contains(t, report.Failure.Error, "unable to list")
}

func (s *TaskQueueUserDataSweepSuite) TestPopulatesColdFamilies() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, false)
	tv := testvars.New(t)

	const families = 5
	taskQueues := make([]string, families)
	for i := range taskQueues {
		taskQueues[i] = tv.WithTaskQueueNumber(i).TaskQueue().GetName()
		updateTaskQueueUserDataConfig(t, env, taskQueues[i], enumspb.TASK_QUEUE_TYPE_WORKFLOW, float32(i+1))
		updateTaskQueueUserDataConfig(t, env, taskQueues[i], enumspb.TASK_QUEUE_TYPE_ACTIVITY, float32(i+2))
	}
	// Empty containers alone do not require a CHASM child.
	emptyTaskQueue := tv.WithTaskQueueNumber(families).TaskQueue().GetName()
	persistLegacyUserData(t, env, emptyTaskQueue, &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: {Config: &taskqueuepb.TaskQueueConfig{}}, 2: {DeploymentData: &persistencespb.DeploymentData{}}}},
	})

	client := env.GetTestCluster().TaskQueueUserDataClient()
	for _, taskQueue := range append(taskQueues, emptyTaskQueue) {
		_, err := client.GetTaskQueueUserData(testcore.NewContext(t.Context()), taskQueueUserDataSnapshotRequest(env, taskQueue))
		require.ErrorAs(t, err, new(*serviceerror.NotFound))
		unloadTaskQueueUserData(t, env, taskQueue)
	}
	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, true)

	// Even with the write gate on, verification must leave the cold family missing.
	report, err := runTaskQueueUserDataSweep(t, env, 2)
	require.Error(t, err)
	require.Zero(t, report.Loaded)
	require.NotNil(t, report.Failure)
	require.Equal(t, "TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISSING", report.Failure.Comparison.State)
	_, err = client.GetTaskQueueUserData(testcore.NewContext(t.Context()), taskQueueUserDataSnapshotRequest(env, report.Failure.TaskQueue))
	require.ErrorAs(t, err, new(*serviceerror.NotFound))

	want := &taskQueueUserDataSweepReport{
		Populate: true, RPS: 10,
		Namespace: env.Namespace().String(),
		Scanned:   families + 1, Skipped: 1, Loaded: families, Verified: families, Complete: true,
	}
	report, err = runTaskQueueUserDataSweep(t, env, 2, "--populate")
	require.NoError(t, err)
	require.Equal(t, want, report)

	for _, taskQueue := range taskQueues {
		db := readTaskQueueUserDataFromDB(t, env, taskQueue)
		snapshot := readTaskQueueUserDataFromChasm(t, env, taskQueue)
		require.Equal(t, int64(1), snapshot.Version)
		protorequire.ProtoEqual(t, db.Data.Clock, snapshot.Clock)
		require.Len(t, snapshot.PerType, 2)
		for taskQueueType, data := range db.Data.PerType {
			protorequire.ProtoEqual(t, data, snapshot.PerType[taskQueueType])
		}
	}
	_, err = client.GetTaskQueueUserData(testcore.NewContext(t.Context()), taskQueueUserDataSnapshotRequest(env, emptyTaskQueue))
	require.ErrorAs(t, err, new(*serviceerror.NotFound))

	// A full rerun checks Matching again without rewriting existing CHASM data.
	report, err = runTaskQueueUserDataSweep(t, env, 100, "--populate")
	require.NoError(t, err)
	require.Equal(t, want, report)
	for _, taskQueue := range taskQueues {
		require.Equal(t, int64(1), readTaskQueueUserDataFromChasm(t, env, taskQueue).Version)
	}
}

func (s *TaskQueueUserDataSweepSuite) TestStopsAtMissingUserData() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, false)
	tv := testvars.New(t)

	taskQueues := []string{tv.WithTaskQueueNumber(0).TaskQueue().GetName(), tv.WithTaskQueueNumber(1).TaskQueue().GetName()}
	for _, taskQueue := range taskQueues {
		updateTaskQueueUserDataConfig(t, env, taskQueue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)
	}
	// The partitions stay loaded, so enabling the write gate does not populate CHASM.
	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, true)

	report, err := runTaskQueueUserDataSweep(t, env, 100, "--populate")
	require.Error(t, err)
	require.Equal(t, 1, report.Scanned)
	require.Equal(t, 1, report.Loaded)
	require.Equal(t, 1, report.Failed)
	require.Zero(t, report.Verified)
	require.Zero(t, report.Mismatched)
	require.False(t, report.Complete)
	require.NotNil(t, report.Failure)
	require.Contains(t, taskQueues, report.Failure.TaskQueue)
	comparison := report.Failure.Comparison
	require.Equal(t, "TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISSING", comparison.State)
	require.Equal(t, env.NamespaceID().String(), comparison.NamespaceID)
	require.Equal(t, "taskQueue.taskQueue", comparison.ChasmArchetype)
	require.Equal(t, report.Failure.TaskQueue, comparison.ChasmBusinessID)
	require.Empty(t, comparison.Chasm)

	// The sweep never writes to CHASM itself.
	client := env.GetTestCluster().TaskQueueUserDataClient()
	for _, taskQueue := range taskQueues {
		_, err := client.GetTaskQueueUserData(testcore.NewContext(t.Context()), taskQueueUserDataSnapshotRequest(env, taskQueue))
		require.ErrorAs(t, err, new(*serviceerror.NotFound))
	}

	// Once the partitions reload, the normal load path populates CHASM and the rerun passes.
	for _, taskQueue := range taskQueues {
		unloadTaskQueueUserData(t, env, taskQueue)
	}
	report, err = runTaskQueueUserDataSweep(t, env, 100, "--populate")
	require.NoError(t, err)
	require.Equal(t, &taskQueueUserDataSweepReport{
		Populate: true, RPS: 10,
		Namespace: env.Namespace().String(), Scanned: 2, Loaded: 2, Verified: 2, Complete: true,
	}, report)
}

func (s *TaskQueueUserDataSweepSuite) TestPopulationGeneratesMissingClock() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, false)
	queue := testvars.New(t).TaskQueue().GetName()
	updateTaskQueueUserDataConfig(t, env, queue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)
	unloadTaskQueueUserData(t, env, queue)
	db := readTaskQueueUserDataFromDB(t, env, queue)
	db.Data.Clock = nil
	persistLegacyUserData(t, env, queue, db)
	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, true)

	report, err := runTaskQueueUserDataSweep(t, env, 100, "--populate")
	require.NoError(t, err, "%+v", report.Failure)
	require.Equal(t, 1, report.Verified)
	require.Equal(t, 1, report.Loaded)
	require.Nil(t, readTaskQueueUserDataFromDB(t, env, queue).GetData().GetClock())
	require.NotNil(t, readTaskQueueUserDataFromChasm(t, env, queue).GetClock())
}

func (s *TaskQueueUserDataSweepSuite) TestStopsAtStableMismatch() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	taskQueue := testvars.New(t).TaskQueue().GetName()

	updateTaskQueueUserDataConfig(t, env, taskQueue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)
	updateTaskQueueUserDataConfig(t, env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, 1)
	// A delayed replication event can change a payload without advancing the clock.
	db := readTaskQueueUserDataFromDB(t, env, taskQueue)
	db.Data.PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].Config.FairnessWeightOverrides["priority"] = 2
	persistLegacyUserData(t, env, taskQueue, db)
	unloadTaskQueueUserData(t, env, taskQueue)
	chasmBefore := readTaskQueueUserDataFromChasm(t, env, taskQueue)

	report, err := runTaskQueueUserDataSweep(t, env, 100)
	require.Error(t, err)
	require.Equal(t, 1, report.Scanned)
	require.Zero(t, report.Loaded)
	require.Equal(t, 1, report.Failed)
	require.Equal(t, 1, report.Mismatched)
	require.Zero(t, report.Verified)
	require.False(t, report.Complete)
	require.Equal(t, taskQueue, report.Failure.TaskQueue)
	comparison := report.Failure.Comparison
	require.Equal(t, "TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISMATCH", comparison.State)
	require.Equal(t, []string{"per_type[1]"}, comparison.DifferingFields)
	protorequire.ProtoEqual(t, chasmBefore, readTaskQueueUserDataFromChasm(t, env, taskQueue))
}

func (s *TaskQueueUserDataSweepSuite) TestDoesNotRepairExistingData() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, false)
	queue := testvars.New(t).TaskQueue().GetName()
	updateTaskQueueUserDataConfig(t, env, queue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)
	db := readTaskQueueUserDataFromDB(t, env, queue)
	// The normal load path would overwrite this older CHASM snapshot.
	db.Data.Clock.WallClock--
	_, err := env.GetTestCluster().TaskQueueUserDataClient().UpsertTaskQueueUserData(testcore.NewContext(t.Context()), &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
		NamespaceId: env.NamespaceID().String(), TaskQueue: queue, Clock: db.Data.Clock, PerType: db.Data.PerType,
	})
	require.NoError(t, err)
	unloadTaskQueueUserData(t, env, queue)
	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, true)
	before := readTaskQueueUserDataFromChasm(t, env, queue)
	for _, flags := range [][]string{nil, {"--populate"}} {
		report, err := runTaskQueueUserDataSweep(t, env, 100, flags...)
		require.Error(t, err)
		require.Zero(t, report.Loaded)
		require.Equal(t, 1, report.Mismatched)
		require.Equal(t, []string{"clock"}, report.Failure.Comparison.DifferingFields)
		protorequire.ProtoEqual(t, before, readTaskQueueUserDataFromChasm(t, env, queue))
	}
}

func (s *TaskQueueUserDataSweepSuite) TestDetectsStaleMatchingCache() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	taskQueue := testvars.New(t).TaskQueue().GetName()
	updateTaskQueueUserDataConfig(t, env, taskQueue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)
	db := readTaskQueueUserDataFromDB(t, env, taskQueue)
	db.Data.PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].Config.FairnessWeightOverrides["priority"] = 2
	persistLegacyUserData(t, env, taskQueue, db)
	report, err := runTaskQueueUserDataSweep(t, env, 100)
	require.Error(t, err)
	require.Equal(t, 1, report.Mismatched)
	require.Zero(t, report.Loaded)
	require.Equal(t, []string{"per_type[1]"}, report.Failure.Comparison.DifferingFields)
	out, err := runTaskQueueCommand(t, env, "verify-user-data-migration", "--"+tdbg.FlagNamespace, env.Namespace().String(), "--"+tdbg.FlagTaskQueue, taskQueue)
	require.Error(t, err)
	require.Contains(t, string(out), "TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISMATCH")
}

func (s *TaskQueueUserDataSweepSuite) TestStaleServedConfigWithMatchingStores() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	queue := testvars.New(t).TaskQueue().GetName()
	updateTaskQueueUserDataConfig(t, env, queue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)
	// Advance both persisted copies without updating the loaded partition.
	db := readTaskQueueUserDataFromDB(t, env, queue)
	db.Data.PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].Config.FairnessWeightOverrides["priority"] = 2
	persistLegacyUserData(t, env, queue, db)
	chasm := readTaskQueueUserDataFromChasm(t, env, queue)
	_, err := env.GetTestCluster().TaskQueueUserDataClient().UpsertTaskQueueUserData(testcore.NewContext(t.Context()), &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
		NamespaceId: env.NamespaceID().String(), TaskQueue: queue, Clock: db.Data.Clock, PerType: db.Data.PerType, ExpectedVersion: chasm.GetVersion(),
	})
	require.NoError(t, err)

	report, err := runTaskQueueUserDataSweep(t, env, 100)
	require.NoError(t, err)
	require.True(t, report.Complete)
	require.Equal(t, 1, report.Verified)
	require.Zero(t, report.Loaded)

	report, err = runTaskQueueUserDataSweep(t, env, 100, "--populate")
	require.Error(t, err)
	require.False(t, report.Complete)
	require.Equal(t, 1, report.Mismatched)
	require.Equal(t, 1, report.Loaded)
	require.NotNil(t, report.Failure)
	require.Equal(t, queue, report.Failure.TaskQueue)
	require.Equal(t, []string{"matching.per_type[1].config"}, report.Failure.Comparison.DifferingFields)
}

func (s *TaskQueueUserDataSweepSuite) TestLoadsActivityOnlyFamily() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, false)
	queue := testvars.New(t).TaskQueue().GetName()
	updateTaskQueueUserDataConfig(t, env, queue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, 1)
	unloadTaskQueueUserData(t, env, queue)
	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, true)

	report, err := runTaskQueueUserDataSweep(t, env, 100, "--populate")
	require.NoError(t, err, "%+v", report.Failure)
	require.Equal(t, &taskQueueUserDataSweepReport{
		Populate: true, RPS: 10,
		Namespace: env.Namespace().String(), Scanned: 1, Loaded: 1, Verified: 1, Complete: true,
	}, report)
}

func (s *TaskQueueUserDataSweepSuite) TestDuringConcurrentDualWrites() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	queue := testvars.New(t).TaskQueue().GetName()
	updateTaskQueueUserDataConfig(t, env, queue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)

	// Advance both stores exactly between the first storage comparison and Describe.
	// The sweep must discard the obsolete comparison and recheck this family.
	var describes atomic.Int32
	scope := grpcfaults.Scope{NamespaceName: env.Namespace()}
	client := env.FrontendClient()
	unregister := env.GetTestCluster().Host().GetGRPCFaultGenerator().RegisterRequestCallback(scope,
		func(ctx context.Context, _ string, req any) *grpcfaults.Outcome {
			if _, ok := req.(*workflowservice.DescribeTaskQueueRequest); !ok || describes.Add(1) != 1 {
				return nil
			}
			_, err := client.UpdateTaskQueueConfig(ctx, &workflowservice.UpdateTaskQueueConfigRequest{
				Namespace: env.Namespace().String(), TaskQueue: queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				SetFairnessWeightOverrides: map[string]float32{"priority": 2},
			})
			if err != nil {
				return &grpcfaults.Outcome{Error: err}
			}
			return nil
		})
	defer unregister()

	report, err := runTaskQueueUserDataSweep(t, env, 1, "--populate")
	require.NoError(t, err, "%+v", report.Failure)
	require.GreaterOrEqual(t, describes.Load(), int32(2))
	require.Equal(t, &taskQueueUserDataSweepReport{
		Namespace: env.Namespace().String(), Populate: true, RPS: 10, Scanned: 1, Loaded: 1, Verified: 1, Complete: true,
	}, report)
	db := readTaskQueueUserDataFromDB(t, env, queue)
	chasm := readTaskQueueUserDataFromChasm(t, env, queue)
	require.Equal(t, map[string]float32{"priority": 2}, db.GetData().GetPerType()[1].GetConfig().GetFairnessWeightOverrides())
	protorequire.ProtoEqual(t, db.Data.PerType[1], chasm.PerType[1])
	protorequire.ProtoEqual(t, db.Data.Clock, chasm.Clock)
}

func (s *TaskQueueUserDataSweepSuite) TestVerifyMigrationRejectsPartitionName() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	_, err := env.AdminClient().VerifyTaskQueueUserDataMigration(testcore.NewContext(t.Context()), &adminservice.VerifyTaskQueueUserDataMigrationRequest{
		Namespace: env.Namespace().String(), TaskQueue: "/_sys/" + testvars.New(t).TaskQueue().GetName() + "/1",
	})
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
}

func unloadTaskQueueUserData(t *testing.T, env *testcore.TestEnv, taskQueue string) {
	t.Helper()
	_, err := env.GetTestCluster().MatchingClient().ForceUnloadTaskQueuePartition(testcore.NewContext(t.Context()), &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId:        env.NamespaceID().String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{TaskQueue: taskQueue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
	})
	require.NoError(t, err)
}

func persistLegacyUserData(t *testing.T, env *testcore.TestEnv, queue string, data *persistencespb.VersionedTaskQueueUserData) {
	t.Helper()
	err := env.GetTestCluster().TestBase().TaskMgr.UpdateTaskQueueUserData(testcore.NewContext(t.Context()), &persistence.UpdateTaskQueueUserDataRequest{
		NamespaceID: env.NamespaceID().String(),
		Updates:     map[string]*persistence.SingleTaskQueueUserDataUpdate{queue: {UserData: data}},
	})
	require.NoError(t, err)
}

func readTaskQueueUserDataFromChasm(t *testing.T, env *testcore.TestEnv, taskQueue string) *chasmtaskqueuepb.GetTaskQueueUserDataResponse {
	t.Helper()
	snapshot, err := env.GetTestCluster().TaskQueueUserDataClient().GetTaskQueueUserData(testcore.NewContext(t.Context()), taskQueueUserDataSnapshotRequest(env, taskQueue))
	require.NoError(t, err)
	return snapshot
}

// Removing the last override while writes are disabled leaves an empty config
// on the legacy side and a stale, nonempty CHASM child.
func (s *TaskQueueUserDataSweepSuite) TestRollbackLeavesStaleChasmData() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	queue := testvars.New(t).TaskQueue().GetName()
	updateTaskQueueUserDataConfig(t, env, queue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 5)
	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, false)
	_, err := env.FrontendClient().UpdateTaskQueueConfig(testcore.NewContext(t.Context()), &workflowservice.UpdateTaskQueueConfigRequest{
		Namespace: env.Namespace().String(), TaskQueue: queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		UnsetFairnessWeightOverrides: []string{"priority"},
	})
	require.NoError(t, err)
	env.OverrideDynamicConfig(dynamicconfig.MatchingTaskQueueUserDataWriteToChasm, true)
	stale := readTaskQueueUserDataFromChasm(t, env, queue)
	for _, flags := range [][]string{nil, {"--populate"}} {
		report, err := runTaskQueueUserDataSweep(t, env, 10, flags...)
		require.Error(t, err)
		require.False(t, report.Complete)
		require.Zero(t, report.Skipped)
		require.Zero(t, report.Loaded)
		require.Equal(t, 1, report.Mismatched)
		require.NotNil(t, report.Failure)
		require.Contains(t, report.Failure.Comparison.DifferingFields, "per_type[1]")
	}
	out, err := runTaskQueueCommand(t, env, "verify-user-data-migration", "--"+tdbg.FlagNamespace, env.Namespace().String(), "--"+tdbg.FlagTaskQueue, queue)
	require.Error(t, err)
	require.Contains(t, string(out), "TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISMATCH")
	protorequire.ProtoEqual(t, stale, readTaskQueueUserDataFromChasm(t, env, queue))
}

func (s *TaskQueueUserDataSweepSuite) TestStaleServedDeploymentWithMatchingStores() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	queue := testvars.New(t).TaskQueue().GetName()
	updateTaskQueueUserDataConfig(t, env, queue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 1)
	// Keep config identical but advance deployment membership behind Matching's cache.
	db := readTaskQueueUserDataFromDB(t, env, queue)
	db.Data.PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].DeploymentData = &persistencespb.DeploymentData{
		DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
			"deployment": {Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{"build": {}}},
		},
	}
	persistLegacyUserData(t, env, queue, db)
	chasm := readTaskQueueUserDataFromChasm(t, env, queue)
	_, err := env.GetTestCluster().TaskQueueUserDataClient().UpsertTaskQueueUserData(testcore.NewContext(t.Context()), &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
		NamespaceId: env.NamespaceID().String(), TaskQueue: queue, Clock: db.Data.Clock, PerType: db.Data.PerType, ExpectedVersion: chasm.GetVersion(),
	})
	require.NoError(t, err)

	report, err := runTaskQueueUserDataSweep(t, env, 100, "--populate")
	require.Error(t, err)
	require.Equal(t, 1, report.Mismatched)
	require.NotNil(t, report.Failure)
	require.Equal(t, []string{"matching.per_type[1].deployment_data"}, report.Failure.Comparison.DifferingFields)
}

func (s *TaskQueueUserDataSweepSuite) TestRetryInventory() {
	t := s.T()
	env := newTaskQueueUserDataChasmEnv(t, true)
	var calls atomic.Int32
	env.InjectRequestFault(func(req any) error {
		if _, ok := req.(*adminservice.ListTaskQueueUserDataEntriesRequest); ok && calls.Add(1) == 1 {
			return serviceerror.NewUnavailable("inventory unavailable")
		}
		return nil
	})
	report, err := runTaskQueueUserDataSweep(t, env, 100, "--rps", "3")
	require.NoError(t, err)
	require.True(t, report.Complete)
	require.False(t, report.Populate)
	require.Equal(t, 3, report.RPS)
	require.Equal(t, int32(2), calls.Load())
}
