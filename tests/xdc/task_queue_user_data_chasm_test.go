package xdc

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	chasmtaskqueuepb "go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
)

// TaskQueueUserDataChasmSuite checks the mirror of task queue user data to CHASM across clusters.
// Only the cluster active for the task queue writes CHASM. CHASM replicates the execution to the
// others, where History rejects writes.
type TaskQueueUserDataChasmSuite struct {
	xdcBaseSuite
}

func TestTaskQueueUserDataChasmSuite(t *testing.T) {
	t.Parallel()
	s := &TaskQueueUserDataChasmSuite{}
	s.enableTransitionHistory = true
	suite.Run(t, s)
}

func (s *TaskQueueUserDataChasmSuite) SetupSuite() {
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableChasm.Key():                           true,
		dynamicconfig.MatchingTaskQueueUserDataWriteToChasm.Key(): true,
		dynamicconfig.MatchingNumTaskqueueReadPartitions.Key():    1,
		dynamicconfig.MatchingNumTaskqueueWritePartitions.Key():   1,
	}
	s.setupSuite()
}

func (s *TaskQueueUserDataChasmSuite) SetupTest() {
	s.setupTest()
}

func (s *TaskQueueUserDataChasmSuite) TearDownSuite() {
	s.tearDownSuite()
}

func (s *TaskQueueUserDataChasmSuite) TestOnlyActiveClusterWritesChasm() {
	ns := s.createGlobalNamespace()
	description, err := s.clusters[0].FrontendClient().DescribeNamespace(testcore.NewContext(), &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	s.Require().NoError(err)
	namespaceID := description.GetNamespaceInfo().GetId()
	taskQueue := testvars.New(s.T()).TaskQueue().GetName()

	captures := make([]*metricstest.Capture, len(s.clusters))
	for i, cluster := range s.clusters {
		handler, ok := cluster.Host().GetMetricsHandler().(*metricstest.CaptureHandler)
		s.Require().True(ok)
		capture := handler.StartCapture()
		captures[i] = capture
		s.T().Cleanup(func() { handler.StopCapture(capture) })
	}
	outcomes := func(cluster int) []string {
		var result []string
		for _, rec := range captures[cluster].SnapshotMetric("task_queue_user_data_chasm_mirror_outcomes") {
			if rec.Tags["namespace"] == ns {
				result = append(result, rec.Tags["outcome"])
			}
		}
		return result
	}
	awaitOutcome := func(cluster int, outcome string) {
		await.Require(testcore.NewContext(), s.T(), func(t *await.T) {
			require.Contains(t, outcomes(cluster), outcome)
		}, replicationWaitTime, replicationCheckInterval)
	}
	update := func(cluster int, weight float32) {
		_, err := s.clusters[cluster].FrontendClient().UpdateTaskQueueConfig(testcore.NewContext(), &workflowservice.UpdateTaskQueueConfigRequest{
			Namespace: ns, TaskQueue: taskQueue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			SetFairnessWeightOverrides: map[string]float32{"priority": weight},
		})
		s.Require().NoError(err)
	}
	read := func(cluster int) (*chasmtaskqueuepb.GetTaskQueueUserDataResponse, error) {
		return s.clusters[cluster].TaskQueueUserDataClient().GetTaskQueueUserData(testcore.NewContext(), &chasmtaskqueuepb.GetTaskQueueUserDataRequest{
			NamespaceId: namespaceID, TaskQueue: taskQueue,
		})
	}
	// requireReplicated waits until the standby cluster's CHASM holds what the active cluster wrote.
	requireReplicated := func(active, standby int) {
		written, err := read(active)
		s.Require().NoError(err)
		await.Require(testcore.NewContext(), s.T(), func(t *await.T) {
			replicated, err := read(standby)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, written, replicated)
		}, replicationWaitTime, replicationCheckInterval)
	}

	// The active cluster mirrors the change. The standby applies the replicated legacy data, which
	// loads its root partition, and leaves CHASM to replication.
	update(0, 1)
	awaitOutcome(0, "wrote_missing")
	awaitOutcome(1, "standby")
	requireReplicated(0, 1)

	// After a failover the roles swap. The failover also reloads the new active cluster's partitions,
	// so CHASM's version can advance more than once here.
	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	update(1, 2)
	awaitOutcome(1, "wrote_db_newer")
	await.Require(testcore.NewContext(), s.T(), func(t *await.T) {
		written, err := read(1)
		require.NoError(t, err)
		weights := written.GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetConfig().GetFairnessWeightOverrides()
		require.InDelta(t, float32(2), weights["priority"], 0)
	}, replicationWaitTime, replicationCheckInterval)
	requireReplicated(1, 0)

	s.NotContains(outcomes(0), "error")
	s.NotContains(outcomes(1), "error")
}
