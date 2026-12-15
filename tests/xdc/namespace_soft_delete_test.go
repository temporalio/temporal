package xdc

import (
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/worker/migration"
	"go.temporal.io/server/tests/testcore"
)

func (s *FunctionalClustersTestSuite) TestSoftDeleteNamespace_ReplicatesAndSurvivesFailover() {
	namespace := s.createGlobalNamespace()
	s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.EnableNamespaceSoftDelete, true)

	_, err := s.clusters[0].OperatorClient().SoftDeleteNamespace(testcore.NewContext(), &operatorservice.SoftDeleteNamespaceRequest{
		Namespace: namespace,
	})
	s.NoError(err)
	s.requireNamespaceStateOnAllClusters(namespace, enumspb.NAMESPACE_STATE_SOFT_DELETED)

	s.failover(namespace, 0, s.clusters[1].ClusterName(), 2)
	s.requireNamespaceStateOnAllClusters(namespace, enumspb.NAMESPACE_STATE_SOFT_DELETED)
}

func (s *FunctionalClustersTestSuite) TestRestoreNamespace_ReplicatesAndCompletes() {
	namespace := s.createGlobalNamespace()
	s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.EnableNamespaceSoftDelete, true)

	_, err := s.clusters[0].OperatorClient().SoftDeleteNamespace(testcore.NewContext(), &operatorservice.SoftDeleteNamespaceRequest{
		Namespace: namespace,
	})
	s.NoError(err)
	s.requireNamespaceStateOnAllClusters(namespace, enumspb.NAMESPACE_STATE_SOFT_DELETED)

	// Only the active cluster can restore.
	_, err = s.clusters[1].OperatorClient().RestoreNamespace(testcore.NewContext(), &operatorservice.RestoreNamespaceRequest{
		Namespace: namespace,
	})
	var notActive *serviceerror.NamespaceNotActive
	s.ErrorAs(err, &notActive)

	await.Require(testcore.NewContext(), s.T(), func(t *await.T) {
		_, err := s.clusters[0].OperatorClient().RestoreNamespace(testcore.NewContext(), &operatorservice.RestoreNamespaceRequest{
			Namespace: namespace,
		})
		require.NoError(t, err)
	}, replicationAwait)
	s.requireNamespaceStateOnAllClusters(namespace, enumspb.NAMESPACE_STATE_REGISTERED)

	// The standby forwards to the restore's host for progress.
	await.Require(testcore.NewContext(), s.T(), func(t *await.T) {
		for _, c := range s.clusters {
			resp, err := c.OperatorClient().DescribeNamespaceRestore(testcore.NewContext(), &operatorservice.DescribeNamespaceRestoreRequest{
				Namespace: namespace,
			})
			require.NoError(t, err)
			require.Equal(t, enumspb.NAMESPACE_RESTORE_STATE_COMPLETED, resp.GetState(), "cluster %s", c.ClusterName())
			require.Equal(t, s.clusters[0].ClusterName(), resp.GetHostCluster())
			require.NotEmpty(t, resp.GetRunId(), "cluster %s", c.ClusterName())
		}
	}, replicationAwait)
}

// Force replication lists executions from visibility, which the frontend refuses for a soft-deleted
// namespace. It must still copy the namespace's executions to a replica added while soft-deleted.
func (s *FunctionalClustersTestSuite) TestForceReplication_SoftDeletedNamespace() {
	ctx := testcore.NewContext()
	namespace := s.createNamespaceInCluster0(true)
	frontend0 := s.clusters[0].FrontendClient()

	runIDs := make(map[string]string)
	for _, workflowID := range []string{"open-wf", "closed-wf"} {
		resp, err := frontend0.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			RequestId:    uuid.NewString(),
			Namespace:    namespace,
			WorkflowId:   workflowID,
			WorkflowType: &commonpb.WorkflowType{Name: "test-workflow"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "test-task-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		})
		s.NoError(err)
		runIDs[workflowID] = resp.GetRunId()
	}
	_, err := frontend0.TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace:         namespace,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "closed-wf", RunId: runIDs["closed-wf"]},
	})
	s.NoError(err)
	s.waitForVisibilityCount(ctx, namespace, int64(len(runIDs)))

	s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.EnableNamespaceSoftDelete, true)
	_, err = s.clusters[0].OperatorClient().SoftDeleteNamespace(ctx, &operatorservice.SoftDeleteNamespaceRequest{
		Namespace: namespace,
	})
	s.NoError(err)
	s.updateNamespaceClusters(namespace, 0, s.clusters)
	s.requireNamespaceStateOnAllClusters(namespace, enumspb.NAMESPACE_STATE_SOFT_DELETED)

	sysClient, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[0].Host().FrontendGRPCAddress(),
		Namespace: primitives.SystemLocalNamespace,
	})
	s.NoError(err)
	defer sysClient.Close()
	run, err := sysClient.ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		ID:                 "force-replication-" + namespace,
		TaskQueue:          primitives.DefaultWorkerTaskQueue,
		WorkflowRunTimeout: 30 * time.Second,
	}, "force-replication", migration.ForceReplicationParams{
		Namespace:          namespace,
		OverallRps:         10,
		EnableVerification: true,
		TargetClusterName:  s.clusters[1].ClusterName(),
	})
	s.NoError(err)
	s.NoError(run.Get(ctx, nil))

	for workflowID, runID := range runIDs {
		resp, err := s.clusters[1].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
			Namespace: namespace,
			Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
			Archetype: chasm.WorkflowArchetype,
		})
		s.NoError(err, "workflow %s", workflowID)
		s.Equal(runID, resp.GetDatabaseMutableState().GetExecutionState().GetRunId())
	}
}

func (s *FunctionalClustersTestSuite) requireNamespaceStateOnAllClusters(namespace string, state enumspb.NamespaceState) {
	await.Require(testcore.NewContext(), s.T(), func(t *await.T) {
		for _, c := range s.clusters {
			resp := s.describeNamespace(t, c, namespace, true)
			require.Equal(t, state, resp.GetNamespaceInfo().GetState(), "cluster %s", c.ClusterName())
		}
	}, replicationAwait)
}
