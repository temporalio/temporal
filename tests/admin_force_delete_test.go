package tests

import (
	"testing"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
)

type AdminForceDeleteSuite struct {
	parallelsuite.Suite[*AdminForceDeleteSuite]
}

func TestAdminForceDeleteSuite(t *testing.T) {
	parallelsuite.Run(t, &AdminForceDeleteSuite{})
}

// TestForceDeleteClearsCachedMutableState force-deletes a closed workflow that history has cached,
// then describes it without a reload, which is how force replication verifies the target cluster.
func (s *AdminForceDeleteSuite) TestForceDeleteClearsCachedMutableState() {
	env := testcore.NewEnv(s.T())
	tv := testvars.New(s.T())
	ctx := s.Context()

	startResp, err := env.FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		RequestId:    uuid.NewString(),
		Namespace:    env.Namespace().String(),
		WorkflowId:   tv.WorkflowID(),
		WorkflowType: tv.WorkflowType(),
		TaskQueue:    tv.TaskQueue(),
	})
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: startResp.RunId}

	_, err = env.FrontendClient().TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace:         env.Namespace().String(),
		WorkflowExecution: execution,
		Reason:            "close before force delete",
	})
	s.NoError(err)

	// Loads the closed workflow into the history cache.
	_, err = env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: env.Namespace().String(),
		Execution: execution,
	})
	s.NoError(err)

	_, err = env.AdminClient().DeleteWorkflowExecution(ctx, &adminservice.DeleteWorkflowExecutionRequest{
		Namespace: env.Namespace().String(),
		Execution: execution,
		Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)

	_, err = env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace:       env.Namespace().String(),
		Execution:       execution,
		SkipForceReload: true,
	})
	s.ErrorAs(err, new(*serviceerror.NotFound))
}

// TestForceDeleteByNamespaceID force-deletes a workflow by specifying only the namespace ID.
func (s *AdminForceDeleteSuite) TestForceDeleteByNamespaceID() {
	env := testcore.NewEnv(s.T())
	tv := testvars.New(s.T())
	ctx := s.Context()

	startResp, err := env.FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		RequestId:    uuid.NewString(),
		Namespace:    env.Namespace().String(),
		WorkflowId:   tv.WorkflowID(),
		WorkflowType: tv.WorkflowType(),
		TaskQueue:    tv.TaskQueue(),
	})
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: startResp.RunId}

	_, err = env.AdminClient().DeleteWorkflowExecution(ctx, &adminservice.DeleteWorkflowExecutionRequest{
		NamespaceId: env.NamespaceID().String(),
		Execution:   execution,
		Archetype:   chasm.WorkflowArchetype,
	})
	s.NoError(err)

	_, err = env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace:       env.Namespace().String(),
		Execution:       execution,
		SkipForceReload: true,
	})
	s.ErrorAs(err, new(*serviceerror.NotFound))
}

// TestForceDeleteByNamespaceIDAfterNamespaceRecordDeleted force-deletes a workflow whose namespace
// record no longer exists, so its name cannot be resolved.
func (s *AdminForceDeleteSuite) TestForceDeleteByNamespaceIDAfterNamespaceRecordDeleted() {
	env := testcore.NewEnv(s.T())
	tv := testvars.New(s.T())
	ctx := s.Context()

	startResp, err := env.FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		RequestId:    uuid.NewString(),
		Namespace:    env.Namespace().String(),
		WorkflowId:   tv.WorkflowID(),
		WorkflowType: tv.WorkflowType(),
		TaskQueue:    tv.TaskQueue(),
	})
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: startResp.RunId}

	cluster := env.GetTestCluster()
	getWorkflowExecutionFromPersistence := func() error {
		_, err := cluster.TestBase().ExecutionManager.GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{
			ShardID: common.WorkflowIDToHistoryShard(
				env.NamespaceID().String(),
				execution.GetWorkflowId(),
				env.GetTestClusterConfig().HistoryConfig.NumHistoryShards,
			),
			NamespaceID: env.NamespaceID().String(),
			WorkflowID:  execution.GetWorkflowId(),
			RunID:       execution.GetRunId(),
			ArchetypeID: chasm.WorkflowArchetypeID,
		})
		return err
	}

	// Delete only the namespace record.
	s.NoError(cluster.TestBase().MetadataManager.DeleteNamespace(
		ctx, &persistence.DeleteNamespaceRequest{ID: env.NamespaceID().String()},
	))
	s.Await(func(s *AdminForceDeleteSuite) {
		_, err := env.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{
			Namespace: env.Namespace().String(),
			Execution: execution,
		})
		s.ErrorAs(err, new(*serviceerror.NamespaceNotFound))
	})
	s.NoError(getWorkflowExecutionFromPersistence(), "workflow data should remain after the namespace record is deleted")

	_, err = env.AdminClient().DeleteWorkflowExecution(ctx, &adminservice.DeleteWorkflowExecutionRequest{
		NamespaceId: env.NamespaceID().String(),
		Execution:   execution,
		Archetype:   chasm.WorkflowArchetype,
	})
	s.NoError(err)

	// The workflow data should be gone from persistence.
	s.True(common.IsNotFoundError(getWorkflowExecutionFromPersistence()), "expected workflow to be deleted")
}
