package tests

import (
	"testing"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
)

type ZombieShardSuite struct {
	parallelsuite.Suite[*ZombieShardSuite]
}

func TestZombieShardSuite(t *testing.T) {
	parallelsuite.Run(t, &ZombieShardSuite{})
}

// TestReadAfterShardLeaseLost reproduces a history host serving a stale
// workflow from a shard context whose range lease another owner has taken.
//
// The test plays the other owner ("host B") directly against persistence: it
// takes the shard's range and completes the workflow. The history host never
// sees a membership change and does not write to the shard, so it keeps its
// old shard context and the workflow it cached. This is what a host sees when
// it was paused, or when its ring view diverged, while the shard moved away
// and back.
func (s *ZombieShardSuite) TestReadAfterShardLeaseLost() {
	const shardID = int32(1)
	env := testcore.NewEnv(
		s.T(),
		testcore.WithHistoryShardCount(1),
		// Keep the history host from writing shard info on its own, so the
		// only thing that could notice the lost lease is a read.
		testcore.WithDynamicConfig(dynamicconfig.ShardFirstUpdateInterval, time.Hour),
		testcore.WithDynamicConfig(dynamicconfig.ShardUpdateMinInterval, time.Hour),
	)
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

	describe := func() *workflowservice.DescribeWorkflowExecutionResponse {
		resp, err := env.FrontendClient().DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: env.Namespace().String(),
			Execution: execution,
		})
		s.NoError(err)
		return resp
	}

	// Loads the workflow into the history host's cache.
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, describe().GetWorkflowExecutionInfo().GetStatus())

	// Host B takes the shard: it bumps the range, fencing out the history host.
	shardMgr := env.GetTestCluster().TestBase().ShardMgr
	shardResp, err := shardMgr.GetOrCreateShard(ctx, &persistence.GetOrCreateShardRequest{ShardID: shardID})
	s.NoError(err)
	shardInfo := shardResp.ShardInfo
	previousRangeID := shardInfo.GetRangeId()
	shardInfo.RangeId = previousRangeID + 1
	s.NoError(shardMgr.UpdateShard(ctx, &persistence.UpdateShardRequest{
		ShardInfo:       shardInfo,
		PreviousRangeID: previousRangeID,
	}))

	// Host B completes the workflow under the new range.
	execMgr := env.GetTestCluster().ExecutionManager()
	getReq := &persistence.GetWorkflowExecutionRequest{
		ShardID:     shardID,
		NamespaceID: env.NamespaceID().String(),
		WorkflowID:  execution.GetWorkflowId(),
		RunID:       execution.GetRunId(),
		ArchetypeID: chasm.WorkflowArchetypeID,
	}
	getResp, err := execMgr.GetWorkflowExecution(ctx, getReq)
	s.NoError(err)
	state := getResp.State
	state.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	state.ExecutionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	_, err = execMgr.SetWorkflowExecution(ctx, &persistence.SetWorkflowExecutionRequest{
		ShardID:     shardID,
		RangeID:     shardInfo.GetRangeId(),
		ArchetypeID: chasm.WorkflowArchetypeID,
		SetWorkflowSnapshot: persistence.WorkflowSnapshot{
			ExecutionInfo:       state.ExecutionInfo,
			ExecutionState:      state.ExecutionState,
			NextEventID:         state.GetNextEventId(),
			ActivityInfos:       state.ActivityInfos,
			TimerInfos:          state.TimerInfos,
			ChildExecutionInfos: state.ChildExecutionInfos,
			RequestCancelInfos:  state.RequestCancelInfos,
			SignalInfos:         state.SignalInfos,
			SignalRequestedIDs:  make(map[string]struct{}),
			ChasmNodes:          state.ChasmNodes,
			Condition:           state.GetNextEventId(),
			DBRecordVersion:     getResp.DBRecordVersion + 1,
		},
	})
	s.NoError(err)

	getResp, err = execMgr.GetWorkflowExecution(ctx, getReq)
	s.NoError(err)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, getResp.State.GetExecutionState().GetStatus())

	// The history host still owns the shard in its ring view, so the read
	// goes to the context whose lease host B superseded.
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, describe().GetWorkflowExecutionInfo().GetStatus(),
		"history host served the workflow from a shard context that lost its range lease")
}
