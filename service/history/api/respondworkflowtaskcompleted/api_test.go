package respondworkflowtaskcompleted

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/uber-go/tally/v4"
	commandpb "go.temporal.io/api/command/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	protocolpb "go.temporal.io/api/protocol/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/protoutils"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/testing/updateutils"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.temporal.io/server/service/history/workflow/update"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/emptypb"
)

type (
	WorkflowTaskCompletedHandlerSuite struct {
		suite.Suite
		*require.Assertions
		protorequire.ProtoAssertions
		historyrequire.HistoryRequire
		updateutils.UpdateUtils

		controller         *gomock.Controller
		mockShard          *shard.ContextTest
		mockEventsCache    *events.MockCache
		mockExecutionMgr   *persistence.MockExecutionManager
		workflowCache      wcache.Cache
		mockNamespaceCache *namespace.MockRegistry

		logger log.Logger

		workflowTaskCompletedHandler *WorkflowTaskCompletedHandler
	}
)

func TestWorkflowTaskCompletedHandlerSuite(t *testing.T) {
	suite.Run(t, new(WorkflowTaskCompletedHandlerSuite))
}

func (s *WorkflowTaskCompletedHandlerSuite) SetupSubTest() {
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())
	s.HistoryRequire = historyrequire.New(s.T())
	s.UpdateUtils = updateutils.New(s.T())

	s.controller = gomock.NewController(s.T())
	config := tests.NewDynamicConfig()
	s.mockShard = shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 1,
			RangeId: 1,
		},
		config,
	)

	reg := hsm.NewRegistry()
	err := workflow.RegisterStateMachine(reg)
	s.NoError(err)
	s.mockShard.SetStateMachineRegistry(reg)

	mockEngine := historyi.NewMockEngine(s.controller)
	mockEngine.EXPECT().NotifyNewHistoryEvent(gomock.Any()).AnyTimes()
	mockEngine.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
	s.mockShard.SetEngineForTesting(mockEngine)

	s.mockNamespaceCache = s.mockShard.Resource.NamespaceCache
	s.mockExecutionMgr = s.mockShard.Resource.ExecutionMgr

	s.mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	mockClusterMetadata := s.mockShard.Resource.ClusterMetadata
	mockClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(false, common.EmptyVersion).Return(cluster.TestCurrentClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(nil).AnyTimes()

	s.mockEventsCache = s.mockShard.MockEventsCache
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.logger = s.mockShard.GetLogger()

	s.workflowCache = wcache.NewHostLevelCache(s.mockShard.GetConfig(), s.mockShard.GetLogger(), metrics.NoopMetricsHandler, testhooks.TestHooks{})
	s.workflowTaskCompletedHandler = NewWorkflowTaskCompletedHandler(
		s.mockShard,
		tasktoken.NewSerializer(),
		events.NewNotifier(clock.NewRealTimeSource(), metrics.NoopMetricsHandler, func(namespace.ID, string) int32 { return 1 }),
		nil,
		nil,
		nil,
		nil,
		api.NewWorkflowConsistencyChecker(s.mockShard, s.workflowCache),
		nil,
		nil,
	)
}

func (s *WorkflowTaskCompletedHandlerSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *WorkflowTaskCompletedHandlerSuite) TestUpdateWorkflow() {

	s.Run("Accept Complete", func() {
		s.testAcceptCompleteWithWorkerDeploymentMetrics(true)
	})

	s.Run("Accept Complete without build ID breakdown", func() {
		s.testAcceptCompleteWithWorkerDeploymentMetrics(false)
	})

	s.Run("Reject", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		// Use context with metadata support to verify SetContextMetadata is called
		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Messages:  s.UpdateRejectMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
		s.Equal("rejection-of-"+tv.UpdateID(), updStatus.Outcome.GetFailure().GetMessage())

		// VERIFY: Context metadata set for readonly operation (no commands, only messages)
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set for readonly operation")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set for readonly operation")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Heartbeat (empty completion)", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)

		_, _, serializedTaskToken := s.createSentUpdate(tv, wfContext)

		// Use context with metadata support to verify SetContextMetadata is called
		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				// No Commands, no Messages - this is a workflow task heartbeat
				Identity: tv.Any().String(),
			},
		})
		s.NoError(err)

		// VERIFY: Context metadata set for heartbeat (no commands, no messages)
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set for heartbeat")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set for heartbeat")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Write failed on normal task queue", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)

		writeErr := errors.New("write failed")
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, writeErr)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Commands:  s.UpdateAcceptCompleteCommands(tv),
				Messages:  s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
			},
		})
		s.ErrorIs(err, writeErr)

		s.Nil(wfContext.(*workflow.ContextImpl).MutableState, "mutable state must be cleared")

		// VERIFY: Context metadata set even when write fails (transaction close is attempted)
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set even when write fails")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set even when write fails")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Write failed after accepting Update and completing workflow", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)

		writeErr := errors.New("write failed")
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, writeErr)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Commands: append(s.UpdateAcceptCommands(tv), &commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
						CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
					},
				}),
				Messages: s.UpdateAcceptMessages(tv, updRequestMsg),
				Identity: tv.Any().String(),
			},
		})
		s.ErrorIs(err, writeErr)
		s.Nil(wfContext.(*workflow.ContextImpl).MutableState, "mutable state must be cleared")

		// The caller still holds the cleared Update. Acceptance was never durable, so the
		// waiter must be released with a retryable error instead of soft-timing out at ADMITTED.
		// A zero soft timeout makes this deterministic: only an already settled future can return the error.
		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED, time.Duration(0))
		s.ErrorIs(err, update.AbortedByServerErr)
		s.Nil(updStatus)
	})

	s.Run("Write failed on sticky task queue", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)

		writeErr := serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_PERSISTENCE_STORAGE_LIMIT, "write failed")
		// First write of MS
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, writeErr)
		// Second write of MS to clear stickiness
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         s.UpdateAcceptCompleteCommands(tv),
				Messages:         s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				Identity:         tv.Any().String(),
				StickyAttributes: tv.StickyExecutionAttributes(tv.Any().InfiniteTimeout().AsDuration()),
			},
		})
		s.ErrorIs(err, writeErr)

		s.Nil(wfContext.(*workflow.ContextImpl).MutableState, "mutable state must be cleared")

		// VERIFY: Context metadata set even when sticky write fails
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set even when sticky write fails")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set even when sticky write fails")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("GetHistory failed", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.mockNamespaceCache.EXPECT().GetNamespaceName(tv.NamespaceID()).Return(tv.NamespaceName(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)
		writtenHistoryCh := s.captureWrittenHistory(1)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		readHistoryErr := errors.New("get history failed")
		s.mockExecutionMgr.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(nil, readHistoryErr)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:                  serializedTaskToken,
				Commands:                   s.UpdateAcceptCompleteCommands(tv),
				Messages:                   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				Identity:                   tv.Any().String(),
				ReturnNewWorkflowTask:      true,
				ForceCreateNewWorkflowTask: true,
			},
		})
		s.ErrorIs(err, readHistoryErr)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
		s.ProtoEqual(payloads.EncodeString("success-result-of-"+tv.UpdateID()), updStatus.Outcome.GetSuccess())

		s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled // Speculative WFT events are persisted on WFT completion.
  3 WorkflowTaskStarted // Speculative WFT events are persisted on WFT completion.
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted
  7 WorkflowTaskScheduled
  8 WorkflowTaskStarted`, <-writtenHistoryCh)

		// VERIFY: Context metadata set even when ReadHistoryBranch fails
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set even when ReadHistoryBranch fails")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set even when ReadHistoryBranch fails")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Discard speculative WFT with events", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)
		// Expect only 2 calls to UpdateWorkflowExecution: for timer started and timer fired events but not Update or WFT events.
		writtenHistoryCh := s.captureWrittenHistory(2)
		ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		_, _, err = ms.AddTimerStartedEvent(
			1,
			&commandpb.StartTimerCommandAttributes{
				TimerId:            tv.TimerID(),
				StartToFireTimeout: tv.Any().InfiniteTimeout(),
			},
		)
		s.NoError(err)
		err = wfContext.UpdateWorkflowExecutionAsActive(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		s.EqualHistoryEvents(`
  2 TimerStarted
`, <-writtenHistoryCh)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err = s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Messages:  s.UpdateRejectMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
				Capabilities: &workflowservice.RespondWorkflowTaskCompletedRequest_Capabilities{
					DiscardSpeculativeWorkflowTaskWithEvents: true,
				},
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
		s.Equal("rejection-of-"+tv.UpdateID(), updStatus.Outcome.GetFailure().GetMessage())

		ms, err = wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		_, err = ms.AddTimerFiredEvent(tv.TimerID())
		s.NoError(err)
		err = wfContext.UpdateWorkflowExecutionAsActive(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		s.EqualHistoryEvents(`
  3 TimerFired // No WFT events in between 2 and 3.
`, <-writtenHistoryCh)

		// VERIFY: Context metadata set for discard speculative WFT case
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set when discarding speculative WFT")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set when discarding speculative WFT")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})

	s.Run("Do not discard speculative WFT with more than 10 events", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext := s.createStartedWorkflow(tv)
		// Expect 2 calls to UpdateWorkflowExecution: for timer started and WFT events.
		writtenHistoryCh := s.captureWrittenHistory(2)
		ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		for i := range 11 {
			_, _, err = ms.AddTimerStartedEvent(
				1,
				&commandpb.StartTimerCommandAttributes{
					TimerId:            tv.WithTimerIDNumber(i).TimerID(),
					StartToFireTimeout: tv.Any().InfiniteTimeout(),
				},
			)
			s.NoError(err)
		}
		err = wfContext.UpdateWorkflowExecutionAsActive(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		s.EqualHistoryEvents(`
  2 TimerStarted
  3 TimerStarted
  4 TimerStarted
  5 TimerStarted
  6 TimerStarted
  7 TimerStarted
  8 TimerStarted
  9 TimerStarted
 10 TimerStarted
 11 TimerStarted
 12 TimerStarted
`, <-writtenHistoryCh)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err = s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Messages:  s.UpdateRejectMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
				Capabilities: &workflowservice.RespondWorkflowTaskCompletedRequest_Capabilities{
					DiscardSpeculativeWorkflowTaskWithEvents: true,
				},
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
		s.Equal("rejection-of-"+tv.UpdateID(), updStatus.Outcome.GetFailure().GetMessage())

		s.EqualHistoryEvents(`
 13 WorkflowTaskScheduled // WFT events were created even if it was a rejection (because number of events > 10).
 14 WorkflowTaskStarted
 15 WorkflowTaskCompleted
`, <-writtenHistoryCh)

		// VERIFY: Context metadata set when NOT discarding speculative WFT (>10 events)
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set when keeping speculative WFT")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set when keeping speculative WFT")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) TestForceCreateNewWorkflowTaskOnPausedWorkflow() {
	s.Run("Returns error when workflow is paused and ForceCreateNewWorkflowTask is true", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		wfContext, serializedTaskToken := s.createPausedWorkflowWithWFT(tv)

		ms, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		s.True(ms.IsWorkflowExecutionStatusPaused())

		ctx := contextutil.WithMetadataContext(context.Background())

		_, err = s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:                  serializedTaskToken,
				Identity:                   tv.Any().String(),
				ForceCreateNewWorkflowTask: true,
			},
		})
		s.Error(err)
		var failedPrecondition *serviceerror.FailedPrecondition
		s.ErrorAs(err, &failedPrecondition)
		s.Contains(err.Error(), "Workflow is paused and force create new workflow task is not allowed")

		// VERIFY: Context metadata set even when paused workflow returns error
		contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
		s.True(ok, "context workflow type MUST be set even for paused workflow error")
		s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

		contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
		s.True(ok, "context task queue MUST be set even for paused workflow error")
		s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) TestVersioningBehaviorNormalization() {
	for _, tc := range []struct {
		name              string
		behavior          enumspb.VersioningBehavior
		deployment        *deploymentpb.Deployment
		deploymentOptions *deploymentpb.WorkerDeploymentOptions
		expectedBehavior  enumspb.VersioningBehavior
	}{
		{
			name:              "unversioned pinned",
			behavior:          enumspb.VERSIONING_BEHAVIOR_PINNED,
			deploymentOptions: &deploymentpb.WorkerDeploymentOptions{WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_UNVERSIONED},
			expectedBehavior:  enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
		{
			name:              "unversioned auto-upgrade",
			behavior:          enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE,
			deploymentOptions: &deploymentpb.WorkerDeploymentOptions{WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_UNVERSIONED},
			expectedBehavior:  enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
		{
			name:     "versioned pinned",
			behavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
			deploymentOptions: &deploymentpb.WorkerDeploymentOptions{
				DeploymentName:       "deployment",
				BuildId:              "build-id",
				WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
			},
			expectedBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
		},
		{
			name:             "missing deployment metadata",
			behavior:         enumspb.VERSIONING_BEHAVIOR_PINNED,
			expectedBehavior: enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
		{
			name:             "invalid legacy deployment",
			behavior:         enumspb.VERSIONING_BEHAVIOR_PINNED,
			deployment:       &deploymentpb.Deployment{BuildId: "build-id"},
			expectedBehavior: enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
		{
			name:             "valid legacy deployment",
			behavior:         enumspb.VERSIONING_BEHAVIOR_PINNED,
			deployment:       &deploymentpb.Deployment{SeriesName: "deployment", BuildId: "build-id"},
			expectedBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
		},
		{
			name:              "unversioned takes precedence over legacy deployment",
			behavior:          enumspb.VERSIONING_BEHAVIOR_PINNED,
			deployment:        &deploymentpb.Deployment{SeriesName: "deployment", BuildId: "build-id"},
			deploymentOptions: &deploymentpb.WorkerDeploymentOptions{WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_UNVERSIONED},
			expectedBehavior:  enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED,
		},
	} {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()

			_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)
			writtenHistoryCh := s.captureWrittenHistory(1)

			_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:          serializedTaskToken,
					Identity:           tv.Any().String(),
					VersioningBehavior: tc.behavior,
					Deployment:         tc.deployment, //nolint:staticcheck // SA1019: worker versioning v0.30
					DeploymentOptions:  tc.deploymentOptions,
				},
			})
			s.Require().NoError(err)

			historyEvents := await.Rcv(s.T(), writtenHistoryCh)
			s.Require().Len(historyEvents, 1)
			s.Require().Equal(
				tc.expectedBehavior,
				historyEvents[0].GetWorkflowTaskCompletedEventAttributes().GetVersioningBehavior(),
			)
		})
	}
}

func (s *WorkflowTaskCompletedHandlerSuite) TestVersioningBehaviorWithoutWorkerVersioningModeIsRejected() {
	for _, tc := range []struct {
		name           string
		versioningMode enumspb.WorkerVersioningMode
	}{
		{name: "unspecified versioning mode"},
		{name: "unknown versioning mode", versioningMode: enumspb.WorkerVersioningMode(99)},
	} {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()

			_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)
			_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:          serializedTaskToken,
					Identity:           tv.Any().String(),
					VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
					DeploymentOptions: &deploymentpb.WorkerDeploymentOptions{
						WorkerVersioningMode: tc.versioningMode,
					},
				},
			})
			var invalidArgument *serviceerror.InvalidArgument
			s.Require().ErrorAs(err, &invalidArgument)
		})
	}
}

func (s *WorkflowTaskCompletedHandlerSuite) TestHandleBufferedQueries() {
	constructQueryResults := func(ids []string, resultSize int) map[string]*querypb.WorkflowQueryResult {
		results := make(map[string]*querypb.WorkflowQueryResult)
		for _, id := range ids {
			results[id] = &querypb.WorkflowQueryResult{
				ResultType: enumspb.QUERY_RESULT_TYPE_ANSWERED,
				Answer:     payloads.EncodeBytes(make([]byte, resultSize)),
			}
		}
		return results
	}

	constructQueryRegistry := func(numQueries int) historyi.QueryRegistry {
		queryRegistry := workflow.NewQueryRegistry()
		for range numQueries {
			queryRegistry.BufferQuery(&querypb.WorkflowQuery{})
		}
		return queryRegistry
	}

	assertQueryCounts := func(queryRegistry historyi.QueryRegistry, buffered, completed, unblocked, failed int) {
		s.Len(queryRegistry.GetBufferedIDs(), buffered)
		s.Len(queryRegistry.GetCompletedIDs(), completed)
		s.Len(queryRegistry.GetUnblockedIDs(), unblocked)
		s.Len(queryRegistry.GetFailedIDs(), failed)
	}

	setupBufferedQueriesMocks := func() (historyi.QueryRegistry, *historyi.MockMutableState) {
		queryRegistry := constructQueryRegistry(10)
		mockMutableState := historyi.NewMockMutableState(s.controller)
		mockMutableState.EXPECT().GetQueryRegistry().Return(queryRegistry)
		mockMutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
			WorkflowId: tests.WorkflowID,
		}).AnyTimes()
		mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
			RunId: tests.RunID,
		}).AnyTimes()
		return queryRegistry, mockMutableState
	}

	s.Run("New WorkflowTask", func() {
		queryRegistry, mockMutableState := setupBufferedQueriesMocks()
		assertQueryCounts(queryRegistry, 10, 0, 0, 0)
		queryResults := constructQueryResults(queryRegistry.GetBufferedIDs()[0:5], 10)
		s.workflowTaskCompletedHandler.handleBufferedQueries(mockMutableState, queryResults, true, tests.GlobalNamespaceEntry)
		assertQueryCounts(queryRegistry, 5, 5, 0, 0)
	})

	s.Run("No New WorkflowTask", func() {
		queryRegistry, mockMutableState := setupBufferedQueriesMocks()
		assertQueryCounts(queryRegistry, 10, 0, 0, 0)
		queryResults := constructQueryResults(queryRegistry.GetBufferedIDs()[0:5], 10)
		s.workflowTaskCompletedHandler.handleBufferedQueries(mockMutableState, queryResults, false, tests.GlobalNamespaceEntry)
		assertQueryCounts(queryRegistry, 0, 5, 5, 0)
	})

	s.Run("Query Too Large", func() {
		queryRegistry, mockMutableState := setupBufferedQueriesMocks()
		assertQueryCounts(queryRegistry, 10, 0, 0, 0)
		bufferedIDs := queryRegistry.GetBufferedIDs()
		queryResults := constructQueryResults(bufferedIDs[0:5], 10)
		largeQueryResults := constructQueryResults(bufferedIDs[5:10], 10*1024*1024)
		maps.Copy(queryResults, largeQueryResults)
		s.workflowTaskCompletedHandler.handleBufferedQueries(mockMutableState, queryResults, false, tests.GlobalNamespaceEntry)
		assertQueryCounts(queryRegistry, 0, 5, 0, 5)
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) testAcceptCompleteWithWorkerDeploymentMetrics(
	breakdownMetricsByBuildID bool,
) {
	s.workflowTaskCompletedHandler.config.BreakdownMetricsByBuildID =
		dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(breakdownMetricsByBuildID)

	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
	wfContext := s.createStartedWorkflow(tv)
	writtenHistoryCh := s.captureWrittenHistory(1)

	_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
	s.NoError(err)

	updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
	s.NotNil(upd)

	// Use context with metadata to verify it's set via transaction close
	ctx := contextutil.WithMetadataContext(context.Background())

	_, err = s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: tv.NamespaceID().String(),
		CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
			TaskToken:         serializedTaskToken,
			Commands:          s.UpdateAcceptCompleteCommands(tv),
			Messages:          s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
			Identity:          tv.Any().String(),
			DeploymentOptions: tv.WorkerDeploymentOptions(true),
		},
	})
	s.NoError(err)

	updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
	s.NoError(err)
	s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())
	s.ProtoEqual(payloads.EncodeString("success-result-of-"+tv.UpdateID()), updStatus.Outcome.GetSuccess())

	s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled // Speculative WFT events are persisted on WFT completion.
  3 WorkflowTaskStarted // Speculative WFT events are persisted on WFT completion.
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted`, <-writtenHistoryCh)
	s.requireCounterHasWorkerDeploymentTags(metrics.WorkflowTasksCompleted.Name(), tv, breakdownMetricsByBuildID)

	// VERIFY: Context metadata set via transaction close (normal case WITH commands)
	contextWorkflowType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
	s.True(ok, "context workflow type MUST be set in normal case with commands")
	s.Equal(tv.WorkflowType().GetName(), contextWorkflowType)

	contextTaskQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
	s.True(ok, "context task queue MUST be set in normal case with commands")
	s.Equal(tv.TaskQueue().GetName(), contextTaskQueue)
}

func (s *WorkflowTaskCompletedHandlerSuite) captureWrittenHistory(n int) <-chan []*historypb.HistoryEvent {
	writtenHistoryCh := make(chan []*historypb.HistoryEvent, n)
	s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
		var wfEvents []*persistence.WorkflowEvents
		if len(request.UpdateWorkflowEvents) > 0 {
			wfEvents = request.UpdateWorkflowEvents
		} else {
			wfEvents = request.NewWorkflowEvents
		}

		var historyEvents []*historypb.HistoryEvent
		for _, uwe := range wfEvents {
			historyEvents = append(historyEvents, uwe.Events...)
		}
		writtenHistoryCh <- historyEvents
		return tests.UpdateWorkflowExecutionResponse, nil
	}).Times(n)

	return writtenHistoryCh
}

func (s *WorkflowTaskCompletedHandlerSuite) requireCounterHasWorkerDeploymentTags(
	metricName string,
	tv *testvars.TestVars,
	breakdownMetricsByBuildID bool,
) {
	expectedDeploymentName := ""
	expectedBuildID := ""
	if breakdownMetricsByBuildID {
		expectedDeploymentName = tv.DeploymentSeries()
		expectedBuildID = tv.BuildID()
	}

	counters := s.mockShard.Resource.MetricsScope.(tally.TestScope).Snapshot().Counters()
	for _, counter := range counters {
		if counter.Name() != "test."+metricName {
			continue
		}
		tags := counter.Tags()
		if tags["worker_deployment_name"] == expectedDeploymentName &&
			tags["worker_build_id"] == expectedBuildID {
			return
		}
	}
	s.Failf("metric not found", "%s does not have the expected Worker Deployment tags", metricName)
}

func (s *WorkflowTaskCompletedHandlerSuite) createStartedWorkflow(tv *testvars.TestVars) historyi.WorkflowContext {
	ms := workflow.TestLocalMutableState(s.workflowTaskCompletedHandler.shardContext, s.mockEventsCache, tv.Namespace(),
		tv.WorkflowID(), tv.RunID(), log.NewTestLogger())

	startRequest := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		Input:                    tv.Any().Payloads(),
		WorkflowExecutionTimeout: tv.Any().InfiniteTimeout(),
		WorkflowRunTimeout:       tv.Any().InfiniteTimeout(),
		WorkflowTaskTimeout:      tv.Any().InfiniteTimeout(),
		Identity:                 tv.ClientIdentity(),
	}

	_, _ = ms.AddWorkflowExecutionStartedEvent(
		tv.WorkflowExecution(),
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:             1,
			NamespaceId:         tv.NamespaceID().String(),
			StartRequest:        startRequest,
			ParentExecutionInfo: nil,
		},
	)

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, request *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			return &persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(ctx, ms)}, nil
		}).AnyTimes()

	// Create WF context in the cache and load MS for it.
	wfContext, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
		metrics.AddMetricsContext(context.Background()),
		s.mockShard,
		tv.NamespaceID(),
		tv.WorkflowExecution(),
		locks.PriorityHigh,
	)
	s.NoError(err)
	s.NotNil(wfContext)

	loadedMS, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
	s.NoError(err)
	s.NotNil(loadedMS)
	release(nil)

	return wfContext
}

func (s *WorkflowTaskCompletedHandlerSuite) createSentUpdate(tv *testvars.TestVars, wfContext historyi.WorkflowContext) (*protocolpb.Message, *update.Update, []byte) {
	ctx := context.Background()

	ms, err := wfContext.LoadMutableState(ctx, s.workflowTaskCompletedHandler.shardContext)
	s.NoError(err)

	// 1. Create speculative WFT for update.
	wt, _ := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	_, _, _ = ms.AddWorkflowTaskStartedEvent(
		wt.ScheduledEventID,
		tv.RunID(),
		tv.StickyTaskQueue(),
		tv.Any().String(),
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	taskToken := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      tv.NamespaceID().String(),
		WorkflowId:       tv.WorkflowID(),
		RunId:            tv.RunID(),
		ScheduledEventId: wt.ScheduledEventID,
	}
	serializedTaskToken, err := taskToken.Marshal()
	s.NoError(err)

	// 2. Create update.
	upd, alreadyExisted, err := wfContext.UpdateRegistry(ctx).FindOrCreate(ctx, tv.UpdateID())
	s.False(alreadyExisted)
	s.NoError(err)

	updReq := &updatepb.Request{
		Meta: &updatepb.Meta{UpdateId: tv.UpdateID()},
		Input: &updatepb.Input{
			Name: tv.HandlerName(),
			Args: payloads.EncodeString("args-value-of-" + tv.UpdateID()),
		}}

	eventStore := workflow.WithEffects(effect.Immediate(ctx), ms)

	err = upd.Admit(updReq, eventStore)
	s.NoError(err)

	seqID := &protocolpb.Message_EventId{EventId: tv.Any().EventID()}
	msg := upd.Send(false, seqID)
	s.NotNil(msg)

	updRequestMsg := &protocolpb.Message{
		Id:                 tv.Any().String(),
		ProtocolInstanceId: tv.UpdateID(),
		SequencingId:       seqID,
		Body:               protoutils.MarshalAny(s.T(), updReq),
	}

	return updRequestMsg, upd, serializedTaskToken
}

func (s *WorkflowTaskCompletedHandlerSuite) createPausedWorkflowWithWFT(tv *testvars.TestVars) (historyi.WorkflowContext, []byte) {
	ms := workflow.TestLocalMutableState(s.workflowTaskCompletedHandler.shardContext, s.mockEventsCache, tv.Namespace(),
		tv.WorkflowID(), tv.RunID(), log.NewTestLogger())

	startRequest := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		Input:                    tv.Any().Payloads(),
		WorkflowExecutionTimeout: tv.Any().InfiniteTimeout(),
		WorkflowRunTimeout:       tv.Any().InfiniteTimeout(),
		WorkflowTaskTimeout:      tv.Any().InfiniteTimeout(),
		Identity:                 tv.ClientIdentity(),
	}

	_, _ = ms.AddWorkflowExecutionStartedEvent(
		tv.WorkflowExecution(),
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:             1,
			NamespaceId:         tv.NamespaceID().String(),
			StartRequest:        startRequest,
			ParentExecutionInfo: nil,
		},
	)

	// Complete the first workflow task to transition state to Running.
	wt, _ := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	_, _, _ = ms.AddWorkflowTaskStartedEvent(
		wt.ScheduledEventID,
		tv.RunID(),
		tv.TaskQueue(),
		tv.Any().String(),
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	_, _ = ms.AddWorkflowTaskCompletedEvent(wt, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity: tv.Any().String(),
	}, historyi.WorkflowTaskCompletionLimits{MaxResetPoints: 10, MaxSearchAttributeValueSize: 2048})

	// Add a speculative WFT before pausing.
	wt2, _ := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	_, _, _ = ms.AddWorkflowTaskStartedEvent(
		wt2.ScheduledEventID,
		tv.RunID(),
		tv.StickyTaskQueue(),
		tv.Any().String(),
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	taskToken := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      tv.NamespaceID().String(),
		WorkflowId:       tv.WorkflowID(),
		RunId:            tv.RunID(),
		ScheduledEventId: wt2.ScheduledEventID,
	}
	serializedTaskToken, err := taskToken.Marshal()
	s.NoError(err)

	// Pause the workflow
	_, err = ms.AddWorkflowExecutionPausedEvent("test-identity", "test-reason", tv.Any().String())
	s.NoError(err)
	s.True(ms.IsWorkflowExecutionStatusPaused())
	ms.FlushBufferedEvents()

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, request *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			return &persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(context.Background(), ms)}, nil
		}).AnyTimes()

	wfContext, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
		metrics.AddMetricsContext(context.Background()),
		s.mockShard,
		tv.NamespaceID(),
		tv.WorkflowExecution(),
		locks.PriorityHigh,
	)
	s.NoError(err)
	s.NotNil(wfContext)

	loadedMS, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
	s.NoError(err)
	s.NotNil(loadedMS)
	release(nil)

	return wfContext, serializedTaskToken
}

func (s *WorkflowTaskCompletedHandlerSuite) TestWorkflowTaskCompletionPagination() {
	s.Run("Single page completion unchanged when pagination enabled", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext := s.createStartedWorkflow(tv)
		_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)
		writtenHistoryCh := s.captureWrittenHistory(1)

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken: serializedTaskToken,
				Commands:  s.UpdateAcceptCompleteCommands(tv),
				Messages:  s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				Identity:  tv.Any().String(),
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())

		s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted`, <-writtenHistoryCh)
	})

	s.Run("Two page completion merges commands", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext := s.createStartedWorkflow(tv)
		_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)
		writtenHistoryCh := s.captureWrittenHistory(1)

		// Page 0: intermediate, carries the accept command only
		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         s.UpdateAcceptCommands(tv),
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		// Final page: carries the complete command and the messages
		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				Commands:   s.UpdateCompleteCommands(tv),
				Messages:   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				PageNumber: 1,
				Identity:   tv.Any().String(),
			},
		})
		s.NoError(err)

		updStatus, err := upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED, time.Duration(0))
		s.NoError(err)
		s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED.String(), updStatus.Stage.String())

		s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted`, <-writtenHistoryCh)
	})

	s.Run("Merged pages stay reserved until the transaction is persisted", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		// The workflow context takes the shard's metrics handler when it is created.
		metricsHandler := metricstest.NewCaptureHandler()
		capture := metricsHandler.StartCapture()
		defer metricsHandler.StopCapture(capture)
		s.mockShard.SetMetricsHandler(metricsHandler)
		inflightBytes := func() float64 {
			recordings := capture.SnapshotMetric(metrics.WorkflowTaskCompletionBufferInflightBytes.Name())
			s.Require().NotEmpty(recordings)
			return recordings[len(recordings)-1].Value.(float64)
		}

		wfContext := s.createStartedWorkflow(tv)
		_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         s.UpdateAcceptCommands(tv),
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)
		reserved := inflightBytes()
		s.Positive(reserved)

		var inflightAtPersist float64
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
				inflightAtPersist = inflightBytes()
				return tests.UpdateWorkflowExecutionResponse, nil
			}).Times(1)

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				Commands:   s.UpdateCompleteCommands(tv),
				Messages:   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				PageNumber: 1,
				Identity:   tv.Any().String(),
			},
		})
		s.NoError(err)
		s.InDelta(reserved, inflightAtPersist, 0, "merged pages must stay reserved while the transaction is persisted")
		s.Zero(inflightBytes(), "merged pages must be released once the transaction is persisted")
	})

	s.Run("Buffer lost on eviction between pages", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		wfContext.Clear()

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				PageNumber: 1,
				Identity:   tv.Any().String(),
			},
		})
		s.Error(err)
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Buffer cleared when the workflow task times out", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		taskToken := &tokenspb.Task{}
		s.NoError(taskToken.Unmarshal(serializedTaskToken))

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		// Time out the started workflow task
		ctx := context.Background()
		s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
			Return(tests.UpdateWorkflowExecutionResponse, nil).AnyTimes()
		ms, err := wfContext.LoadMutableState(ctx, s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		startedWFT := ms.GetStartedWorkflowTask()
		s.NotNil(startedWFT)
		_, err = ms.AddWorkflowTaskTimedOutEvent(startedWFT)
		s.NoError(err)
		s.NoError(wfContext.UpdateWorkflowExecutionAsActive(ctx, s.workflowTaskCompletedHandler.shardContext))

		// A late final page referencing the timed-out workflow task must be reported as
		// buffer-lost, not silently merged against a stale buffer.
		_, _, err = wfContext.GetMergedTaskCompletionPages(
			taskToken.GetScheduledEventId(),
			taskToken.Attempt,
			&workflowservice.RespondWorkflowTaskCompletedRequest{PageNumber: 1},
		)
		s.Error(err)
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Buffer cleared when the workflow is closed", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		taskToken := &tokenspb.Task{}
		s.NoError(taskToken.Unmarshal(serializedTaskToken))

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		// Close the workflow (run timeout)
		ctx := context.Background()
		s.mockExecutionMgr.EXPECT().SetWorkflowExecution(gomock.Any(), gomock.Any()).
			Return(&persistence.SetWorkflowExecutionResponse{}, nil).AnyTimes()
		ms, err := wfContext.LoadMutableState(ctx, s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)
		s.NoError(workflow.TimeoutWorkflow(ms, enumspb.RETRY_STATE_TIMEOUT, ""))
		s.NoError(wfContext.SubmitClosedWorkflowSnapshot(ctx, s.workflowTaskCompletedHandler.shardContext, historyi.TransactionPolicyActive))

		// A late final page referencing the closed WFT must be reported as
		// buffer lost, not silently merged against a stale buffer.
		_, _, err = wfContext.GetMergedTaskCompletionPages(
			taskToken.GetScheduledEventId(),
			taskToken.Attempt,
			&workflowservice.RespondWorkflowTaskCompletedRequest{PageNumber: 1},
		)
		s.Error(err)
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Buffer lost when an intermediate page is missing", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.NoError(err)
		s.NotNil(resp)

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				PageNumber: 2,
				Identity:   tv.Any().String(),
			},
		})
		s.Error(err)
		var bufferLost *serviceerror.WorkflowTaskCompletionBufferLost
		s.ErrorAs(err, &bufferLost)
	})

	s.Run("Duplicate intermediate page is idempotent", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		wfContext := s.createStartedWorkflow(tv)
		_, err := wfContext.LoadMutableState(context.Background(), s.workflowTaskCompletedHandler.shardContext)
		s.NoError(err)

		updRequestMsg, upd, serializedTaskToken := s.createSentUpdate(tv, wfContext)
		s.NotNil(upd)
		writtenHistoryCh := s.captureWrittenHistory(1)

		for range 2 {
			resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:        serializedTaskToken,
					Commands:         s.UpdateAcceptCompleteCommands(tv),
					IntermediatePage: true,
					PageNumber:       0,
					Identity:         tv.Any().String(),
				},
			})
			s.NoError(err)
			s.NotNil(resp)
		}

		_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:  serializedTaskToken,
				Messages:   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
				PageNumber: 1,
				Identity:   tv.Any().String(),
			},
		})
		s.NoError(err)

		s.EqualHistoryEvents(`
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 WorkflowExecutionUpdateCompleted`, <-writtenHistoryCh)
	})

	s.Run("Empty intermediate page is rejected", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.Error(err)
		var invalidArg *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArg)
	})

	s.Run("Per workflow buffer overflow terminates the workflow", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return true }

		// Set a small limit, any non-empty page exceeds it.
		s.workflowTaskCompletedHandler.config.WorkflowTaskCompletionBufferSizeLimit = func(string) int { return 1 }

		_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)
		writtenHistoryCh := s.captureWrittenHistory(1)

		_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:         serializedTaskToken,
				Commands:          []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage:  true,
				PageNumber:        0,
				Identity:          tv.Any().String(),
				DeploymentOptions: tv.WorkerDeploymentOptions(true),
			},
		})
		s.Error(err)
		var invalidArg *serviceerror.InvalidArgument
		s.ErrorAs(err, &invalidArg)

		s.EqualHistoryEvents(`
  4 WorkflowTaskFailed
  5 WorkflowExecutionTerminated`, <-writtenHistoryCh)
		s.requireCounterHasWorkerDeploymentTags(metrics.FailedWorkflowTasksCounter.Name(), tv, true)
	})

	s.Run("Pagination request rejected when pagination is disabled", func() {
		tv := testvars.New(s.T())
		tv = tv.WithRunID(tv.Any().RunID())
		s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
		s.workflowTaskCompletedHandler.config.EnableWorkflowTaskCompletionPagination = func(string) bool { return false }

		_, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)

		_, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
			NamespaceId: tv.NamespaceID().String(),
			CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
				TaskToken:        serializedTaskToken,
				Commands:         []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER}},
				IntermediatePage: true,
				PageNumber:       0,
				Identity:         tv.Any().String(),
			},
		})
		s.Error(err)
		var failedPrecondition *serviceerror.FailedPrecondition
		s.ErrorAs(err, &failedPrecondition)
		s.ErrorContains(err, "pagination is disabled")
	})
}

func (s *WorkflowTaskCompletedHandlerSuite) createStartedWorkflowWithStartedWFT(tv *testvars.TestVars) (historyi.WorkflowContext, []byte) {
	ms := workflow.TestLocalMutableState(s.workflowTaskCompletedHandler.shardContext, s.mockEventsCache, tv.Namespace(),
		tv.WorkflowID(), tv.RunID(), log.NewTestLogger())

	startRequest := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		Input:                    tv.Any().Payloads(),
		WorkflowExecutionTimeout: tv.Any().InfiniteTimeout(),
		WorkflowRunTimeout:       tv.Any().InfiniteTimeout(),
		WorkflowTaskTimeout:      tv.Any().InfiniteTimeout(),
		Identity:                 tv.ClientIdentity(),
	}

	_, _ = ms.AddWorkflowExecutionStartedEvent(
		tv.WorkflowExecution(),
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:      1,
			NamespaceId:  tv.NamespaceID().String(),
			StartRequest: startRequest,
		},
	)

	wt, _ := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	_, _, _ = ms.AddWorkflowTaskStartedEvent(
		wt.ScheduledEventID,
		tv.RunID(),
		tv.TaskQueue(),
		tv.Any().String(),
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)

	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, request *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			return &persistence.GetWorkflowExecutionResponse{State: workflow.TestCloneToProto(ctx, ms)}, nil
		}).AnyTimes()

	wfContext, release, err := s.workflowCache.GetOrCreateWorkflowExecution(
		metrics.AddMetricsContext(context.Background()),
		s.mockShard,
		tv.NamespaceID(),
		tv.WorkflowExecution(),
		locks.PriorityHigh,
	)
	s.NoError(err)
	s.NotNil(wfContext)

	loadedMS, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
	s.NoError(err)
	s.NotNil(loadedMS)
	release(nil)

	taskToken := &tokenspb.Task{
		Attempt:          1,
		NamespaceId:      tv.NamespaceID().String(),
		WorkflowId:       tv.WorkflowID(),
		RunId:            tv.RunID(),
		ScheduledEventId: wt.ScheduledEventID,
	}
	serializedTaskToken, err := taskToken.Marshal()
	s.NoError(err)

	return wfContext, serializedTaskToken
}

/*
TestSessionCompletionDestination tests sticky attributes on the completion of a workflow bound to a session worker:
 1. Start a workflow task and bind the workflow to single-session or multi-session worker queue S.
 2. Accept a completion naming S as its sticky queue, as SDKs complete, and one without sticky attributes, as with the
    sticky cache disabled. Reject one requesting another destination.
 3. Preserve the binding and sticky destination S in every case.
*/
func (s *WorkflowTaskCompletedHandlerSuite) TestSessionCompletionDestination() {
	for _, tc := range []struct {
		mode      string
		exclusive bool
	}{{mode: "single-session", exclusive: true}, {mode: "multi-session"}} {
		for _, destination := range []string{"S", "no sticky attributes", "other"} {
			s.Run(tc.mode+"/"+destination, func() {
				tv := testvars.New(s.T())
				tv = tv.WithRunID(tv.Any().RunID())
				s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
				wfContext := s.createStartedWorkflow(tv)
				_, _, token := s.createSentUpdate(tv, wfContext)
				ms, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
				s.Require().NoError(err)
				if tc.exclusive {
					s.Require().NoError(ms.BindExclusiveWorker("S"))
				} else {
					ms.GetExecutionInfo().SessionState = &persistencespb.SessionState{}
					ms.GetExecutionInfo().StickyTaskQueue = "S"
				}
				request := &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: token, Identity: "worker"}
				if destination != "no sticky attributes" {
					request.StickyAttributes = tv.StickyExecutionAttributes(time.Second)
					request.StickyAttributes.WorkerTaskQueue.Name = destination
				}
				_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
					NamespaceId: tv.NamespaceID().String(), CompleteRequest: request,
				})
				if destination == "other" {
					var invalid *serviceerror.InvalidArgument
					s.ErrorAs(err, &invalid)
				} else {
					s.Require().NoError(err)
				}
				s.Require().NotNil(ms.GetExecutionInfo().GetSessionState())
				s.Equal(tc.exclusive, ms.GetExecutionInfo().GetSessionState().GetExclusiveWorker())
				s.Equal("S", ms.GetExecutionInfo().GetStickyTaskQueue())
			})
		}
	}
}

/*
TestSingleSessionAutoUpgradeCompletionFails tests the versioning behaviors a workflow bound to a single-session worker
can complete with:
 1. Start a workflow task, optionally bind the workflow to the single-session worker S, and give it a versioning
    override.
 2. Complete the task with the behavior and worker versioning mode of the case.
 3. Fail it with FEATURE_DISABLED only when the bound workflow runs as auto-upgrade: declared by a versioned worker, or
    from an auto-upgrade override on any worker. Accept everything else.
*/
func (s *WorkflowTaskCompletedHandlerSuite) TestSingleSessionAutoUpgradeCompletionFails() {
	versioned := &deploymentpb.WorkerDeploymentOptions{
		DeploymentName: "deployment", BuildId: "build-id", WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
	}
	unversioned := &deploymentpb.WorkerDeploymentOptions{WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_UNVERSIONED}
	autoUpgradeOverride := &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_AutoUpgrade{AutoUpgrade: true}}
	pinnedOverride := &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_Pinned{Pinned: &workflowpb.VersioningOverride_PinnedOverride{
		Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
		Version:  &deploymentpb.WorkerDeploymentVersion{DeploymentName: "deployment", BuildId: "build-id"},
	}}}
	for _, tc := range []struct {
		name              string
		unbound           bool
		override          *workflowpb.VersioningOverride
		behavior          enumspb.VersioningBehavior
		deploymentOptions *deploymentpb.WorkerDeploymentOptions
		failed            bool
	}{
		{name: "pinned", behavior: enumspb.VERSIONING_BEHAVIOR_PINNED, deploymentOptions: versioned},
		{name: "unversioned", behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, deploymentOptions: unversioned},
		{name: "auto-upgrade", behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, deploymentOptions: versioned, failed: true},
		{name: "unbound auto-upgrade", unbound: true, behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, deploymentOptions: versioned},
		{name: "auto-upgrade override", override: autoUpgradeOverride,
			behavior: enumspb.VERSIONING_BEHAVIOR_PINNED, deploymentOptions: versioned, failed: true},
		{name: "pinned override over auto-upgrade", override: pinnedOverride,
			behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, deploymentOptions: versioned},
		{name: "auto-upgrade override on an unversioned worker", override: autoUpgradeOverride,
			behavior: enumspb.VERSIONING_BEHAVIOR_PINNED, deploymentOptions: unversioned, failed: true},
	} {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
			wfContext, serializedTaskToken := s.createStartedWorkflowWithStartedWFT(tv)
			ms, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
			s.Require().NoError(err)
			if !tc.unbound {
				s.Require().NoError(ms.BindExclusiveWorker("S"))
			}
			if tc.override != nil {
				ms.GetExecutionInfo().VersioningInfo = &workflowpb.WorkflowExecutionVersioningInfo{VersioningOverride: tc.override}
			}
			writtenHistoryCh := s.captureWrittenHistory(1)

			_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:          serializedTaskToken,
					Identity:           tv.Any().String(),
					VersioningBehavior: tc.behavior,
					DeploymentOptions:  tc.deploymentOptions,
				},
			})

			historyEvents := await.Rcv(s.T(), writtenHistoryCh)
			if !tc.failed {
				s.Require().NoError(err)
				s.Require().Equal(enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, historyEvents[0].GetEventType())
				return
			}
			var invalidArgument *serviceerror.InvalidArgument
			s.Require().ErrorAs(err, &invalidArgument)
			s.Require().Equal(enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED, historyEvents[0].GetEventType())
			s.Require().Equal(
				enumspb.WORKFLOW_TASK_FAILED_CAUSE_FEATURE_DISABLED,
				historyEvents[0].GetWorkflowTaskFailedEventAttributes().GetCause(),
			)
		})
	}
}

/*
TestNonExclusiveBindingSurvivesCompletion tests that a completion never moves or drops a non-exclusive binding:
 1. Start a workflow task with the session and sticky queue on worker queue X.
 2. Complete it with matching sticky attributes, without sticky attributes,
    or as a heartbeat that exceeds the workflow task heartbeat timeout.
 3. The bound worker and sticky queue stay X, with no sticky timeout.
*/
func (s *WorkflowTaskCompletedHandlerSuite) TestNonExclusiveBindingSurvivesCompletion() {
	for _, tc := range []struct {
		name              string
		stickyName        string
		heartbeatTimedOut bool
	}{
		{name: "matching sticky attributes", stickyName: "X"},
		{name: "no sticky attributes"},
		{name: "heartbeat timeout", stickyName: "X", heartbeatTimedOut: true},
	} {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
			s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil).AnyTimes()
			wfContext, token := s.createStartedWorkflowWithStartedWFT(tv)
			ms, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
			s.Require().NoError(err)
			ms.GetExecutionInfo().SessionState = &persistencespb.SessionState{}
			ms.GetExecutionInfo().StickyTaskQueue = "X"
			request := &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: token, Identity: "worker"}
			if tc.stickyName != "" {
				request.StickyAttributes = tv.StickyExecutionAttributes(3 * time.Second)
				request.StickyAttributes.WorkerTaskQueue.Name = tc.stickyName
			}
			if tc.heartbeatTimedOut {
				request.ForceCreateNewWorkflowTask = true
				original := s.workflowTaskCompletedHandler.config.WorkflowTaskHeartbeatTimeout
				s.workflowTaskCompletedHandler.config.WorkflowTaskHeartbeatTimeout = func(string) time.Duration { return 0 }
				defer func() { s.workflowTaskCompletedHandler.config.WorkflowTaskHeartbeatTimeout = original }()
			}

			_, err = s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(), CompleteRequest: request,
			})

			if tc.heartbeatTimedOut {
				s.ErrorContains(err, "workflow task heartbeat timeout")
			} else {
				s.Require().NoError(err)
			}
			s.Equal("X", ms.SessionWorkerQueue())
			s.Nil(ms.GetExecutionInfo().GetStickyScheduleToStartTimeout())
		})
	}
}

/*
TestSessionActivitiesWaitForBinding tests the workflow task a completion schedules for session activities that wait
for a worker to bind the workflow:
 1. Start a workflow task, give the workflow a pending session activity, and bind it to the multi-session worker S or
    leave it unbound (as after S refused the activity). Pause the workflow, or leave it running without one.
 2. Complete the task with ReturnNewWorkflowTask and no commands.
 3. An unbound running workflow with a pending session activity gets a new workflow task that is scheduled and not
    returned to the completing worker, so it goes through Matching and binds a worker. A bound, paused or session-free
    workflow gets none.
*/
func (s *WorkflowTaskCompletedHandlerSuite) TestSessionActivitiesWaitForBinding() {
	for _, tc := range []struct {
		name                     string
		bound                    bool
		paused                   bool
		noSessionActivity        bool
		schedulesNewWorkflowTask bool
	}{
		{name: "unbound", schedulesNewWorkflowTask: true},
		{name: "bound", bound: true},
		{name: "paused", paused: true},
		{name: "no session activity", noSessionActivity: true},
	} {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
			wfContext, token := s.createStartedWorkflowWithStartedWFT(tv)
			ms, err := wfContext.LoadMutableState(context.Background(), s.mockShard)
			s.Require().NoError(err)
			if !tc.noSessionActivity {
				ms.GetPendingActivityInfos()[100] = &persistencespb.ActivityInfo{
					ScheduledEventId: 100,
					ActivityId:       tv.ActivityID(),
					SessionState: &persistencespb.ActivitySessionState{
						Placement: &persistencespb.ActivitySessionState_WorkflowSession{WorkflowSession: &emptypb.Empty{}},
					},
				}
			}
			if tc.bound {
				ms.GetExecutionInfo().SessionState = &persistencespb.SessionState{}
				ms.GetExecutionInfo().StickyTaskQueue = "S"
			}
			if tc.paused {
				ms.GetExecutionState().Status = enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED
			}
			writtenHistoryCh := s.captureWrittenHistory(1)

			resp, err := s.workflowTaskCompletedHandler.Invoke(context.Background(), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:             token,
					Identity:              "worker",
					ReturnNewWorkflowTask: true,
				},
			})

			s.Require().NoError(err)
			historyEvents := await.Rcv(s.T(), writtenHistoryCh)
			s.Nil(resp.GetNewWorkflowTask())
			s.Nil(ms.GetStartedWorkflowTask())
			s.Equal(tc.schedulesNewWorkflowTask, ms.HasPendingWorkflowTask())
			if tc.schedulesNewWorkflowTask {
				s.Equal(enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, historyEvents[len(historyEvents)-1].GetEventType())
			}
		})
	}
}

func (s *WorkflowTaskCompletedHandlerSuite) expectNewWorkflowTaskResponse(tv *testvars.TestVars) {
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(tv.Namespace(), nil).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceName(tv.NamespaceID()).Return(tv.NamespaceName(), nil).AnyTimes()
	s.mockExecutionMgr.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(&persistence.ReadHistoryBranchResponse{}, nil).AnyTimes()
	visibilityMgr := manager.NewMockVisibilityManager(s.controller)
	visibilityMgr.EXPECT().GetIndexName().Return("").AnyTimes()
	s.workflowTaskCompletedHandler.persistenceVisibilityMgr = visibilityMgr
	s.mockShard.Resource.SearchAttributesProvider.EXPECT().GetSearchAttributes(gomock.Any(), false).
		Return(searchattribute.TestNameTypeMap(), nil).AnyTimes()
}

func (s *WorkflowTaskCompletedHandlerSuite) TestInlineWorkflowTaskKeepsWorkerControlQueue() {
	for _, workerControlQueue := range []string{"worker-control", ""} {
		s.Run("normal workflow task/"+workerControlQueue, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.expectNewWorkflowTaskResponse(tv)
			s.mockExecutionMgr.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(tests.UpdateWorkflowExecutionResponse, nil)
			wfContext := s.createStartedWorkflow(tv)
			updRequestMsg, _, serializedTaskToken := s.createSentUpdate(tv, wfContext)
			wfContext.(*workflow.ContextImpl).MutableState.GetExecutionInfo().WorkflowTaskWorkerControlQueue = workerControlQueue

			resp, err := s.workflowTaskCompletedHandler.Invoke(metrics.AddMetricsContext(context.Background()), &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:                  serializedTaskToken,
					Commands:                   s.UpdateAcceptCompleteCommands(tv),
					Messages:                   s.UpdateAcceptCompleteMessages(tv, updRequestMsg),
					Identity:                   tv.Any().String(),
					ReturnNewWorkflowTask:      true,
					ForceCreateNewWorkflowTask: true,
				},
			})
			s.NoError(err)
			s.NotNil(resp.GetNewWorkflowTask())

			newWorkflowTask := wfContext.(*workflow.ContextImpl).MutableState.GetStartedWorkflowTask()
			s.Equal(enumsspb.WORKFLOW_TASK_TYPE_NORMAL, newWorkflowTask.Type)
			s.Equal(workerControlQueue, newWorkflowTask.WorkerControlQueue)
		})

		s.Run("speculative workflow task/"+workerControlQueue, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			s.expectNewWorkflowTaskResponse(tv)
			wfContext := s.createStartedWorkflow(tv)
			updRequestMsg, _, serializedTaskToken := s.createSentUpdate(tv, wfContext)
			ms := wfContext.(*workflow.ContextImpl).MutableState
			ms.GetExecutionInfo().WorkflowTaskWorkerControlQueue = workerControlQueue

			// An update admitted while the workflow task is running makes the completion start a speculative task.
			ctx := metrics.AddMetricsContext(context.Background())
			nextUpd, _, err := wfContext.UpdateRegistry(ctx).FindOrCreate(ctx, "next-"+tv.UpdateID())
			s.NoError(err)
			s.NoError(nextUpd.Admit(
				&updatepb.Request{Meta: &updatepb.Meta{UpdateId: "next-" + tv.UpdateID()}, Input: &updatepb.Input{Name: tv.HandlerName()}},
				workflow.WithEffects(effect.Immediate(ctx), ms),
			))

			resp, err := s.workflowTaskCompletedHandler.Invoke(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
				NamespaceId: tv.NamespaceID().String(),
				CompleteRequest: &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken:             serializedTaskToken,
					Messages:              s.UpdateRejectMessages(tv, updRequestMsg),
					Identity:              tv.Any().String(),
					ReturnNewWorkflowTask: true,
				},
			})
			s.NoError(err)
			s.NotNil(resp.GetNewWorkflowTask())

			newWorkflowTask := wfContext.(*workflow.ContextImpl).MutableState.GetStartedWorkflowTask()
			s.Equal(enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE, newWorkflowTask.Type)
			s.Equal(workerControlQueue, newWorkflowTask.WorkerControlQueue)
		})
	}
}
