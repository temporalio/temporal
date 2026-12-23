package signalwithstartworkflow

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/testing/fakedata"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	signalWithStartWorkflowSuite struct {
		suite.Suite
		*require.Assertions

		controller     *gomock.Controller
		shardContext   *historyi.MockShardContext
		metricsHandler *metricstest.CaptureHandler
		logger         *testlogger.TestLogger

		namespaceID string
		workflowID  string

		currentContext       *historyi.MockWorkflowContext
		currentMutableState  *historyi.MockMutableState
		currentExecutionInfo *persistencespb.WorkflowExecutionInfo
		currentRunID         string
		timeSource           *clock.EventTimeSource
		config               *configs.Config
		executionState       *persistencespb.WorkflowExecutionState
	}
)

func TestSignalWithStartWorkflowSuite(t *testing.T) {
	s := new(signalWithStartWorkflowSuite)
	suite.Run(t, s)
}

func (s *signalWithStartWorkflowSuite) SetupSuite() {
}

func (s *signalWithStartWorkflowSuite) TearDownSuite() {
}

func (s *signalWithStartWorkflowSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.shardContext = historyi.NewMockShardContext(s.controller)

	s.namespaceID = uuid.New().String()
	s.workflowID = uuid.New().String()

	s.currentContext = historyi.NewMockWorkflowContext(s.controller)
	s.currentMutableState = historyi.NewMockMutableState(s.controller)
	s.currentRunID = uuid.New().String()
	s.timeSource = clock.NewEventTimeSource()
	s.metricsHandler = metricstest.NewCaptureHandler()
	s.logger = testlogger.NewTestLogger(s.T(), testlogger.FailOnExpectedErrorOnly)
	s.currentExecutionInfo = &persistencespb.WorkflowExecutionInfo{
		WorkflowId:    s.workflowID,
		ExecutionTime: timestamppb.New(s.timeSource.Now()),
	}

	s.config = tests.NewDynamicConfig()
	s.shardContext.EXPECT().GetConfig().Return(s.config).AnyTimes()
	s.shardContext.EXPECT().GetLogger().Return(s.logger).AnyTimes()
	s.shardContext.EXPECT().GetThrottledLogger().Return(s.logger).AnyTimes()
	s.shardContext.EXPECT().GetMetricsHandler().Return(s.metricsHandler).AnyTimes()
	s.shardContext.EXPECT().GetTimeSource().Return(s.timeSource).AnyTimes()

	s.currentMutableState.EXPECT().GetNamespaceEntry().Return(tests.GlobalNamespaceEntry).AnyTimes()
	s.currentMutableState.EXPECT().GetExecutionInfo().Return(s.currentExecutionInfo).AnyTimes()
	s.executionState = &persistencespb.WorkflowExecutionState{
		RunId: s.currentRunID,
	}
	s.currentMutableState.EXPECT().GetExecutionState().Return(s.executionState).AnyTimes()
}

func (s *signalWithStartWorkflowSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_WorkflowCloseAttempted() {
	ctx := context.Background()
	released := 0
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		func(error) { released++ },
		s.currentMutableState,
	)
	request := s.randomRequest()

	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(true)
	s.currentMutableState.EXPECT().HasStartedWorkflowTask().Return(true)

	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.ErrorIs(consts.ErrWorkflowClosing, err)
	s.Equal(1, released)
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_Dedup() {
	ctx := context.Background()
	released := 0
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		func(error) { released++ },
		s.currentMutableState,
	)
	request := s.randomRequest()
	request.Links = []*commonpb.Link{{}}

	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(true)
	capture := s.logger.StartCapture()

	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.NoError(err)
	s.Zero(released)
	capture.RequireContains(s.T(), testlogger.CapturedLogPattern{
		Level:   testlogger.Info,
		Message: "Signal deduplicated by request ID, links on this request not attached.",
		Tags: map[string]any{
			"wf-namespace": request.GetNamespace(),
			"wf-id":        request.GetWorkflowId(),
			"wf-run-id":    s.currentRunID,
			"request-id":   request.GetRequestId(),
			"link-count":   1,
		},
	})
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_BufferPaused() {
	s.pauseSignalsAtBufferedEvents(2)
	released := 0
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		func(error) { released++ },
		s.currentMutableState,
	)
	request := s.randomRequest()

	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(false)
	s.currentMutableState.EXPECT().HasStartedWorkflowTask().Return(true)
	s.currentMutableState.EXPECT().NumBufferedEvents().Return(2).AnyTimes()
	s.currentMutableState.EXPECT().SizeInBytesOfBufferedEvents().Return(0).AnyTimes()

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)

	// The signal is not recorded: the mock has no expectation for AddSignalRequested or for adding the event.
	err := signalWorkflow(
		interceptor.AddTelemetryContext(context.Background(), s.metricsHandler),
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.Require().ErrorIs(err, consts.ErrSignalBufferPaused)
	s.Equal(1, released)
	s.Equal([]*metricstest.CapturedRecording{{
		Value: int64(1),
		Tags: map[string]string{
			"namespace": tests.GlobalNamespaceEntry.Name().String(),
			"reason":    "max_events",
		},
	}}, capture.SnapshotMetric(metrics.SignalBufferPaused.Name()))
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_BufferPaused_DuplicateRequestID() {
	s.pauseSignalsAtBufferedEvents(2)
	released := 0
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		func(error) { released++ },
		s.currentMutableState,
	)
	request := s.randomRequest()
	request.Links = nil

	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(true)

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)

	err := signalWorkflow(
		interceptor.AddTelemetryContext(context.Background(), s.metricsHandler),
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.Require().NoError(err)
	s.Zero(released)
	s.Empty(capture.SnapshotMetric(metrics.SignalBufferPaused.Name()))
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_BufferPaused_SignalLimitFirst() {
	s.pauseSignalsAtBufferedEvents(2)
	s.config.MaximumSignalsPerExecution = dynamicconfig.GetIntPropertyFnFilteredByNamespace(3)
	s.currentExecutionInfo.SignalCount = 3
	released := 0
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		func(error) { released++ },
		s.currentMutableState,
	)

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)

	err := signalWorkflow(
		interceptor.AddTelemetryContext(context.Background(), s.metricsHandler),
		s.shardContext,
		currentWorkflowLease,
		s.randomRequest(),
	)
	s.Require().ErrorIs(err, consts.ErrSignalsLimitExceeded)
	s.Equal(1, released)
	s.Empty(capture.SnapshotMetric(metrics.SignalBufferPaused.Name()))
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_BufferPaused_ExemptSignal() {
	s.pauseSignalsAtBufferedEvents(2)
	ctx := context.Background()
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		wcache.NoopReleaseFn,
		s.currentMutableState,
	)
	request := s.randomRequest()
	s.config.SignalBufferPauseExemptSignals = dynamicconfig.GetTypedPropertyFnFilteredByNamespace([]string{request.GetSignalName()})

	s.expectSignalWorkflowEvent(request)
	s.currentMutableState.EXPECT().HasStartedWorkflowTask().Return(true)
	s.currentMutableState.EXPECT().HasPendingWorkflowTask().Return(true)
	s.currentContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, s.shardContext).Return(nil)

	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.Require().NoError(err)
}

func (s *signalWithStartWorkflowSuite) pauseSignalsAtBufferedEvents(maxEvents int) {
	s.config.SignalBufferPauseEnabled = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.config.SignalBufferPauseMaxEvents = dynamicconfig.GetIntPropertyFnFilteredByNamespace(maxEvents)
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_NewWorkflowTask() {
	ctx := context.Background()
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		wcache.NoopReleaseFn,
		s.currentMutableState,
	)
	request := s.randomRequest()

	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(false)
	s.currentMutableState.EXPECT().AddSignalRequested(request.GetRequestId())
	s.currentMutableState.EXPECT().AddWorkflowExecutionSignaled(
		request.GetSignalName(),
		request.GetSignalInput(),
		request.GetIdentity(),
		request.GetHeader(),
		request.GetRequestId(),
		request.GetLinks(),
	).Return(&historypb.HistoryEvent{}, nil)
	s.currentMutableState.EXPECT().HasPendingWorkflowTask().Return(false)
	s.currentMutableState.EXPECT().IsWorkflowExecutionStatusPaused().Return(false)
	s.currentMutableState.EXPECT().AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL).Return(&historyi.WorkflowTaskInfo{}, nil)
	s.currentContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, s.shardContext).Return(nil)

	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.NoError(err)
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_WorkflowTaskAtExecutionTime() {
	s.assertWorkflowTaskScheduledAtExecutionTime(s.timeSource.Now(), false)
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_WorkflowTaskAfterExecutionTime() {
	s.assertWorkflowTaskScheduledAtExecutionTime(s.timeSource.Now().Add(-time.Second), false)
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_WorkflowTaskBeforeExecutionTime() {
	s.assertWorkflowTaskScheduledAtExecutionTime(s.timeSource.Now().Add(time.Hour), true)
}

func (s *signalWithStartWorkflowSuite) assertWorkflowTaskScheduledAtExecutionTime(executionTime time.Time, expectBackoffMetric bool) {
	s.currentExecutionInfo.ExecutionTime = timestamppb.New(executionTime)

	ctx := context.Background()
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		wcache.NoopReleaseFn,
		s.currentMutableState,
	)
	request := s.randomRequest()

	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(false)
	s.currentMutableState.EXPECT().AddSignalRequested(request.GetRequestId())
	s.currentMutableState.EXPECT().AddWorkflowExecutionSignaled(
		request.GetSignalName(),
		request.GetSignalInput(),
		request.GetIdentity(),
		request.GetHeader(),
		request.GetRequestId(),
		request.GetLinks(),
	).Return(&historypb.HistoryEvent{}, nil)
	s.currentMutableState.EXPECT().HasPendingWorkflowTask().Return(false)
	s.currentMutableState.EXPECT().IsWorkflowExecutionStatusPaused().Return(false)
	if executionTime.After(s.timeSource.Now()) {
		s.currentMutableState.EXPECT().IsWorkflowPendingOnWorkflowTaskBackoff().Return(true)
		s.currentContext.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID))
	}
	s.currentMutableState.EXPECT().AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL).Return(&historyi.WorkflowTaskInfo{}, nil)
	s.currentContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, s.shardContext).Return(nil)

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)
	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.Require().NoError(err)
	s.assertWorkflowTaskBackoffMetric(capture, request, expectBackoffMetric)
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_ContinuedAsNewWorkflowTaskBackoff_DefaultShadowBehavior() {
	ctx := context.Background()
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		wcache.NoopReleaseFn,
		s.currentMutableState,
	)
	request := s.randomRequest()
	s.currentExecutionInfo.ExecutionTime = timestamppb.New(s.timeSource.Now().Add(time.Hour))

	s.expectSignalWorkflowEvent(request)
	s.currentMutableState.EXPECT().HasPendingWorkflowTask().Return(false)
	s.currentMutableState.EXPECT().IsWorkflowExecutionStatusPaused().Return(false)
	s.currentMutableState.EXPECT().IsWorkflowPendingOnWorkflowTaskBackoff().Return(true)
	s.currentContext.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID))
	s.currentMutableState.EXPECT().AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL).Return(&historyi.WorkflowTaskInfo{}, nil)
	s.currentContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, s.shardContext).Return(nil)

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)
	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.Require().NoError(err)
	s.assertWorkflowTaskBackoffMetric(capture, request, true)
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_ContinuedAsNewWorkflowTaskBackoff_Enforced() {
	s.config.EnableSignalWithStartWorkflowTaskBackoff = func(string) bool { return true }

	ctx := context.Background()
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		wcache.NoopReleaseFn,
		s.currentMutableState,
	)
	request := s.randomRequest()
	s.currentExecutionInfo.ExecutionTime = timestamppb.New(s.timeSource.Now().Add(time.Hour))

	s.expectSignalWorkflowEvent(request)
	s.currentMutableState.EXPECT().HasPendingWorkflowTask().Return(false)
	s.currentMutableState.EXPECT().IsWorkflowExecutionStatusPaused().Return(false)
	s.currentMutableState.EXPECT().IsWorkflowPendingOnWorkflowTaskBackoff().Return(true)
	s.currentContext.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID))
	s.currentContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, s.shardContext).Return(nil)

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)
	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.Require().NoError(err)
	s.assertWorkflowTaskBackoffMetric(capture, request, true)
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_OverdueWorkflowTaskBackoff() {
	ctx := context.Background()
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		wcache.NoopReleaseFn,
		s.currentMutableState,
	)
	request := s.randomRequest()
	s.currentExecutionInfo.ExecutionTime = timestamppb.New(s.timeSource.Now().Add(-time.Second))

	s.expectSignalWorkflowEvent(request)
	s.currentMutableState.EXPECT().HasPendingWorkflowTask().Return(false)
	s.currentMutableState.EXPECT().IsWorkflowExecutionStatusPaused().Return(false)
	s.currentMutableState.EXPECT().AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL).Return(&historyi.WorkflowTaskInfo{}, nil)
	s.currentContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, s.shardContext).Return(nil)

	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.Require().NoError(err)
}

func (s *signalWithStartWorkflowSuite) expectSignalWorkflowEvent(request *workflowservice.SignalWithStartWorkflowExecutionRequest) {
	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(false)
	s.currentMutableState.EXPECT().AddSignalRequested(request.GetRequestId())
	s.currentMutableState.EXPECT().AddWorkflowExecutionSignaled(
		request.GetSignalName(),
		request.GetSignalInput(),
		request.GetIdentity(),
		request.GetHeader(),
		request.GetRequestId(),
		request.GetLinks(),
	).Return(&historypb.HistoryEvent{}, nil)
}

func (s *signalWithStartWorkflowSuite) assertWorkflowTaskBackoffMetric(
	capture *metricstest.Capture,
	request *workflowservice.SignalWithStartWorkflowExecutionRequest,
	expected bool,
) {
	recordings := capture.Snapshot()[metrics.SignalWithStartWorkflowTaskBackoffCounter.Name()]
	if !expected {
		s.Require().Empty(recordings)
		return
	}
	s.Require().Len(recordings, 1)
	s.Require().Equal(int64(1), recordings[0].Value)
	s.Require().Equal(request.GetNamespace(), recordings[0].Tags[metrics.NamespaceTag("").Key])
	s.Require().NotContains(recordings[0].Tags, metrics.StringTag("initiator", "").Key)
}

func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_NoNewWorkflowTask() {
	ctx := context.Background()
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		wcache.NoopReleaseFn,
		s.currentMutableState,
	)
	request := s.randomRequest()

	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(false)
	s.currentMutableState.EXPECT().AddSignalRequested(request.GetRequestId())
	s.currentMutableState.EXPECT().AddWorkflowExecutionSignaled(
		request.GetSignalName(),
		request.GetSignalInput(),
		request.GetIdentity(),
		request.GetHeader(),
		request.GetRequestId(),
		request.GetLinks(),
	).Return(&historypb.HistoryEvent{}, nil)
	s.currentMutableState.EXPECT().HasPendingWorkflowTask().Return(true)
	s.currentContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, s.shardContext).Return(nil)

	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.NoError(err)
}

// Tests SignalWithStart when the workflow is paused.
// Asserts that no new workflow task is scheduled.
func (s *signalWithStartWorkflowSuite) TestSignalWorkflow_WhenPaused() {
	ctx := context.Background()
	currentWorkflowLease := api.NewWorkflowLease(
		s.currentContext,
		wcache.NoopReleaseFn,
		s.currentMutableState,
	)
	request := s.randomRequest()

	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(false)
	s.currentMutableState.EXPECT().AddSignalRequested(request.GetRequestId())
	s.currentMutableState.EXPECT().AddWorkflowExecutionSignaled(
		request.GetSignalName(),
		request.GetSignalInput(),
		request.GetIdentity(),
		request.GetHeader(),
		request.GetRequestId(),
		request.GetLinks(),
	).Return(&historypb.HistoryEvent{}, nil)
	s.currentMutableState.EXPECT().HasPendingWorkflowTask().Return(false)
	s.currentMutableState.EXPECT().IsWorkflowExecutionStatusPaused().Return(true)
	s.currentContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, s.shardContext).Return(nil)

	err := signalWorkflow(
		ctx,
		s.shardContext,
		currentWorkflowLease,
		request,
	)
	s.NoError(err)
}

func (s *signalWithStartWorkflowSuite) TestSignalWithStartWorkflow_RunningWorkflow_StartingRequest() {
	ctx := context.Background()
	currentWorkflowLease := s.newCurrentWorkflowLease()
	request := s.randomRequest()
	request.WorkflowIdConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED
	s.executionState.CreateRequestId = request.GetRequestId()
	firstRunID := uuid.New().String()

	s.currentMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(true)
	s.currentMutableState.EXPECT().GetFirstRunID(ctx).Return(firstRunID, nil)
	s.currentContext.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID)).AnyTimes()

	outcome, err := SignalWithStartWorkflow(ctx, s.shardContext, tests.GlobalNamespaceEntry, currentWorkflowLease, nil, request)
	s.Require().NoError(err)
	s.Equal(s.currentRunID, outcome.runID)
	s.Equal(firstRunID, outcome.firstExecutionRunID)
	s.True(outcome.started)
	s.False(outcome.createdRun)
}

func (s *signalWithStartWorkflowSuite) TestSignalWithStartWorkflow_RunningWorkflow_SignalOnlyRequest() {
	ctx := context.Background()
	currentWorkflowLease := s.newCurrentWorkflowLease()
	request := s.randomRequest()
	request.WorkflowIdConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED
	s.executionState.CreateRequestId = uuid.New().String()
	firstRunID := uuid.New().String()

	s.currentMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(true)
	s.currentMutableState.EXPECT().GetFirstRunID(ctx).Return(firstRunID, nil)
	s.currentContext.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID)).AnyTimes()

	outcome, err := SignalWithStartWorkflow(ctx, s.shardContext, tests.GlobalNamespaceEntry, currentWorkflowLease, nil, request)
	s.Require().NoError(err)
	s.Equal(s.currentRunID, outcome.runID)
	s.Equal(firstRunID, outcome.firstExecutionRunID)
	s.False(outcome.started)
	s.False(outcome.createdRun)
}

func (s *signalWithStartWorkflowSuite) TestSignalWithStartWorkflow_RunningWorkflow_ReusedStartRequestID() {
	ctx := context.Background()
	currentWorkflowLease := s.newCurrentWorkflowLease()
	request := s.randomRequest()
	request.WorkflowIdConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED
	s.executionState.CreateRequestId = request.GetRequestId()
	firstRunID := uuid.New().String()

	s.currentMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(false)
	s.currentMutableState.EXPECT().AddSignalRequested(request.GetRequestId())
	s.currentMutableState.EXPECT().AddWorkflowExecutionSignaled(
		request.GetSignalName(),
		request.GetSignalInput(),
		request.GetIdentity(),
		request.GetHeader(),
		request.GetRequestId(),
		request.GetLinks(),
	).Return(&historypb.HistoryEvent{}, nil)
	s.currentMutableState.EXPECT().HasPendingWorkflowTask().Return(true)
	s.currentContext.EXPECT().UpdateWorkflowExecutionAsActive(ctx, s.shardContext).Return(nil)
	s.currentMutableState.EXPECT().GetFirstRunID(ctx).Return(firstRunID, nil)
	s.currentContext.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID)).AnyTimes()

	outcome, err := SignalWithStartWorkflow(ctx, s.shardContext, tests.GlobalNamespaceEntry, currentWorkflowLease, nil, request)
	s.Require().NoError(err)
	s.Equal(s.currentRunID, outcome.runID)
	s.Equal(firstRunID, outcome.firstExecutionRunID)
	s.True(outcome.started)
	s.False(outcome.createdRun)
}

func (s *signalWithStartWorkflowSuite) TestSignalWithStartWorkflow_RunningWorkflow_Disabled() {
	ctx := context.Background()
	currentWorkflowLease := s.newCurrentWorkflowLease()
	request := s.randomRequest()
	request.WorkflowIdConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED
	s.executionState.CreateRequestId = request.GetRequestId()
	firstRunID := uuid.New().String()
	s.shardContext.GetConfig().EnableSignalWithStartRequestIDDeduplication =
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	s.currentMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.currentMutableState.EXPECT().IsWorkflowCloseAttempted().Return(false)
	s.currentMutableState.EXPECT().IsSignalRequested(request.GetRequestId()).Return(true)
	s.currentMutableState.EXPECT().GetFirstRunID(ctx).Return(firstRunID, nil)
	s.currentContext.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID)).AnyTimes()

	outcome, err := SignalWithStartWorkflow(ctx, s.shardContext, tests.GlobalNamespaceEntry, currentWorkflowLease, nil, request)
	s.Require().NoError(err)
	s.False(outcome.started)
	s.False(outcome.createdRun)
}

func (s *signalWithStartWorkflowSuite) TestDedupSignalWithStartRequest_DedupedStartingRequest() {
	ctx := context.Background()
	requestID := uuid.New().String()
	firstRunID := uuid.New().String()
	s.executionState.CreateRequestId = requestID
	s.currentMutableState.EXPECT().IsSignalRequested(requestID).Return(true)
	s.currentMutableState.EXPECT().GetFirstRunID(ctx).Return(firstRunID, nil)
	s.currentContext.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID))

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)

	outcome, err := dedupSignalWithStartRequest(ctx, s.shardContext, tests.GlobalNamespaceEntry, s.newCurrentWorkflowLease(), requestID)
	s.Require().NoError(err)
	s.Require().NotNil(outcome)
	s.Equal(s.currentRunID, outcome.runID)
	s.Equal(firstRunID, outcome.firstExecutionRunID)
	s.True(outcome.started)
	s.False(outcome.createdRun)

	namespaceTag := metrics.NamespaceTag(tests.GlobalNamespaceEntry.Name().String())
	recordings := capture.Snapshot()[metrics.SignalWithStartWorkflowStartDeduped.Name()]
	s.Require().Len(recordings, 1)
	s.Equal(int64(1), recordings[0].Value)
	s.Equal(namespaceTag.Value, recordings[0].Tags[namespaceTag.Key])
}

func (s *signalWithStartWorkflowSuite) TestDedupSignalWithStartRequest_DedupedSignalOnlyRequest() {
	ctx := context.Background()
	requestID := uuid.New().String()
	firstRunID := uuid.New().String()
	s.executionState.CreateRequestId = uuid.New().String()
	s.currentMutableState.EXPECT().IsSignalRequested(requestID).Return(true)
	s.currentMutableState.EXPECT().GetFirstRunID(ctx).Return(firstRunID, nil)
	s.currentContext.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID))

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)

	outcome, err := dedupSignalWithStartRequest(ctx, s.shardContext, tests.GlobalNamespaceEntry, s.newCurrentWorkflowLease(), requestID)
	s.Require().NoError(err)
	s.Require().NotNil(outcome)
	s.Equal(s.currentRunID, outcome.runID)
	s.Equal(firstRunID, outcome.firstExecutionRunID)
	s.False(outcome.started)
	s.False(outcome.createdRun)

	namespaceTag := metrics.NamespaceTag(tests.GlobalNamespaceEntry.Name().String())
	recordings := capture.Snapshot()[metrics.SignalWithStartWorkflowStartDeduped.Name()]
	s.Require().Len(recordings, 1)
	s.Equal(int64(1), recordings[0].Value)
	s.Equal(namespaceTag.Value, recordings[0].Tags[namespaceTag.Key])
}

// Deduplication uses only IsSignalRequested. ExecutionState.RequestIds never records SIGNALED events,
// so an ID found only there may belong to a plain StartWorkflowExecution and must not be used to
// deduplicate this signal.
func (s *signalWithStartWorkflowSuite) TestDedupSignalWithStartRequest_NotSignalRequested() {
	ctx := context.Background()
	requestID := uuid.New().String()
	s.currentMutableState.EXPECT().IsSignalRequested(requestID).Return(false)

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)

	outcome, err := dedupSignalWithStartRequest(ctx, s.shardContext, tests.GlobalNamespaceEntry, s.newCurrentWorkflowLease(), requestID)
	s.Require().NoError(err)
	s.Nil(outcome)
	s.Empty(capture.Snapshot()[metrics.SignalWithStartWorkflowStartDeduped.Name()])
}

func (s *signalWithStartWorkflowSuite) TestDedupSignalWithStartRequest_GetFirstRunIDError() {
	ctx := context.Background()
	requestID := uuid.New().String()
	expectedErr := consts.ErrWorkflowClosing
	s.currentMutableState.EXPECT().IsSignalRequested(requestID).Return(true)
	s.currentMutableState.EXPECT().GetFirstRunID(ctx).Return("", expectedErr)

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)

	outcome, err := dedupSignalWithStartRequest(ctx, s.shardContext, tests.GlobalNamespaceEntry, s.newCurrentWorkflowLease(), requestID)
	s.ErrorIs(err, expectedErr)
	s.Nil(outcome)
	s.Empty(capture.Snapshot()[metrics.SignalWithStartWorkflowStartDeduped.Name()])
}

func (s *signalWithStartWorkflowSuite) TestDedupSignalWithStartRequest_Disabled() {
	ctx := context.Background()
	requestID := uuid.New().String()
	s.shardContext.GetConfig().EnableSignalWithStartRequestIDDeduplication =
		dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	capture := s.metricsHandler.StartCapture()
	defer s.metricsHandler.StopCapture(capture)

	outcome, err := dedupSignalWithStartRequest(ctx, s.shardContext, tests.GlobalNamespaceEntry, s.newCurrentWorkflowLease(), requestID)
	s.Require().NoError(err)
	s.Nil(outcome)
	s.Empty(capture.Snapshot()[metrics.SignalWithStartWorkflowStartDeduped.Name()])
}

func (s *signalWithStartWorkflowSuite) TestStartAndSignalWithoutCurrentWorkflow_ConcurrentCreate() {
	ctx := context.Background()
	requestID := uuid.New().String()

	newContext := historyi.NewMockWorkflowContext(s.controller)
	newMutableState := historyi.NewMockMutableState(s.controller)
	newMutableState.EXPECT().CloseTransactionAsSnapshot(ctx, historyi.TransactionPolicyActive).
		Return(&persistence.WorkflowSnapshot{}, []*persistence.WorkflowEvents{{}}, nil)
	failedErr := &persistence.CurrentWorkflowConditionFailedError{
		Msg:   "current workflow condition failed",
		RunID: uuid.New().String(),
		RequestIDs: map[string]*persistencespb.RequestIDInfo{
			requestID: {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED},
		},
	}
	newContext.EXPECT().CreateWorkflowExecution(
		ctx, s.shardContext, persistence.CreateWorkflowModeBrandNew, "", int64(0),
		newMutableState, gomock.Any(), gomock.Any(), historyi.TransactionPolicyActive,
	).Return(failedErr)
	newWorkflowLease := api.NewWorkflowLease(newContext, wcache.NoopReleaseFn, newMutableState)

	outcome, err := startAndSignalWithoutCurrentWorkflow(ctx, s.shardContext, nil, newWorkflowLease, enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE)
	s.ErrorIs(err, failedErr)
	s.Equal(startOutcome{}, outcome)
}

func (s *signalWithStartWorkflowSuite) newCurrentWorkflowLease() api.WorkflowLease {
	return api.NewWorkflowLease(
		s.currentContext,
		wcache.NoopReleaseFn,
		s.currentMutableState,
	)
}

func (s *signalWithStartWorkflowSuite) randomRequest() *workflowservice.SignalWithStartWorkflowExecutionRequest {
	var request workflowservice.SignalWithStartWorkflowExecutionRequest
	_ = fakedata.FakeStruct(&request)
	return &request
}
