package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	rulespb "go.temporal.io/api/rules/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	chasmactivity "go.temporal.io/server/chasm/lib/activity"
	chasmactivitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	chasmworkflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/fx"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	activitySuite struct {
		suite.Suite
		*require.Assertions

		controller            *gomock.Controller
		mockShard             *shard.ContextTest
		mockNamespaceRegistry *namespace.MockRegistry

		mockMutableState *historyi.MockMutableState
		mutableState     *MutableStateImpl
	}
)

func TestActivitySuite(t *testing.T) {
	s := new(activitySuite)
	suite.Run(t, s)
}

func (s *activitySuite) SetupTest() {
	s.Assertions = require.New(s.T())

	config := tests.NewDynamicConfig()
	s.controller = gomock.NewController(s.T())
	s.mockShard = shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{ShardId: 1},
		config,
	)

	s.mockMutableState = historyi.NewMockMutableState(s.controller)
	s.mockMutableState.EXPECT().Now().DoAndReturn(s.mockShard.GetTimeSource().Now).AnyTimes()
	s.mockMutableState.EXPECT().ChasmEnabled().Return(false).AnyTimes()
	s.mockMutableState.EXPECT().ChasmWorkflowForActivity(gomock.Any(), gomock.Any()).Return(nil, nil, nil).AnyTimes()
	s.mockNamespaceRegistry = s.mockShard.Resource.NamespaceCache

	s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(tests.NamespaceID).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	s.mockNamespaceRegistry.EXPECT().GetNamespace(tests.Namespace).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(true).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.GlobalNamespaceEntry.FailoverVersion(tests.WorkflowID)).Return(cluster.TestCurrentClusterName).AnyTimes()

	reg := hsm.NewRegistry()
	err := RegisterStateMachine(reg)
	s.NoError(err)
	s.mockShard.SetStateMachineRegistry(reg)

	s.setupMutableState()
}

func (s *activitySuite) setupMutableState() {
	s.mutableState = NewMutableState(
		s.mockShard,
		s.mockShard.MockEventsCache,
		s.mockShard.GetLogger(),
		tests.GlobalNamespaceEntry,
		tests.WorkflowID,
		tests.RunID,
		time.Now().UTC(),
	)
}

func (s *activitySuite) TearDownTest() {
	s.controller.Finish()
	s.mockShard.StopForTest()
}

func (s *activitySuite) TestGetActivityState() {
	testCases := []struct {
		ai    *persistencespb.ActivityInfo
		state enumspb.PendingActivityState
	}{
		{
			ai: &persistencespb.ActivityInfo{
				CancelRequested: true,
				StartedEventId:  1,
			},
			state: enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED,
		},
		{
			ai: &persistencespb.ActivityInfo{
				CancelRequested: true,
				StartedEventId:  common.EmptyEventID,
			},
			state: enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED,
		},
		{
			ai: &persistencespb.ActivityInfo{
				CancelRequested: false,
				StartedEventId:  common.EmptyEventID,
			},
			state: enumspb.PENDING_ACTIVITY_STATE_SCHEDULED,
		},
		{
			ai: &persistencespb.ActivityInfo{
				CancelRequested: false,
				StartedEventId:  1,
			},
			state: enumspb.PENDING_ACTIVITY_STATE_STARTED,
		},
	}

	for _, tc := range testCases {
		state := GetActivityState(tc.ai)
		s.Equal(tc.state, state)
	}
}

func (s *activitySuite) TestGetPendingActivityInfoAcceptance() {
	now := s.mockShard.GetTimeSource().Now().UTC().Round(time.Hour)
	activityType := commonpb.ActivityType{
		Name: "activityType",
	}
	ai := &persistencespb.ActivityInfo{
		ActivityType:            &activityType,
		ActivityId:              "activityID",
		CancelRequested:         false,
		StartedEventId:          1,
		Attempt:                 2,
		ScheduledTime:           timestamppb.New(now),
		LastAttemptCompleteTime: timestamppb.New(now.Add(-1 * time.Hour)),
		HasRetryPolicy:          false,
	}

	s.mockMutableState.EXPECT().GetActivityType(gomock.Any(), gomock.Any()).Return(&activityType, nil).Times(1)
	pi, err := GetPendingActivityInfo(context.Background(), s.mockMutableState, ai)
	s.NoError(err)
	s.NotNil(pi)
}

func (s *activitySuite) TestGetPendingActivityInfo_ActivityState() {
	testCases := []struct {
		paused          bool
		cancelRequested bool
		startedEventId  int64
		expectedState   enumspb.PendingActivityState
	}{
		{
			paused:          false,
			cancelRequested: false,
			startedEventId:  common.EmptyEventID,
			expectedState:   enumspb.PENDING_ACTIVITY_STATE_SCHEDULED,
		},
		{
			paused:          false,
			cancelRequested: false,
			startedEventId:  1,
			expectedState:   enumspb.PENDING_ACTIVITY_STATE_STARTED,
		},
		{
			paused:          false,
			cancelRequested: true,
			startedEventId:  1,
			expectedState:   enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED,
		},
		{
			paused:          true,
			cancelRequested: false,
			startedEventId:  common.EmptyEventID,
			expectedState:   enumspb.PENDING_ACTIVITY_STATE_PAUSED,
		},
		{
			paused:          true,
			cancelRequested: false,
			startedEventId:  1,
			expectedState:   enumspb.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED,
		},
		{
			paused:          true,
			cancelRequested: true,
			startedEventId:  1,
			expectedState:   enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED,
		},
	}

	now := s.mockShard.GetTimeSource().Now().UTC().Round(time.Hour)
	activityType := commonpb.ActivityType{
		Name: "activityType",
	}
	ai := &persistencespb.ActivityInfo{
		ActivityType:            &activityType,
		ActivityId:              "activityID",
		CancelRequested:         false,
		StartedEventId:          1,
		Attempt:                 2,
		ScheduledTime:           timestamppb.New(now),
		LastAttemptCompleteTime: timestamppb.New(now.Add(-1 * time.Hour)),
		HasRetryPolicy:          false,
	}

	for _, tc := range testCases {
		ai.Paused = tc.paused
		ai.CancelRequested = tc.cancelRequested
		ai.StartedEventId = tc.startedEventId

		s.mockMutableState.EXPECT().GetActivityType(gomock.Any(), gomock.Any()).Return(&activityType, nil).Times(1)
		pi, err := GetPendingActivityInfo(context.Background(), s.mockMutableState, ai)
		s.NoError(err)
		s.NotNil(pi)

		s.Equal(tc.expectedState, pi.State, "failed for paused: %v, cancelRequested: %v, startedEventId: %v", tc.paused, tc.cancelRequested, tc.startedEventId)
	}
}

func (s *activitySuite) TestGetPendingActivityInfoNoRetryPolicy() {
	now := s.mockShard.GetTimeSource().Now().UTC().Round(time.Hour)
	activityType := commonpb.ActivityType{
		Name: "activityType",
	}
	ai := &persistencespb.ActivityInfo{
		ActivityType:            &activityType,
		ActivityId:              "activityID",
		CancelRequested:         false,
		StartedEventId:          1,
		Attempt:                 2,
		ScheduledTime:           timestamppb.New(now),
		LastAttemptCompleteTime: timestamppb.New(now.Add(-1 * time.Hour)),
		HasRetryPolicy:          false,
	}

	s.mockMutableState.EXPECT().GetActivityType(gomock.Any(), gomock.Any()).Return(&activityType, nil).Times(1)
	pi, err := GetPendingActivityInfo(context.Background(), s.mockMutableState, ai)
	s.NoError(err)
	s.NotNil(pi)
	s.Equal(enumspb.PENDING_ACTIVITY_STATE_STARTED, pi.State)
	s.Equal(int32(1), pi.Attempt)
	s.Nil(pi.NextAttemptScheduleTime)
	s.Nil(pi.CurrentRetryInterval)
}

func (s *activitySuite) TestGetPendingActivityInfoHasRetryPolicy() {
	now := s.mockShard.GetTimeSource().Now().UTC()
	activityType := commonpb.ActivityType{
		Name: "activityType",
	}
	ai := &persistencespb.ActivityInfo{
		ActivityType:            &activityType,
		ActivityId:              "activityID",
		CancelRequested:         false,
		StartedEventId:          common.EmptyEventID,
		Attempt:                 2,
		ScheduledTime:           timestamppb.New(now.Add(1 * time.Minute)),
		LastAttemptCompleteTime: timestamppb.New(now.Add(-1 * time.Minute)),
		HasRetryPolicy:          true,
		RetryMaximumInterval:    nil,
		RetryInitialInterval:    durationpb.New(time.Minute),
		RetryBackoffCoefficient: 1.0,
		RetryMaximumAttempts:    10,
		TaskQueue:               "task-queue",
	}

	s.mockMutableState.EXPECT().GetActivityType(gomock.Any(), gomock.Any()).Return(&activityType, nil).Times(1)
	pi, err := GetPendingActivityInfo(context.Background(), s.mockMutableState, ai)
	s.NoError(err)
	s.NotNil(pi)
	s.Equal(enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, pi.State)
	s.Equal(int32(2), pi.Attempt)
	s.Equal(ai.ActivityId, pi.ActivityId)
	s.Nil(pi.HeartbeatDetails)
	s.Nil(pi.LastHeartbeatTime)
	s.Nil(pi.LastStartedTime)
	s.NotNil(pi.NextAttemptScheduleTime) // activity is waiting for retry
	s.Equal(ai.RetryMaximumAttempts, pi.MaximumAttempts)
	s.Nil(pi.AssignedBuildId)
	s.Equal(durationpb.New(2*time.Minute), pi.CurrentRetryInterval)
	s.Equal(ai.ScheduledTime, pi.ScheduledTime)
	s.Equal(ai.LastAttemptCompleteTime, pi.LastAttemptCompleteTime)
	s.NotNil(pi.ActivityOptions)
	s.NotNil(pi.ActivityOptions.RetryPolicy)
	s.Equal(ai.TaskQueue, pi.ActivityOptions.TaskQueue.Name)
	s.Equal(ai.ScheduleToCloseTimeout, pi.ActivityOptions.ScheduleToCloseTimeout)
	s.Equal(ai.ScheduleToStartTimeout, pi.ActivityOptions.ScheduleToStartTimeout)
	s.Equal(ai.StartToCloseTimeout, pi.ActivityOptions.StartToCloseTimeout)
	s.Equal(ai.HeartbeatTimeout, pi.ActivityOptions.HeartbeatTimeout)
	s.Equal(ai.RetryMaximumInterval, pi.ActivityOptions.RetryPolicy.MaximumInterval)
	s.Equal(ai.RetryInitialInterval, pi.ActivityOptions.RetryPolicy.InitialInterval)
	s.Equal(ai.RetryBackoffCoefficient, pi.ActivityOptions.RetryPolicy.BackoffCoefficient)
	s.Equal(ai.RetryMaximumAttempts, pi.ActivityOptions.RetryPolicy.MaximumAttempts)
}

func (s *activitySuite) TestGetPendingActivityInfoNextAttemptScheduleTimeAndCurrentRetryInterval() {
	now := s.mockShard.GetTimeSource().Now().UTC()
	activityType := commonpb.ActivityType{
		Name: "activityType",
	}
	ai := &persistencespb.ActivityInfo{
		StartedEventId:          common.EmptyEventID,
		LastAttemptCompleteTime: timestamppb.New(now),
		HasRetryPolicy:          true,
	}
	s.mockMutableState.EXPECT().GetActivityType(gomock.Any(), gomock.Any()).Return(&activityType, nil).Times(2)

	// Before dispatch to Matching: waiting for the retry, so we report when the next attempt is
	// scheduled and the interval until then.
	ai.ScheduledTime = timestamppb.New(now.Add(5 * time.Second))
	pi, err := GetPendingActivityInfo(context.Background(), s.mockMutableState, ai)
	s.NoError(err)
	s.Equal(enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, pi.State)
	s.Equal(ai.ScheduledTime, pi.NextAttemptScheduleTime)
	s.Equal(durationpb.New(5*time.Second), pi.CurrentRetryInterval)

	// After dispatch to Matching: no next attempt schedule time or current retry interval.
	ai.ScheduledTime = timestamppb.New(now.Add(-1 * time.Minute))
	pi, err = GetPendingActivityInfo(context.Background(), s.mockMutableState, ai)
	s.NoError(err)
	s.Equal(enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, pi.State)
	s.Nil(pi.NextAttemptScheduleTime)
	s.Nil(pi.CurrentRetryInterval)
}

func (s *activitySuite) AddActivityInfo() *persistencespb.ActivityInfo {
	activityId := "activity-id"
	activityScheduledEvent := &historypb.HistoryEvent{
		EventId:   1,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				WorkflowTaskCompletedEventId: 4,
				ActivityId:                   activityId,
				ActivityType:                 &commonpb.ActivityType{Name: "activity-type"},
				TaskQueue:                    &taskqueuepb.TaskQueue{Name: "task-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				Input:                        nil,
				ScheduleToCloseTimeout:       durationpb.New(20 * time.Second),
				ScheduleToStartTimeout:       durationpb.New(20 * time.Second),
				StartToCloseTimeout:          durationpb.New(20 * time.Second),
				HeartbeatTimeout:             durationpb.New(20 * time.Second),
			}},
	}

	s.mockShard.MockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	ai, err := s.mutableState.ApplyActivityTaskScheduledEvent(0, activityScheduledEvent)
	s.NoError(err)
	return ai
}

// setupChasmActivity creates a paused CHASM-owned activity.
func (s *activitySuite) setupChasmActivity() (*persistencespb.ActivityInfo, *chasmworkflow.Workflow, *chasmactivity.Activity, chasm.MutableContext) {
	s.T().Helper()
	ai := s.AddActivityInfo()
	ai.Paused = true
	ai.ScheduledTime = timestamppb.Now()
	registry := chasm.NewRegistry(s.mockShard.GetLogger())
	s.Require().NoError(registry.Register(&chasm.CoreLibrary{}))
	s.Require().NoError(registry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry())))
	app := fx.New(fx.NopLogger, fx.Supply(registry, dynamicconfig.NewNoopCollection()), chasmactivity.FrontendModule)
	s.Require().NoError(app.Err())
	s.mockShard.SetChasmRegistry(registry)
	s.mockShard.GetConfig().EnableChasm = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	tree := chasm.NewEmptyTree(registry, s.mutableState, chasm.DefaultPathEncoder, s.mockShard.GetLogger(), metrics.NoopMetricsHandler)
	s.mutableState.chasmTree = tree
	ctx := chasm.NewMutableContext(s.T().Context(), tree)
	wf := chasmworkflow.NewWorkflow(ctx, chasm.NewMSPointer(s.mutableState))
	child := chasmactivity.NewEmbeddedActivity(ctx, ai.GetActivityType(), ai.GetScheduledTime(), &activitypb.ActivityOptions{
		HandoffOptions: &activitypb.HandoffOptions{}, StartToCloseTimeout: durationpb.New(time.Minute),
	})
	child.Status = chasmactivitypb.ACTIVITY_EXECUTION_STATUS_PAUSED
	child.LastAttempt.Get(ctx).HandoffState = &chasmactivitypb.ActivityAttemptState_HandoffState{Count: 1}
	parentData, err := anypb.New(&chasmworkflowpb.ActivityParentData{ScheduledEventId: ai.GetScheduledEventId()})
	s.Require().NoError(err)
	child.ParentData = chasm.NewDataField(ctx, parentData)
	wf.Activities = chasm.Map[int64, *chasmactivity.Activity]{ai.GetScheduledEventId(): chasm.NewComponentField(ctx, child)}
	s.Require().NoError(tree.SetRootComponent(wf))
	return ai, wf, child, ctx
}

func (s *activitySuite) TestChasmActivityPickupMissingEvent() {
	ai, wf, child, ctx := s.setupChasmActivity()
	ai.Paused = false
	child.Status = chasmactivitypb.ACTIVITY_EXECUTION_STATUS_STARTED

	lookupErr := serviceerror.NewNotFound("missing scheduled event")
	wf.MSPointer = chasm.NewMSPointer(&chasm.MockNodeBackend{
		HandleWorkflowActivityInfo: s.mutableState.WorkflowActivityInfo,
		HandleLoadHistoryEvent: func(context.Context, []byte) (*historypb.HistoryEvent, error) {
			if lookupErr != nil {
				return nil, lookupErr
			}

			return &historypb.HistoryEvent{
				Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
					ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
						ActivityId: ai.GetActivityId(),
					},
				},
			}, nil
		},
	})

	// Matching drops the task on either NotFound or Internal.
	_, err := child.GenerateRecordActivityTaskStartedResponse(ctx, tests.Namespace.String())
	s.Require().ErrorAs(err, new(*serviceerror.Unavailable))
	s.Require().NotErrorAs(err, new(*serviceerror.NotFound))

	lookupErr = nil
	response, err := child.GenerateRecordActivityTaskStartedResponse(ctx, tests.Namespace.String())
	s.Require().NoError(err)
	attributes := response.GetScheduledEvent().GetActivityTaskScheduledEventAttributes()
	s.Require().Equal(ai.GetActivityId(), attributes.GetActivityId())

	// A pickup for an activity that actually closed must still return NotFound.
	s.Require().NoError(s.mutableState.DeleteActivity(ai.GetScheduledEventId()))
	_, err = child.GenerateRecordActivityTaskStartedResponse(ctx, tests.Namespace.String())
	s.Require().ErrorAs(err, new(*serviceerror.NotFound))
}

func (s *activitySuite) TestUnpauseChasmActivity() {
	ai, _, child, _ := s.setupChasmActivity()
	for _, flags := range []struct{ attempts, heartbeat bool }{{true, false}, {false, true}} {
		s.Require().Error(UnpauseActivity(s.T().Context(), s.mutableState, ai, flags.attempts, flags.heartbeat, 0, "", "", ""))
		s.True(child.IsPaused())
		s.True(ai.GetPaused())
	}
	s.Require().NoError(UnpauseActivity(s.T().Context(), s.mutableState, ai, false, false, 0, "operator", "resume", "unpause-request"))
	s.False(child.IsPaused())
	s.False(ai.GetPaused())
}

func (s *activitySuite) TestResetChasmActivity() {
	s.Run("WhilePaused", func() {
		ai, _, child, ctx := s.setupChasmActivity()
		child.LastAttempt.Get(ctx).Count = 5

		s.Require().NoError(ResetActivity(
			s.T().Context(),
			s.mutableState,
			ai.GetActivityId(),
			false,
			true,
			false,
			0,
			"operator",
			"reset-request",
		))
		s.Require().Equal(int32(1), child.LastAttempt.Get(ctx).GetCount())
		s.Require().True(child.IsPaused())
		s.Require().True(ai.GetPaused())
	})

	for _, tc := range []struct {
		name       string
		keepPaused bool
		wantStatus chasmactivitypb.ActivityExecutionStatus
	}{
		{name: "Reschedule", wantStatus: chasmactivitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED},
		{name: "KeepPaused", keepPaused: true, wantStatus: chasmactivitypb.ACTIVITY_EXECUTION_STATUS_PAUSED},
	} {
		s.Run("MissingEventRetry/"+tc.name, func() {
			s.setupMutableState()
			ai, wf, child, ctx := s.setupChasmActivity()
			id := ai.GetScheduledEventId()
			ai.Paused = tc.keepPaused
			child.Status = chasmactivitypb.ACTIVITY_EXECUTION_STATUS_STARTED
			child.LastAttempt.Get(ctx).Count = 2
			child.TaskQueue = &taskqueuepb.TaskQueue{Name: "current"}

			original := &historypb.ActivityTaskScheduledEventAttributes{
				TaskQueue:           &taskqueuepb.TaskQueue{Name: "original"},
				StartToCloseTimeout: durationpb.New(time.Minute),
				HandoffOptions:      &activitypb.HandoffOptions{},
			}
			var lookupErr error
			wf.MSPointer = chasm.NewMSPointer(&chasm.MockNodeBackend{
				HandleLoadHistoryEvent: func(context.Context, []byte) (*historypb.HistoryEvent, error) {
					if lookupErr != nil {
						return nil, lookupErr
					}
					return &historypb.HistoryEvent{
						Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
							ActivityTaskScheduledEventAttributes: original,
						},
					}, nil
				},
			})

			if tc.keepPaused {
				s.Require().NoError(wf.PauseActivity(ctx, id, "pause"))
			}
			s.Require().NoError(wf.ResetActivity(ctx, id, &workflowservice.ResetActivityExecutionRequest{
				RestoreOriginalOptions: true,
				KeepPaused:             tc.keepPaused,
			}))

			// Worker failures and timeouts apply the same deferred reset after admission.
			failAttempt := func() error {
				return wf.FailActivityByID(ctx, id, &tokenspb.Task{}, &historyservice.RespondActivityTaskFailedRequest{
					NamespaceId: ctx.ExecutionKey().NamespaceID,
				})
			}

			lookupErr = serviceerror.NewNotFound("missing scheduled event")
			err := failAttempt()
			s.Require().ErrorAs(err, new(*serviceerror.Unavailable))
			s.Require().NotErrorAs(err, new(*serviceerror.NotFound))
			s.Require().Equal(chasmactivitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED, child.GetStatus())
			s.Require().True(child.GetResetRestoreOptions())
			s.Require().Equal("current", child.GetTaskQueue().GetName())

			lookupErr = nil
			s.Require().NoError(failAttempt())
			s.Require().Equal(tc.wantStatus, child.GetStatus())
			s.Require().False(child.GetResetRestoreOptions())
			s.Require().Equal("original", child.GetTaskQueue().GetName())
			s.Require().EqualValues(1, child.LastAttempt.Get(ctx).GetCount())
		})
	}
}

func (s *activitySuite) TestUpdateChasmActivityOptions() {
	ai, wf, child, ctx := s.setupChasmActivity()
	updated, err := wf.UpdateActivityOptions(ctx, ai.GetScheduledEventId(), &workflowservice.UpdateActivityExecutionOptionsRequest{
		Namespace:       s.mutableState.GetNamespaceEntry().Name().String(),
		ActivityOptions: &activitypb.ActivityOptions{Priority: &commonpb.Priority{PriorityKey: 3}},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"priority.priority_key"}}, RequestId: "options-request",
	})
	s.Require().NoError(err)
	s.Equal(int32(3), updated.GetPriority().GetPriorityKey())
	s.Equal(int32(3), child.GetPriority().GetPriorityKey())
}

func (s *activitySuite) TestWorkflowRulePausesChasmActivityOnStart() {
	ai, _, child, ctx := s.setupChasmActivity()
	child.Status = chasmactivitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED
	ai.Paused = false
	// A queued handoff retry retains the previous pickup's time and transient event ID.
	ai.StartedEventId = common.TransientEventID
	attempt := child.LastAttempt.Get(ctx)
	attempt.Count = 5
	attempt.StartedTime = timestamppb.Now()
	attempt.PendingRetryType = chasmactivitypb.ACTIVITY_RETRY_TYPE_HANDOFF

	s.mutableState.namespaceEntry = namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: tests.NamespaceID.String(), Name: tests.Namespace.String()},
		&persistencespb.NamespaceConfig{WorkflowRules: map[string]*rulespb.WorkflowRule{
			"pause-rule": {Spec: &rulespb.WorkflowRuleSpec{
				Id:      "pause-rule",
				Trigger: &rulespb.WorkflowRuleSpec_ActivityStart{ActivityStart: &rulespb.WorkflowRuleSpec_ActivityStartingTrigger{Predicate: "Attempts = 5 AND ActivityState = 'Scheduled'"}},
				Actions: []*rulespb.WorkflowRuleAction{{Variant: &rulespb.WorkflowRuleAction_ActivityPause{ActivityPause: &rulespb.WorkflowRuleAction_ActionActivityPause{}}}},
			}},
		}}, cluster.TestCurrentClusterName,
	)
	started, err := child.HandleStarted(ctx, &historyservice.RecordActivityTaskStartedRequest{Stamp: child.LastAttempt.Get(ctx).GetStamp()})
	s.Require().NoError(err)
	s.Nil(started, "a rule-paused activity must reject pickup")
	s.True(child.IsPaused())
	s.True(ai.GetPaused())
	s.Equal("pause-rule", ai.GetPauseInfo().GetRuleId())
}

func (s *activitySuite) TestResetPausedActivityAcceptance() {
	ai := s.AddActivityInfo()
	ai.HandoffTime = timestamppb.New(time.Unix(100, 0))

	prevStamp := ai.Stamp
	pauseInfo := &persistencespb.ActivityInfo_PauseInfo{
		PauseTime: timestamppb.New(time.Now()),
		PausedBy: &persistencespb.ActivityInfo_PauseInfo_Manual_{
			Manual: &persistencespb.ActivityInfo_PauseInfo_Manual{
				Identity: "test_identity",
				Reason:   "test_reason",
			},
		},
	}

	err := PauseActivity(s.T().Context(), s.mutableState, ai.ActivityId, pauseInfo)
	s.NoError(err)
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.NotNil(ai.PauseInfo)
	s.Equal("test_identity", ai.PauseInfo.GetManual().Identity)
	s.Equal("test_reason", ai.PauseInfo.GetManual().Reason)
	timerTaskStatus := int32(TimerTaskStatusCreatedScheduleToClose |
		TimerTaskStatusCreatedScheduleToStart |
		TimerTaskStatusCreatedStartToClose |
		TimerTaskStatusCreatedHeartbeat)
	ai.TimerTaskStatus = timerTaskStatus

	prevStamp = ai.Stamp
	err = ResetActivity(context.Background(), s.mutableState, ai.ActivityId,
		false, true, false, 0, "", "")
	s.Require().NoError(err)
	s.Equal(int32(1), ai.Attempt, "ActivityInfo.Attempt is not reset")
	s.Equal(prevStamp, ai.Stamp, "ActivityInfo.Stamp should not change")
	s.True(ai.Paused, "ActivityInfo.Paused shouldn't change by reset")
	s.Equal(pauseInfo, ai.PauseInfo, "ActivityInfo.PauseInfo shouldn't change by reset")
	s.Equal(timerTaskStatus, ai.TimerTaskStatus, "ActivityInfo.TimerTaskStatus shouldn't change by reset")
	s.Nil(ai.HandoffTime, "an applied reset must clear the handoff time even while kept paused")
}

func (s *activitySuite) TestResetAndUnPauseActivityAcceptance() {
	ai := s.AddActivityInfo()

	prevStamp := ai.Stamp
	pauseInfo := &persistencespb.ActivityInfo_PauseInfo{
		PauseTime: timestamppb.New(time.Now()),
		PausedBy: &persistencespb.ActivityInfo_PauseInfo_Manual_{
			Manual: &persistencespb.ActivityInfo_PauseInfo_Manual{
				Identity: "test_identity",
				Reason:   "test_reason",
			},
		},
	}

	err := PauseActivity(s.T().Context(), s.mutableState, ai.ActivityId, pauseInfo)
	s.NoError(err)
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.NotNil(ai.PauseInfo)
	s.Equal("test_identity", ai.PauseInfo.GetManual().Identity)
	s.Equal("test_reason", ai.PauseInfo.GetManual().Reason)
	ai.TimerTaskStatus = TimerTaskStatusCreatedScheduleToClose |
		TimerTaskStatusCreatedScheduleToStart |
		TimerTaskStatusCreatedStartToClose |
		TimerTaskStatusCreatedHeartbeat

	prevStamp = ai.Stamp
	err = ResetActivity(context.Background(), s.mutableState, ai.ActivityId,
		false, false, false, 0, "", "")
	s.Require().NoError(err)
	s.Equal(int32(1), ai.Attempt, "ActivityInfo.Attempt is not reset")
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.False(ai.Paused, "ActivityInfo.Paused should be cleared by reset")
	s.Nil(ai.PauseInfo, "ActivityInfo.PauseInfo should be cleared by reset")
	s.Equal(int32(TimerTaskStatusNone), ai.TimerTaskStatus, "ActivityInfo.TimerTaskStatus should be reset to none")

	// Simulate the transaction-close step that recreates activity timers.
	timerCreated, err := NewTimerSequence(s.mutableState).CreateNextActivityTimer()
	s.Require().NoError(err)
	s.True(timerCreated, "activity timeout task should be recreated after reset unpauses the activity")
}

func (s *activitySuite) TestResetUnpausesRunningActivity() {
	ai := s.AddActivityInfo()
	ai.StartedEventId = 2
	ai.StartedTime = timestamppb.New(s.mockShard.GetTimeSource().Now())
	handoffTime := timestamppb.New(time.Unix(100, 0))
	ai.HandoffTime = handoffTime
	ai.HandedOff = true

	pauseInfo := &persistencespb.ActivityInfo_PauseInfo{
		PauseTime: timestamppb.New(s.mockShard.GetTimeSource().Now()),
		PausedBy: &persistencespb.ActivityInfo_PauseInfo_Manual_{
			Manual: &persistencespb.ActivityInfo_PauseInfo_Manual{
				Identity: "test_identity",
				Reason:   "test_reason",
			},
		},
	}
	err := PauseActivity(s.T().Context(), s.mutableState, ai.ActivityId, pauseInfo)
	s.Require().NoError(err)
	ai.TimerTaskStatus = TimerTaskStatusCreatedScheduleToClose |
		TimerTaskStatusCreatedScheduleToStart |
		TimerTaskStatusCreatedStartToClose |
		TimerTaskStatusCreatedHeartbeat

	err = ResetActivity(context.Background(), s.mutableState, ai.ActivityId,
		false, false, false, 0, "", "")
	s.Require().NoError(err)
	s.False(ai.Paused, "ActivityInfo.Paused should be cleared by reset")
	s.Nil(ai.PauseInfo, "ActivityInfo.PauseInfo should be cleared by reset")
	s.Equal(int32(TimerTaskStatusNone), ai.TimerTaskStatus, "ActivityInfo.TimerTaskStatus should be reset to none")

	// The running task keeps its handoff state until the pending reset applies.
	s.Equal(handoffTime, ai.HandoffTime)
	s.True(ai.HandedOff)

	// Simulate the transaction-close step that recreates activity timers.
	timerCreated, err := NewTimerSequence(s.mutableState).CreateNextActivityTimer()
	s.Require().NoError(err)
	s.True(timerCreated, "activity timeout task should be recreated after reset unpauses the running activity")
}

func (s *activitySuite) TestUnpauseActivityAcceptance() {
	ai := s.AddActivityInfo()
	pauseInfo := &persistencespb.ActivityInfo_PauseInfo{
		PauseTime: timestamppb.New(s.mockShard.GetTimeSource().Now()),
		PausedBy: &persistencespb.ActivityInfo_PauseInfo_Manual_{
			Manual: &persistencespb.ActivityInfo_PauseInfo_Manual{
				Identity: "test_identity",
				Reason:   "test_reason",
			},
		},
	}
	err := PauseActivity(s.T().Context(), s.mutableState, ai.ActivityId, pauseInfo)
	s.Require().NoError(err)
	ai.TimerTaskStatus = TimerTaskStatusCreatedScheduleToClose |
		TimerTaskStatusCreatedScheduleToStart |
		TimerTaskStatusCreatedStartToClose |
		TimerTaskStatusCreatedHeartbeat
	prevStamp := ai.Stamp

	err = UnpauseActivity(s.T().Context(), s.mutableState, ai, false, false, 0, "", "", "")
	s.Require().NoError(err)
	s.False(ai.Paused, "ActivityInfo.Paused should be cleared by unpause")
	s.Nil(ai.PauseInfo, "ActivityInfo.PauseInfo should be cleared by unpause")
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.Equal(int32(TimerTaskStatusNone), ai.TimerTaskStatus, "ActivityInfo.TimerTaskStatus should be reset to none")

	// Simulate the transaction-close step that recreates activity timers.
	timerCreated, err := NewTimerSequence(s.mutableState).CreateNextActivityTimer()
	s.Require().NoError(err)
	s.True(timerCreated, "activity timeout task should be recreated after unpause")
}

func (s *activitySuite) TestUnpauseActivityWithResumeAcceptance() {
	ai := s.AddActivityInfo()

	prevStamp := ai.Stamp
	err := PauseActivity(s.T().Context(), s.mutableState, ai.ActivityId, nil)
	s.NoError(err)
	s.Nil(ai.PauseInfo)

	s.Equal(int32(1), ai.Attempt, "ActivityInfo.Attempt is shouldn't change")
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.True(ai.Paused, "ActivityInfo.Paused was not unpaused")
	ai.TimerTaskStatus = TimerTaskStatusCreatedScheduleToClose |
		TimerTaskStatusCreatedScheduleToStart |
		TimerTaskStatusCreatedStartToClose |
		TimerTaskStatusCreatedHeartbeat
	prevStamp = ai.Stamp
	_, err = UnpauseActivityWithResume(s.mutableState, ai, false, 0)
	s.NoError(err)

	s.Equal(int32(1), ai.Attempt, "ActivityInfo.Attempt is shouldn't change")
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.False(ai.Paused, "ActivityInfo.Paused was not unpaused")
	s.Equal(int32(TimerTaskStatusNone), ai.TimerTaskStatus, "ActivityInfo.TimerTaskStatus should be reset to none")

	// Verify invalidating the stale timer mask allows the timeout task to be regenerated.
	timerCreated, err := NewTimerSequence(s.mutableState).CreateNextActivityTimer()
	s.Require().NoError(err)
	s.True(timerCreated, "activity timeout task should be recreated after unpause")
}

func (s *activitySuite) TestUnpauseActivityWithNewRun() {
	ai := s.AddActivityInfo()

	prevStamp := ai.Stamp
	err := PauseActivity(s.T().Context(), s.mutableState, ai.ActivityId, nil)
	s.NoError(err)

	s.Equal(int32(1), ai.Attempt, "ActivityInfo.Attempt is shouldn't change")
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.True(ai.Paused, "ActivityInfo.Paused was not unpaused")
	prevStamp = ai.Stamp
	fakeScheduledTime := time.Now().UTC().Add(5 * time.Minute)
	ai.ScheduledTime = timestamppb.New(fakeScheduledTime)
	_, err = UnpauseActivityWithResume(s.mutableState, ai, true, 0)
	s.NoError(err)

	// scheduled time should be reset to
	s.NotEqual(fakeScheduledTime, ai.ScheduledTime.AsTime())
	s.Equal(int32(1), ai.Attempt, "ActivityInfo.Attempt is shouldn't change")
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.False(ai.Paused, "ActivityInfo.Paused was not unpaused")
}

func (s *activitySuite) TestUnpauseActivityWithResetAcceptance() {
	ai := s.AddActivityInfo()

	prevStamp := ai.Stamp
	pauseInfo := &persistencespb.ActivityInfo_PauseInfo{
		PauseTime: timestamppb.New(time.Now()),
		PausedBy: &persistencespb.ActivityInfo_PauseInfo_RuleId{
			RuleId: "rule_id",
		},
	}

	err := PauseActivity(s.T().Context(), s.mutableState, ai.ActivityId, pauseInfo)
	s.NoError(err)
	s.NotNil(ai.PauseInfo)
	s.Equal("rule_id", ai.PauseInfo.GetRuleId())

	s.Equal(int32(1), ai.Attempt, "ActivityInfo.Attempt is shouldn't change")
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.True(ai.Paused, "ActivityInfo.Paused was not unpaused")

	prevStamp = ai.Stamp
	_, err = UnpauseActivityWithReset(s.mutableState, ai, false, true, 0)
	s.NoError(err)
	s.Equal(int32(1), ai.Attempt, "ActivityInfo.Attempt is shouldn't change")
	s.False(ai.Paused, "ActivityInfo.Paused was not unpaused")
	s.NotEqual(prevStamp, ai.Stamp, "ActivityInfo.Stamp should change")
	s.Nil(ai.LastHeartbeatUpdateTime)
	s.Nil(ai.LastHeartbeatDetails)
}

// TestResetActivity_ScheduledEventLookupErrors verifies that only a genuinely
// missing scheduled event is reported as InvalidArgument. Every other lookup
// failure is transient, and callers retry on error type: the batch reset
// operation gives up on a target the moment it sees an InvalidArgument.
func (s *activitySuite) TestResetActivity_ScheduledEventLookupErrors() {
	unavailableErr := serviceerror.NewUnavailable("history service is unavailable")

	for _, tc := range []struct {
		name      string
		lookupErr error
		// assertErr checks how ResetActivity reported lookupErr.
		assertErr func(err error)
	}{
		{
			name:      "missing scheduled event is permanent",
			lookupErr: ErrMissingActivityScheduledEvent,
			assertErr: func(err error) {
				var invalidArgumentErr *serviceerror.InvalidArgument
				s.ErrorAs(err, &invalidArgumentErr)
			},
		},
		{
			name:      "transient lookup failure is returned unchanged",
			lookupErr: unavailableErr,
			assertErr: func(err error) {
				// NewInvalidArgumentf does not wrap, so this also proves the
				// error was not relabeled.
				s.ErrorIs(err, unavailableErr)
			},
		},
	} {
		s.Run(tc.name, func() {
			ai := &persistencespb.ActivityInfo{ActivityId: "activity-id", ScheduledEventId: 1}

			s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
			s.mockMutableState.EXPECT().GetActivityByActivityID(ai.ActivityId).Return(ai, true)
			s.mockMutableState.EXPECT().GetActivityScheduledEvent(gomock.Any(), ai.ScheduledEventId).
				Return(nil, tc.lookupErr)

			// resetOptions is what makes ResetActivity read the scheduled event.
			err := ResetActivity(context.Background(), s.mockMutableState, ai.ActivityId,
				false, false, true, 0, "", "")
			s.Require().Error(err)
			tc.assertErr(err)
		})
	}
}

/*
TestActivitySessionMembershipSurvivesHistoryAndRetry tests internal activity membership:
1. Serialize the public session options in the scheduled history event.
2. Apply that event and create internal state only for workflow-session placement.
3. Reload ActivityInfo and retry the activity while preserving its membership.
*/
func (s *activitySuite) TestActivitySessionMembershipSurvivesHistoryAndRetry() {
	for _, tc := range []struct {
		name      string
		options   *sessionpb.ActivitySessionOptions
		wantState *persistencespb.ActivitySessionState
	}{
		{name: "no session options"},
		{name: "empty session options", options: &sessionpb.ActivitySessionOptions{}},
		{
			name:      "workflow session",
			options:   &sessionpb.ActivitySessionOptions{Placement: &sessionpb.ActivitySessionOptions_WorkflowSession{WorkflowSession: &emptypb.Empty{}}},
			wantState: &persistencespb.ActivitySessionState{Placement: &persistencespb.ActivitySessionState_WorkflowSession{WorkflowSession: &emptypb.Empty{}}},
		},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			mutableState := NewMutableState(
				s.mockShard, s.mockShard.MockEventsCache, s.mockShard.GetLogger(), tests.GlobalNamespaceEntry, tests.WorkflowID, tests.RunID, time.Now().UTC(),
			)
			command := &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId:             "session-activity",
				ActivityType:           &commonpb.ActivityType{Name: "activity-type"},
				TaskQueue:              &taskqueuepb.TaskQueue{Name: "normal-queue"},
				ScheduleToCloseTimeout: durationpb.New(time.Minute),
				SessionOptions:         tc.options,
			}
			event, batchID := mutableState.hBuilder.AddActivityTaskScheduledEvent(4, command, tests.Namespace)
			data, err := proto.Marshal(event)
			require.NoError(t, err)
			restoredEvent := &historypb.HistoryEvent{}
			require.NoError(t, proto.Unmarshal(data, restoredEvent))
			protorequire.ProtoEqual(t, tc.options, restoredEvent.GetActivityTaskScheduledEventAttributes().GetSessionOptions())

			s.mockShard.MockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any())
			ai, err := mutableState.ApplyActivityTaskScheduledEvent(batchID, restoredEvent)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, tc.wantState, ai.GetSessionState())
			require.Equal(t, "normal-queue", ai.GetTaskQueue())

			data, err = proto.Marshal(ai)
			require.NoError(t, err)
			restored := &persistencespb.ActivityInfo{}
			require.NoError(t, proto.Unmarshal(data, restored))
			UpdateActivityInfoForRetries(restored, 1, 2, nil, timestamppb.Now(), true)
			protorequire.ProtoEqual(t, tc.wantState, restored.GetSessionState())
			require.Equal(t, int32(2), restored.GetAttempt())
		})
	}
}

func TestIsActivityTaskNotFoundForToken(t *testing.T) {
	t.Parallel()

	t.Run("NotStarted", func(t *testing.T) {
		t.Parallel()
		r := require.New(t)

		token := &tokenspb.Task{}
		ai := &persistencespb.ActivityInfo{StartedEventId: common.EmptyEventID}

		// isCompletedByID unset -> treat as false
		r.True(IsActivityTaskNotFoundForToken(token, ai, nil))

		// isCompletedByID = false -> still true if not started
		completed := false
		r.True(IsActivityTaskNotFoundForToken(token, ai, &completed))
	})

	t.Run("CompletionByIDBeforeStart", func(t *testing.T) {
		t.Parallel()
		r := require.New(t)

		token := &tokenspb.Task{}
		ai := &persistencespb.ActivityInfo{StartedEventId: common.EmptyEventID}

		completed := true
		// When completed-by-ID path, missing StartedEventId should not trigger not-found
		r.False(IsActivityTaskNotFoundForToken(token, ai, &completed))
	})

	t.Run("AttemptMismatch", func(t *testing.T) {
		t.Parallel()
		r := require.New(t)

		token := &tokenspb.Task{ScheduledEventId: 10, Attempt: 2}
		ai := &persistencespb.ActivityInfo{StartedEventId: 11, Attempt: 3}

		r.True(IsActivityTaskNotFoundForToken(token, ai, nil))

		// Match attempt -> not found should be false (no other mismatches)
		ai.Attempt = 2
		r.False(IsActivityTaskNotFoundForToken(token, ai, nil))
	})

	t.Run("StartVersion", func(t *testing.T) {
		t.Parallel()
		r := require.New(t)

		token := &tokenspb.Task{StartVersion: 5}
		ai := &persistencespb.ActivityInfo{StartedEventId: 11, StartVersion: 6}

		// Both non-empty and different -> true
		r.True(IsActivityTaskNotFoundForToken(token, ai, nil))

		// Equal -> false
		ai.StartVersion = 5
		r.False(IsActivityTaskNotFoundForToken(token, ai, nil))

		// One side empty -> start-version check is skipped
		ai.StartVersion = common.EmptyVersion
		r.False(IsActivityTaskNotFoundForToken(token, ai, nil))
	})

	t.Run("Version", func(t *testing.T) {
		t.Parallel()
		r := require.New(t)

		token := &tokenspb.Task{Version: 7}
		ai := &persistencespb.ActivityInfo{StartedEventId: 11, Version: 8}

		r.True(IsActivityTaskNotFoundForToken(token, ai, nil))

		ai.Version = 7
		r.False(IsActivityTaskNotFoundForToken(token, ai, nil))

		// If token.Version is empty, version check is skipped -> false
		token.Version = common.EmptyVersion
		ai.Version = 12345
		r.False(IsActivityTaskNotFoundForToken(token, ai, nil))
	})
}

func TestIsChasmOwnedActivity(t *testing.T) {
	t.Parallel()
	lookupErr := errors.New("CHASM lookup failed")
	for _, tc := range []struct {
		name     string
		enabled  bool
		present  bool
		err      error
		preserve bool
		dataLoss bool
	}{
		{name: "CHASM disabled"},
		{name: "mutable state activity", enabled: true},
		{name: "CHASM activity", enabled: true, present: true},
		{name: "lookup error", enabled: true, err: lookupErr},
		{name: "typed error", enabled: true, err: serviceerror.NewUnavailable("unavailable"), preserve: true},
		{name: "canceled", enabled: true, err: context.Canceled, preserve: true},
		{name: "deadline", enabled: true, err: context.DeadlineExceeded, preserve: true},
		{name: "deserialization", enabled: true, err: serialization.NewDeserializationError(enumspb.ENCODING_TYPE_PROTO3, lookupErr), dataLoss: true},
		{name: "serialization", enabled: true, err: serialization.NewSerializationError(enumspb.ENCODING_TYPE_PROTO3, lookupErr), dataLoss: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ms := historyi.NewMockMutableState(gomock.NewController(t))
			ms.EXPECT().ChasmEnabled().Return(tc.enabled)
			if tc.enabled {
				wf := &chasmworkflow.Workflow{Activities: chasm.Map[int64, *chasmactivity.Activity]{}}
				if tc.present {
					wf.Activities[123] = chasm.Field[*chasmactivity.Activity]{}
				}
				ms.EXPECT().ChasmWorkflowComponentReadOnly(gomock.Any()).Return(wf, nil, tc.err)
			}
			owned, err := IsChasmOwnedActivity(t.Context(), ms, 123)
			if tc.preserve {
				require.ErrorIs(t, err, tc.err)
			} else if tc.dataLoss {
				require.ErrorAs(t, err, new(*serviceerror.DataLoss))
				require.ErrorContains(t, err, tc.err.Error())
			} else if tc.err != nil {
				require.ErrorAs(t, err, new(*serviceerror.Internal))
				require.ErrorContains(t, err, tc.err.Error())
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.present, owned)
		})
	}
}

func (s *activitySuite) TestActivityTaskQueue() {
	inSession := &persistencespb.ActivitySessionState{Placement: &persistencespb.ActivitySessionState_WorkflowSession{WorkflowSession: &emptypb.Empty{}}}
	multiSession := &persistencespb.SessionState{}
	for _, tc := range []struct {
		name          string
		activityState *persistencespb.ActivitySessionState
		sessionState  *persistencespb.SessionState
		wantSticky    bool
	}{
		{name: "not a session activity", sessionState: multiSession},
		{name: "empty activity session state", activityState: &persistencespb.ActivitySessionState{}, sessionState: multiSession},
		{name: "session activity follows the bound worker", activityState: inSession, sessionState: multiSession, wantSticky: true},
		{name: "exclusive binding", activityState: inSession, sessionState: &persistencespb.SessionState{ExclusiveWorker: true}, wantSticky: true},
		{name: "unbound workflow uses the normal queue", activityState: inSession},
	} {
		s.Run(tc.name, func() {
			s.SetupTest()
			s.mutableState.GetExecutionInfo().SessionState = tc.sessionState
			s.mutableState.GetExecutionInfo().StickyTaskQueue = "X"
			ai := &persistencespb.ActivityInfo{TaskQueue: "task-queue", SessionState: tc.activityState}
			expected := &taskqueuepb.TaskQueue{Name: "task-queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
			if tc.wantSticky {
				expected = &taskqueuepb.TaskQueue{Name: "X", Kind: enumspb.TASK_QUEUE_KIND_STICKY, NormalName: "task-queue"}
			}
			protorequire.ProtoEqual(s.T(), expected, ActivityTaskQueue(s.mutableState, ai))
		})
	}
}

func TestChasmPendingActivityDoesNotProjectWorkflowVersionMetadata(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return time.Unix(0, 0) }}}
	child := &chasmactivity.Activity{ActivityState: &chasmactivitypb.ActivityState{Status: chasmactivitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED}, LastAttempt: chasm.NewDataField(ctx, &chasmactivitypb.ActivityAttemptState{})}
	wf := &chasmworkflow.Workflow{Activities: chasm.Map[int64, *chasmactivity.Activity]{42: chasm.NewComponentField(ctx, child)}}
	ms := historyi.NewMockMutableState(gomock.NewController(t))
	ms.EXPECT().ChasmEnabled().Return(true)
	ms.EXPECT().ChasmWorkflowComponentReadOnly(gomock.Any()).Return(wf, ctx, nil)
	ai := &persistencespb.ActivityInfo{
		ScheduledEventId: 42, ActivityId: "activity", LastWorkerDeploymentVersion: "deployment:build",
		LastDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "deployment", BuildId: "build"},
		BuildIdInfo:           &persistencespb.ActivityInfo_LastIndependentlyAssignedBuildId{LastIndependentlyAssignedBuildId: "build"},
	}
	info, err := GetPendingActivityInfo(context.Background(), ms, ai)
	require.NoError(t, err)
	require.Empty(t, info.GetLastWorkerDeploymentVersion()) //nolint:staticcheck // Verify the deprecated Describe field stays empty.
	require.Nil(t, info.GetLastDeploymentVersion())
	require.Nil(t, info.GetAssignedBuildId())
}

func TestChasmPendingActivityCancellationTakesPrecedenceOverPause(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		cancelRequested bool
		wantState       enumspb.PendingActivityState
	}{
		{name: "paused", wantState: enumspb.PENDING_ACTIVITY_STATE_PAUSED},
		{name: "paused with cancellation requested", cancelRequested: true, wantState: enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return time.Unix(0, 0) }}}
			child := &chasmactivity.Activity{ActivityState: &chasmactivitypb.ActivityState{Status: chasmactivitypb.ACTIVITY_EXECUTION_STATUS_PAUSED}, LastAttempt: chasm.NewDataField(ctx, &chasmactivitypb.ActivityAttemptState{})}
			wf := &chasmworkflow.Workflow{Activities: chasm.Map[int64, *chasmactivity.Activity]{42: chasm.NewComponentField(ctx, child)}}
			ms := historyi.NewMockMutableState(gomock.NewController(t))
			ms.EXPECT().ChasmEnabled().Return(true)
			ms.EXPECT().ChasmWorkflowComponentReadOnly(gomock.Any()).Return(wf, ctx, nil)
			ai := &persistencespb.ActivityInfo{ScheduledEventId: 42, ActivityId: "activity", Paused: true, CancelRequested: tc.cancelRequested}

			info, err := GetPendingActivityInfo(context.Background(), ms, ai)
			require.NoError(t, err)
			require.Equal(t, tc.wantState, info.GetState())
			require.True(t, info.GetPaused())
		})
	}
}
