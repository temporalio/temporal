package updateactivityoptions

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/activityoptions"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/retrypolicy"
	"go.temporal.io/server/common/util"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/events"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func TestApplyActivityOptionsReset(t *testing.T) {
	options := &activitypb.ActivityOptions{
		TaskQueue:              &taskqueuepb.TaskQueue{Name: "task_queue_name"},
		ScheduleToCloseTimeout: durationpb.New(time.Second),
		ScheduleToStartTimeout: durationpb.New(time.Second),
		StartToCloseTimeout:    durationpb.New(time.Second),
		HeartbeatTimeout:       durationpb.New(time.Second),
		Priority: &commonpb.Priority{
			PriorityKey:    42,
			FairnessKey:    "test_key",
			FairnessWeight: 5.0,
		},
		RetryPolicy: &commonpb.RetryPolicy{
			MaximumInterval:    durationpb.New(time.Second),
			MaximumAttempts:    5,
			BackoffCoefficient: 1.0,
			InitialInterval:    durationpb.New(time.Second),
		},
	}

	fullMask := &fieldmaskpb.FieldMask{
		Paths: []string{
			"schedule_to_close_timeout",
			"schedule_to_start_timeout",
			"start_to_close_timeout",
			"heartbeat_timeout",
			"priority.priority_key",
			"priority.fairness_key",
			"priority.fairness_weight",
			"retry_policy.backoff_coefficient",
			"retry_policy.initial_interval",
			"retry_policy.maximum_interval",
			"retry_policy.maximum_attempts",
		},
	}

	updateFields := util.ParseFieldMask(fullMask)

	err := activityoptions.MergeActivityOptions(options,
		&activitypb.ActivityOptions{
			Priority: &commonpb.Priority{
				PriorityKey: 10,
			},
			RetryPolicy: &commonpb.RetryPolicy{
				MaximumAttempts:    5,
				BackoffCoefficient: 1.0,
			},
		},
		updateFields)
	assert.NoError(t, err)

	assert.Nil(t, options.ScheduleToCloseTimeout)
	assert.Nil(t, options.ScheduleToStartTimeout)
	assert.Nil(t, options.StartToCloseTimeout)
	assert.Nil(t, options.HeartbeatTimeout)

	assert.Equal(t, int32(10), options.Priority.PriorityKey)
	assert.Empty(t, options.Priority.FairnessKey)
	assert.Zero(t, options.Priority.FairnessWeight)

	assert.Nil(t, options.RetryPolicy.InitialInterval)
	assert.Nil(t, options.RetryPolicy.MaximumInterval)
}

type (
	activityOptionsSuite struct {
		suite.Suite
		*require.Assertions

		controller          *gomock.Controller
		mockShard           *shard.ContextTest
		mockEventsCache     *events.MockCache
		mockNamespaceCache  *namespace.MockRegistry
		mockTaskGenerator   *workflow.MockTaskGenerator
		mockMutableState    *historyi.MockMutableState
		mockClusterMetadata *cluster.MockMetadata

		executionInfo *persistencespb.WorkflowExecutionInfo

		validator                  *api.CommandAttrValidator
		workflowCache              *wcache.MockCache
		workflowConsistencyChecker api.WorkflowConsistencyChecker

		logger log.Logger
	}
)

func TestActivityOptionsSuite(t *testing.T) {
	s := new(activityOptionsSuite)
	suite.Run(t, s)
}

func (s *activityOptionsSuite) TestLegacyActivityHandoffOptions() {
	s.Run("RejectsOptIn", func() {
		ai := &persistencespb.ActivityInfo{
			ScheduledEventId:    1,
			ActivityId:          "activity-id",
			ActivityType:        &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:           "task-queue",
			StartToCloseTimeout: durationpb.New(time.Minute),
		}
		s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
		s.mockMutableState.EXPECT().GetActivityByActivityID(ai.GetActivityId()).Return(ai, true)
		_, _, err := processActivityOptionsRequest(s.T().Context(), s.validator, s.mockMutableState, &workflowservice.UpdateActivityOptionsRequest{
			Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: ai.GetActivityId()},
			ActivityOptions: &activitypb.ActivityOptions{HandoffOptions: &activitypb.HandoffOptions{}},
			UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"handoff_options"}},
		}, string(tests.NamespaceID), "", retrypolicy.DefaultRetrySettings{})
		s.ErrorAs(err, new(*serviceerror.InvalidArgument), "a legacy-owned activity must not opt into handoff through an options update")
	})
	s.Run("IgnoresUnselectedOptions", func() {
		ai := &persistencespb.ActivityInfo{
			ScheduledEventId:    1,
			ActivityId:          "activity-id",
			ActivityType:        &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:           "task-queue",
			StartToCloseTimeout: durationpb.New(time.Minute),
		}
		s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
		s.mockMutableState.EXPECT().GetActivityByActivityID(ai.GetActivityId()).Return(ai, true)
		s.mockMutableState.EXPECT().UpdateActivity(gomock.Any(), gomock.Any()).Return(nil)
		s.mockMutableState.EXPECT().RegenerateActivityRetryTask(gomock.Any(), gomock.Any()).Return(nil)
		_, _, err := processActivityOptionsRequest(s.T().Context(), s.validator, s.mockMutableState, &workflowservice.UpdateActivityOptionsRequest{
			Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: ai.GetActivityId()},
			ActivityOptions: &activitypb.ActivityOptions{
				HandoffOptions: &activitypb.HandoffOptions{}, StartToCloseTimeout: durationpb.New(2 * time.Minute),
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"start_to_close_timeout"}},
		}, string(tests.NamespaceID), "", retrypolicy.DefaultRetrySettings{})
		s.NoError(err)
	})
}

func (s *activityOptionsSuite) SetupSuite() {
}

func (s *activityOptionsSuite) TearDownSuite() {
}

func (s *activityOptionsSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockTaskGenerator = workflow.NewMockTaskGenerator(s.controller)
	s.mockMutableState = historyi.NewMockMutableState(s.controller)
	s.mockMutableState.EXPECT().ChasmWorkflowForActivity(gomock.Any(), gomock.Any()).Return(nil, nil, nil).AnyTimes()
	s.mockMutableState.EXPECT().ChasmEnabled().Return(false).AnyTimes()

	s.mockShard = shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 1,
		},
		tests.NewDynamicConfig(),
	)

	s.mockNamespaceCache = s.mockShard.Resource.NamespaceCache
	s.mockClusterMetadata = s.mockShard.Resource.ClusterMetadata
	s.mockEventsCache = s.mockShard.MockEventsCache
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(true).AnyTimes()
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.LocalNamespaceEntry, nil).AnyTimes()

	s.logger = s.mockShard.GetLogger()
	s.executionInfo = &persistencespb.WorkflowExecutionInfo{
		VersionHistories:                 versionhistory.NewVersionHistories(&historyspb.VersionHistory{}),
		FirstExecutionRunId:              uuid.NewString(),
		WorkflowExecutionTimerTaskStatus: workflow.TimerTaskStatusCreated,
	}
	s.mockMutableState.EXPECT().GetExecutionInfo().Return(s.executionInfo).AnyTimes()
	s.mockMutableState.EXPECT().HasExclusiveBinding().DoAndReturn(func() bool {
		return s.executionInfo.GetSessionState().GetExclusiveWorker()
	}).AnyTimes()
	s.mockMutableState.EXPECT().GetCurrentVersion().Return(int64(1)).AnyTimes()

	s.validator = api.NewCommandAttrValidator(
		s.mockShard.GetNamespaceRegistry(),
		s.mockShard.GetConfig(),
		nil,
	)

	s.workflowCache = wcache.NewMockCache(s.controller)
	s.workflowConsistencyChecker = api.NewWorkflowConsistencyChecker(
		s.mockShard,
		s.workflowCache,
	)
}

func (s *activityOptionsSuite) TearDownTest() {
	s.controller.Finish()
	s.mockShard.StopForTest()
}

func (s *activityOptionsSuite) Test_updateActivityOptionsWfNotRunning() {
	request := &historyservice.UpdateActivityOptionsRequest{}

	s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(false)

	_, _, err := processActivityOptionsRequest(s.T().Context(), s.validator, s.mockMutableState, request.GetUpdateRequest(), request.GetNamespaceId(), "", retrypolicy.DefaultRetrySettings{})
	s.Error(err)
	s.ErrorAs(err, &consts.ErrWorkflowCompleted)
}

func (s *activityOptionsSuite) Test_updateActivityOptionsWfNoActivity() {
	request := &historyservice.UpdateActivityOptionsRequest{
		UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
			ActivityOptions: &activitypb.ActivityOptions{
				TaskQueue: &taskqueuepb.TaskQueue{Name: "task_queue_name"},
			},
			UpdateMask: &fieldmaskpb.FieldMask{
				Paths: []string{
					"TaskQueue.Name",
				},
			},
			Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity_id"},
		},
	}

	s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.mockMutableState.EXPECT().GetActivityByActivityID(gomock.Any()).Return(nil, false)
	_, _, err := processActivityOptionsRequest(s.T().Context(), s.validator, s.mockMutableState, request.GetUpdateRequest(), request.GetNamespaceId(), "", retrypolicy.DefaultRetrySettings{})
	s.Error(err)
	s.ErrorAs(err, &consts.ErrActivityNotFound)
}

func (s *activityOptionsSuite) Test_updateActivityOptionsAcceptance() {
	fullActivityInfo := &persistencespb.ActivityInfo{
		TaskQueue:               "task_queue_name",
		ScheduleToCloseTimeout:  durationpb.New(time.Second),
		ScheduleToStartTimeout:  durationpb.New(time.Second),
		StartToCloseTimeout:     durationpb.New(time.Second),
		HeartbeatTimeout:        durationpb.New(time.Second),
		RetryBackoffCoefficient: 1.0,
		RetryInitialInterval:    durationpb.New(time.Second),
		RetryMaximumInterval:    durationpb.New(time.Second),
		RetryMaximumAttempts:    5,
		ActivityId:              "activity_id",
		ActivityType: &commonpb.ActivityType{
			Name: "activity_type",
		},
	}

	updateMask := &fieldmaskpb.FieldMask{
		Paths: []string{
			"task_queue.name",
			"schedule_to_close_timeout",
			"schedule_to_start_timeout",
			"start_to_close_timeout",
			"heartbeat_timeout",
			"retry_policy.backoff_coefficient",
			"retry_policy.initial_interval",
			"retry_policy.maximum_interval",
			"retry_policy.maximum_attempts",
		},
	}

	options := &activitypb.ActivityOptions{
		TaskQueue:              &taskqueuepb.TaskQueue{Name: "task_queue_name"},
		ScheduleToCloseTimeout: durationpb.New(2 * time.Second),
		StartToCloseTimeout:    durationpb.New(2 * time.Second),
		ScheduleToStartTimeout: durationpb.New(2 * time.Second),
		HeartbeatTimeout:       durationpb.New(2 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    5,
			BackoffCoefficient: 1.0,
			InitialInterval:    durationpb.New(2 * time.Second),
		},
	}

	s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.mockMutableState.EXPECT().GetActivityByActivityID(gomock.Any()).Return(fullActivityInfo, true)
	s.mockMutableState.EXPECT().RegenerateActivityRetryTask(gomock.Any(), gomock.Any()).Return(nil)
	s.mockMutableState.EXPECT().UpdateActivity(gomock.Any(), gomock.Any()).Return(nil)

	request := &historyservice.UpdateActivityOptionsRequest{
		UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
			ActivityOptions: options,
			UpdateMask:      updateMask,
			Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity_id"},
		},
	}

	response, _, err := processActivityOptionsRequest(
		s.T().Context(),
		s.validator, s.mockMutableState, request.GetUpdateRequest(), request.GetNamespaceId(), "", retrypolicy.DefaultRetrySettings{})

	s.NoError(err)
	s.NotNil(response)
}

func (s *activityOptionsSuite) TestInvokeCapturesMetricsFromUpdatedActivity() {
	s.mockShard.GetConfig().BreakdownMetricsByTaskQueue = dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(true)
	metricsHandler := metricstest.NewCaptureHandler()
	metricCapture := metricsHandler.StartCapture()
	s.T().Cleanup(func() {
		metricsHandler.StopCapture(metricCapture)
	})
	s.mockShard.SetMetricsHandler(metricsHandler)

	activityInfo := &persistencespb.ActivityInfo{
		ActivityId:          "activity_id",
		ActivityType:        &commonpb.ActivityType{Name: "activity_type"},
		TaskQueue:           "old-task-queue",
		ScheduledEventId:    1,
		StartedEventId:      2,
		StartToCloseTimeout: durationpb.New(time.Second),
	}
	workflowContext := historyi.NewMockWorkflowContext(s.controller)
	workflowContext.EXPECT().LoadMutableState(gomock.Any(), s.mockShard).Return(s.mockMutableState, nil)
	workflowContext.EXPECT().UpdateWorkflowExecutionAsActive(gomock.Any(), s.mockShard).Return(nil)
	s.workflowCache.EXPECT().GetOrCreateChasmExecution(
		gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
	).Return(workflowContext, wcache.NoopReleaseFn, nil)

	s.mockMutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
		RunId: tests.RunID,
	}).AnyTimes()
	s.mockMutableState.EXPECT().GetNamespaceEntry().Return(tests.LocalNamespaceEntry)
	s.mockMutableState.EXPECT().GetWorkflowType().Return(&commonpb.WorkflowType{Name: "workflow_type"})
	s.mockMutableState.EXPECT().GetEffectiveVersioningBehavior().Return(enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED)
	s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.mockMutableState.EXPECT().GetActivityByActivityID("activity_id").Return(activityInfo, true).Times(1)
	s.mockMutableState.EXPECT().UpdateActivity(activityInfo.ScheduledEventId, gomock.Any()).DoAndReturn(
		func(_ int64, updater historyi.ActivityUpdater) error {
			return updater(activityInfo, s.mockMutableState)
		},
	)

	response, err := Invoke(context.Background(), &historyservice.UpdateActivityOptionsRequest{
		NamespaceId: tests.NamespaceID.String(),
		UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: tests.WorkflowID,
				RunId:      tests.RunID,
			},
			Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: activityInfo.ActivityId},
			ActivityOptions: &activitypb.ActivityOptions{
				TaskQueue: &taskqueuepb.TaskQueue{Name: "new-task-queue"},
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"task_queue.name"}},
		},
	}, s.mockShard, s.workflowConsistencyChecker)

	s.Require().NoError(err)
	s.Require().NotNil(response)
	s.Require().Equal("new-task-queue", activityInfo.TaskQueue)
	recordings := metricCapture.Snapshot()[metrics.ActivityUpdateOptions.Name()]
	s.Require().Len(recordings, 1)
	s.Require().Equal("new-task-queue", recordings[0].Tags["taskqueue"])
	s.Require().Equal(metrics.ActivityUpdateOptionsScope, recordings[0].Tags["operation"])
}

func (s *activityOptionsSuite) Test_updateActivityOptionsRejectsInvalidMergedRetryPolicy() {
	activityInfo := &persistencespb.ActivityInfo{
		TaskQueue:               "task_queue_name",
		ScheduleToCloseTimeout:  durationpb.New(30 * time.Second),
		ScheduleToStartTimeout:  durationpb.New(20 * time.Second),
		StartToCloseTimeout:     durationpb.New(10 * time.Second),
		RetryBackoffCoefficient: 2,
		RetryInitialInterval:    durationpb.New(10 * time.Second),
		RetryMaximumInterval:    durationpb.New(30 * time.Second),
		RetryMaximumAttempts:    5,
		HasRetryPolicy:          true,
		ActivityId:              "activity_id",
		ActivityType:            &commonpb.ActivityType{Name: "activity_type"},
	}

	request := &historyservice.UpdateActivityOptionsRequest{
		UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
			ActivityOptions: &activitypb.ActivityOptions{
				RetryPolicy: &commonpb.RetryPolicy{
					InitialInterval: durationpb.New(60 * time.Second),
				},
			},
			UpdateMask: &fieldmaskpb.FieldMask{
				Paths: []string{"retry_policy.initial_interval"},
			},
			Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity_id"},
		},
	}

	s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.mockMutableState.EXPECT().GetActivityByActivityID("activity_id").Return(activityInfo, true)

	_, _, err := processActivityOptionsRequest(
		s.T().Context(),
		s.validator, s.mockMutableState, request.GetUpdateRequest(), request.GetNamespaceId(), "", retrypolicy.DefaultRetrySettings{})
	s.ErrorContains(err, "MaximumInterval cannot be less than InitialInterval")
}

func (s *activityOptionsSuite) Test_updateActivityOptions_RestoreDefaultFail() {
	updateMask := &fieldmaskpb.FieldMask{
		Paths: []string{
			"task_queue.name",
			"schedule_to_close_timeout",
			"schedule_to_start_timeout",
			"start_to_close_timeout",
			"heartbeat_timeout",
			"retry_policy.backoff_coefficient",
			"retry_policy.initial_interval",
			"retry_policy.maximum_interval",
			"retry_policy.maximum_attempts",
		},
	}

	options := &activitypb.ActivityOptions{
		TaskQueue:              &taskqueuepb.TaskQueue{Name: "task_queue_name"},
		ScheduleToCloseTimeout: durationpb.New(2 * time.Second),
		StartToCloseTimeout:    durationpb.New(2 * time.Second),
		ScheduleToStartTimeout: durationpb.New(2 * time.Second),
		HeartbeatTimeout:       durationpb.New(2 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			MaximumInterval:    durationpb.New(2 * time.Second),
			MaximumAttempts:    5,
			BackoffCoefficient: 1.0,
			InitialInterval:    durationpb.New(2 * time.Second),
		},
	}

	request := &historyservice.UpdateActivityOptionsRequest{
		UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
			ActivityOptions: options,
			UpdateMask:      updateMask,
			Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity_id"},
			RestoreOriginal: true,
		},
	}
	ctx := context.Background()

	// both restore flag and update mask are set
	_, err := Invoke(ctx, request, s.mockShard, s.workflowConsistencyChecker)
	s.Error(err)

	// not pending activity with such type
	request.UpdateRequest.ActivityOptions = nil
	request.UpdateRequest.UpdateMask = nil
	request.UpdateRequest.Activity = &workflowservice.UpdateActivityOptionsRequest_Type{Type: "activity_type"}
	activityInfos := map[int64]*persistencespb.ActivityInfo{}
	s.mockMutableState.EXPECT().GetPendingActivityInfos().Return(activityInfos)
	_, _, err = restoreOriginalOptions(ctx, s.mockMutableState, request.GetUpdateRequest(), "")
	s.Error(err)

	// not pending activity with such id
	request.UpdateRequest.ActivityOptions = nil
	request.UpdateRequest.UpdateMask = nil
	request.UpdateRequest.Activity = &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity_id"}
	s.mockMutableState.EXPECT().GetActivityByActivityID(gomock.Any()).Return(nil, false)
	_, _, err = restoreOriginalOptions(ctx, s.mockMutableState, request.GetUpdateRequest(), "")
	s.Error(err)

	ai := &persistencespb.ActivityInfo{
		ActivityId: "activity_id",
		ActivityType: &commonpb.ActivityType{
			Name: "activity_type",
		},
		TaskQueue:        "task_queue_name",
		ScheduledEventId: 1,
	}

	// event not found
	err = errors.New("some error")
	s.mockMutableState.EXPECT().GetActivityScheduledEvent(gomock.Any(), gomock.Any()).Return(nil, err)
	s.mockMutableState.EXPECT().GetActivityByActivityID(gomock.Any()).Return(ai, true)
	_, _, err = restoreOriginalOptions(ctx, s.mockMutableState, request.GetUpdateRequest(), "")
	s.Error(err)
}

func (s *activityOptionsSuite) Test_updateActivityOptions_RestoreDefaultSuccess() {
	request := &historyservice.UpdateActivityOptionsRequest{
		UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
			Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity_id"},
			RestoreOriginal: true,
		},
	}
	ctx := context.Background()

	ai := &persistencespb.ActivityInfo{
		ActivityId: "activity_id",
		ActivityType: &commonpb.ActivityType{
			Name: "activity_type",
		},
		TaskQueue:        "task_queue_name",
		ScheduledEventId: 1,
		StartedEventId:   2,
	}

	he := &historypb.HistoryEvent{
		EventId: -123,
		Version: 123,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId: "activity_id",
				ActivityType: &commonpb.ActivityType{
					Name: "activity_type",
				},
				TaskQueue: &taskqueuepb.TaskQueue{
					Name: "task_queue_name",
				},
				ScheduleToCloseTimeout: durationpb.New(2 * time.Second),
				StartToCloseTimeout:    durationpb.New(2 * time.Second),
				ScheduleToStartTimeout: durationpb.New(2 * time.Second),
				HeartbeatTimeout:       durationpb.New(2 * time.Second),
				RetryPolicy: &commonpb.RetryPolicy{
					MaximumInterval:    durationpb.New(2 * time.Second),
					MaximumAttempts:    5,
					BackoffCoefficient: 1.0,
					InitialInterval:    durationpb.New(2 * time.Second),
				},
			},
		},
	}

	// event not found
	s.mockMutableState.EXPECT().GetActivityScheduledEvent(gomock.Any(), gomock.Any()).Return(he, nil)
	s.mockMutableState.EXPECT().GetActivityByActivityID(gomock.Any()).Return(ai, true)
	s.mockMutableState.EXPECT().UpdateActivity(gomock.Any(), gomock.Any()).Return(nil)
	response, _, err := restoreOriginalOptions(ctx, s.mockMutableState, request.GetUpdateRequest(), "")
	s.NotNil(response)
	s.NoError(err)
}

// Test_updateActivityOptions_PerNSTQ_Blocked verifies that a workflow running on a normal task queue
// cannot update an activity's task queue to the internal per-namespace task queue.
func (s *activityOptionsSuite) Test_updateActivityOptions_PerNSTQ_Blocked() {
	s.executionInfo.TaskQueue = "normal-task-queue"

	activityInfo := &persistencespb.ActivityInfo{
		ActivityId:   "activity_id",
		ActivityType: &commonpb.ActivityType{Name: "activity_type"},
		// TaskQueue:           "normal-task-queue",
		StartToCloseTimeout: durationpb.New(time.Second),
	}

	request := &historyservice.UpdateActivityOptionsRequest{
		UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
			Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity_id"},
			ActivityOptions: &activitypb.ActivityOptions{
				TaskQueue: &taskqueuepb.TaskQueue{Name: primitives.PerNSWorkerTaskQueue},
			},
			UpdateMask: &fieldmaskpb.FieldMask{
				Paths: []string{"task_queue.name"},
			},
		},
	}

	s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.mockMutableState.EXPECT().GetActivityByActivityID("activity_id").Return(activityInfo, true)

	_, _, err := processActivityOptionsRequest(s.T().Context(), s.validator, s.mockMutableState, request.GetUpdateRequest(), request.GetNamespaceId(), "", retrypolicy.DefaultRetrySettings{})
	s.Error(err)
	s.Contains(err.Error(), "internal per-namespace task queue")
}

// Test_updateActivityOptions_PerNSTQ_Allowed verifies that a workflow running on the internal
// per-namespace task queue can update an activity's task queue to the same internal task queue.
func (s *activityOptionsSuite) Test_updateActivityOptions_PerNSTQ_Allowed() {
	s.executionInfo.TaskQueue = primitives.PerNSWorkerTaskQueue

	activityInfo := &persistencespb.ActivityInfo{
		ActivityId:          "activity_id",
		ActivityType:        &commonpb.ActivityType{Name: "activity_type"},
		TaskQueue:           primitives.PerNSWorkerTaskQueue,
		StartToCloseTimeout: durationpb.New(time.Second),
	}

	request := &historyservice.UpdateActivityOptionsRequest{
		UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
			Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity_id"},
			ActivityOptions: &activitypb.ActivityOptions{
				TaskQueue:           &taskqueuepb.TaskQueue{Name: primitives.PerNSWorkerTaskQueue},
				StartToCloseTimeout: durationpb.New(2 * time.Second),
			},
			UpdateMask: &fieldmaskpb.FieldMask{
				Paths: []string{"task_queue.name", "start_to_close_timeout"},
			},
		},
	}

	s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
	s.mockMutableState.EXPECT().GetActivityByActivityID("activity_id").Return(activityInfo, true)
	s.mockMutableState.EXPECT().RegenerateActivityRetryTask(gomock.Any(), gomock.Any()).Return(nil)
	s.mockMutableState.EXPECT().UpdateActivity(gomock.Any(), gomock.Any()).Return(nil)

	resp, _, err := processActivityOptionsRequest(s.T().Context(), s.validator, s.mockMutableState, request.GetUpdateRequest(), request.GetNamespaceId(), "", retrypolicy.DefaultRetrySettings{})
	s.NoError(err)
	s.NotNil(resp)
}

// Test_updateActivityOptions_SessionRules verifies that an update keeps the rules that apply when an activity is
// scheduled: a workflow-session activity stays on the workflow's task queue, and a regular activity of a workflow bound
// to a single-session worker cannot be moved onto it. A regular activity already there, scheduled before the workflow
// was bound, keeps its other options editable.
func (s *activityOptionsSuite) Test_updateActivityOptions_SessionRules() {
	moveTo := func(name string) *activitypb.ActivityOptions {
		return &activitypb.ActivityOptions{TaskQueue: &taskqueuepb.TaskQueue{Name: name}}
	}
	timeoutOnly := &activitypb.ActivityOptions{StartToCloseTimeout: durationpb.New(2 * time.Second)}
	for _, tc := range []struct {
		name         string
		session      bool
		exclusive    bool
		currentQueue string
		update       *activitypb.ActivityOptions
		path         string
		wantError    string
	}{
		{
			name: "session activity moved off the workflow queue", session: true, currentQueue: "workflow-queue",
			update: moveTo("other-queue"), path: "task_queue.name", wantError: "must use the workflow task queue",
		},
		{
			name: "session activity other options", session: true, currentQueue: "workflow-queue",
			update: timeoutOnly, path: "start_to_close_timeout",
		},
		{
			name: "single-session regular activity moved onto the workflow queue", exclusive: true, currentQueue: "other-queue",
			update: moveTo("workflow-queue"), path: "task_queue.name", wantError: "require workflow-session placement",
		},
		{
			name: "single-session regular activity moved to another queue", exclusive: true, currentQueue: "other-queue",
			update: moveTo("another-queue"), path: "task_queue.name",
		},
		{
			name: "single-session regular activity already on the workflow queue", exclusive: true, currentQueue: "workflow-queue",
			update: timeoutOnly, path: "start_to_close_timeout",
		},
	} {
		s.Run(tc.name, func() {
			s.executionInfo.TaskQueue = "workflow-queue"
			s.executionInfo.SessionState = nil
			if tc.exclusive {
				s.executionInfo.SessionState = &persistencespb.SessionState{ExclusiveWorker: true}
			}
			activityInfo := &persistencespb.ActivityInfo{
				ActivityId:          "activity_id",
				ActivityType:        &commonpb.ActivityType{Name: "activity_type"},
				TaskQueue:           tc.currentQueue,
				StartToCloseTimeout: durationpb.New(time.Second),
			}
			if tc.session {
				activityInfo.SessionState = &persistencespb.ActivitySessionState{
					Placement: &persistencespb.ActivitySessionState_WorkflowSession{WorkflowSession: &emptypb.Empty{}},
				}
			}
			request := &workflowservice.UpdateActivityOptionsRequest{
				Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity_id"},
				ActivityOptions: tc.update,
				UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{tc.path}},
			}

			s.mockMutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)
			s.mockMutableState.EXPECT().GetActivityByActivityID("activity_id").Return(activityInfo, true)
			if tc.wantError == "" {
				s.mockMutableState.EXPECT().RegenerateActivityRetryTask(gomock.Any(), gomock.Any()).Return(nil)
				s.mockMutableState.EXPECT().UpdateActivity(gomock.Any(), gomock.Any()).Return(nil)
			}

			_, _, err := processActivityOptionsRequest(s.T().Context(), s.validator, s.mockMutableState, request, "", "", retrypolicy.DefaultRetrySettings{})
			if tc.wantError != "" {
				s.ErrorContains(err, tc.wantError)
			} else {
				s.NoError(err)
			}
		})
	}
}
