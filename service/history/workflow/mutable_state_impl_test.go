package workflow

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/uber-go/tally/v4"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	rulespb "go.temporal.io/api/rules/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	chasmactivity "go.temporal.io/server/chasm/lib/activity"
	chasmactivitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	chasmcallback "go.temporal.io/server/chasm/lib/callback"
	chasmnexus "go.temporal.io/server/chasm/lib/nexusoperation"
	"go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence/transitionhistory"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/searchattribute/sadefs"
	serviceerror2 "go.temporal.io/server/common/serviceerror"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/fakedata"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/historybuilder"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/hsm/callbacks"
	"go.temporal.io/server/service/history/hsm/hsmtest"
	"go.temporal.io/server/service/history/hsm/nexusoperations"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/testx/softassert"
	"go.uber.org/fx"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	mutableStateSuite struct {
		suite.Suite
		*require.Assertions

		controller      *gomock.Controller
		mockConfig      *configs.Config
		mockShard       *shard.ContextTest
		mockEventsCache *events.MockCache

		namespaceEntry *namespace.Namespace
		mutableState   *MutableStateImpl
		logger         log.Logger
		testScope      tally.TestScope

		replicationMultipleBatches bool
	}
)

var (
	testPayload = &commonpb.Payload{
		Metadata: map[string][]byte{
			"random metadata key": []byte("random metadata value"),
		},
		Data: []byte("random data"),
	}
	testPayloads                 = &commonpb.Payloads{Payloads: []*commonpb.Payload{testPayload}}
	workflowTaskCompletionLimits = historyi.WorkflowTaskCompletionLimits{
		MaxResetPoints:              10,
		MaxSearchAttributeValueSize: 1024,
	}
	deployment1 = &deploymentpb.Deployment{
		SeriesName: "my_app",
		BuildId:    "build_1",
	}
	deployment2 = &deploymentpb.Deployment{
		SeriesName: "my_app",
		BuildId:    "build_2",
	}
	deployment3 = &deploymentpb.Deployment{
		SeriesName: "my_app",
		BuildId:    "build_3",
	}
	versionOverrideMask = &fieldmaskpb.FieldMask{Paths: []string{"versioning_behavior_override"}}
	pinnedOptions1      = &workflowpb.WorkflowExecutionOptions{
		VersioningOverride: &workflowpb.VersioningOverride{
			Behavior:      enumspb.VERSIONING_BEHAVIOR_PINNED,
			PinnedVersion: worker_versioning.WorkerDeploymentVersionToStringV31(worker_versioning.DeploymentVersionFromDeployment(deployment1)),
		},
	}
	pinnedOptions2 = &workflowpb.WorkflowExecutionOptions{
		VersioningOverride: &workflowpb.VersioningOverride{
			Behavior:      enumspb.VERSIONING_BEHAVIOR_PINNED,
			PinnedVersion: worker_versioning.WorkerDeploymentVersionToStringV31(worker_versioning.DeploymentVersionFromDeployment(deployment2)),
		},
	}
	pinnedOptions3 = &workflowpb.WorkflowExecutionOptions{
		VersioningOverride: &workflowpb.VersioningOverride{
			Behavior:      enumspb.VERSIONING_BEHAVIOR_PINNED,
			PinnedVersion: worker_versioning.WorkerDeploymentVersionToStringV31(worker_versioning.DeploymentVersionFromDeployment(deployment3)),
		},
	}
	unpinnedOptions = &workflowpb.WorkflowExecutionOptions{
		VersioningOverride: &workflowpb.VersioningOverride{
			Behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE,
		},
	}
	emptyOptions = &workflowpb.WorkflowExecutionOptions{}

	localPersistenceMetadata = []byte("local-persistence-metadata")
)

func TestMutableStateSuite(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		replicationMultipleBatches bool
	}{
		{
			name:                       "ReplicationMultipleBatchesEnabled",
			replicationMultipleBatches: true,
		},
		{
			name:                       "ReplicationMultipleBatchesDisabled",
			replicationMultipleBatches: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &mutableStateSuite{
				replicationMultipleBatches: tc.replicationMultipleBatches,
			}
			suite.Run(t, s)
		})
	}
}

func (s *mutableStateSuite) SetupSuite() {

}

func (s *mutableStateSuite) TearDownSuite() {

}

func (s *mutableStateSuite) Name() string {
	return "MutableStateSuite"
}

func (s *mutableStateSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockEventsCache = events.NewMockCache(s.controller)

	s.mockConfig = tests.NewDynamicConfig()
	s.mockConfig.ReplicationMultipleBatches = dynamicconfig.GetBoolPropertyFn(s.replicationMultipleBatches)
	s.mockShard = shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 1,
		},
		s.mockConfig,
	)
	reg := hsm.NewRegistry()
	s.Require().NoError(RegisterStateMachine(reg))
	s.Require().NoError(callbacks.RegisterStateMachine(reg))
	s.Require().NoError(nexusoperations.RegisterStateMachines(reg))
	s.mockShard.SetStateMachineRegistry(reg)

	s.mockConfig.MutableStateActivityFailureSizeLimitWarn = func(namespace string) int { return 1 * 1024 }
	s.mockConfig.MutableStateActivityFailureSizeLimitError = func(namespace string) int { return 2 * 1024 }
	s.mockConfig.EnableTransitionHistory = func(string) bool { return true }
	s.mockShard.SetEventsCacheForTesting(s.mockEventsCache)

	s.namespaceEntry = tests.GlobalNamespaceEntry
	s.mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceByID(tests.NamespaceID).Return(s.namespaceEntry, nil).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(s.namespaceEntry.IsGlobalNamespace(), s.namespaceEntry.FailoverVersion(tests.WorkflowID)).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(false, common.EmptyVersion).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, cluster.TestAlternativeClusterInitialFailoverVersion+cluster.TestFailoverVersionIncrement).Return(cluster.TestAlternativeClusterName).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	s.testScope = s.mockShard.Resource.MetricsScope.(tally.TestScope)
	s.logger = s.mockShard.GetLogger()

	s.mutableState = NewMutableState(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, tests.WorkflowID, tests.RunID, time.Now().UTC())
}

func (s *mutableStateSuite) TearDownTest() {
	s.controller.Finish()
	s.mockShard.StopForTest()
}

func (s *mutableStateSuite) SetupSubTest() {
	// create a fresh mutable state for each sub test
	// this will be invoked upon s.Run()
	s.mutableState = NewMutableState(s.mockShard, s.mockEventsCache, s.logger, s.mutableState.GetNamespaceEntry(), tests.WorkflowID, tests.RunID, time.Now().UTC())
}

func (s *mutableStateSuite) TestTransientWorkflowTaskCompletionFirstBatchApplied_ApplyWorkflowTaskCompleted() {
	version := int64(12)
	workflowID := "some random workflow ID"
	runID := uuid.NewString()
	s.mutableState = TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		version,
		workflowID,
		runID,
	)

	newWorkflowTaskScheduleEvent, newWorkflowTaskStartedEvent := s.prepareTransientWorkflowTaskCompletionFirstBatchApplied(version, workflowID, runID)

	newWorkflowTaskCompletedEvent := &historypb.HistoryEvent{
		Version:   version,
		EventId:   newWorkflowTaskStartedEvent.GetEventId() + 1,
		EventTime: timestamppb.New(time.Now().UTC()),
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
			ScheduledEventId: newWorkflowTaskScheduleEvent.GetEventId(),
			StartedEventId:   newWorkflowTaskStartedEvent.GetEventId(),
			Identity:         "some random identity",
		}},
	}
	s.mutableState.SetHistoryBuilder(historybuilder.NewImmutable([]*historypb.HistoryEvent{
		newWorkflowTaskCompletedEvent,
	}))
	err := s.mutableState.ApplyWorkflowTaskCompletedEvent(newWorkflowTaskCompletedEvent)
	s.NoError(err)
	s.Equal(0, s.mutableState.hBuilder.NumBufferedEvents())
}

func (s *mutableStateSuite) TestTransientWorkflowTaskCompletionFirstBatchApplied_FailoverWorkflowTaskTimeout() {
	version := int64(12)
	workflowID := "some random workflow ID"
	runID := uuid.NewString()
	s.mutableState = TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		version,
		workflowID,
		runID,
	)

	newWorkflowTaskScheduleEvent, _ := s.prepareTransientWorkflowTaskCompletionFirstBatchApplied(version, workflowID, runID)

	newWorkflowTask := s.mutableState.GetWorkflowTaskByID(newWorkflowTaskScheduleEvent.GetEventId())
	s.NotNil(newWorkflowTask)

	_, err := s.mutableState.AddWorkflowTaskTimedOutEvent(
		newWorkflowTask,
	)
	s.NoError(err)
	s.Equal(0, s.mutableState.hBuilder.NumBufferedEvents())
}

func (s *mutableStateSuite) TestTransientWorkflowTaskCompletionFirstBatchApplied_FailoverWorkflowTaskFailed() {
	version := int64(12)
	workflowID := "some random workflow ID"
	runID := uuid.NewString()
	s.mutableState = TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		version,
		workflowID,
		runID,
	)

	newWorkflowTaskScheduleEvent, _ := s.prepareTransientWorkflowTaskCompletionFirstBatchApplied(version, workflowID, runID)

	newWorkflowTask := s.mutableState.GetWorkflowTaskByID(newWorkflowTaskScheduleEvent.GetEventId())
	s.NotNil(newWorkflowTask)

	_, err := s.mutableState.AddWorkflowTaskFailedEvent(
		newWorkflowTask,
		enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
		failure.NewServerFailure("some random workflow task failure details", false),
		"some random workflow task failure identity",
		nil,
		"",
		"",
		"",
		0,
	)
	s.NoError(err)
	s.Equal(0, s.mutableState.hBuilder.NumBufferedEvents())
}

func (s *mutableStateSuite) TestRedirectInfoValidation_Valid() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	e, wft, err := s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		worker_versioning.StampFromBuildId("b2"),
		&taskqueuespb.BuildIdRedirectInfo{AssignedBuildId: "b1"},
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.Equal("b2", wft.BuildId)
	s.Equal("b2", e.GetWorkflowTaskStartedEventAttributes().GetWorkerVersion().GetBuildId())
	s.Equal("b2", s.mutableState.GetAssignedBuildId())
	s.Equal(int64(1), wft.BuildIdRedirectCounter)
	s.Equal(int64(1), s.mutableState.GetExecutionInfo().GetBuildIdRedirectCounter())
}

func (s *mutableStateSuite) TestActivityLimiterReleasedOnCompletion() {
	tq, completedEvent := s.scheduleCompletedWFTForBatchIDTest()
	s.mutableState.PopTasks()

	_, activityInfo, err := s.mutableState.AddActivityTaskScheduledEvent(
		completedEvent.GetEventId(),
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:   "activity-id",
			ActivityType: &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:    tq,
		},
		true,
	)
	s.Require().NoError(err)
	limiters := []*taskqueuespb.LimiterRef{{
		LimiterType: enumsspb.LIMITER_TYPE_CONCURRENCY,
		Key:         "limiter-1",
		SlotId:      uuid.NewString(),
	}}
	activityInfo.Limiters = limiters

	_, err = s.mutableState.AddActivityTaskStartedEvent(
		activityInfo,
		activityInfo.ScheduledEventId,
		uuid.NewString(),
		"worker-identity",
		nil,
		nil,
		nil,
		"",
		nil,
	)
	s.Require().NoError(err)
	_, err = s.mutableState.AddActivityTaskCompletedEvent(
		activityInfo.ScheduledEventId,
		activityInfo.StartedEventId,
		&workflowservice.RespondActivityTaskCompletedRequest{},
	)
	s.Require().NoError(err)

	s.requireReleaseLimiterTask(limiters)
}

func (s *mutableStateSuite) TestWorkflowCloseReleasesPendingTaskLimiters() {
	s.mutableState.PopTasks()
	activityLimiter := &taskqueuespb.LimiterRef{
		LimiterType: enumsspb.LIMITER_TYPE_CONCURRENCY,
		Key:         "activity-limiter",
		SlotId:      uuid.NewString(),
	}
	s.mutableState.pendingActivityInfoIDs[123] = &persistencespb.ActivityInfo{
		Limiters: []*taskqueuespb.LimiterRef{activityLimiter},
	}
	s.mutableState.executionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	s.mutableState.stateInDB = enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING

	s.mutableState.closeTransactionGenerateReleaseLimiterTask(historyi.TransactionPolicyActive)

	transferTasks := s.mutableState.PopTasks()[tasks.CategoryTransfer]
	s.Require().Len(transferTasks, 1)
	releaseTask, ok := transferTasks[0].(*tasks.ReleaseLimiterTask)
	s.Require().True(ok)
	protorequire.ProtoElementsMatch(
		s.T(),
		[]*taskqueuespb.LimiterRef{activityLimiter},
		releaseTask.Limiters,
	)
}

func (s *mutableStateSuite) TestPassiveTransactionDoesNotReleaseLimiters() {
	s.mutableState.PopTasks()
	s.mutableState.releaseLimiterRefs = []*taskqueuespb.LimiterRef{{
		LimiterType: enumsspb.LIMITER_TYPE_CONCURRENCY,
		Key:         "limiter",
		SlotId:      uuid.NewString(),
	}}

	s.mutableState.closeTransactionGenerateReleaseLimiterTask(historyi.TransactionPolicyPassive)

	s.Empty(s.mutableState.PopTasks()[tasks.CategoryTransfer])
}

func (s *mutableStateSuite) requireReleaseLimiterTask(limiters []*taskqueuespb.LimiterRef) {
	s.mutableState.closeTransactionGenerateReleaseLimiterTask(historyi.TransactionPolicyActive)
	transferTasks := s.mutableState.PopTasks()[tasks.CategoryTransfer]
	s.Require().Len(transferTasks, 1)
	releaseTask, ok := transferTasks[0].(*tasks.ReleaseLimiterTask)
	s.Require().True(ok)
	protorequire.ProtoElementsMatch(s.T(), limiters, releaseTask.Limiters)
}

func (s *mutableStateSuite) TestWorkflowTaskStartedClockLifecycle() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	s.Nil(wft.StartedClock)
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		worker_versioning.StampFromBuildId("b1"),
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.NotNil(wft.StartedClock)
	protorequire.ProtoEqual(s.T(), wft.StartedClock, s.mutableState.GetExecutionInfo().GetWorkflowTaskStartedClock())
	protorequire.ProtoEqual(s.T(), wft.StartedClock, s.mutableState.GetStartedWorkflowTask().StartedClock)

	_, err = s.mutableState.AddWorkflowTaskTimedOutEvent(wft)
	s.NoError(err)
	s.Nil(s.mutableState.GetExecutionInfo().GetWorkflowTaskStartedClock())
}

func (s *mutableStateSuite) TestSyncExecutionInfoReplicatesWorkflowTaskStartedClock() {
	sourceClock := &clockspb.VectorClock{ClusterId: 2, ShardId: 1, Clock: 42}
	incoming := common.CloneProto(s.mutableState.GetExecutionInfo())
	incoming.WorkflowTaskScheduledEventId = 5
	incoming.WorkflowTaskStartedEventId = 6
	incoming.WorkflowTaskStartedTime = timestamppb.New(time.Unix(100, 0))
	incoming.WorkflowTaskAttempt = 1
	incoming.WorkflowTaskVersion = 7
	incoming.WorkflowTaskStartedClock = sourceClock
	incoming.WorkflowTaskLastUpdateVersionedTransition = &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: 7,
		TransitionCount:          10,
	}
	key := s.mutableState.GetWorkflowKey()

	s.NoError(s.mutableState.syncExecutionInfo(s.mutableState.executionInfo, incoming, false))

	sourceToken, err := tasktoken.RebuildCurrentWorkflowTaskToken(key, incoming)
	s.NoError(err)
	replicatedToken, err := tasktoken.RebuildCurrentWorkflowTaskToken(key, s.mutableState.GetExecutionInfo())
	s.NoError(err)
	protorequire.ProtoEqual(s.T(), sourceToken, replicatedToken)
}

func (s *mutableStateSuite) TestWorkflowTaskStartedClockLostOnEventReplication() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)
	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)

	wft, err = s.mutableState.ApplyWorkflowTaskStartedEvent(
		wft,
		wft.Version,
		wft.ScheduledEventID,
		wft.ScheduledEventID+1,
		"request-id",
		time.Now(),
		false,
		0,
		nil,
		0,
		nil,
	)
	s.NoError(err)
	s.NotNil(s.mutableState.GetStartedWorkflowTask())
	s.Nil(wft.StartedClock)
	token, err := tasktoken.RebuildCurrentWorkflowTaskToken(s.mutableState.GetWorkflowKey(), s.mutableState.GetExecutionInfo())
	s.ErrorContains(err, "workflow task started clock is missing")
	s.Nil(token)
}

func (s *mutableStateSuite) TestWorkflowTaskWorkerControlQueueLifecycle() {
	for _, tc := range []struct {
		name  string
		close func(wft *historyi.WorkflowTaskInfo) error
	}{
		{
			name: "completed",
			close: func(wft *historyi.WorkflowTaskInfo) error {
				_, err := s.mutableState.AddWorkflowTaskCompletedEvent(wft, &workflowservice.RespondWorkflowTaskCompletedRequest{}, workflowTaskCompletionLimits)
				return err
			},
		},
		{
			name: "failed",
			close: func(wft *historyi.WorkflowTaskInfo) error {
				_, err := s.mutableState.AddWorkflowTaskFailedEvent(
					wft,
					enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
					failure.NewServerFailure("failure", false),
					"",
					nil,
					"",
					"",
					"",
					0,
				)
				return err
			},
		},
		{
			name: "timed out",
			close: func(wft *historyi.WorkflowTaskInfo) error {
				_, err := s.mutableState.AddWorkflowTaskTimedOutEvent(wft)
				return err
			},
		},
	} {
		s.Run(tc.name, func() {
			s.Assertions = require.New(s.T())
			tq := &taskqueuepb.TaskQueue{Name: "tq"}
			s.createVersionedMutableStateWithCompletedWFT(tq)

			wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
			s.NoError(err)
			s.Empty(wft.WorkerControlQueue)
			_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
				wft.ScheduledEventID,
				"",
				tq,
				"",
				worker_versioning.StampFromBuildId("b1"),
				nil,
				nil,
				false,
				nil,
				0,
				"worker-control",
				nil,
			)
			s.NoError(err)
			s.Equal("worker-control", wft.WorkerControlQueue)
			s.Equal("worker-control", s.mutableState.GetStartedWorkflowTask().WorkerControlQueue)

			s.NoError(tc.close(s.mutableState.GetStartedWorkflowTask()))
			s.Empty(s.mutableState.GetExecutionInfo().GetWorkflowTaskWorkerControlQueue())
		})
	}
}

func (s *mutableStateSuite) TestSpeculativeWorkflowTaskWorkerControlQueueStaysInMemory() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.installEngineCapturingSpeculativeTimeout()

	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowId:          tests.WorkflowID,
				WorkflowType:        &commonpb.WorkflowType{Name: "workflow-type"},
				TaskQueue:           tq,
				WorkflowRunTimeout:  durationpb.New(time.Hour),
				WorkflowTaskTimeout: durationpb.New(time.Minute),
			},
			FirstWorkflowTaskBackoff: durationpb.New(time.Minute),
		},
	)
	s.NoError(err)
	_, _, err = s.mutableState.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	s.NoError(err)
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"request-id",
		tq,
		"worker-identity",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"worker-control",
		nil,
	)
	s.NoError(err)
	s.Equal("worker-control", wft.WorkerControlQueue)
	s.Equal("worker-control", s.mutableState.GetStartedWorkflowTask().WorkerControlQueue)
	s.False(s.mutableState.IsDirty())
}

func (s *mutableStateSuite) TestSyncExecutionInfoReplicatesWorkflowTaskWorkerControlQueue() {
	incoming := common.CloneProto(s.mutableState.GetExecutionInfo())
	incoming.WorkflowTaskScheduledEventId = 5
	incoming.WorkflowTaskStartedEventId = 6
	incoming.WorkflowTaskWorkerControlQueue = "worker-control"
	incoming.WorkflowTaskLastUpdateVersionedTransition = &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: 7,
		TransitionCount:          10,
	}

	s.NoError(s.mutableState.syncExecutionInfo(s.mutableState.executionInfo, incoming, false))
	s.Equal("worker-control", s.mutableState.GetExecutionInfo().GetWorkflowTaskWorkerControlQueue())
}

func (s *mutableStateSuite) TestDirtySpeculativeWorkflowTaskConvertsToNormalOnTransactionClose() {
	// Simulate an Update arriving during the first Workflow Task backoff. The Update schedules a
	// speculative Workflow Task, and Matching starts it on a versioned worker. Assigning the initial
	// Build ID creates persistent visibility work, so the start cannot remain an in-memory-only Noop:
	// transaction close must materialize the Workflow Task as normal without losing its Build ID.
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.installEngineCapturingSpeculativeTimeout()

	// Persist a workflow start with backoff, leaving no normal Workflow Task pending.
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowId:          tests.WorkflowID,
				WorkflowType:        &commonpb.WorkflowType{Name: "workflow-type"},
				TaskQueue:           tq,
				WorkflowRunTimeout:  durationpb.New(time.Hour),
				WorkflowTaskTimeout: durationpb.New(time.Minute),
			},
			FirstWorkflowTaskBackoff: durationpb.New(time.Minute),
		},
	)
	s.NoError(err)
	_, _, err = s.mutableState.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	// The Update path schedules a clean, in-memory speculative Workflow Task.
	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
	s.NoError(err)
	s.False(s.mutableState.IsDirty())

	// Starting it assigns the initial Build ID and generates a visibility task, making state dirty.
	startedEvent, wft, err := s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"request-id",
		tq,
		"worker-identity",
		worker_versioning.StampFromBuildId("1.0.0"),
		nil,
		nil,
		false,
		nil,
		0,
		"worker-control",
		nil,
	)
	s.NoError(err)
	s.Nil(startedEvent)
	s.Equal(enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE, wft.Type)
	s.Equal("1.0.0", s.mutableState.GetAssignedBuildId())
	s.True(s.mutableState.IsDirty())
	s.NotEmpty(s.mutableState.InsertTasks[tasks.CategoryVisibility])

	// Persistence converts the speculative Workflow Task to normal and replaces its in-memory
	// timeout with a persisted one.
	mutation, workflowEvents, err := s.mutableState.CloseTransactionAsMutation(
		context.Background(),
		historyi.TransactionPolicyActive,
	)
	s.NoError(err)
	s.Equal(enumsspb.WORKFLOW_TASK_TYPE_NORMAL, mutation.ExecutionInfo.GetWorkflowTaskType())
	s.Equal("worker-control", mutation.ExecutionInfo.GetWorkflowTaskWorkerControlQueue())
	s.NotEmpty(mutation.Tasks[tasks.CategoryVisibility])
	s.NotEmpty(mutation.Tasks[tasks.CategoryTimer])

	// Conversion must preserve the Build ID in the materialized WorkflowTaskStarted event.
	var persistedStartedEvent *historypb.HistoryEvent
	for _, eventBatch := range workflowEvents {
		for _, event := range eventBatch.Events {
			if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED {
				persistedStartedEvent = event
			}
		}
	}
	s.Require().NotNil(persistedStartedEvent)
	//nolint:staticcheck // SA1019: WorkerVersion is required to verify old Build ID-based versioning.
	s.Equal("1.0.0", persistedStartedEvent.GetWorkflowTaskStartedEventAttributes().GetWorkerVersion().GetBuildId())
}

/*
TestWorkflowTaskStartedEventRecordsSessionInfo tests the binding written on workflow task started events:
 1. A start records the binding it is given, even though mutable state is only updated after the event is built.
 2. A speculative task's started event, written when the task is persisted, records the binding mutable state holds
    by then.
*/
func (s *mutableStateSuite) TestWorkflowTaskStartedEventRecordsSessionInfo() {
	exclusive := &sessionpb.SessionInfo{ExclusiveWorker: true, WorkerQueue: "S"}
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	startWorkflow := func() {
		s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
		_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
			&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
			&historyservice.StartWorkflowExecutionRequest{
				NamespaceId: tests.NamespaceID.String(),
				StartRequest: &workflowservice.StartWorkflowExecutionRequest{
					WorkflowId:          tests.WorkflowID,
					WorkflowType:        &commonpb.WorkflowType{Name: "workflow-type"},
					TaskQueue:           tq,
					WorkflowRunTimeout:  durationpb.New(time.Hour),
					WorkflowTaskTimeout: durationpb.New(time.Minute),
				},
			},
		)
		s.Require().NoError(err)
	}

	s.Run("start records the given binding", func() {
		s.SetupTest()
		startWorkflow()
		wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
		s.Require().NoError(err)

		startedEvent, _, err := s.mutableState.AddWorkflowTaskStartedEvent(wft.ScheduledEventID, "request-id", tq, "worker", nil, nil, nil, false, nil, 0, "", exclusive)

		s.Require().NoError(err)
		protorequire.ProtoEqual(s.T(), exclusive, startedEvent.GetWorkflowTaskStartedEventAttributes().GetSessionInfo())
		s.Require().Empty(s.mutableState.SessionWorkerQueue())
	})

	s.Run("speculative start records the binding at persistence", func() {
		s.SetupTest()
		s.installEngineCapturingSpeculativeTimeout()
		startWorkflow()
		_, _, err := s.mutableState.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)
		wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE)
		s.Require().NoError(err)
		startedEvent, _, err := s.mutableState.AddWorkflowTaskStartedEvent(wft.ScheduledEventID, "request-id", tq, "worker", nil, nil, nil, false, nil, 0, "", exclusive)
		s.Require().NoError(err)
		s.Require().Nil(startedEvent)
		s.Require().NoError(s.mutableState.BindExclusiveWorker("S"))

		_, workflowEvents, err := s.mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)

		s.Require().NoError(err)
		var persistedStartedEvent *historypb.HistoryEvent
		for _, eventBatch := range workflowEvents {
			for _, event := range eventBatch.Events {
				if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED {
					persistedStartedEvent = event
				}
			}
		}
		s.Require().NotNil(persistedStartedEvent)
		protorequire.ProtoEqual(s.T(), exclusive, persistedStartedEvent.GetWorkflowTaskStartedEventAttributes().GetSessionInfo())
	})
}

func (s *mutableStateSuite) TestRedirectInfoValidation_Invalid() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		worker_versioning.StampFromBuildId("b2"),
		&taskqueuespb.BuildIdRedirectInfo{AssignedBuildId: "b0"},
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	expectedErr := &serviceerror2.ObsoleteDispatchBuildId{}
	s.ErrorAs(err, &expectedErr)
	s.Equal("b1", s.mutableState.GetAssignedBuildId())
	s.Equal(int64(0), s.mutableState.GetExecutionInfo().GetBuildIdRedirectCounter())
}

func (s *mutableStateSuite) TestRedirectInfoValidation_EmptyRedirectInfo() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		worker_versioning.StampFromBuildId("b2"),
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	expectedErr := &serviceerror2.ObsoleteDispatchBuildId{}
	s.ErrorAs(err, &expectedErr)
	s.Equal("b1", s.mutableState.GetAssignedBuildId())
	s.Equal(int64(0), s.mutableState.GetExecutionInfo().GetBuildIdRedirectCounter())
}

func (s *mutableStateSuite) TestRedirectInfoValidation_EmptyStamp() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		nil,
		&taskqueuespb.BuildIdRedirectInfo{AssignedBuildId: "b1"},
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	expectedErr := &serviceerror2.ObsoleteDispatchBuildId{}
	s.ErrorAs(err, &expectedErr)
	s.Equal("b1", s.mutableState.GetAssignedBuildId())
	s.Equal(int64(0), s.mutableState.GetExecutionInfo().GetBuildIdRedirectCounter())
}

func (s *mutableStateSuite) TestRedirectInfoValidation_Sticky() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	sticky := &taskqueuepb.TaskQueue{Name: "sticky-tq", Kind: enumspb.TASK_QUEUE_KIND_STICKY}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	s.Require().NoError(s.mutableState.SetStickyTaskQueue(sticky.Name, durationpb.New(time.Second)))
	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	e, wft, err := s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		sticky,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.Equal("", wft.BuildId)
	s.Equal("", e.GetWorkflowTaskStartedEventAttributes().GetWorkerVersion().GetBuildId())
	s.Equal("b1", s.mutableState.GetAssignedBuildId())
	s.Equal(int64(0), wft.BuildIdRedirectCounter)
	s.Equal(int64(0), s.mutableState.GetExecutionInfo().GetBuildIdRedirectCounter())
}

func (s *mutableStateSuite) TestRedirectInfoValidation_StickyInvalid() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	sticky := &taskqueuepb.TaskQueue{Name: "sticky-tq", Kind: enumspb.TASK_QUEUE_KIND_STICKY}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	s.Require().NoError(s.mutableState.SetStickyTaskQueue(sticky.Name, durationpb.New(time.Second)))
	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		&taskqueuepb.TaskQueue{Name: "another-sticky-tq"},
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	expectedErr := &serviceerror2.ObsoleteDispatchBuildId{}
	s.ErrorAs(err, &expectedErr)
	s.Equal("b1", s.mutableState.GetAssignedBuildId())
	s.Equal(int64(0), s.mutableState.GetExecutionInfo().GetBuildIdRedirectCounter())
}

func (s *mutableStateSuite) TestRedirectInfoValidation_UnexpectedSticky() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	sticky := &taskqueuepb.TaskQueue{Name: "sticky-tq", Kind: enumspb.TASK_QUEUE_KIND_STICKY}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		sticky,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	expectedErr := &serviceerror2.ObsoleteDispatchBuildId{}
	s.ErrorAs(err, &expectedErr)
	s.Equal("b1", s.mutableState.GetAssignedBuildId())
	s.Equal(int64(0), s.mutableState.GetExecutionInfo().GetBuildIdRedirectCounter())
}

func (s *mutableStateSuite) TestPopulateDeleteTasks_WithWorkflowTaskTimeouts() {
	// Test that workflow task timeout task references are added to BestEffortDeleteTasks when present.
	version := int64(1)
	workflowID := "wf-timeout-delete"
	runID := uuid.NewString()
	s.mutableState = TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		version,
		workflowID,
		runID,
	)

	// Create mock timeout tasks that meet the criteria
	now := time.Now().UTC()
	mockScheduleToStartTask := &tasks.WorkflowTaskTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.mutableState.GetExecutionInfo().NamespaceId,
			workflowID,
			runID,
		),
		VisibilityTimestamp: now.Add(10 * time.Second), // < 120s
		TaskID:              123,
		TimeoutType:         enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
		InMemory:            false, // Persisted task
	}

	mockStartToCloseTask := &tasks.WorkflowTaskTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.mutableState.GetExecutionInfo().NamespaceId,
			workflowID,
			runID,
		),
		VisibilityTimestamp: now.Add(30 * time.Second), // < 120s
		TaskID:              456,
		TimeoutType:         enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		InMemory:            false, // Persisted task
	}

	// Schedule and start a workflow task
	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)

	sticky := &taskqueuepb.TaskQueue{Name: "sticky-tq", Kind: enumspb.TASK_QUEUE_KIND_STICKY}
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		sticky,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)

	// Set timeout tasks directly in mutable state (simulating what task_generator does)
	s.mutableState.SetWorkflowTaskScheduleToStartTimeoutTask(mockScheduleToStartTask)
	s.mutableState.SetWorkflowTaskStartToCloseTimeoutTask(mockStartToCloseTask)
	// Call UpdateWorkflowTask to persist the workflow task info to ExecutionInfo
	s.mutableState.workflowTaskManager.UpdateWorkflowTask(wft)

	// Complete the workflow task
	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)

	// Verify that BestEffortDeleteTasks contains the timeout task keys
	del := s.mutableState.BestEffortDeleteTasks
	s.Contains(del, tasks.CategoryTimer)
	s.Equal(2, len(del[tasks.CategoryTimer]), "Should have both ScheduleToStart and StartToClose timeout tasks")
	s.Contains(del[tasks.CategoryTimer], mockScheduleToStartTask.GetKey())
	s.Contains(del[tasks.CategoryTimer], mockStartToCloseTask.GetKey())
}

func (s *mutableStateSuite) TestPopulateDeleteTasks_LongTimeout_NotIncluded() {
	// Test that timeout tasks with very long timeouts (> 120s) are NOT added to BestEffortDeleteTasks.
	version := int64(1)
	workflowID := "wf-long-timeout"
	runID := uuid.NewString()
	s.mutableState = TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		version,
		workflowID,
		runID,
	)

	// Schedule a workflow task - this sets the scheduled time
	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)

	sticky := &taskqueuepb.TaskQueue{Name: "sticky-tq", Kind: enumspb.TASK_QUEUE_KIND_STICKY}
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		sticky,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)

	// Get the actual scheduled time from wft (this is what will be used in the calculation)
	scheduledTime := wft.ScheduledTime
	if scheduledTime.IsZero() {
		// If scheduled time is not set in wft, use current time
		scheduledTime = time.Now().UTC()
	}

	// Create a timeout task with timeout > 120s relative to the actual scheduled time
	mockLongTimeoutTask := &tasks.WorkflowTaskTimeoutTask{
		WorkflowKey: definition.NewWorkflowKey(
			s.mutableState.GetExecutionInfo().NamespaceId,
			workflowID,
			runID,
		),
		VisibilityTimestamp: scheduledTime.Add(200 * time.Second), // > 120s from scheduled time
		TaskID:              123,
		TimeoutType:         enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
		InMemory:            false, // Persisted task
	}

	// Set the long timeout task directly in mutable state
	s.mutableState.SetWorkflowTaskScheduleToStartTimeoutTask(mockLongTimeoutTask)
	// Clear the StartToClose task so it doesn't interfere with the test
	s.mutableState.SetWorkflowTaskStartToCloseTimeoutTask(nil)

	// Complete the workflow task
	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)

	// Verify that BestEffortDeleteTasks does NOT contain the long timeout task
	del := s.mutableState.BestEffortDeleteTasks
	if timerTasks, exists := del[tasks.CategoryTimer]; exists {
		s.Equal(0, len(timerTasks), "Tasks with timeout > 120s should not be added to BestEffortDeleteTasks")
	}
}

// creates a mutable state with first WFT completed on Build ID "b1"
func (s *mutableStateSuite) createVersionedMutableStateWithCompletedWFT(tq *taskqueuepb.TaskQueue) {
	version := int64(12)
	workflowID := "some random workflow ID"
	runID := uuid.NewString()
	s.mutableState = TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		version,
		workflowID,
		runID,
	)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	e, wft, err := s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		worker_versioning.StampFromBuildId("b1"),
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.Equal("b1", wft.BuildId)
	s.Equal("b1", e.GetWorkflowTaskStartedEventAttributes().GetWorkerVersion().GetBuildId())
	s.Equal("b1", s.mutableState.GetAssignedBuildId())
	s.Equal(int64(0), wft.BuildIdRedirectCounter)
	s.Equal(int64(0), s.mutableState.GetExecutionInfo().GetBuildIdRedirectCounter())
	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)
}

func (s *mutableStateSuite) TestEffectiveDeployment() {
	tv := testvars.New(s)
	ms := TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		int64(12),
		tv.WorkflowID(),
		tv.RunID(),
	)
	s.Nil(ms.executionInfo.VersioningInfo)
	s.mutableState = ms
	s.verifyEffectiveDeployment(nil, enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED)

	versioningInfo := &workflowpb.WorkflowExecutionVersioningInfo{}
	ms.executionInfo.VersioningInfo = versioningInfo
	s.verifyEffectiveDeployment(nil, enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED)

	dv1 := worker_versioning.WorkerDeploymentVersionToStringV31(worker_versioning.DeploymentVersionFromDeployment(deployment1))
	dv2 := worker_versioning.WorkerDeploymentVersionToStringV31(worker_versioning.DeploymentVersionFromDeployment(deployment2))
	dv3 := worker_versioning.WorkerDeploymentVersionToStringV31(worker_versioning.DeploymentVersionFromDeployment(deployment3))

	deploymentVersion1 := worker_versioning.ExternalWorkerDeploymentVersionFromDeployment(deployment1)
	deploymentVersion2 := worker_versioning.ExternalWorkerDeploymentVersionFromDeployment(deployment2)
	deploymentVersion3 := worker_versioning.ExternalWorkerDeploymentVersionFromDeployment(deployment3)

	for _, useV32 := range []bool{true, false} {
		// ------- Without override, without transition

		// deployment is set but behavior is not -> unversioned
		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
		} else {
			versioningInfo.Version = dv1 //nolint:staticcheck // SA1019: worker versioning v0.31
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED
		s.verifyEffectiveDeployment(nil, enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED)

		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
		} else {
			versioningInfo.Version = dv1 //nolint:staticcheck // SA1019: worker versioning v0.31
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_PINNED
		s.verifyEffectiveDeployment(deployment1, enumspb.VERSIONING_BEHAVIOR_PINNED)

		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
		} else {
			versioningInfo.Version = dv1 //nolint:staticcheck // SA1019: worker versioning v0.31
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
		s.verifyEffectiveDeployment(deployment1, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)

		// ------- With override, without transition

		// deployment and behavior are not set, but override behavior is AUTO_UPGRADE -> AUTO_UPGRADE
		if useV32 {
			versioningInfo.DeploymentVersion = nil
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_AutoUpgrade{AutoUpgrade: true},
			}
		} else {
			versioningInfo.Version = "" //nolint:staticcheck // SA1019: worker versioning v0.31
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, //nolint:staticcheck // SA1019: worker versioning v0.31
			}
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED
		s.verifyEffectiveDeployment(nil, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)

		// deployment is set, behavior is not, but override behavior is AUTO_UPGRADE -> AUTO_UPGRADE
		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_AutoUpgrade{AutoUpgrade: true},
			}
		} else {
			versioningInfo.Version = dv1 //nolint:staticcheck // SA1019: worker versioning v0.31
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, //nolint:staticcheck // SA1019: worker versioning v0.31
			}
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED
		s.verifyEffectiveDeployment(deployment1, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)

		// worker says PINNED, but override behavior is AUTO_UPGRADE -> AUTO_UPGRADE
		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_AutoUpgrade{AutoUpgrade: true},
			}
		} else {
			versioningInfo.Version = dv1 //nolint:staticcheck // SA1019: worker versioning v0.31
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Behavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, //nolint:staticcheck // SA1019: worker versioning v0.31
				// Technically, API should not allow deployment to be set for AUTO_UPGRADE override, but we
				// test it this way to make sure it is ignored.
				PinnedVersion: dv2, //nolint:staticcheck // SA1019: worker versioning v0.31
			}
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_PINNED
		s.verifyEffectiveDeployment(deployment1, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)

		// deployment and behavior are not set, but override behavior is PINNED -> PINNED
		if useV32 {
			versioningInfo.DeploymentVersion = nil
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_Pinned{Pinned: &workflowpb.VersioningOverride_PinnedOverride{
					Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
					Version:  deploymentVersion2,
				}},
			}
		} else {
			versioningInfo.Version = "" //nolint:staticcheck // SA1019: worker versioning v0.31
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Behavior:      enumspb.VERSIONING_BEHAVIOR_PINNED, //nolint:staticcheck // SA1019: worker versioning v0.31
				PinnedVersion: dv2,                                //nolint:staticcheck // SA1019: worker versioning v0.31
			}
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED
		s.verifyEffectiveDeployment(deployment2, enumspb.VERSIONING_BEHAVIOR_PINNED)

		// deployment is set, behavior is not, but override behavior is PINNED --> PINNED
		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_Pinned{Pinned: &workflowpb.VersioningOverride_PinnedOverride{
					Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
					Version:  deploymentVersion2,
				}},
			}
		} else {
			versioningInfo.Version = dv1 //nolint:staticcheck // SA1019: worker versioning v0.31
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Behavior:      enumspb.VERSIONING_BEHAVIOR_PINNED, //nolint:staticcheck // SA1019: worker versioning v0.31
				PinnedVersion: dv2,                                //nolint:staticcheck // SA1019: worker versioning v0.31
			}
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED
		s.verifyEffectiveDeployment(deployment2, enumspb.VERSIONING_BEHAVIOR_PINNED)

		// worker says AUTO_UPGRADE, but override behavior is PINNED --> PINNED
		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_Pinned{Pinned: &workflowpb.VersioningOverride_PinnedOverride{
					Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
					Version:  deploymentVersion2,
				}},
			}
		} else {
			versioningInfo.Version = dv1 //nolint:staticcheck // SA1019: worker versioning v0.31
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Behavior:      enumspb.VERSIONING_BEHAVIOR_PINNED, //nolint:staticcheck // SA1019: worker versioning v0.31
				PinnedVersion: dv2,                                //nolint:staticcheck // SA1019: worker versioning v0.31
			}
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
		s.verifyEffectiveDeployment(deployment2, enumspb.VERSIONING_BEHAVIOR_PINNED)

		// worker/base says AUTO_UPGRADE, but a pending one-time override routes
		// the next workflow task as PINNED to the one-time target.
		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_OneTime{
					OneTime: &workflowpb.VersioningOverride_OneTimeOverride{
						TargetDeploymentVersion: deploymentVersion2,
					},
				},
			}
			versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
			s.verifyEffectiveDeployment(deployment2, enumspb.VERSIONING_BEHAVIOR_PINNED)
		}

		// ------- With transition

		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_AutoUpgrade{AutoUpgrade: true},
			}
			versioningInfo.VersionTransition = &workflowpb.DeploymentVersionTransition{
				DeploymentVersion: deploymentVersion3,
			}
		} else {
			versioningInfo.Version = dv1 //nolint:staticcheck // SA1019: worker versioning v0.31
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Behavior:      enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, //nolint:staticcheck // SA1019: worker versioning v0.31
				PinnedVersion: dv2,                                      //nolint:staticcheck // SA1019: worker versioning v0.31
			}
			versioningInfo.VersionTransition = &workflowpb.DeploymentVersionTransition{
				Version: dv3, //nolint:staticcheck // SA1019: worker versioning v0.31
			}
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_PINNED
		s.verifyEffectiveDeployment(deployment3, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)

		if useV32 {
			versioningInfo.DeploymentVersion = deploymentVersion1
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_AutoUpgrade{AutoUpgrade: true},
			}
			versioningInfo.VersionTransition = &workflowpb.DeploymentVersionTransition{
				DeploymentVersion: nil,
			}
		} else {
			versioningInfo.Version = dv1 //nolint:staticcheck // SA1019: worker versioning v0.31
			versioningInfo.VersioningOverride = &workflowpb.VersioningOverride{
				// Transitioning to unversioned
				Behavior:      enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, //nolint:staticcheck // SA1019: worker versioning v0.31
				PinnedVersion: dv2,                                      //nolint:staticcheck // SA1019: worker versioning v0.31
			}
			versioningInfo.VersionTransition = &workflowpb.DeploymentVersionTransition{
				Version: "", //nolint:staticcheck // SA1019: worker versioning v0.31
			}
		}
		versioningInfo.Behavior = enumspb.VERSIONING_BEHAVIOR_PINNED
		s.verifyEffectiveDeployment(nil, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)

		// clear for next round
		versioningInfo.VersioningOverride = nil
		versioningInfo.VersionTransition = nil
		versioningInfo.DeploymentVersion = nil
		versioningInfo.Version = "" //nolint:staticcheck // SA1019: worker versioning v0.31
	}
}

func (s *mutableStateSuite) verifyEffectiveDeployment(
	expectedDeployment *deploymentpb.Deployment,
	expectedBehavior enumspb.VersioningBehavior,
) {
	if !s.mutableState.GetEffectiveDeployment().Equal(expectedDeployment) {
		s.Fail(fmt.Sprintf("expected: {%s}, actual: {%s}",
			expectedDeployment.String(),
			s.mutableState.GetEffectiveDeployment().String(),
		),
		)
	}
	s.Equal(expectedBehavior, s.mutableState.GetEffectiveVersioningBehavior())
}

func oneTimeOverride(deployment *deploymentpb.Deployment) *workflowpb.VersioningOverride {
	return &workflowpb.VersioningOverride{
		Override: &workflowpb.VersioningOverride_OneTime{
			OneTime: &workflowpb.VersioningOverride_OneTimeOverride{
				TargetDeploymentVersion: worker_versioning.ExternalWorkerDeploymentVersionFromDeployment(deployment),
			},
		},
	}
}

func (s *mutableStateSuite) requireOneTimeOverride(expectedDeployment *deploymentpb.Deployment) {
	s.requireOneTimeOverrideInVersioningInfo(s.mutableState.GetExecutionInfo().GetVersioningInfo(), expectedDeployment)
}

func (s *mutableStateSuite) requireOneTimeOverrideInVersioningInfo(
	versioningInfo *workflowpb.WorkflowExecutionVersioningInfo,
	expectedDeployment *deploymentpb.Deployment,
) {
	s.Require().NotNil(versioningInfo)
	override := versioningInfo.GetVersioningOverride()
	s.Require().NotNil(override)
	oneTime := override.GetOneTime()
	s.Require().NotNil(oneTime)
	targetVersion := oneTime.GetTargetDeploymentVersion()
	s.Require().NotNil(targetVersion)
	expectedVersion := worker_versioning.ExternalWorkerDeploymentVersionFromDeployment(expectedDeployment)
	s.Equal(expectedVersion.GetDeploymentName(), targetVersion.GetDeploymentName())
	s.Equal(expectedVersion.GetBuildId(), targetVersion.GetBuildId())
}

func (s *mutableStateSuite) requireEffectiveDeploymentForState(
	ms historyi.MutableState,
	expectedDeployment *deploymentpb.Deployment,
	expectedBehavior enumspb.VersioningBehavior,
) {
	s.True(ms.GetEffectiveDeployment().Equal(expectedDeployment))
	s.Equal(expectedBehavior, ms.GetEffectiveVersioningBehavior())
}

// Creates a mutable state with first WFT completed on the given deployment and behavior set
// to the given behavior, testing expected output after Add, Start, and Complete Workflow Task.
func (s *mutableStateSuite) createMutableStateWithVersioningBehavior(
	behavior enumspb.VersioningBehavior,
	deployment *deploymentpb.Deployment,
	tq *taskqueuepb.TaskQueue,
) {
	version := int64(12)
	workflowID := "some random workflow ID"
	runID := uuid.NewString()

	s.mutableState = TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		version,
		workflowID,
		runID,
	)
	s.EqualValues(0, s.mutableState.executionInfo.WorkflowTaskStamp)
	s.mutableState.executionInfo.Attempt = 5 // pretend we are in the middle workflow task retries

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	s.verifyEffectiveDeployment(nil, enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED)

	err = s.mutableState.StartDeploymentTransition(deployment, 0)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)

	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)

	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{
			VersioningBehavior: behavior,
			Deployment:         deployment, //nolint:staticcheck // SA1019: worker versioning v0.30
		},
		workflowTaskCompletionLimits,
	)
	s.verifyEffectiveDeployment(deployment, behavior)
	s.NoError(err)
}

func (s *mutableStateSuite) TestPinnedFirstWorkflowTask() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createMutableStateWithVersioningBehavior(enumspb.VERSIONING_BEHAVIOR_PINNED, deployment1, tq)
	s.verifyEffectiveDeployment(deployment1, enumspb.VERSIONING_BEHAVIOR_PINNED)
}

func (s *mutableStateSuite) TestUnpinnedFirstWorkflowTask() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createMutableStateWithVersioningBehavior(enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, deployment1, tq)
	s.verifyEffectiveDeployment(deployment1, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)
}

func (s *mutableStateSuite) TestUnpinnedTransition() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	behavior := enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
	s.createMutableStateWithVersioningBehavior(behavior, deployment1, tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment1, behavior)

	err = s.mutableState.StartDeploymentTransition(deployment2, 0)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, behavior)

	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, behavior)

	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{
			// wf is pinned in the new build
			VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
			Deployment:         deployment2, //nolint:staticcheck // SA1019: worker versioning v0.30
		},
		workflowTaskCompletionLimits,
	)
	s.verifyEffectiveDeployment(deployment2, enumspb.VERSIONING_BEHAVIOR_PINNED)
	s.NoError(err)
}

func (s *mutableStateSuite) TestUnpinnedTransitionFailed() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	behavior := enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
	s.createMutableStateWithVersioningBehavior(behavior, deployment1, tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment1, behavior)

	err = s.mutableState.StartDeploymentTransition(deployment2, 0)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, behavior)

	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, behavior)

	_, err = s.mutableState.AddWorkflowTaskFailedEvent(
		wft,
		enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
		failure.NewServerFailure("some random workflow task failure details", false),
		"some random workflow task failure identity",
		nil,
		"",
		"",
		"",
		0,
	)
	s.NoError(err)
	// WFT failure does not fail transition
	s.verifyEffectiveDeployment(deployment2, behavior)
}

func (s *mutableStateSuite) TestUnpinnedTransitionTimeout() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	behavior := enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
	s.createMutableStateWithVersioningBehavior(behavior, deployment1, tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment1, behavior)

	err = s.mutableState.StartDeploymentTransition(deployment2, 0)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, behavior)

	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, behavior)

	_, err = s.mutableState.AddWorkflowTaskTimedOutEvent(wft)
	s.NoError(err)
	// WFT timeout does not fail transition
	s.verifyEffectiveDeployment(deployment2, behavior)
}

func (s *mutableStateSuite) verifyWorkflowOptionsUpdatedEventAttr(
	actualAttr *historypb.WorkflowExecutionOptionsUpdatedEventAttributes,
	expectedAttr *historypb.WorkflowExecutionOptionsUpdatedEventAttributes,
) {
	expectedOverride := worker_versioning.ConvertOverrideToV32(expectedAttr.GetVersioningOverride())
	actualOverride := actualAttr.GetVersioningOverride()
	s.Equal(expectedOverride.GetPinned().GetBehavior(), actualOverride.GetPinned().GetBehavior())
	s.Equal(expectedOverride.GetPinned().GetVersion().GetDeploymentName(), actualOverride.GetPinned().GetVersion().GetDeploymentName())
	s.Equal(expectedOverride.GetPinned().GetVersion().GetBuildId(), actualOverride.GetPinned().GetVersion().GetBuildId())
	s.Equal(expectedOverride.GetAutoUpgrade(), actualOverride.GetAutoUpgrade())

	s.Equal(expectedOverride.GetBehavior(), actualOverride.GetBehavior())                                       //nolint:staticcheck // SA1019: worker versioning v0.31
	s.Equal(expectedOverride.GetDeployment().GetSeriesName(), expectedOverride.GetDeployment().GetSeriesName()) //nolint:staticcheck // SA1019: worker versioning v0.30
	s.Equal(expectedOverride.GetDeployment().GetBuildId(), expectedOverride.GetDeployment().GetBuildId())       //nolint:staticcheck // SA1019: worker versioning v0.30
	s.Equal(expectedOverride.GetPinnedVersion(), actualOverride.GetPinnedVersion())                             //nolint:staticcheck // SA1019: worker versioning v0.31

	s.Equal(actualAttr.GetUnsetVersioningOverride(), expectedAttr.GetUnsetVersioningOverride())
	s.Equal(actualAttr.GetIdentity(), expectedAttr.GetIdentity())
}

func (s *mutableStateSuite) verifyOverrides(
	expectedBehavior, expectedBehaviorOverride enumspb.VersioningBehavior,
	expectedDeployment, expectedDeploymentOverride *deploymentpb.Deployment,
) {
	versioningInfo := s.mutableState.GetExecutionInfo().GetVersioningInfo()
	s.Equal(expectedBehavior, versioningInfo.GetBehavior())
	if versioningInfo.GetVersioningOverride().GetAutoUpgrade() {
		s.Equal(expectedBehaviorOverride, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)
	} else if versioningInfo.GetVersioningOverride().GetPinned().GetBehavior() == workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED {
		s.Equal(expectedBehaviorOverride, enumspb.VERSIONING_BEHAVIOR_PINNED)
	}
	expectedVersion := ""
	if expectedDeployment != nil {
		expectedVersion = worker_versioning.WorkerDeploymentVersionToStringV31(worker_versioning.DeploymentVersionFromDeployment(expectedDeployment))
	}
	s.Equal(expectedVersion, versioningInfo.GetVersion()) //nolint:staticcheck // SA1019: worker versioning v0.31
	var expectedPinnedDeploymentVersion *deploymentpb.WorkerDeploymentVersion
	if expectedDeploymentOverride != nil {
		expectedPinnedDeploymentVersion = worker_versioning.ExternalWorkerDeploymentVersionFromDeployment(expectedDeploymentOverride)
	}
	s.Equal(expectedPinnedDeploymentVersion.GetDeploymentName(), versioningInfo.GetVersioningOverride().GetPinned().GetVersion().GetDeploymentName())
	s.Equal(expectedPinnedDeploymentVersion.GetBuildId(), versioningInfo.GetVersioningOverride().GetPinned().GetVersion().GetBuildId())
}

func (s *mutableStateSuite) TestOverride_UnpinnedBase_SetPinnedAndUnsetWithEmptyOptions() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	baseBehavior := enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
	overrideBehavior := enumspb.VERSIONING_BEHAVIOR_PINNED
	id := uuid.NewString()
	s.createMutableStateWithVersioningBehavior(baseBehavior, deployment1, tq)

	// set pinned override
	event, err := s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		pinnedOptions2.GetVersioningOverride(), false, "", nil, nil, id, nil, nil, false, nil)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, overrideBehavior)
	s.verifyWorkflowOptionsUpdatedEventAttr(
		event.GetWorkflowExecutionOptionsUpdatedEventAttributes(),
		&historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
			VersioningOverride:      pinnedOptions2.GetVersioningOverride(),
			UnsetVersioningOverride: false,
			Identity:                id,
		},
	)
	s.verifyOverrides(baseBehavior, overrideBehavior, deployment1, deployment2)

	// unset pinned override with boolean
	id = uuid.NewString()
	event, err = s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(nil, true, "", nil, nil, id, nil, nil, false, nil)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment1, baseBehavior)
	s.verifyWorkflowOptionsUpdatedEventAttr(
		event.GetWorkflowExecutionOptionsUpdatedEventAttributes(),
		&historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
			VersioningOverride:      nil,
			UnsetVersioningOverride: true,
			Identity:                id,
		},
	)
	s.verifyOverrides(baseBehavior, enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED, deployment1, nil)
}

func (s *mutableStateSuite) TestOverride_PinnedBase_SetUnpinnedAndUnsetWithEmptyOptions() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	baseBehavior := enumspb.VERSIONING_BEHAVIOR_PINNED
	overrideBehavior := enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
	id := uuid.NewString()
	s.createMutableStateWithVersioningBehavior(baseBehavior, deployment1, tq)

	// set unpinned override
	event, err := s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		unpinnedOptions.GetVersioningOverride(), false, "", nil, nil, id, nil, nil, false, nil)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment1, overrideBehavior)
	s.verifyWorkflowOptionsUpdatedEventAttr(
		event.GetWorkflowExecutionOptionsUpdatedEventAttributes(),
		&historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
			VersioningOverride:      unpinnedOptions.GetVersioningOverride(),
			UnsetVersioningOverride: false,
			Identity:                id,
		},
	)
	s.verifyOverrides(baseBehavior, overrideBehavior, deployment1, nil)

	// unset pinned override with empty
	id = uuid.NewString()
	event, err = s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		nil, true, "", nil, nil, id, nil, nil, false, nil)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment1, baseBehavior)
	s.verifyWorkflowOptionsUpdatedEventAttr(
		event.GetWorkflowExecutionOptionsUpdatedEventAttributes(),
		&historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
			VersioningOverride:      nil,
			UnsetVersioningOverride: true,
			Identity:                id,
		},
	)
	s.verifyOverrides(baseBehavior, enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED, deployment1, nil)
}

func (s *mutableStateSuite) TestOverride_RedirectFails() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	baseBehavior := enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
	overrideBehavior := enumspb.VERSIONING_BEHAVIOR_PINNED
	id := uuid.NewString()
	s.createMutableStateWithVersioningBehavior(baseBehavior, deployment1, tq)

	event, err := s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		pinnedOptions3.GetVersioningOverride(), false, "", nil, nil, id, nil, nil, false, nil)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment3, overrideBehavior)
	s.verifyWorkflowOptionsUpdatedEventAttr(
		event.GetWorkflowExecutionOptionsUpdatedEventAttributes(),
		&historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
			VersioningOverride:      pinnedOptions3.GetVersioningOverride(),
			UnsetVersioningOverride: false,
			Identity:                id,
		},
	)
	s.verifyOverrides(baseBehavior, overrideBehavior, deployment1, deployment3)

	// assert that transition fails
	err = s.mutableState.StartDeploymentTransition(deployment2, 0)
	s.ErrorIs(err, ErrPinnedWorkflowCannotTransition)
	s.verifyEffectiveDeployment(deployment3, overrideBehavior)
	s.verifyOverrides(baseBehavior, overrideBehavior, deployment1, deployment3)
}

func (s *mutableStateSuite) TestOverride_BaseDeploymentUpdatedOnCompletion() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	baseBehavior := enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE
	overrideBehavior := enumspb.VERSIONING_BEHAVIOR_PINNED
	id := uuid.NewString()
	s.createMutableStateWithVersioningBehavior(baseBehavior, deployment1, tq)

	event, err := s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		pinnedOptions3.GetVersioningOverride(), false, "", nil, nil, id, nil, nil, false, nil)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment3, overrideBehavior)
	s.verifyWorkflowOptionsUpdatedEventAttr(
		event.GetWorkflowExecutionOptionsUpdatedEventAttributes(),
		&historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
			VersioningOverride:      pinnedOptions3.GetVersioningOverride(),
			UnsetVersioningOverride: false,
			Identity:                id,
		},
	)
	s.verifyOverrides(baseBehavior, overrideBehavior, deployment1, deployment3)

	// assert that redirect fails - should be its own test
	err = s.mutableState.StartDeploymentTransition(deployment2, 0)
	s.ErrorIs(err, ErrPinnedWorkflowCannotTransition)
	s.verifyEffectiveDeployment(deployment3, overrideBehavior)
	s.verifyOverrides(baseBehavior, overrideBehavior, deployment1, deployment3) // base deployment still deployment1 here -- good

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment3, overrideBehavior)

	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment3, overrideBehavior)
	s.verifyOverrides(baseBehavior, overrideBehavior, deployment1, deployment3)

	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{
			// sdk says wf is unpinned, but that does not take effect due to the override
			VersioningBehavior: baseBehavior,
			Deployment:         deployment2,
		},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment3, overrideBehavior)
	s.verifyOverrides(baseBehavior, overrideBehavior, deployment2, deployment3)

	// now we unset the override and check that the base deployment/behavior is in effect
	id = uuid.NewString()
	event, err = s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		nil, true, "", nil, nil, id, nil, nil, false, nil)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, baseBehavior)
	s.verifyWorkflowOptionsUpdatedEventAttr(
		event.GetWorkflowExecutionOptionsUpdatedEventAttributes(),
		&historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
			VersioningOverride:      nil,
			UnsetVersioningOverride: true,
			Identity:                id,
		},
	)
	s.verifyOverrides(baseBehavior, enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED, deployment2, nil)
}

func (s *mutableStateSuite) TestOneTimeOverrideClearedAfterTargetWorkflowTaskCompletion() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createMutableStateWithVersioningBehavior(enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, deployment1, tq)

	_, err := s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		oneTimeOverride(deployment2), false, "", nil, nil, uuid.NewString(), nil, nil, false, nil)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, enumspb.VERSIONING_BEHAVIOR_PINNED)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)

	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{
			VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
			Deployment:         deployment2, //nolint:staticcheck // SA1019: worker versioning v0.30
		},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)
	s.Nil(s.mutableState.GetExecutionInfo().GetVersioningInfo().GetVersioningOverride())
	s.verifyEffectiveDeployment(deployment2, enumspb.VERSIONING_BEHAVIOR_PINNED)
}

func (s *mutableStateSuite) TestOneTimeOverrideNotClearedAfterDifferentWorkflowTaskCompletion() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createMutableStateWithVersioningBehavior(enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, deployment1, tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)

	// Note: Here, we are replicating the case where the UpdateOptionsEvent is persisted while we have an
	// Started WFT
	_, err = s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		oneTimeOverride(deployment2), false, "", nil, nil, uuid.NewString(), nil, nil, false, nil)
	s.NoError(err)
	s.verifyEffectiveDeployment(deployment2, enumspb.VERSIONING_BEHAVIOR_PINNED)

	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{
			VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE,
			Deployment:         deployment1, //nolint:staticcheck // SA1019: worker versioning v0.30
		},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)
	s.requireOneTimeOverride(deployment2)
	s.verifyEffectiveDeployment(deployment2, enumspb.VERSIONING_BEHAVIOR_PINNED)
}

func (s *mutableStateSuite) TestOneTimeOverrideSearchAttributesUseTargetVersion() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createMutableStateWithVersioningBehavior(enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, deployment1, tq)

	_, err := s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		oneTimeOverride(deployment2), false, "", nil, nil, uuid.NewString(), nil, nil, false, nil)
	s.NoError(err)

	expectedVersion := worker_versioning.ExternalWorkerDeploymentVersionToString(
		worker_versioning.ExternalWorkerDeploymentVersionFromDeployment(deployment2),
	)
	s.Equal(deployment2.GetSeriesName(), s.mutableState.GetExecutionInfo().GetWorkerDeploymentName())
	s.Equal(deployment2.GetSeriesName(), s.mutableState.GetWorkerDeploymentSA())
	s.Equal(expectedVersion, s.mutableState.GetWorkerDeploymentVersionSA())
	s.Equal(enumspb.VERSIONING_BEHAVIOR_PINNED, s.mutableState.GetWorkflowVersioningBehaviorSA())
}

func (s *mutableStateSuite) TestOneTimeOverrideContinueAsNewAfterTargetWorkflowTaskCompletionAllowsAutoUpgrade() {
	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createMutableStateWithVersioningBehavior(enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE, deployment1, tq)

	_, err := s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(
		oneTimeOverride(deployment2), false, "", nil, nil, uuid.NewString(), nil, nil, false, nil)
	s.NoError(err)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(true, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)

	completedEvent, err := s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{
			VersioningBehavior: enumspb.VERSIONING_BEHAVIOR_PINNED,
			Deployment:         deployment2, //nolint:staticcheck // SA1019: worker versioning v0.30
		},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)
	s.Nil(s.mutableState.GetExecutionInfo().GetVersioningInfo().GetVersioningOverride())
	s.mutableState.SetVersioningRevisionNumber(123)

	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockEventsCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&historypb.HistoryEvent{}, nil).AnyTimes()
	_, newRunMutableState, err := s.mutableState.AddContinueAsNewEvent(
		context.Background(),
		completedEvent.GetEventId(),
		"",
		&commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
			WorkflowRunTimeout:        s.mutableState.GetExecutionInfo().WorkflowRunTimeout,
			InitialVersioningBehavior: enumspb.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_AUTO_UPGRADE,
		},
		nil,
	)
	s.NoError(err)
	s.Nil(newRunMutableState.GetExecutionInfo().GetVersioningInfo().GetVersioningOverride())
	s.requireEffectiveDeploymentForState(newRunMutableState, deployment2, enumspb.VERSIONING_BEHAVIOR_AUTO_UPGRADE)
}

func (s *mutableStateSuite) TestChecksum() {
	// set the checksum probabilities to 100% for exercising during test
	s.mockConfig.MutableStateChecksumGenProbability = func(namespace string) int { return 100 }
	s.mockConfig.MutableStateChecksumVerifyProbability = func(namespace string) int { return 100 }

	testCases := []struct {
		name                 string
		enableBufferedEvents bool
		closeTxFunc          func(ms *MutableStateImpl) (*persistencespb.Checksum, error)
	}{
		{
			name: "closeTransactionAsSnapshot",
			closeTxFunc: func(ms *MutableStateImpl) (*persistencespb.Checksum, error) {
				snapshot, _, err := ms.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyPassive)
				if err != nil {
					return nil, err
				}
				return snapshot.Checksum, err
			},
		},
		{
			name:                 "closeTransactionAsMutation",
			enableBufferedEvents: true,
			closeTxFunc: func(ms *MutableStateImpl) (*persistencespb.Checksum, error) {
				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyPassive)
				if err != nil {
					return nil, err
				}
				return mutation.Checksum, err
			},
		},
	}

	loadErrorsFunc := func() int64 {
		counter := s.testScope.Snapshot().Counters()["test.mutable_state_checksum_mismatch+operation=WorkflowContext,service_name=history"]
		if counter != nil {
			return counter.Value()
		}
		return 0
	}

	var loadErrors int64

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			dbState := s.buildWorkflowMutableState()
			if !tc.enableBufferedEvents {
				dbState.BufferedEvents = nil
			}

			// create mutable state and verify checksum is generated on close
			loadErrors = loadErrorsFunc()
			var err error
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, dbState, 123)
			s.NoError(err)
			s.Equal(loadErrors, loadErrorsFunc()) // no errors expected
			s.EqualValues(dbState.Checksum, s.mutableState.checksum)
			s.mutableState.namespaceEntry = s.newNamespaceCacheEntry()
			csum, err := tc.closeTxFunc(s.mutableState)
			s.Nil(err)
			s.NotNil(csum.Value)
			s.Equal(enumsspb.CHECKSUM_FLAVOR_IEEE_CRC32_OVER_PROTO3_BINARY, csum.Flavor)
			s.Equal(mutableStateChecksumPayloadV1, csum.Version)
			s.EqualValues(csum, s.mutableState.checksum)

			// verify checksum is verified on Load
			dbState.Checksum = csum
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, dbState, 123)
			s.NoError(err)
			s.Equal(loadErrors, loadErrorsFunc())

			// generate checksum again and verify its the same
			csum, err = tc.closeTxFunc(s.mutableState)
			s.Nil(err)
			s.NotNil(csum.Value)
			s.Equal(dbState.Checksum.Value, csum.Value)

			// modify checksum and verify Load fails
			dbState.Checksum.Value[0]++
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, dbState, 123)
			s.NoError(err)
			s.Equal(loadErrors+1, loadErrorsFunc())
			s.EqualValues(dbState.Checksum, s.mutableState.checksum)

			// test checksum is invalidated
			loadErrors = loadErrorsFunc()
			s.mockConfig.MutableStateChecksumInvalidateBefore = func() float64 {
				return float64((s.mutableState.executionInfo.LastUpdateTime.AsTime().UnixNano() / int64(time.Second)) + 1)
			}
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, dbState, 123)
			s.NoError(err)
			s.Equal(loadErrors, loadErrorsFunc())
			s.Nil(s.mutableState.checksum)

			// revert the config value for the next test case
			s.mockConfig.MutableStateChecksumInvalidateBefore = func() float64 {
				return float64(0)
			}
		})
	}
}

func (s *mutableStateSuite) TestChecksumProbabilities() {
	for _, prob := range []int{0, 100} {
		s.mockConfig.MutableStateChecksumGenProbability = func(namespace string) int { return prob }
		s.mockConfig.MutableStateChecksumVerifyProbability = func(namespace string) int { return prob }
		for range 100 {
			shouldGenerate := s.mutableState.shouldGenerateChecksum()
			shouldVerify := s.mutableState.shouldVerifyChecksum()
			s.Equal(prob == 100, shouldGenerate)
			s.Equal(prob == 100, shouldVerify)
		}
	}
}

func (s *mutableStateSuite) TestChecksumShouldInvalidate() {
	s.mockConfig.MutableStateChecksumInvalidateBefore = func() float64 { return 0 }
	s.False(s.mutableState.shouldInvalidateCheckum())
	s.mutableState.executionInfo.LastUpdateTime = timestamp.TimeNowPtrUtc()
	s.mockConfig.MutableStateChecksumInvalidateBefore = func() float64 {
		return float64((s.mutableState.executionInfo.LastUpdateTime.AsTime().UnixNano() / int64(time.Second)) + 1)
	}
	s.True(s.mutableState.shouldInvalidateCheckum())
	s.mockConfig.MutableStateChecksumInvalidateBefore = func() float64 {
		return float64((s.mutableState.executionInfo.LastUpdateTime.AsTime().UnixNano() / int64(time.Second)) - 1)
	}
	s.False(s.mutableState.shouldInvalidateCheckum())
}

func (s *mutableStateSuite) TestUpdateWorkflowStateStatus_Table() {
	s.SetupSubTest()
	cases := []struct {
		name          string
		currentState  enumsspb.WorkflowExecutionState
		currentStatus enumspb.WorkflowExecutionStatus
		toState       enumsspb.WorkflowExecutionState
		toStatus      enumspb.WorkflowExecutionStatus
		wantErr       bool
	}{
		{
			name:         "created-> {running, running}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:      false,
		},
		{
			name:         "created-> {running, paused}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
			wantErr:      false,
		},
		{
			name:         "created-> {running, completed}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			wantErr:      true,
		},
		// CREATED -> CREATED (allowed for RUNNING/PAUSED)
		{
			name:         "created-> {created, running}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:      false,
		},
		{
			name:         "created-> {created, paused}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
			wantErr:      true,
		},
		{
			name:         "created-> {created, completed} (invalid)",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			wantErr:      true,
		},
		// CREATED -> COMPLETED (allowed only for TERMINATED/TIMED_OUT/CONTINUED_AS_NEW)
		{
			name:         "created-> {completed, terminated}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			wantErr:      false,
		},
		{
			name:         "created-> {completed, timed_out}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
			wantErr:      false,
		},
		{
			name:         "created-> {completed, continued_as_new}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
			wantErr:      false,
		},
		// CREATED -> ZOMBIE (allowed for RUNNING/PAUSED)
		{
			name:         "created-> {zombie, running}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:      false,
		},
		{
			name:         "created-> {zombie, paused}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
			wantErr:      false,
		},
		// RUNNING state transitions
		{
			name:         "running-> {created, running} (invalid)",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:      true,
		},
		{
			name:         "running-> {running, paused}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
			wantErr:      false,
		},
		{
			name:         "running-> {running, terminated} (invalid)",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			wantErr:      true,
		},
		{
			name:         "running-> {completed, completed}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			wantErr:      false,
		},
		{
			name:         "running-> {completed, paused} (invalid)",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
			wantErr:      true,
		},
		{
			name:         "running-> {zombie, running}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:      false,
		},
		{
			name:         "running-> {zombie, paused}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
			wantErr:      false,
		},
		{
			name:         "running-> {zombie, terminated} (invalid)",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			wantErr:      true,
		},
		// COMPLETED state transitions
		{
			name:          "completed-> {completed, sameStatus} (no-op)",
			currentState:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			currentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			toState:       enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			toStatus:      enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			wantErr:       false,
		},
		{
			name:          "completed-> {created, running} (invalid)",
			currentState:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			currentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			toState:       enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toStatus:      enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:       true,
		},
		{
			name:          "completed-> {running, running} (invalid)",
			currentState:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			currentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			toState:       enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toStatus:      enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:       true,
		},
		{
			name:          "completed-> {zombie, running} (invalid)",
			currentState:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			currentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			toState:       enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toStatus:      enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:       true,
		},
		{
			name:          "completed-> {completed, differentStatus} (invalid)",
			currentState:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			currentStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			toState:       enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			toStatus:      enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
			wantErr:       true,
		},
		// ZOMBIE state transitions
		{
			name:         "zombie-> {created, running}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:      false,
		},
		{
			name:         "zombie-> {created, paused}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
			wantErr:      true,
		},
		{
			name:         "zombie-> {running, paused}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
			wantErr:      false,
		},
		{
			name:         "zombie-> {completed, terminated}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			wantErr:      false,
		},
		{
			name:         "zombie-> {completed, paused} (invalid)",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
			wantErr:      true,
		},
		{
			name:         "zombie-> {zombie, running}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:      false,
		},
		{
			name:         "zombie-> {zombie, terminated} (invalid)",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
			wantErr:      true,
		},
		// VOID state (no validation)
		{
			name:         "void-> {running, running}",
			currentState: enumsspb.WORKFLOW_EXECUTION_STATE_VOID,
			toState:      enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			toStatus:     enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			wantErr:      false,
		},
	}

	for _, c := range cases {
		s.Run(c.name, func() {
			s.SetupSubTest()
			s.mutableState.executionState.State = c.currentState
			// default current status to RUNNING unless specified
			curStatus := c.currentStatus
			if curStatus == 0 {
				curStatus = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
			}
			s.mutableState.executionState.Status = curStatus
			_, err := s.mutableState.UpdateWorkflowStateStatus(c.toState, c.toStatus)
			if c.wantErr {
				s.Error(err)
			} else {
				s.NoError(err)
			}
			if !c.wantErr { // if the transition was successful, verify the state and status are updated.
				s.Equal(c.toState, s.mutableState.executionState.State)
				s.Equal(c.toStatus, s.mutableState.executionState.Status)
			}
		})
	}
}

func (s *mutableStateSuite) TestUpdateWorkflowStateStatus_VisibilityTracking() {
	s.SetupSubTest()
	s.mutableState.executionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_CREATED
	s.mutableState.executionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING

	_, err := s.mutableState.UpdateWorkflowStateStatus(
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	)
	s.NoError(err)
	s.True(s.mutableState.executionStateUpdated)
	s.False(s.mutableState.visibilityUpdated)

	_, err = s.mutableState.UpdateWorkflowStateStatus(
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED,
	)
	s.NoError(err)
	s.True(s.mutableState.visibilityUpdated)
}

func (s *mutableStateSuite) TestAddWorkflowExecutionPausedEvent() {
	s.SetupSubTest()
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	// Complete another WFT to obtain a valid completed event id for scheduling an activity.
	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		worker_versioning.StampFromBuildId("b1"),
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	completedEvent, err := s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)

	// Schedule an activity (pending) using the completed WFT event id.
	_, activityInfo, err := s.mutableState.AddActivityTaskScheduledEvent(
		completedEvent.GetEventId(),
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:   "act-1",
			ActivityType: &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:    tq,
		},
		false,
	)
	s.NoError(err)
	prevActivityStamp := activityInfo.Stamp

	// Create a pending workflow task, but don't start it.
	_, err = s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)

	// Pause and assert activity stamps incremented.
	pausedEvent, err := s.mutableState.AddWorkflowExecutionPausedEvent("tester", "reason", uuid.NewString())
	s.NoError(err)

	updatedActivityInfo, ok := s.mutableState.GetActivityInfo(activityInfo.ScheduledEventId)
	s.True(ok)
	s.Greater(updatedActivityInfo.Stamp, prevActivityStamp)

	// The pending workflow task was scheduled but never started, so pausing
	// must fail it outright rather than merely invalidating it, and reset the
	// attempt counter so a subsequently scheduled task is a fresh, non-transient one.
	s.False(s.mutableState.HasPendingWorkflowTask())
	s.Nil(s.mutableState.GetPendingWorkflowTask())
	s.Equal(int32(1), s.mutableState.executionInfo.WorkflowTaskAttempt)
	s.Equal(enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED, s.mutableState.executionInfo.GetLastWorkflowTaskFailureCause())

	// assert the event is marked as 'worker may ignore' so that older SDKs can safely ignore it.
	s.True(pausedEvent.GetWorkerMayIgnore())
}

// TestAddWorkflowExecutionPausedEvent_StartedWorkflowTaskLeftAlone verifies
// that pausing while a workflow task is already started (in flight with a
// worker) leaves it completely untouched: its stamp, attempt, and identity
// are unchanged, so the worker's eventual completion or failure is accepted
// normally, and an unresponsive worker's task still resolves via its own
// start-to-close timeout.
func (s *mutableStateSuite) TestAddWorkflowExecutionPausedEvent_StartedWorkflowTaskLeftAlone() {
	s.SetupSubTest()
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	// Create and start a workflow task, but don't complete it.
	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		worker_versioning.StampFromBuildId("b1"),
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	prevWFTStamp := wft.Stamp
	prevWFTAttempt := wft.Attempt

	pausedEvent, err := s.mutableState.AddWorkflowExecutionPausedEvent("tester", "reason", uuid.NewString())
	s.NoError(err)

	wftInfo := s.mutableState.GetPendingWorkflowTask()
	s.NotNil(wftInfo)
	s.Equal(wft.ScheduledEventID, wftInfo.ScheduledEventID)
	s.Equal(wft.StartedEventID, wftInfo.StartedEventID)
	s.Equal(prevWFTStamp, wftInfo.Stamp)
	s.Equal(prevWFTAttempt, wftInfo.Attempt)
	s.Equal(enumspb.WORKFLOW_TASK_FAILED_CAUSE_UNSPECIFIED, s.mutableState.executionInfo.GetLastWorkflowTaskFailureCause())

	s.True(pausedEvent.GetWorkerMayIgnore())
}

func (s *mutableStateSuite) TestAddWorkflowExecutionUnpausedEvent() {
	s.SetupSubTest()
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	// Complete another WFT to obtain a valid completed event id for scheduling an activity.
	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		"",
		tq,
		"",
		worker_versioning.StampFromBuildId("b1"),
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	completedEvent, err := s.mutableState.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)

	// Schedule an activity (pending) using the completed WFT event id.
	_, activityInfo, err := s.mutableState.AddActivityTaskScheduledEvent(
		completedEvent.GetEventId(),
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:   "act-1",
			ActivityType: &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:    tq,
		},
		false,
	)
	s.NoError(err)
	// Create a pending workflow task.
	pendingWFT, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)

	s.Equal(pendingWFT.ScheduledEventID, s.mutableState.GetPendingWorkflowTask().ScheduledEventID)

	// Pause first to simulate paused workflow state.
	_, err = s.mutableState.AddWorkflowExecutionPausedEvent("tester", "reason", uuid.NewString())
	s.NoError(err)

	// Capture activity stamp after pause.
	pausedActivityInfo, ok := s.mutableState.GetActivityInfo(activityInfo.ScheduledEventId)
	s.True(ok)
	pausedActivityStamp := pausedActivityInfo.Stamp

	// The pending workflow task was scheduled but never started, so pausing
	// must fail it outright (in the same transaction as the paused event)
	// rather than merely invalidating it, and reset the attempt counter so
	// the task created on unpause is a fresh, non-transient one.
	s.False(s.mutableState.HasPendingWorkflowTask())
	s.Nil(s.mutableState.GetPendingWorkflowTask())
	s.Equal(int32(1), s.mutableState.executionInfo.WorkflowTaskAttempt)
	s.Equal(enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED, s.mutableState.executionInfo.GetLastWorkflowTaskFailureCause())

	// Unpause and verify.
	unpausedEvent, err := s.mutableState.AddWorkflowExecutionUnpausedEvent("tester", "reason", uuid.NewString())
	s.NoError(err)

	// PauseInfo should be cleared and status should be RUNNING.
	s.Nil(s.mutableState.executionInfo.PauseInfo)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.mutableState.executionState.Status)

	// Stamps should be incremented again (only for activities) on unpause.
	updatedActivityInfo, ok := s.mutableState.GetActivityInfo(activityInfo.ScheduledEventId)
	s.True(ok)
	s.Greater(updatedActivityInfo.Stamp, pausedActivityStamp)

	// The task failed at pause time stays cleared through unpause; the
	// unpause API (not ApplyWorkflowExecutionUnpausedEvent) is responsible
	// for scheduling the fresh one.
	s.False(s.mutableState.HasPendingWorkflowTask())
	s.Nil(s.mutableState.GetPendingWorkflowTask())

	err = ScheduleWorkflowTask(s.mutableState)
	s.NoError(err)
	currentWFT := s.mutableState.GetPendingWorkflowTask()
	s.NotNil(currentWFT)
	s.Greater(currentWFT.ScheduledEventID, pendingWFT.ScheduledEventID)

	// assert the event is marked as 'worker may ignore' so that older SDKs can safely ignore it.
	s.True(unpausedEvent.GetWorkerMayIgnore())
}

func (s *mutableStateSuite) TestPauseWorkflowExecution_FailStateValidation() {
	s.SetupSubTest()
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	// Simulate a completed workflow where transitioning status to PAUSED is invalid.
	s.mutableState.executionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	s.mutableState.executionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	prevStatus := s.mutableState.executionState.Status

	_, err := s.mutableState.AddWorkflowExecutionPausedEvent("tester", "test_reason", uuid.NewString())
	s.Error(err)
	// Status should remain unchanged and PauseInfo should not be set when validation fails.
	s.Equal(prevStatus, s.mutableState.executionState.Status)
	s.Nil(s.mutableState.executionInfo.PauseInfo)
}

func (s *mutableStateSuite) TestContinueAsNewMinBackoff() {
	// set ContinueAsNew min interval to 5s
	s.mockConfig.WorkflowIdReuseMinimalInterval = func(namespace string) time.Duration {
		return 5 * time.Second
	}

	// with no backoff, verify min backoff is in [3s, 5s]
	minBackoff := s.mutableState.ContinueAsNewMinBackoff(nil).AsDuration()
	s.NotZero(minBackoff)
	s.True(minBackoff >= 3*time.Second)
	s.True(minBackoff <= 5*time.Second)

	// with 2s backoff, verify min backoff is in [3s, 5s]
	minBackoff = s.mutableState.ContinueAsNewMinBackoff(durationpb.New(time.Second * 2)).AsDuration()
	s.NotZero(minBackoff)
	s.True(minBackoff >= 3*time.Second)
	s.True(minBackoff <= 5*time.Second)

	// with 6s backoff, verify min backoff unchanged
	backoff := time.Second * 6
	minBackoff = s.mutableState.ContinueAsNewMinBackoff(durationpb.New(backoff)).AsDuration()
	s.NotZero(minBackoff)
	s.True(minBackoff == backoff)

	// set start time to be 3s ago
	startTime := timestamppb.New(time.Now().Add(-time.Second * 3))
	s.mutableState.executionInfo.StartTime = startTime
	s.mutableState.executionInfo.ExecutionTime = startTime
	s.mutableState.executionState.StartTime = startTime
	// with no backoff, verify min backoff is in [0, 2s]
	minBackoff = s.mutableState.ContinueAsNewMinBackoff(nil).AsDuration()
	s.NotNil(minBackoff)
	s.True(minBackoff >= 0)
	s.True(minBackoff <= 2*time.Second, "%v\n", minBackoff)

	// with 2s backoff, verify min backoff not changed
	backoff = time.Second * 2
	minBackoff = s.mutableState.ContinueAsNewMinBackoff(durationpb.New(backoff)).AsDuration()
	s.True(minBackoff == backoff)

	// set start time to be 5s ago
	startTime = timestamppb.New(time.Now().Add(-time.Second * 5))
	s.mutableState.executionInfo.StartTime = startTime
	s.mutableState.executionInfo.ExecutionTime = startTime
	s.mutableState.executionState.StartTime = startTime
	// with no backoff, verify backoff unchanged (no backoff needed)
	minBackoff = s.mutableState.ContinueAsNewMinBackoff(nil).AsDuration()
	s.Zero(minBackoff)

	// with 2s backoff, verify backoff unchanged
	backoff = time.Second * 2
	minBackoff = s.mutableState.ContinueAsNewMinBackoff(durationpb.New(backoff)).AsDuration()
	s.True(minBackoff == backoff)
}

func (s *mutableStateSuite) TestContinueAsNewMinBackoffExecutionCompletesBeforeExecutionTime() {
	s.mockConfig.WorkflowIdReuseMinimalInterval = func(namespace string) time.Duration {
		return time.Second
	}

	now := time.Now()
	s.mutableState.timeSource = clock.NewEventTimeSource().Update(now)

	// Guard against clock skew or malformed state making StartTime later than now.
	// The lifetime should be clamped at zero, so the full minimal interval is still applied.
	s.mutableState.executionState.StartTime = timestamppb.New(now.Add(time.Second))
	s.mutableState.executionInfo.ExecutionTime = nil

	minBackoff := s.mutableState.ContinueAsNewMinBackoff(nil).AsDuration()
	s.Equal(time.Second, minBackoff)

	// Simulate a delayed-start run that actually executed and closed before its ExecutionTime.
	// In that case lifetime should fall back to close - StartTime, not become negative.
	s.mutableState.executionState.StartTime = timestamppb.New(now.Add(-100 * time.Millisecond))
	s.mutableState.executionInfo.ExecutionTime = timestamppb.New(now.Add(time.Second))

	minBackoff = s.mutableState.ContinueAsNewMinBackoff(nil).AsDuration()
	s.Equal(900*time.Millisecond, minBackoff)

	// Existing backoff already satisfies the minimal interval when combined with the fallback lifetime.
	backoff := time.Second
	minBackoff = s.mutableState.ContinueAsNewMinBackoff(durationpb.New(backoff)).AsDuration()
	s.Equal(backoff, minBackoff)
}

func (s *mutableStateSuite) TestEventReapplied() {
	runID := uuid.NewString()
	eventID := int64(1)
	version := int64(2)
	dedupResource := definition.NewEventReappliedID(runID, eventID, version)
	isReapplied := s.mutableState.IsResourceDuplicated(dedupResource)
	s.False(isReapplied)
	s.mutableState.UpdateDuplicatedResource(dedupResource)
	isReapplied = s.mutableState.IsResourceDuplicated(dedupResource)
	s.True(isReapplied)
}

func (s *mutableStateSuite) TestTransientWorkflowTaskSchedule_CurrentVersionChanged() {
	version := int64(2000)
	workflowID := "some random workflow ID"
	runID := uuid.NewString()
	s.mutableState = TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		version,
		workflowID,
		runID,
	)
	_, _ = s.prepareTransientWorkflowTaskCompletionFirstBatchApplied(version, workflowID, runID)
	err := s.mutableState.ApplyWorkflowTaskFailedEvent()
	s.NoError(err)

	err = s.mutableState.UpdateCurrentVersion(version+1, true)
	s.NoError(err)
	versionHistories := s.mutableState.GetExecutionInfo().GetVersionHistories()
	versionHistory, err := versionhistory.GetCurrentVersionHistory(versionHistories)
	s.NoError(err)
	err = versionhistory.AddOrUpdateVersionHistoryItem(versionHistory, &historyspb.VersionHistoryItem{
		EventId: s.mutableState.GetNextEventID() - 1,
		Version: version,
	})
	s.NoError(err)

	wt, err := s.mutableState.AddWorkflowTaskScheduledEventAsHeartbeat(true, timestamp.TimeNowPtrUtc(), enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	s.NotNil(wt)

	s.Equal(int32(1), s.mutableState.GetExecutionInfo().WorkflowTaskAttempt)
	s.Equal(0, s.mutableState.hBuilder.NumBufferedEvents())
}

func (s *mutableStateSuite) TestTransientWorkflowTaskStart_CurrentVersionChanged() {
	version := int64(2000)
	workflowID := "some random workflow ID"
	runID := uuid.NewString()
	s.mutableState = TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		version,
		workflowID,
		runID,
	)
	_, _ = s.prepareTransientWorkflowTaskCompletionFirstBatchApplied(version, workflowID, runID)
	err := s.mutableState.ApplyWorkflowTaskFailedEvent()
	s.NoError(err)

	versionHistories := s.mutableState.GetExecutionInfo().GetVersionHistories()
	versionHistory, err := versionhistory.GetCurrentVersionHistory(versionHistories)
	s.NoError(err)
	err = versionhistory.AddOrUpdateVersionHistoryItem(versionHistory, &historyspb.VersionHistoryItem{
		EventId: s.mutableState.GetNextEventID() - 1,
		Version: version,
	})
	s.NoError(err)

	wt, err := s.mutableState.AddWorkflowTaskScheduledEventAsHeartbeat(true, timestamp.TimeNowPtrUtc(), enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	s.NotNil(wt)

	err = s.mutableState.UpdateCurrentVersion(version+1, true)
	s.NoError(err)

	f, err := tqid.NewTaskQueueFamily("", "tq")
	s.NoError(err)

	_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
		s.mutableState.GetNextEventID(),
		uuid.NewString(),
		&taskqueuepb.TaskQueue{Name: f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(5).RpcName()},
		"random identity",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	s.Equal(0, s.mutableState.hBuilder.NumBufferedEvents())

	mutation, err := s.mutableState.hBuilder.Finish(true)
	s.NoError(err)
	s.Equal(1, len(mutation.DBEventsBatches))
	s.Equal(2, len(mutation.DBEventsBatches[0]))
	attrs := mutation.DBEventsBatches[0][0].GetWorkflowTaskScheduledEventAttributes()
	s.NotNil(attrs)
	s.Equal("tq", attrs.TaskQueue.Name)
}

// After losing active, the old active must only write to flush buffered events; otherwise its write
// lands on a branch that loses to the new active.
func (s *mutableStateSuite) TestStartTransactionHandleWorkflowTaskFailover_ActiveToPassive() {
	version := int64(2000)
	newVersion := version + 1
	s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ bool, v int64) string {
			if v == newVersion {
				return cluster.TestAlternativeClusterName
			}
			return cluster.TestCurrentClusterName
		}).AnyTimes()

	for _, tc := range []struct {
		name     string
		buffered bool
	}{
		{name: "NoBufferedEvents"},
		{name: "BufferedEvents", buffered: true},
	} {
		s.Run(tc.name, func() {
			workflowID, runID := "wf-"+uuid.NewString(), uuid.NewString()
			s.mutableState = TestGlobalMutableState(s.mockShard, s.mockEventsCache, s.logger, version, workflowID, runID)
			_, _ = s.prepareTransientWorkflowTaskCompletionFirstBatchApplied(version, workflowID, runID)
			versionHistory, err := versionhistory.GetCurrentVersionHistory(s.mutableState.GetExecutionInfo().GetVersionHistories())
			s.NoError(err)
			s.NoError(versionhistory.AddOrUpdateVersionHistoryItem(versionHistory, &historyspb.VersionHistoryItem{
				EventId: s.mutableState.GetNextEventID() - 1,
				Version: version,
			}))
			if tc.buffered {
				s.NoError(s.mutableState.UpdateCurrentVersion(version, true))
				_, err = s.mutableState.AddWorkflowExecutionSignaled("signal", &commonpb.Payloads{}, "identity", &commonpb.Header{}, "", nil)
				s.NoError(err)
				// Persist the buffer, as a load after failover reads buffered events from the DB.
				_, _, err = s.mutableState.CloseTransactionAsMutation(s.T().Context(), historyi.TransactionPolicyActive)
				s.NoError(err)
				s.True(s.mutableState.HasBufferedEvents())
			}
			startedTask := s.mutableState.GetStartedWorkflowTask()
			s.NotNil(startedTask)

			// The namespace failed over to the other cluster.
			s.NoError(s.mutableState.UpdateCurrentVersion(newVersion, true))
			flushBeforeReady, err := s.mutableState.startTransactionHandleWorkflowTaskFailover()
			s.NoError(err)

			s.Equal(tc.buffered, flushBeforeReady)
			if !tc.buffered {
				s.Equal(startedTask.ScheduledEventID, s.mutableState.GetStartedWorkflowTask().ScheduledEventID)
				s.Equal(newVersion, s.mutableState.GetCurrentVersion())
			}
		})
	}
}

func (s *mutableStateSuite) TestNewMutableStateInChain() {
	executionTimerTaskStatuses := []int32{
		TimerTaskStatusNone,
		TimerTaskStatusCreated,
	}

	for _, taskStatus := range executionTimerTaskStatuses {
		s.T().Run(
			fmt.Sprintf("TimerTaskStatus: %v", taskStatus),
			func(t *testing.T) {
				currentMutableState := TestGlobalMutableState(
					s.mockShard,
					s.mockEventsCache,
					s.logger,
					1000,
					tests.WorkflowID,
					uuid.NewString(),
				)
				currentMutableState.GetExecutionInfo().WorkflowExecutionTimerTaskStatus = taskStatus

				newMutableState, err := NewMutableStateInChain(
					s.mockShard,
					s.mockEventsCache,
					s.logger,
					tests.GlobalNamespaceEntry,
					tests.WorkflowID,
					uuid.NewString(),
					s.mockShard.GetTimeSource().Now(),
					currentMutableState,
				)
				s.NoError(err)
				s.Equal(taskStatus, newMutableState.GetExecutionInfo().WorkflowExecutionTimerTaskStatus)
			},
		)
	}
}

func (s *mutableStateSuite) TestSanitizedMutableState() {
	txnID := int64(2000)
	runID := uuid.NewString()
	mutableState := TestGlobalMutableState(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		1000,
		tests.WorkflowID,
		runID,
	)

	mutableState.executionInfo.LastFirstEventTxnId = txnID
	mutableState.executionInfo.ParentClock = &clockspb.VectorClock{
		ShardId: 1,
		Clock:   1,
	}
	mutableState.pendingChildExecutionInfoIDs = map[int64]*persistencespb.ChildExecutionInfo{1: {
		Clock: &clockspb.VectorClock{
			ShardId: 1,
			Clock:   1,
		},
	}}
	mutableState.executionInfo.WorkflowExecutionTimerTaskStatus = TimerTaskStatusCreated
	mutableState.executionInfo.TaskGenerationShardClockTimestamp = 1000
	mutableState.executionInfo.PersistenceMetadata = []byte("persistence-metadata")

	stateMachineDef := hsmtest.NewDefinition("test")
	err := s.mockShard.StateMachineRegistry().RegisterMachine(stateMachineDef)
	s.NoError(err)
	_, err = mutableState.HSM().AddChild(hsm.Key{Type: stateMachineDef.Type(), ID: "child_1"}, hsmtest.NewData(hsmtest.State1))
	s.NoError(err)

	mutableStateProto := mutableState.CloneToProto()
	mutableStateProto.ExecutionInfo.ExecutionStats = &persistencespb.ExecutionStats{
		HistorySize:  4096,
		StorageUsage: &persistencespb.StorageUsage{MutableStateByteSeconds: 111, HistoryByteSeconds: 222},
	}
	sanitizedMutableState, err := NewSanitizedMutableState(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, mutableStateProto, 0)
	s.NoError(err)
	s.Equal(int64(0), sanitizedMutableState.executionInfo.LastFirstEventTxnId)
	// Storage usage is per cluster: the source cluster's counter is not carried over, but the rest of
	// ExecutionStats is.
	s.Nil(sanitizedMutableState.executionInfo.GetExecutionStats().GetStorageUsage())
	s.Equal(int64(4096), sanitizedMutableState.executionInfo.GetExecutionStats().GetHistorySize())
	s.Nil(sanitizedMutableState.executionInfo.ParentClock)
	for _, childInfo := range sanitizedMutableState.pendingChildExecutionInfoIDs {
		s.Nil(childInfo.Clock)
	}
	s.Equal(int32(TimerTaskStatusNone), sanitizedMutableState.executionInfo.WorkflowExecutionTimerTaskStatus)
	s.Zero(sanitizedMutableState.executionInfo.TaskGenerationShardClockTimestamp)
	s.Nil(sanitizedMutableState.executionInfo.PersistenceMetadata)
	err = sanitizedMutableState.HSM().Walk(func(node *hsm.Node) error {
		if node.Parent != nil {
			s.Equal(int64(1), node.InternalRepr().TransitionCount)
		}
		return nil
	})
	s.NoError(err)
}

func (s *mutableStateSuite) prepareTransientWorkflowTaskCompletionFirstBatchApplied(version int64, workflowID, runID string) (*historypb.HistoryEvent, *historypb.HistoryEvent) {
	namespaceID := tests.NamespaceID
	execution := &commonpb.WorkflowExecution{
		WorkflowId: workflowID,
		RunId:      runID,
	}

	now := time.Now().UTC()
	workflowType := "some random workflow type"
	taskqueue := "some random taskqueue"
	workflowTimeout := 222 * time.Second
	runTimeout := 111 * time.Second
	workflowTaskTimeout := 11 * time.Second
	workflowTaskAttempt := int32(1)

	eventID := int64(1)
	workflowStartEvent := &historypb.HistoryEvent{
		Version:   version,
		EventId:   eventID,
		EventTime: timestamppb.New(now),
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
			WorkflowType:             &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: taskqueue},
			Input:                    nil,
			WorkflowExecutionTimeout: durationpb.New(workflowTimeout),
			WorkflowRunTimeout:       durationpb.New(runTimeout),
			WorkflowTaskTimeout:      durationpb.New(workflowTaskTimeout),
		}},
	}
	eventID++

	workflowTaskScheduleEvent := &historypb.HistoryEvent{
		Version:   version,
		EventId:   eventID,
		EventTime: timestamppb.New(now),
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{
			TaskQueue:           &taskqueuepb.TaskQueue{Name: taskqueue},
			StartToCloseTimeout: durationpb.New(workflowTaskTimeout),
			Attempt:             workflowTaskAttempt,
		}},
	}
	eventID++

	workflowTaskStartedEvent := &historypb.HistoryEvent{
		Version:   version,
		EventId:   eventID,
		EventTime: timestamppb.New(now),
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{
			ScheduledEventId: workflowTaskScheduleEvent.GetEventId(),
			RequestId:        uuid.NewString(),
		}},
	}
	eventID++

	_ = &historypb.HistoryEvent{
		Version:   version,
		EventId:   eventID,
		EventTime: timestamppb.New(now),
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskFailedEventAttributes{WorkflowTaskFailedEventAttributes: &historypb.WorkflowTaskFailedEventAttributes{
			ScheduledEventId: workflowTaskScheduleEvent.GetEventId(),
			StartedEventId:   workflowTaskStartedEvent.GetEventId(),
		}},
	}
	eventID++

	s.mockEventsCache.EXPECT().PutEvent(
		events.EventKey{
			NamespaceID: namespaceID,
			WorkflowID:  execution.GetWorkflowId(),
			RunID:       execution.GetRunId(),
			EventID:     workflowStartEvent.GetEventId(),
			Version:     version,
			ShardUUID:   s.mockShard.GetOwner(),
		},
		workflowStartEvent,
	)
	err := s.mutableState.ApplyWorkflowExecutionStartedEvent(
		nil,
		execution,
		uuid.NewString(),
		workflowStartEvent,
	)
	s.Nil(err)

	// setup transient workflow task
	wt, err := s.mutableState.ApplyWorkflowTaskScheduledEvent(
		workflowTaskScheduleEvent.GetVersion(),
		workflowTaskScheduleEvent.GetEventId(),
		workflowTaskScheduleEvent.GetWorkflowTaskScheduledEventAttributes().GetTaskQueue(),
		workflowTaskScheduleEvent.GetWorkflowTaskScheduledEventAttributes().GetStartToCloseTimeout(),
		workflowTaskScheduleEvent.GetWorkflowTaskScheduledEventAttributes().GetAttempt(),
		nil,
		nil,
		enumsspb.WORKFLOW_TASK_TYPE_NORMAL,
	)
	s.Nil(err)
	s.NotNil(wt)

	wt, err = s.mutableState.ApplyWorkflowTaskStartedEvent(
		nil,
		workflowTaskStartedEvent.GetVersion(),
		workflowTaskScheduleEvent.GetEventId(),
		workflowTaskStartedEvent.GetEventId(),
		workflowTaskStartedEvent.GetWorkflowTaskStartedEventAttributes().GetRequestId(),
		timestamp.TimeValue(workflowTaskStartedEvent.GetEventTime()),
		false,
		123678,
		nil,
		int64(0),
		nil,
	)
	s.Nil(err)
	s.NotNil(wt)

	err = s.mutableState.ApplyWorkflowTaskFailedEvent()
	s.Nil(err)

	workflowTaskAttempt = int32(123)
	newWorkflowTaskScheduleEvent := &historypb.HistoryEvent{
		Version:   version,
		EventId:   eventID,
		EventTime: timestamppb.New(now),
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{
			TaskQueue:           &taskqueuepb.TaskQueue{Name: taskqueue},
			StartToCloseTimeout: durationpb.New(workflowTaskTimeout),
			Attempt:             workflowTaskAttempt,
		}},
	}
	eventID++

	newWorkflowTaskStartedEvent := &historypb.HistoryEvent{
		Version:   version,
		EventId:   eventID,
		EventTime: timestamppb.New(now),
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{
			ScheduledEventId: workflowTaskScheduleEvent.GetEventId(),
			RequestId:        uuid.NewString(),
		}},
	}
	eventID++

	wt, err = s.mutableState.ApplyWorkflowTaskScheduledEvent(
		newWorkflowTaskScheduleEvent.GetVersion(),
		newWorkflowTaskScheduleEvent.GetEventId(),
		newWorkflowTaskScheduleEvent.GetWorkflowTaskScheduledEventAttributes().GetTaskQueue(),
		newWorkflowTaskScheduleEvent.GetWorkflowTaskScheduledEventAttributes().GetStartToCloseTimeout(),
		newWorkflowTaskScheduleEvent.GetWorkflowTaskScheduledEventAttributes().GetAttempt(),
		nil,
		nil,
		enumsspb.WORKFLOW_TASK_TYPE_NORMAL,
	)
	s.Nil(err)
	s.NotNil(wt)

	wt, err = s.mutableState.ApplyWorkflowTaskStartedEvent(
		nil,
		newWorkflowTaskStartedEvent.GetVersion(),
		newWorkflowTaskScheduleEvent.GetEventId(),
		newWorkflowTaskStartedEvent.GetEventId(),
		newWorkflowTaskStartedEvent.GetWorkflowTaskStartedEventAttributes().GetRequestId(),
		timestamp.TimeValue(newWorkflowTaskStartedEvent.GetEventTime()),
		false,
		123678,
		nil,
		int64(0),
		nil,
	)
	s.Nil(err)
	s.NotNil(wt)

	s.mutableState.SetHistoryBuilder(historybuilder.NewImmutable([]*historypb.HistoryEvent{
		newWorkflowTaskScheduleEvent,
		newWorkflowTaskStartedEvent,
	}))
	_, _, err = s.mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyPassive)
	s.NoError(err)

	return newWorkflowTaskScheduleEvent, newWorkflowTaskStartedEvent
}

func (s *mutableStateSuite) newNamespaceCacheEntry() *namespace.Namespace {
	return namespace.NewNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: "mutableStateTest"},
		&persistencespb.NamespaceConfig{},
		true,
		&persistencespb.NamespaceReplicationConfig{},
		1,
	)
}

func (s *mutableStateSuite) buildWorkflowMutableState() *persistencespb.WorkflowMutableState {

	namespaceID := s.namespaceEntry.ID()
	we := &commonpb.WorkflowExecution{
		WorkflowId: "wId",
		RunId:      tests.RunID,
	}
	tl := "testTaskQueue"
	failoverVersion := s.namespaceEntry.FailoverVersion(tests.WorkflowID)

	startTime := timestamppb.New(time.Date(2020, 8, 22, 1, 2, 3, 4, time.UTC))
	info := &persistencespb.WorkflowExecutionInfo{
		NamespaceId:                             namespaceID.String(),
		WorkflowId:                              we.GetWorkflowId(),
		TaskQueue:                               tl,
		WorkflowTypeName:                        "wType",
		WorkflowRunTimeout:                      timestamp.DurationFromSeconds(200),
		DefaultWorkflowTaskTimeout:              timestamp.DurationFromSeconds(100),
		LastCompletedWorkflowTaskStartedEventId: int64(99),
		LastUpdateTime:                          timestamp.TimeNowPtrUtc(),
		ExecutionTime:                           startTime,
		WorkflowTaskVersion:                     failoverVersion,
		WorkflowTaskScheduledEventId:            101,
		WorkflowTaskStartedEventId:              102,
		WorkflowTaskTimeout:                     timestamp.DurationFromSeconds(100),
		WorkflowTaskAttempt:                     1,
		WorkflowTaskType:                        enumsspb.WORKFLOW_TASK_TYPE_NORMAL,
		VersionHistories: &historyspb.VersionHistories{
			Histories: []*historyspb.VersionHistory{
				{
					BranchToken: []byte("token#1"),
					Items: []*historyspb.VersionHistoryItem{
						{EventId: 102, Version: failoverVersion},
					},
				},
			},
		},
		TransitionHistory: []*persistencespb.VersionedTransition{
			{
				NamespaceFailoverVersion: failoverVersion,
				TransitionCount:          1024,
			},
		},
		FirstExecutionRunId:              uuid.NewString(),
		WorkflowExecutionTimerTaskStatus: TimerTaskStatusCreated,
	}

	state := &persistencespb.WorkflowExecutionState{
		RunId:     we.GetRunId(),
		State:     enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		Status:    enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		StartTime: startTime,
	}

	activityInfos := map[int64]*persistencespb.ActivityInfo{
		90: {
			Version:                failoverVersion,
			ScheduledEventId:       int64(90),
			ScheduledTime:          timestamppb.New(time.Now().UTC()),
			StartedEventId:         common.EmptyEventID,
			StartedTime:            timestamppb.New(time.Now().UTC()),
			ActivityId:             "activityID_5",
			ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
			ScheduleToCloseTimeout: timestamp.DurationFromSeconds(200),
			StartToCloseTimeout:    timestamp.DurationFromSeconds(300),
			HeartbeatTimeout:       timestamp.DurationFromSeconds(50),
		},
	}

	expiryTime := timestamp.TimeNowPtrUtcAddDuration(time.Hour)
	timerInfos := map[string]*persistencespb.TimerInfo{
		"25": {
			Version:        failoverVersion,
			TimerId:        "25",
			StartedEventId: 85,
			ExpiryTime:     expiryTime,
		},
	}

	childInfos := map[int64]*persistencespb.ChildExecutionInfo{
		80: {
			Version:               failoverVersion,
			InitiatedEventId:      80,
			InitiatedEventBatchId: 20,
			StartedEventId:        common.EmptyEventID,
			CreateRequestId:       uuid.NewString(),
			Namespace:             tests.Namespace.String(),
			WorkflowTypeName:      "code.uber.internal/test/foobar",
		},
	}

	requestCancelInfo := map[int64]*persistencespb.RequestCancelInfo{
		70: {
			Version:               failoverVersion,
			InitiatedEventBatchId: 20,
			CancelRequestId:       uuid.NewString(),
			InitiatedEventId:      70,
		},
	}

	signalInfos := map[int64]*persistencespb.SignalInfo{
		75: {
			Version:               failoverVersion,
			InitiatedEventId:      75,
			InitiatedEventBatchId: 17,
			RequestId:             uuid.NewString(),
		},
	}

	signalRequestIDs := []string{
		"signal_request_id_1",
	}

	chasmNodes := map[string]*persistencespb.ChasmNode{
		"component-path": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{NamespaceFailoverVersion: failoverVersion, TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: failoverVersion, TransitionCount: 90},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{},
				},
			},
			Data: &commonpb.DataBlob{Data: []byte("test-data")},
		},
		"component-path/collection": {
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition:    &persistencespb.VersionedTransition{NamespaceFailoverVersion: failoverVersion, TransitionCount: 1},
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: failoverVersion, TransitionCount: 90},
				Attributes: &persistencespb.ChasmNodeMetadata_CollectionAttributes{
					CollectionAttributes: &persistencespb.ChasmCollectionAttributes{},
				},
			},
		},
	}

	bufferedEvents := []*historypb.HistoryEvent{
		{
			EventId:   common.BufferedEventID,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
			Version:   failoverVersion,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: &historypb.WorkflowExecutionSignaledEventAttributes{
				SignalName: "test-signal-buffered",
				Input:      payloads.EncodeString("test-signal-buffered-input"),
			}},
		},
	}

	return &persistencespb.WorkflowMutableState{
		ExecutionInfo:       info,
		ExecutionState:      state,
		NextEventId:         int64(103),
		ActivityInfos:       activityInfos,
		TimerInfos:          timerInfos,
		ChildExecutionInfos: childInfos,
		RequestCancelInfos:  requestCancelInfo,
		SignalInfos:         signalInfos,
		ChasmNodes:          chasmNodes,
		SignalRequestedIds:  signalRequestIDs,
		BufferedEvents:      bufferedEvents,
	}
}

func (s *mutableStateSuite) TestUpdateInfos() {
	ctx := context.Background()
	cacheStore := map[events.EventKey]*historypb.HistoryEvent{}
	dbstate := s.buildWorkflowMutableState()
	var err error

	namespaceEntry := tests.GlobalNamespaceEntry
	s.mutableState, err = NewMutableStateFromDB(
		s.mockShard,
		NewMapEventCache(s.T(), cacheStore),
		s.logger,
		namespaceEntry,
		dbstate,
		123,
	)
	s.NoError(err)
	err = s.mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
	s.NoError(err)

	// 1st accepted update (without acceptedRequest)
	updateID1 := fmt.Sprintf("%s-1-accepted-update-id", s.T().Name())
	acptEvent1, err := s.mutableState.AddWorkflowExecutionUpdateAcceptedEvent(
		updateID1,
		fmt.Sprintf("%s-1-accepted-msg-id", s.T().Name()),
		1,
		nil) // no acceptedRequest!
	s.NoError(err)
	s.NotNil(acptEvent1)

	// 2nd accepted update (with acceptedRequest)
	updateID2 := fmt.Sprintf("%s-2-accepted-update-id", s.T().Name())
	acptEvent2, err := s.mutableState.AddWorkflowExecutionUpdateAcceptedEvent(
		updateID2,
		fmt.Sprintf("%s-2-accepted-msg-id", s.T().Name()),
		1,
		&updatepb.Request{Meta: &updatepb.Meta{UpdateId: updateID2}})
	s.NoError(err)
	s.NotNil(acptEvent2)

	_, err = s.mutableState.AddWorkflowExecutionUpdateCompletedEvent(
		1234,
		&updatepb.Response{
			Meta: &updatepb.Meta{UpdateId: s.T().Name() + "-completed-update-without-accepted-event"},
			Outcome: &updatepb.Outcome{
				Value: &updatepb.Outcome_Success{Success: testPayloads},
			},
		},
	)
	s.Error(err)

	completedEvent, err := s.mutableState.AddWorkflowExecutionUpdateCompletedEvent(
		acptEvent1.EventId,
		&updatepb.Response{
			Meta: &updatepb.Meta{UpdateId: updateID1},
			Outcome: &updatepb.Outcome{
				Value: &updatepb.Outcome_Success{Success: testPayloads},
			},
		},
	)
	s.NoError(err)
	s.NotNil(completedEvent)

	s.Len(cacheStore, 3, "expected 1 UpdateCompleted event + 2 UpdateAccepted events in cache")

	numCompleted := 0
	numAccepted := 0
	s.mutableState.VisitUpdates(func(updID string, updInfo *persistencespb.UpdateInfo) {
		s.Contains([]string{updateID1, updateID2}, updID)
		switch {
		case updInfo.GetCompletion() != nil:
			numCompleted++
		case updInfo.GetAcceptance() != nil:
			numAccepted++
		}
	})
	s.Equal(numCompleted, 1, "expected 1 completed")
	s.Equal(numAccepted, 1, "expected 1 accepted")

	s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(
		namespaceEntry.IsGlobalNamespace(),
		namespaceEntry.FailoverVersion(tests.WorkflowID),
	).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	mutation, _, err := s.mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	s.Len(mutation.ExecutionInfo.UpdateInfos, 2,
		"expected 1 completed update + 1 accepted in mutation")

	// this must be done after the transaction is closed
	// as GetCompletedUpdate relies on event version history which is only updated when closing the transaction
	completedUpdate, err := s.mutableState.GetCompletedUpdate(ctx, completedEvent.GetWorkflowExecutionUpdateCompletedEventAttributes().GetMeta().GetUpdateId())
	s.NoError(err)
	s.Equal(completedEvent.GetWorkflowExecutionUpdateCompletedEventAttributes().GetOutcome(), completedUpdate.GetOutcome())
	s.Equal(acptEvent1.GetEventId(), completedUpdate.GetAcceptedEventId())

	_, err = s.mutableState.GetCompletedUpdate(ctx, "not_an_update_id")
	s.Error(err)
	s.IsType((*serviceerror.NotFound)(nil), err)
}

func (s *mutableStateSuite) TestUpdateInfos_NexusSerializationContext() {
	cacheStore := map[events.EventKey]*historypb.HistoryEvent{}
	namespaceEntry := tests.GlobalNamespaceEntry
	var err error
	s.mutableState, err = NewMutableStateFromDB(
		s.mockShard,
		NewMapEventCache(s.T(), cacheStore),
		s.logger,
		namespaceEntry,
		s.buildWorkflowMutableState(),
		123,
	)
	s.NoError(err)
	err = s.mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
	s.NoError(err)

	admittedCtx := &nexuspb.PropagatedSerializationContext{Endpoint: "endpoint-1", Service: "service-1", Operation: "operation-1"}
	acceptedCtx := &nexuspb.PropagatedSerializationContext{Endpoint: "endpoint-2", Service: "service-2", Operation: "operation-2"}

	// Durably admitted update (e.g. after reset) accepted without a request keeps the context from admission.
	admittedUpdateID := s.T().Name() + "-admitted"
	_, err = s.mutableState.AddWorkflowExecutionUpdateAdmittedEvent(
		&updatepb.Request{
			Meta:                                &updatepb.Meta{UpdateId: admittedUpdateID},
			PropagatedNexusSerializationContext: admittedCtx,
		},
		enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY,
	)
	s.NoError(err)
	protorequire.ProtoEqual(s.T(), admittedCtx, s.mutableState.GetUpdateNexusSerializationContext(admittedUpdateID))
	_, err = s.mutableState.AddWorkflowExecutionUpdateAcceptedEvent(admittedUpdateID, "msg-1", 1, nil)
	s.NoError(err)
	protorequire.ProtoEqual(s.T(), admittedCtx, s.mutableState.GetUpdateNexusSerializationContext(admittedUpdateID))

	// Update accepted with a request takes the context from the accepted request and retains it on completion.
	acceptedUpdateID := s.T().Name() + "-accepted"
	acptEvent, err := s.mutableState.AddWorkflowExecutionUpdateAcceptedEvent(
		acceptedUpdateID,
		"msg-2",
		1,
		&updatepb.Request{
			Meta:                                &updatepb.Meta{UpdateId: acceptedUpdateID},
			PropagatedNexusSerializationContext: acceptedCtx,
		},
	)
	s.NoError(err)
	protorequire.ProtoEqual(s.T(), acceptedCtx, s.mutableState.GetUpdateNexusSerializationContext(acceptedUpdateID))
	_, err = s.mutableState.AddWorkflowExecutionUpdateCompletedEvent(
		acptEvent.EventId,
		&updatepb.Response{
			Meta:    &updatepb.Meta{UpdateId: acceptedUpdateID},
			Outcome: &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: testPayloads}},
		},
	)
	s.NoError(err)
	protorequire.ProtoEqual(s.T(), acceptedCtx, s.mutableState.GetUpdateNexusSerializationContext(acceptedUpdateID))

	// Update without a Nexus context.
	noContextUpdateID := s.T().Name() + "-no-context"
	_, err = s.mutableState.AddWorkflowExecutionUpdateAcceptedEvent(
		noContextUpdateID,
		"msg-3",
		1,
		&updatepb.Request{Meta: &updatepb.Meta{UpdateId: noContextUpdateID}},
	)
	s.NoError(err)
	s.Nil(s.mutableState.GetUpdateNexusSerializationContext(noContextUpdateID))
	s.Nil(s.mutableState.GetUpdateNexusSerializationContext("not_an_update_id"))
}

func (s *mutableStateSuite) TestApplyWorkflowExecutionStartedEvent_PersistsChasmWorkflowRoot() {
	registry := chasm.NewRegistry(s.logger)
	s.NoError(registry.Register(&chasm.CoreLibrary{}))
	s.NoError(registry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry())))
	s.mockShard.SetChasmRegistry(registry)
	s.mockConfig.EnableChasm = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	testCases := []struct {
		name        string
		rootOnStart bool
	}{
		{name: "enabled", rootOnStart: true},
		{name: "disabled", rootOnStart: false},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.mockConfig.EnableCHASMWorkflowRootOnStart = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.rootOnStart)
			ms := NewMutableState(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, tests.WorkflowID, tests.RunID, time.Now().UTC())
			s.True(ms.ChasmEnabled())

			_, err := ms.AddWorkflowExecutionStartedEvent(
				&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
				&historyservice.StartWorkflowExecutionRequest{StartRequest: &workflowservice.StartWorkflowExecutionRequest{}},
			)
			s.NoError(err)

			snapshot, _, err := ms.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
			s.NoError(err)

			if !tc.rootOnStart {
				s.Empty(snapshot.ChasmNodes)
				return
			}

			s.Len(snapshot.ChasmNodes, 1)
			rootNode, ok := snapshot.ChasmNodes[""]
			s.True(ok)
			s.Equal(uint32(chasm.WorkflowArchetypeID), rootNode.GetMetadata().GetComponentAttributes().GetTypeId())
			// The root must be identified by the transition that persisted it, under the namespace's
			// failover version rather than an empty version.
			s.NotEqual(common.EmptyVersion, rootNode.GetMetadata().GetInitialVersionedTransition().GetNamespaceFailoverVersion())
			protorequire.ProtoEqual(s.T(), ms.CurrentVersionedTransition(), rootNode.GetMetadata().GetInitialVersionedTransition())
			protorequire.ProtoEqual(s.T(), ms.CurrentVersionedTransition(), rootNode.GetMetadata().GetLastUpdateVersionedTransition())
		})
	}
}

func (s *mutableStateSuite) TestApplyUpdateAcceptedEventDualWritesRequestIDDuringTransition() {
	registry := chasm.NewRegistry(s.logger)
	s.NoError(registry.Register(&chasm.CoreLibrary{}))
	s.NoError(registry.Register(chasmcallback.NewNilLibrary()))
	s.NoError(registry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry())))
	s.mockShard.SetChasmRegistry(registry)
	s.mockConfig.EnableChasm = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.mockConfig.EnableCHASMWorkflowRootOnStart = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	for _, tc := range []struct {
		name                  string
		enableCHASMCallbacks  bool
		enableUpdateCallbacks bool
		wantCHASMRequestID    bool
	}{
		{
			name:                  "CHASM update callbacks enabled",
			enableCHASMCallbacks:  true,
			enableUpdateCallbacks: true,
			wantCHASMRequestID:    true,
		},
		{
			name:                  "CHASM callbacks disabled",
			enableUpdateCallbacks: true,
		},
		{
			name:                 "Update callbacks disabled",
			enableCHASMCallbacks: true,
		},
	} {
		s.Run(tc.name, func() {
			s.mockConfig.EnableCHASMCallbacks =
				dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.enableCHASMCallbacks)
			s.mockConfig.EnableWorkflowUpdateCallbacks =
				dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.enableUpdateCallbacks)
			ms := NewMutableState(
				s.mockShard,
				s.mockEventsCache,
				s.logger,
				s.namespaceEntry,
				tests.WorkflowID,
				tests.RunID,
				time.Now().UTC(),
			)
			_, err := ms.AddWorkflowExecutionStartedEvent(
				&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
				&historyservice.StartWorkflowExecutionRequest{StartRequest: &workflowservice.StartWorkflowExecutionRequest{}},
			)
			s.NoError(err)

			const (
				updateID  = "transition-update-id"
				requestID = "transition-request-id"
			)
			acceptedRequest := &updatepb.Request{
				Meta:      &updatepb.Meta{UpdateId: updateID},
				RequestId: requestID,
				CompletionCallbacks: []*commonpb.Callback{{
					Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: "http://localhost/callback"}},
				}},
			}
			_, err = ms.AddWorkflowExecutionUpdateAcceptedEvent(updateID, "message-id", 1, acceptedRequest)
			s.NoError(err)

			_, legacyRequestIDFound := ms.GetExecutionState().GetRequestIds()[requestID]
			s.True(legacyRequestIDFound)
			wf, chasmCtx, err := ms.ChasmWorkflowComponentReadOnly(context.Background())
			s.NoError(err)
			reference, found := wf.CallbackAttachmentEventReference(chasmCtx, updateID, requestID)
			s.Equal(tc.wantCHASMRequestID, found)
			if tc.wantCHASMRequestID {
				s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, reference.EventType)
			}

		})
	}
}

func (s *mutableStateSuite) TestApplyUpdateAcceptedEventAlwaysReconstructsLegacyRequestID() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any())
	s.mockConfig.EnableCHASMCallbacks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.mockConfig.EnableWorkflowUpdateCallbacks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

	const (
		updateID  = "replay-update-id"
		requestID = "replay-request-id"
	)
	event := &historypb.HistoryEvent{
		EventId:   2,
		EventTime: timestamppb.Now(),
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionUpdateAcceptedEventAttributes{
			WorkflowExecutionUpdateAcceptedEventAttributes: &historypb.WorkflowExecutionUpdateAcceptedEventAttributes{
				ProtocolInstanceId: updateID,
				AcceptedRequest: &updatepb.Request{
					Meta:      &updatepb.Meta{UpdateId: updateID},
					RequestId: requestID,
					CompletionCallbacks: []*commonpb.Callback{{
						Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: "http://localhost/callback"}},
					}},
				},
			},
		},
	}
	s.NoError(s.mutableState.ApplyWorkflowExecutionUpdateAcceptedEvent(event))
	s.Contains(s.mutableState.GetExecutionState().GetRequestIds(), requestID)
}

// TestGetNexusUpdateCompletion_TransientReadErrorPropagated verifies that we correctly propagate
// an update completion event read error if the event was actually recorded in-memory.
func (s *mutableStateSuite) TestGetNexusUpdateCompletion_TransientReadErrorPropagated() {
	ctx := context.Background()

	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{StartRequest: &workflowservice.StartWorkflowExecutionRequest{}},
	)
	s.NoError(err)
	_, err = s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)

	updateID := s.T().Name() + "-update-id"
	acptEvent, err := s.mutableState.AddWorkflowExecutionUpdateAcceptedEvent(
		updateID, s.T().Name()+"-msg-id", 1,
		&updatepb.Request{Meta: &updatepb.Meta{UpdateId: updateID}},
	)
	s.NoError(err)

	completedEvent, err := s.mutableState.AddWorkflowExecutionUpdateCompletedEvent(
		acptEvent.EventId,
		&updatepb.Response{
			Meta:    &updatepb.Meta{UpdateId: updateID},
			Outcome: &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: testPayloads}},
		},
	)
	s.NoError(err)

	_, err = s.mutableState.AddCompletedWorkflowEvent(
		completedEvent.GetEventId(),
		&commandpb.CompleteWorkflowExecutionCommandAttributes{},
		"",
	)
	s.NoError(err)

	// Close the transaction to create the event version history used by the read.
	_, _, err = s.mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	transientErr := serviceerror.NewUnavailablef("simulated transient read failure")
	s.mockEventsCache.EXPECT().GetEvent(
		gomock.Any(),
		gomock.Any(),
		gomock.Cond(func(key events.EventKey) bool { return key.EventID == completedEvent.GetEventId() }),
		gomock.Any(),
		gomock.Any(),
	).Return(nil, transientErr)
	s.mockEventsCache.EXPECT().GetEvent(
		gomock.Any(),
		gomock.Any(),
		gomock.Cond(func(key events.EventKey) bool { return key.EventID != completedEvent.GetEventId() }),
		gomock.Any(),
		gomock.Any(),
	).Return(&historypb.HistoryEvent{}, nil).AnyTimes()

	// If the cache + persistence read returns a transient error but the completion is recorded, it must
	// not be misclassified as another error.
	opts, err := s.mutableState.GetNexusUpdateCompletion(ctx, updateID, "some-request-id")
	var unavailableErr *serviceerror.Unavailable
	s.Equal(nexusrpc.CompleteOperationOptions{}, opts)
	s.ErrorAs(err, &unavailableErr, "expect transientErr to be propagated back to caller")
}

func (s *mutableStateSuite) TestGetNexusUpdateCompletionPreservesOutcomeOnBacklinkReadError() {
	ctx := s.T().Context()
	ms := s.enableChasmCallbacks(10)
	s.Require().NoError(s.mockShard.ChasmRegistry().Register(chasmcallback.NewNilLibrary()))
	const updateID, requestID = "update-id", "request-id"

	_, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{StartRequest: &workflowservice.StartWorkflowExecutionRequest{}},
	)
	s.Require().NoError(err)
	accepted, err := ms.AddWorkflowExecutionUpdateAcceptedEvent(updateID, "message-id", 1, &updatepb.Request{
		Meta:                &updatepb.Meta{UpdateId: updateID},
		RequestId:           requestID,
		CompletionCallbacks: testCompletionCallbacks(1),
	})
	s.Require().NoError(err)
	completed, err := ms.AddWorkflowExecutionUpdateCompletedEvent(accepted.GetEventId(), &updatepb.Response{
		Meta:    &updatepb.Meta{UpdateId: updateID},
		Outcome: &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: testPayloads}},
	})
	s.Require().NoError(err)
	_, _, err = ms.CloseTransactionAsMutation(ctx, historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	s.mockEventsCache.EXPECT().GetEvent(
		gomock.Any(), gomock.Any(),
		gomock.Cond(func(key events.EventKey) bool { return key.EventID == completed.GetEventId() }),
		gomock.Any(), gomock.Any(),
	).Return(completed, nil).Times(2)

	// Remove the legacy mirror so only the CHASM lookup can return the reference.
	delete(ms.executionState.RequestIds, requestID)
	workflowLink := &commonpb.Link_WorkflowEvent{
		Namespace:  ms.GetNamespaceEntry().Name().String(),
		WorkflowId: ms.executionInfo.GetWorkflowId(),
		RunId:      ms.executionState.GetRunId(),
	}
	attachmentLink := common.CloneProto(workflowLink)
	attachmentLink.Reference = &commonpb.Link_WorkflowEvent_RequestIdRef{
		RequestIdRef: &commonpb.Link_WorkflowEvent_RequestIdReference{
			RequestId: requestID,
			EventType: accepted.GetEventType(),
		},
	}
	opts, err := ms.GetNexusUpdateCompletion(ctx, updateID, requestID)
	s.Require().NoError(err)
	s.Equal(testPayloads.GetPayloads()[0], opts.Result)
	s.Require().Len(opts.Links, 1)
	s.Equal(commonnexus.ConvertLinkWorkflowEventToNexusLink(attachmentLink), opts.Links[0])

	// An empty registry cannot resolve the Workflow component, but the outcome is still available.
	registry := chasm.NewRegistry(s.logger)
	ms.chasmTree = chasm.NewEmptyTree(registry, ms, chasm.DefaultPathEncoder, s.logger, metrics.NoopMetricsHandler)
	_, _, lookupErr := ms.ChasmWorkflowComponentReadOnly(ctx)
	s.Require().Error(lookupErr)

	opts, err = ms.GetNexusUpdateCompletion(ctx, updateID, requestID)
	s.Require().NoError(err)
	s.Equal(testPayloads.GetPayloads()[0], opts.Result)
	s.Require().Len(opts.Links, 1)
	s.Equal(commonnexus.ConvertLinkWorkflowEventToNexusLink(workflowLink), opts.Links[0])
}

func (s *mutableStateSuite) TestApplyActivityTaskStartedEvent() {
	state := s.buildWorkflowMutableState()

	var err error
	s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, state, 123)
	s.NoError(err)

	var scheduledEventID int64
	var ai *persistencespb.ActivityInfo
	for scheduledEventID, ai = range s.mutableState.GetPendingActivityInfos() {
		break
	}
	s.Nil(ai.LastHeartbeatDetails)

	now := time.Now().UTC()
	version := int64(101)
	requestID := "102"
	eventID := int64(104)
	attributes := &historypb.ActivityTaskStartedEventAttributes{
		ScheduledEventId: scheduledEventID,
		RequestId:        requestID,
	}
	err = s.mutableState.ApplyActivityTaskStartedEvent(&historypb.HistoryEvent{
		EventId:   eventID,
		EventTime: timestamppb.New(now),
		Version:   version,
		Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{
			ActivityTaskStartedEventAttributes: attributes,
		},
	})
	s.NoError(err)
	s.Assert().Equal(version, ai.Version)
	s.Assert().Equal(eventID, ai.StartedEventId)
	s.NotNil(ai.StartedTime)
	s.Assert().Equal(now, ai.StartedTime.AsTime())
	s.Assert().Equal(requestID, ai.RequestId)
	s.Assert().Nil(ai.LastHeartbeatDetails)
}

func (s *mutableStateSuite) TestAddContinueAsNewEvent_Default() {
	dbState := s.buildWorkflowMutableState()
	dbState.BufferedEvents = nil
	serializationContext := &nexuspb.PropagatedSerializationContext{
		Endpoint:  "endpoint",
		Service:   "service",
		Operation: "operation",
	}
	dbState.ExecutionInfo.PropagatedNexusSerializationContext = serializationContext

	var err error
	s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, dbState, 123)
	s.NoError(err)

	workflowTaskInfo := s.mutableState.GetStartedWorkflowTask()
	workflowTaskCompletedEvent, err := s.mutableState.AddWorkflowTaskCompletedEvent(
		workflowTaskInfo,
		&workflowservice.RespondWorkflowTaskCompletedRequest{},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)

	coll := callbacks.MachineCollection(s.mutableState.HSM())
	_, err = coll.Add(
		"test-callback-carryover",
		callbacks.NewCallback(
			"random-request-id",
			timestamppb.Now(),
			callbacks.NewWorkflowClosedTrigger(),
			&persistencespb.Callback{
				Variant: &persistencespb.Callback_Nexus_{
					Nexus: &persistencespb.Callback_Nexus{
						Url: "test-callback-carryover-url",
					},
				},
			},
		),
	)
	s.NoError(err)

	s.mockEventsCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(&historypb.HistoryEvent{}, nil)
	var newRunStartEvent *historypb.HistoryEvent
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).Do(func(_ events.EventKey, event *historypb.HistoryEvent) {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			newRunStartEvent = event
		}
	}).Times(2)
	_, newRunMutableState, err := s.mutableState.AddContinueAsNewEvent(
		context.Background(),
		workflowTaskCompletedEvent.GetEventId(),
		"",
		&commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
			// All other fields will default to those in the current run.
			WorkflowRunTimeout: s.mutableState.GetExecutionInfo().WorkflowRunTimeout,
		},
		nil,
	)
	s.NoError(err)

	newColl := callbacks.MachineCollection(newRunMutableState.HSM())
	s.Equal(1, newColl.Size())

	currentRunExecutionInfo := s.mutableState.GetExecutionInfo()
	newRunExecutionInfo := newRunMutableState.GetExecutionInfo()
	s.Equal(currentRunExecutionInfo.TaskQueue, newRunExecutionInfo.TaskQueue)
	s.Equal(currentRunExecutionInfo.WorkflowTypeName, newRunExecutionInfo.WorkflowTypeName)
	protorequire.ProtoEqual(s.T(), currentRunExecutionInfo.DefaultWorkflowTaskTimeout, newRunExecutionInfo.DefaultWorkflowTaskTimeout)
	protorequire.ProtoEqual(s.T(), currentRunExecutionInfo.WorkflowRunTimeout, newRunExecutionInfo.WorkflowRunTimeout)
	protorequire.ProtoEqual(s.T(), currentRunExecutionInfo.WorkflowExecutionExpirationTime, newRunExecutionInfo.WorkflowExecutionExpirationTime)
	s.Equal(currentRunExecutionInfo.WorkflowExecutionTimerTaskStatus, newRunExecutionInfo.WorkflowExecutionTimerTaskStatus)
	s.Equal(currentRunExecutionInfo.FirstExecutionRunId, newRunExecutionInfo.FirstExecutionRunId)
	s.Require().NotNil(newRunStartEvent)
	protorequire.ProtoEqual(s.T(), serializationContext,
		newRunStartEvent.GetWorkflowExecutionStartedEventAttributes().GetPropagatedNexusSerializationContext())

	// Add more checks here if needed.
}

/*
TestAddContinueAsNewEventInheritsSessionInfo tests the binding the next run of a workflow bound to a multi-session
worker takes:
 1. Continue-as-new on the same task queue records the binding on the new run's started event and binds the new run.
 2. A cron run, or a run that upgrades on continue-as-new, starts unbound: nothing is recorded and the new run is not
    bound.
*/
func (s *mutableStateSuite) TestAddContinueAsNewEventInheritsSessionInfo() {
	s.mockEventsCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(&historypb.HistoryEvent{}, nil).AnyTimes()
	var newRunStartEvent *historypb.HistoryEvent
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).Do(func(_ events.EventKey, event *historypb.HistoryEvent) {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			newRunStartEvent = event
		}
	}).AnyTimes()
	for _, tc := range []struct {
		name            string
		initiator       enumspb.ContinueAsNewInitiator
		initialBehavior enumspb.ContinueAsNewVersioningBehavior
		inherited       *sessionpb.SessionInfo
	}{
		{name: "continue-as-new", initiator: enumspb.CONTINUE_AS_NEW_INITIATOR_WORKFLOW, inherited: &sessionpb.SessionInfo{WorkerQueue: "X"}},
		{name: "upgrade on continue-as-new", initiator: enumspb.CONTINUE_AS_NEW_INITIATOR_WORKFLOW, initialBehavior: enumspb.CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_AUTO_UPGRADE},
		{name: "cron", initiator: enumspb.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE},
	} {
		s.Run(tc.name, func() {
			dbState := s.buildWorkflowMutableState()
			dbState.BufferedEvents = nil
			ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, dbState, 123)
			s.Require().NoError(err)
			ms.setStickyTaskQueueAndBinding("X", nil, &persistencespb.SessionState{})
			completedEvent, err := ms.AddWorkflowTaskCompletedEvent(
				ms.GetStartedWorkflowTask(), &workflowservice.RespondWorkflowTaskCompletedRequest{}, workflowTaskCompletionLimits)
			s.Require().NoError(err)

			newRunStartEvent = nil
			_, newRun, err := ms.AddContinueAsNewEvent(context.Background(), completedEvent.GetEventId(), "",
				&commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
					WorkflowRunTimeout:        ms.GetExecutionInfo().WorkflowRunTimeout,
					Initiator:                 tc.initiator,
					InitialVersioningBehavior: tc.initialBehavior,
				}, nil)
			s.Require().NoError(err)

			s.Require().NotNil(newRunStartEvent)
			protorequire.ProtoEqual(s.T(), tc.inherited, newRunStartEvent.GetWorkflowExecutionStartedEventAttributes().GetInheritedSessionInfo())
			s.Equal(tc.inherited.GetWorkerQueue(), newRun.SessionWorkerQueue())
		})
	}
}

func (s *mutableStateSuite) TestTotalEntitiesCount() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	// scheduling, starting & completing workflow task is omitted here

	workflowTaskCompletedEventID := int64(4)
	_, _, err := s.mutableState.AddActivityTaskScheduledEvent(
		workflowTaskCompletedEventID,
		&commandpb.ScheduleActivityTaskCommandAttributes{},
		false,
	)
	s.NoError(err)

	_, _, err = s.mutableState.AddStartChildWorkflowExecutionInitiatedEvent(
		workflowTaskCompletedEventID,
		&commandpb.StartChildWorkflowExecutionCommandAttributes{},
		namespace.ID(uuid.NewString()),
	)
	s.NoError(err)

	_, _, err = s.mutableState.AddTimerStartedEvent(
		workflowTaskCompletedEventID,
		&commandpb.StartTimerCommandAttributes{},
	)
	s.NoError(err)

	_, _, err = s.mutableState.AddRequestCancelExternalWorkflowExecutionInitiatedEvent(
		workflowTaskCompletedEventID,
		uuid.NewString(),
		&commandpb.RequestCancelExternalWorkflowExecutionCommandAttributes{},
		namespace.ID(uuid.NewString()),
	)
	s.NoError(err)

	_, _, err = s.mutableState.AddSignalExternalWorkflowExecutionInitiatedEvent(
		workflowTaskCompletedEventID,
		uuid.NewString(),
		&commandpb.SignalExternalWorkflowExecutionCommandAttributes{
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: tests.WorkflowID,
				RunId:      tests.RunID,
			},
		},
		namespace.ID(uuid.NewString()),
	)
	s.NoError(err)

	updateID := "random-updateId"
	accptEvent, err := s.mutableState.AddWorkflowExecutionUpdateAcceptedEvent(
		updateID, "random", 0, nil)
	s.NoError(err)
	s.NotNil(accptEvent)

	completedEvent, err := s.mutableState.AddWorkflowExecutionUpdateCompletedEvent(
		accptEvent.EventId, &updatepb.Response{Meta: &updatepb.Meta{UpdateId: updateID}})
	s.NoError(err)
	s.NotNil(completedEvent)

	_, err = s.mutableState.AddWorkflowExecutionSignaled(
		"signalName",
		&commonpb.Payloads{},
		"identity",
		&commonpb.Header{},
		"",
		nil,
	)
	s.NoError(err)

	mutation, _, err := s.mutableState.CloseTransactionAsMutation(
		context.Background(),
		historyi.TransactionPolicyActive,
	)
	s.NoError(err)

	s.Equal(int64(1), mutation.ExecutionInfo.ActivityCount)
	s.Equal(int64(1), mutation.ExecutionInfo.ChildExecutionCount)
	s.Equal(int64(1), mutation.ExecutionInfo.UserTimerCount)
	s.Equal(int64(1), mutation.ExecutionInfo.RequestCancelExternalCount)
	s.Equal(int64(1), mutation.ExecutionInfo.SignalExternalCount)
	s.Equal(int64(1), mutation.ExecutionInfo.SignalCount)
	s.Equal(int64(1), mutation.ExecutionInfo.UpdateCount)
}

func (s *mutableStateSuite) TestSpeculativeWorkflowTaskNotPersisted() {
	testCases := []struct {
		name                 string
		enableBufferedEvents bool
		closeTxFunc          func(ms *MutableStateImpl) (*persistencespb.WorkflowExecutionInfo, error)
	}{
		{
			name: "CloseTransactionAsSnapshot",
			closeTxFunc: func(ms *MutableStateImpl) (*persistencespb.WorkflowExecutionInfo, error) {
				snapshot, _, err := ms.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return snapshot.ExecutionInfo, err
			},
		},
		{
			name:                 "CloseTransactionAsMutation",
			enableBufferedEvents: true,
			closeTxFunc: func(ms *MutableStateImpl) (*persistencespb.WorkflowExecutionInfo, error) {
				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			dbState := s.buildWorkflowMutableState()
			if !tc.enableBufferedEvents {
				dbState.BufferedEvents = nil
			}

			var err error
			namespaceEntry := tests.GlobalNamespaceEntry
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, namespaceEntry, dbState, 123)
			s.NoError(err)
			err = s.mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
			s.NoError(err)

			s.mutableState.executionInfo.WorkflowTaskScheduledEventId = s.mutableState.GetNextEventID()
			s.mutableState.executionInfo.WorkflowTaskStartedEventId = s.mutableState.GetNextEventID() + 1

			s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(
				namespaceEntry.IsGlobalNamespace(),
				namespaceEntry.FailoverVersion(tests.WorkflowID),
			).Return(cluster.TestCurrentClusterName).AnyTimes()
			s.mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

			// Normal WT is persisted as is.
			execInfo, err := tc.closeTxFunc(s.mutableState)
			s.Nil(err)
			s.Equal(enumsspb.WORKFLOW_TASK_TYPE_NORMAL, execInfo.WorkflowTaskType)
			s.NotEqual(common.EmptyEventID, execInfo.WorkflowTaskScheduledEventId)
			s.NotEqual(common.EmptyEventID, execInfo.WorkflowTaskStartedEventId)

			s.mutableState.executionInfo.WorkflowTaskType = enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE

			// Speculative WT is converted to normal.
			execInfo, err = tc.closeTxFunc(s.mutableState)
			s.Nil(err)
			s.Equal(enumsspb.WORKFLOW_TASK_TYPE_NORMAL, execInfo.WorkflowTaskType)
			s.NotEqual(common.EmptyEventID, execInfo.WorkflowTaskScheduledEventId)
			s.NotEqual(common.EmptyEventID, execInfo.WorkflowTaskStartedEventId)
		})
	}
}

func (s *mutableStateSuite) TestRetryWorkflowTask_WithNextRetryDelay() {
	expectedDelayDuration := time.Minute
	s.mutableState.executionInfo.HasRetryPolicy = true
	applicationFailure := &failurepb.Failure{
		Message: "application failure with customized next retry delay",
		Source:  "application",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Type:           "application-failure-type",
			NonRetryable:   false,
			NextRetryDelay: durationpb.New(expectedDelayDuration),
		}},
	}

	duration, retryState := s.mutableState.GetRetryBackoffDuration(applicationFailure)
	s.Equal(enumspb.RETRY_STATE_IN_PROGRESS, retryState)
	s.Equal(duration, expectedDelayDuration)
}
func (s *mutableStateSuite) TestRetryActivity_TruncateRetryableFailure() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockConfig.EnableActivityRetryStampIncrement = dynamicconfig.GetBoolPropertyFn(true)

	// scheduling, starting & completing workflow task is omitted here

	workflowTaskCompletedEventID := int64(4)
	_, activityInfo, err := s.mutableState.AddActivityTaskScheduledEvent(
		workflowTaskCompletedEventID,
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:   "5",
			ActivityType: &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "task-queue"},
			RetryPolicy: &commonpb.RetryPolicy{
				InitialInterval: timestamp.DurationFromSeconds(1),
			},
		},
		false,
	)
	s.NoError(err)

	_, err = s.mutableState.AddActivityTaskStartedEvent(
		activityInfo,
		activityInfo.ScheduledEventId,
		uuid.NewString(),
		"worker-identity",
		nil,
		nil,
		nil,
		"",
		nil,
	)
	s.NoError(err)

	failureSizeErrorLimit := s.mockConfig.MutableStateActivityFailureSizeLimitError(
		s.mutableState.namespaceEntry.Name().String(),
	)

	activityFailure := &failurepb.Failure{
		Message: "activity failure with large details",
		Source:  "application",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Type:         "application-failure-type",
			NonRetryable: false,
			Details: &commonpb.Payloads{
				Payloads: []*commonpb.Payload{
					{
						Data: make([]byte, failureSizeErrorLimit*2),
					},
				},
			},
		}},
	}
	s.Greater(activityFailure.Size(), failureSizeErrorLimit)

	prevStamp := activityInfo.Stamp

	retryState, err := s.mutableState.RetryActivity(s.T().Context(), activityInfo, activityFailure)
	s.NoError(err)
	s.Equal(enumspb.RETRY_STATE_IN_PROGRESS, retryState)

	activityInfo, ok := s.mutableState.GetActivityInfo(activityInfo.ScheduledEventId)
	s.True(ok)
	s.Greater(activityInfo.Stamp, prevStamp)
	s.Equal(int32(2), activityInfo.Attempt)
	s.LessOrEqual(activityInfo.RetryLastFailure.Size(), failureSizeErrorLimit)
	s.Equal(activityFailure.GetMessage(), activityInfo.RetryLastFailure.Cause.GetMessage())
}

// scheduleAndStartActivity schedules and starts one retryable activity
func (s *mutableStateSuite) scheduleAndStartActivity(activityID string) *persistencespb.ActivityInfo {
	_, ai, err := s.mutableState.AddActivityTaskScheduledEvent(
		int64(4),
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:             activityID,
			ActivityType:           &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:              &taskqueuepb.TaskQueue{Name: "task-queue"},
			ScheduleToCloseTimeout: timestamp.DurationFromSeconds(3600),
			RetryPolicy: &commonpb.RetryPolicy{
				InitialInterval:    timestamp.DurationFromSeconds(1),
				BackoffCoefficient: 1,
			},
		},
		false,
	)
	s.NoError(err)

	_, err = s.mutableState.AddActivityTaskStartedEvent(
		ai, ai.ScheduledEventId, uuid.NewString(), "worker-identity", nil, nil, nil, "", nil,
	)
	s.NoError(err)
	return ai
}

// stackHeavyActivityFailure builds the shape that motivates the aggregate limit: a small message with a
// large stack trace, sized to land between the per-failure warn and error limits so per-failure
// truncation does not fire and only the aggregate limit can bound it.
func stackHeavyActivityFailure(stackBytes int) *failurepb.Failure {
	return &failurepb.Failure{
		Message:    "unsupported interval syntax",
		Source:     "PythonSDK",
		StackTrace: strings.Repeat("s", stackBytes),
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Type:         "ValueError",
			NonRetryable: false,
		}},
	}
}

// assertActivityFailureSizeConsistent recomputes the aggregate from the pending activities and compares
// it against the incrementally maintained counter
func (s *mutableStateSuite) assertActivityFailureSizeConsistent() {
	expected := 0
	for _, ai := range s.mutableState.pendingActivityInfoIDs {
		expected += ai.GetRetryLastFailure().Size()
	}
	s.Equal(expected, s.mutableState.activityFailureSize)
}

func (s *mutableStateSuite) TestRetryActivity_AggregateFailureSizeLimit() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	const totalLimit = 4 * 1024
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return totalLimit }
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitWarn = func(string) int { return totalLimit / 2 }

	namespaceName := s.mutableState.namespaceEntry.Name().String()
	activityFailure := stackHeavyActivityFailure(1500)
	s.LessOrEqual(activityFailure.Size(), s.mockConfig.MutableStateActivityFailureSizeLimitError(namespaceName))

	var full, cut int
	for i := range 20 {
		ai := s.scheduleAndStartActivity(fmt.Sprintf("activity-%d", i))
		retryState, err := s.mutableState.RetryActivity(s.T().Context(), ai, activityFailure)
		s.NoError(err)
		s.Equal(enumspb.RETRY_STATE_IN_PROGRESS, retryState)

		stored := ai.RetryLastFailure
		s.NotNil(stored)
		if stored.StackTrace == activityFailure.StackTrace {
			full++
		} else {
			s.Equal(activityFailure.Message, stored.Message)
			s.Equal("ValueError", stored.GetApplicationFailureInfo().GetType())
			s.Less(len(stored.StackTrace), len(activityFailure.StackTrace))
			s.Nil(stored.Cause)
			s.LessOrEqual(stored.Size(), minRetainedActivityFailureSize)
			cut++
		}
		s.assertActivityFailureSizeConsistent()
	}

	s.Positive(full)
	s.Positive(cut)

	s.LessOrEqual(s.mutableState.activityFailureSize, totalLimit+cut*minRetainedActivityFailureSize)
}

func (s *mutableStateSuite) TestRetryActivity_AggregateFailureSizeLimitDisabled() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 0 }
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitWarn = func(string) int { return 0 }

	activityFailure := stackHeavyActivityFailure(1500)
	for i := range 10 {
		ai := s.scheduleAndStartActivity(fmt.Sprintf("activity-%d", i))
		_, err := s.mutableState.RetryActivity(s.T().Context(), ai, activityFailure)
		s.NoError(err)
		s.Equal(activityFailure.StackTrace, ai.RetryLastFailure.StackTrace)
	}
	s.Greater(s.mutableState.activityFailureSize, 10*1500)
	s.assertActivityFailureSizeConsistent()
}

// ResetActivity reaches RegenerateActivityRetryTask from inside an UpdateActivity updater, so
// UpdateActivity re-enters itself while the stored failure is being cleared.
func (s *mutableStateSuite) TestRetryActivity_AggregateFailureSizeAfterReset() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 0 }

	ai := s.scheduleAndStartActivity("activity-0")
	_, err := s.mutableState.RetryActivity(s.T().Context(), ai, stackHeavyActivityFailure(1500))
	s.NoError(err)
	s.Greater(s.mutableState.activityFailureSize, 1500)
	s.assertActivityFailureSizeConsistent()

	s.NoError(ResetActivity(context.Background(), s.mutableState, "activity-0", false, false, false, 0, "", ""))
	s.Nil(ai.RetryLastFailure)
	s.Zero(s.mutableState.activityFailureSize)
	s.assertActivityFailureSizeConsistent()
}

// TestRetryActivity_AggregateFailureSizePausedPath covers the paused branch of RetryActivity, which
// records the failure at its own assignment rather than through updateActivityInfoForRetries. Retrying
// more than once is what exercises replacing a failure the activity already held.
func (s *mutableStateSuite) TestRetryActivity_AggregateFailureSizePausedPath() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 0 }
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitWarn = func(string) int { return 0 }

	ai := s.scheduleAndStartActivity("activity-0")
	ai.Paused = true

	// Sizes grow then shrink, so the subtraction is exercised in both directions
	prevStored := 0
	for i, stackBytes := range []int{200, 900, 300} {
		retryState, err := s.mutableState.RetryActivity(s.T().Context(), ai, stackHeavyActivityFailure(stackBytes))
		s.NoError(err)
		s.Equal(enumspb.RETRY_STATE_IN_PROGRESS, retryState)

		stored := ai.RetryLastFailure.Size()
		// Each failure replaces the last rather than adding to it.
		s.Equal(stored, s.mutableState.activityFailureSize)
		s.assertActivityFailureSizeConsistent()

		if i > 0 {
			s.NotEqual(prevStored, stored)
		}
		prevStored = stored
	}
}

// TestActivityFailureSizeAccounting covers the counter across the paths that add, replace, wipe and
// delete a stored failure. A drifting counter degrades the cap with no visible symptom.
func (s *mutableStateSuite) TestActivityFailureSizeAccounting() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 0 }

	s.Zero(s.mutableState.activityFailureSize)

	// Scheduled and started, no failure yet.
	ai := s.scheduleAndStartActivity("activity-0")
	s.Zero(s.mutableState.activityFailureSize)
	s.assertActivityFailureSizeConsistent()

	// First failure.
	_, err := s.mutableState.RetryActivity(s.T().Context(), ai, stackHeavyActivityFailure(1500))
	s.NoError(err)
	afterFirst := s.mutableState.activityFailureSize
	s.Greater(afterFirst, 1500)
	s.assertActivityFailureSizeConsistent()

	// A second, larger failure on the same activity replaces the first rather than adding to it.
	_, err = s.mutableState.AddActivityTaskStartedEvent(
		ai, ai.ScheduledEventId, uuid.NewString(), "worker-identity", nil, nil, nil, "", nil,
	)
	s.NoError(err)
	retryState, err := s.mutableState.RetryActivity(s.T().Context(), ai, stackHeavyActivityFailure(2500))
	s.NoError(err)
	s.Equal(enumspb.RETRY_STATE_IN_PROGRESS, retryState)
	s.Greater(s.mutableState.activityFailureSize, afterFirst)
	s.Less(s.mutableState.activityFailureSize, afterFirst+2500)
	s.assertActivityFailureSizeConsistent()

	// RegenerateActivityRetryTask passes a nil failure, which wipes the field.
	err = s.mutableState.RegenerateActivityRetryTask(ai, time.Now().UTC().Add(time.Minute))
	s.NoError(err)
	s.Nil(ai.RetryLastFailure)
	s.Zero(s.mutableState.activityFailureSize)
	s.assertActivityFailureSizeConsistent()

	// A second activity's failure, then deleting it.
	other := s.scheduleAndStartActivity("activity-1")
	_, err = s.mutableState.RetryActivity(s.T().Context(), other, stackHeavyActivityFailure(1500))
	s.NoError(err)
	s.Greater(s.mutableState.activityFailureSize, 1500)
	s.assertActivityFailureSizeConsistent()

	s.NoError(s.mutableState.DeleteActivity(other.ScheduledEventId))
	s.Zero(s.mutableState.activityFailureSize)
	s.assertActivityFailureSizeConsistent()
}

// TestActivityFailureSizeFreshLoad checks the counter is re-derived from the DB record.
func (s *mutableStateSuite) TestActivityFailureSizeFreshLoad() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 0 }

	for i := range 3 {
		ai := s.scheduleAndStartActivity(fmt.Sprintf("activity-%d", i))
		_, err := s.mutableState.RetryActivity(s.T().Context(), ai, stackHeavyActivityFailure(1500))
		s.NoError(err)
	}
	expected := s.mutableState.activityFailureSize
	s.Greater(expected, 3*1500)

	reloaded, err := NewMutableStateFromDB(
		s.mockShard,
		s.mockEventsCache,
		s.logger,
		tests.LocalNamespaceEntry,
		s.mutableState.CloneToProto(),
		123,
	)
	s.NoError(err)
	s.Equal(expected, reloaded.activityFailureSize)
}

// TestActivityFailureSizeStateReplicationApply covers the counter on the state-based replication path,
// which swaps whole ActivityInfos rather than mutating them in place.
func (s *mutableStateSuite) TestActivityFailureSizeStateReplicationApply() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 0 }

	ai := s.scheduleAndStartActivity("activity-0")
	_, err := s.mutableState.RetryActivity(s.T().Context(), ai, stackHeavyActivityFailure(1500))
	s.NoError(err)
	before := s.mutableState.activityFailureSize
	s.Greater(before, 1500)

	// A replicated copy of the same activity, carrying a larger failure, replaces it.
	incoming := common.CloneProto(ai)
	incoming.RetryLastFailure = stackHeavyActivityFailure(2500)
	incoming.LastUpdateVersionedTransition = &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: 1,
		TransitionCount:          99,
	}
	s.NoError(s.mutableState.applyUpdatesToSubStateMachines(
		map[int64]*persistencespb.ActivityInfo{ai.ScheduledEventId: incoming},
		nil, nil, nil, nil, false,
	))

	s.Greater(s.mutableState.activityFailureSize, before)
	s.assertActivityFailureSizeConsistent()

	// And the same activity going away takes its failure with it.
	s.NoError(s.mutableState.applyUpdatesToSubStateMachines(
		map[int64]*persistencespb.ActivityInfo{}, nil, nil, nil, nil, true,
	))
	s.Zero(s.mutableState.activityFailureSize)
	s.assertActivityFailureSizeConsistent()
}

// TestActivityFailureSizeReplicationNotLimited checks the deliberate asymmetry: the aggregate limit is applied
// only on the active path.
func (s *mutableStateSuite) TestActivityFailureSizeReplicationNotLimited() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 64 }

	ai := s.scheduleAndStartActivity("activity-0")
	incomingFailure := stackHeavyActivityFailure(1500)
	err := s.mutableState.UpdateActivityInfo(&historyservice.ActivitySyncInfo{
		ScheduledEventId: ai.ScheduledEventId,
		Version:          ai.Version,
		Attempt:          2,
		LastFailure:      incomingFailure,
	}, false)
	s.NoError(err)

	// Stored whole, even though it is far past the limit set above.
	s.Equal(incomingFailure.Size(), ai.RetryLastFailure.Size())
}

// TestActivityFailureSizeReplicationReplacesFailure covers the event-based replication path replacing
// and then clearing a failure the activity already held, which is what exercises the subtraction in
// UpdateActivityInfo. Installing a first failure only ever subtracts zero.
func (s *mutableStateSuite) TestActivityFailureSizeReplicationReplacesFailure() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 0 }

	ai := s.scheduleAndStartActivity("activity-0")

	syncFailure := func(f *failurepb.Failure, attempt int32) {
		s.NoError(s.mutableState.UpdateActivityInfo(&historyservice.ActivitySyncInfo{
			ScheduledEventId: ai.ScheduledEventId,
			Version:          ai.Version,
			Attempt:          attempt,
			LastFailure:      f,
		}, false))
	}

	// A second activity holds a failure throughout, so the total is never just the activity under test
	// and a counter that resets rather than adjusts would show up.
	other := s.scheduleAndStartActivity("activity-1")
	_, err := s.mutableState.RetryActivity(s.T().Context(), other, stackHeavyActivityFailure(500))
	s.NoError(err)
	otherSize := other.RetryLastFailure.Size()

	first := stackHeavyActivityFailure(1500)
	syncFailure(first, 2)
	s.Equal(otherSize+first.Size(), s.mutableState.activityFailureSize)
	s.assertActivityFailureSizeConsistent()

	// Replaced by a larger one: the old size has to come off, not accumulate.
	second := stackHeavyActivityFailure(3000)
	syncFailure(second, 3)
	s.Equal(otherSize+second.Size(), s.mutableState.activityFailureSize)
	s.assertActivityFailureSizeConsistent()

	// Replaced by a smaller one.
	third := stackHeavyActivityFailure(200)
	syncFailure(third, 4)
	s.Equal(otherSize+third.Size(), s.mutableState.activityFailureSize)
	s.assertActivityFailureSizeConsistent()

	// Cleared: a nil LastFailure frees the bytes rather than leaving them charged.
	syncFailure(nil, 5)
	s.Nil(ai.RetryLastFailure)
	s.Equal(otherSize, s.mutableState.activityFailureSize)
	s.assertActivityFailureSizeConsistent()
}

func (s *mutableStateSuite) TestRetryActivity_PausedIncrementsStamp() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockConfig.EnableActivityRetryStampIncrement = dynamicconfig.GetBoolPropertyFn(true)

	workflowTaskCompletedEventID := int64(4)
	_, activityInfo, err := s.mutableState.AddActivityTaskScheduledEvent(
		workflowTaskCompletedEventID,
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:   "6",
			ActivityType: &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "task-queue"},
			RetryPolicy: &commonpb.RetryPolicy{
				InitialInterval: timestamp.DurationFromSeconds(1),
			},
		},
		false,
	)
	s.NoError(err)

	_, err = s.mutableState.AddActivityTaskStartedEvent(
		activityInfo,
		activityInfo.ScheduledEventId,
		uuid.NewString(),
		"worker-identity",
		nil,
		nil,
		nil,
		"",
		nil,
	)
	s.NoError(err)

	activityInfo.Paused = true
	prevStamp := activityInfo.Stamp

	retryState, err := s.mutableState.RetryActivity(s.T().Context(), activityInfo, &failurepb.Failure{Message: "activity failure"})
	s.NoError(err)
	s.Equal(enumspb.RETRY_STATE_IN_PROGRESS, retryState)

	updatedActivityInfo, ok := s.mutableState.GetActivityInfo(activityInfo.ScheduledEventId)
	s.True(ok)
	s.Greater(updatedActivityInfo.Stamp, prevStamp)
	s.Equal(int32(2), updatedActivityInfo.Attempt)
}

func (s *mutableStateSuite) TestRetryActivity_WorkflowRuleExpirationUsesRealTime() {
	for _, tc := range []struct {
		name         string
		skipped      time.Duration
		noRules      bool
		noExpiration bool
		expired      bool
	}{
		{name: "NoTimeSkipping"},
		{name: "TimeSkipped", skipped: time.Hour},
		{name: "NoRules", noRules: true},
		{name: "NoRulesWithOffset", noRules: true, skipped: time.Hour},
		{name: "NoExpiration", noExpiration: true},
		{name: "NoExpirationWithOffset", noExpiration: true, skipped: time.Hour},
		{name: "Expired", expired: true},
		{name: "ExpiredWithOffset", expired: true, skipped: time.Hour},
	} {
		s.Run(tc.name, func() {
			check := require.New(s.T())
			s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
			realNow := s.mockShard.GetTimeSource().Now()
			ruleExpiration := realNow.Add(30 * time.Minute)
			if tc.expired {
				ruleExpiration = realNow.Add(-time.Minute)
			}
			nsEntry := namespace.NewGlobalNamespaceForTest(
				&persistencespb.NamespaceInfo{Id: tests.NamespaceID.String(), Name: tests.Namespace.String()},
				&persistencespb.NamespaceConfig{
					Retention: durationpb.New(24 * time.Hour),
					WorkflowRules: map[string]*rulespb.WorkflowRule{"rule": {Spec: &rulespb.WorkflowRuleSpec{
						Id:             "rule",
						ExpirationTime: timestamppb.New(ruleExpiration),
						Trigger: &rulespb.WorkflowRuleSpec_ActivityStart{
							ActivityStart: &rulespb.WorkflowRuleSpec_ActivityStartingTrigger{Predicate: `ActivityType = "activity-type"`},
						},
						Actions: []*rulespb.WorkflowRuleAction{{
							Variant: &rulespb.WorkflowRuleAction_ActivityPause{ActivityPause: &rulespb.WorkflowRuleAction_ActionActivityPause{}},
						}},
					}}},
				},
				&persistencespb.NamespaceReplicationConfig{
					ActiveClusterName: cluster.TestCurrentClusterName,
					Clusters:          []string{cluster.TestCurrentClusterName, cluster.TestAlternativeClusterName},
				},
				tests.Version,
			)
			if tc.noRules {
				nsEntry.Config().WorkflowRules = nil
			} else if tc.noExpiration {
				nsEntry.Config().WorkflowRules["rule"].Spec.ExpirationTime = nil
			}
			ms := NewMutableState(s.mockShard, s.mockEventsCache, s.logger, nsEntry, tests.WorkflowID, tests.RunID, realNow)
			if tc.skipped != 0 {
				ms.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
					Config:                     &commonpb.TimeSkippingConfig{Enabled: true},
					AccumulatedSkippedDuration: durationpb.New(tc.skipped),
				}
				ms.wrapTimeSourceWithTimeSkipping()
			}

			_, ai, err := ms.AddActivityTaskScheduledEvent(4, &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId:   "activity",
				ActivityType: &commonpb.ActivityType{Name: "activity-type"},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: "task-queue"},
				RetryPolicy:  &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second)},
			}, false)
			check.NoError(err)
			_, err = ms.AddActivityTaskStartedEvent(ai, ai.ScheduledEventId, uuid.NewString(), "worker", nil, nil, nil, "", nil)
			check.NoError(err)

			_, err = ms.RetryActivity(s.T().Context(), ai, &failurepb.Failure{Message: "activity failure"})
			check.NoError(err)

			updated, ok := ms.GetActivityInfo(ai.ScheduledEventId)
			check.True(ok)
			if tc.noRules || tc.expired {
				check.False(updated.Paused)
				check.Nil(updated.PauseInfo)
			} else {
				check.True(updated.Paused)
				check.Equal("rule", updated.GetPauseInfo().GetRuleId())
				pauseTime := updated.GetPauseInfo().GetPauseTime().AsTime()
				check.False(pauseTime.Before(realNow))
				check.False(pauseTime.After(s.mockShard.GetTimeSource().Now()))
			}
		})
	}
}

func (s *mutableStateSuite) TestupdateBuildIdsAndDeploymentSearchAttributes() {
	versioned := func(buildId string) *commonpb.WorkerVersionStamp {
		return &commonpb.WorkerVersionStamp{BuildId: buildId, UseVersioning: true}
	}
	versionedSearchAttribute := func(buildIds ...string) []string {
		attrs := []string{}
		for _, buildId := range buildIds {
			attrs = append(attrs, worker_versioning.VersionedBuildIdSearchAttribute(buildId))
		}
		return attrs
	}
	unversioned := func(buildId string) *commonpb.WorkerVersionStamp {
		return &commonpb.WorkerVersionStamp{BuildId: buildId, UseVersioning: false}
	}
	unversionedSearchAttribute := func(buildIds ...string) []string {
		// assumed limit is 2
		attrs := []string{worker_versioning.UnversionedSearchAttribute, worker_versioning.UnversionedBuildIdSearchAttribute(buildIds[len(buildIds)-1])}
		return attrs
	}

	type testCase struct {
		name            string
		searchAttribute func(buildIds ...string) []string
		stamp           func(buildId string) *commonpb.WorkerVersionStamp
	}
	matrix := []testCase{
		{name: "unversioned", searchAttribute: unversionedSearchAttribute, stamp: unversioned},
		{name: "versioned", searchAttribute: versionedSearchAttribute, stamp: versioned},
	}
	for _, c := range matrix {
		s.T().Run(c.name, func(t *testing.T) {
			dbState := s.buildWorkflowMutableState()
			var err error
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, dbState, 123)
			s.NoError(err)

			// Max 0
			err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(c.stamp("0.1"), nil, 0)
			s.NoError(err)
			s.Equal([]string{}, s.getBuildIdsFromMutableState())

			err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(c.stamp("0.1"), nil, 40)
			s.NoError(err)
			s.Equal(c.searchAttribute("0.1"), s.getBuildIdsFromMutableState())

			// Add the same build ID
			err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(c.stamp("0.1"), nil, 40)
			s.NoError(err)
			s.Equal(c.searchAttribute("0.1"), s.getBuildIdsFromMutableState())

			err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(c.stamp("0.2"), nil, 40)
			s.NoError(err)
			s.Equal(c.searchAttribute("0.1", "0.2"), s.getBuildIdsFromMutableState())

			// Limit applies
			err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(c.stamp("0.3"), nil, 40)
			s.NoError(err)
			s.Equal(c.searchAttribute("0.2", "0.3"), s.getBuildIdsFromMutableState())
		})
	}
}

func (s *mutableStateSuite) TestUpdateUsedDeploymentVersionsSearchAttribute() {
	deploymentVersion := func(deploymentName, buildId string) *deploymentpb.WorkerDeploymentVersion {
		return &deploymentpb.WorkerDeploymentVersion{
			DeploymentName: deploymentName,
			BuildId:        buildId,
		}
	}

	// Set up initial state with a deployment version
	dbState := s.buildWorkflowMutableState()
	var err error
	s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, dbState, 123)
	s.NoError(err)

	// Test 1: First deployment version added
	err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(nil, deploymentVersion("deployment-a", "build-1"), 1000)
	s.NoError(err)
	s.Equal([]string{"deployment-a:build-1"}, s.getUsedDeploymentVersionsFromMutableState())

	// Test 2: Same deployment version (no change, deduplication)
	err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(nil, deploymentVersion("deployment-a", "build-1"), 1000)
	s.NoError(err)
	s.Equal([]string{"deployment-a:build-1"}, s.getUsedDeploymentVersionsFromMutableState())

	// Test 3: New deployment version added to list
	err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(nil, deploymentVersion("deployment-a", "build-2"), 1000)
	s.NoError(err)
	s.Equal([]string{"deployment-a:build-1", "deployment-a:build-2"}, s.getUsedDeploymentVersionsFromMutableState())

	// Test 4: Another deployment version added
	err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(nil, deploymentVersion("deployment-b", "build-1"), 1000)
	s.NoError(err)
	s.Equal([]string{"deployment-a:build-1", "deployment-a:build-2", "deployment-b:build-1"}, s.getUsedDeploymentVersionsFromMutableState())

	// Test 5: Size limit handling (oldest removed)
	// Set a very small limit to trigger size constraint
	err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(nil, deploymentVersion("deployment-c", "build-1"), 40)
	s.NoError(err)
	// Should have removed oldest entries to fit within size limit
	versions := s.getUsedDeploymentVersionsFromMutableState()
	s.NotEmpty(versions, "Should have at least one version")
	// The newest one should be present
	s.Contains(versions, "deployment-c:build-1")

	// Test 6: Empty deployment version (unversioned workflows not tracked)
	beforeVersions := s.getUsedDeploymentVersionsFromMutableState()
	err = s.mutableState.updateBuildIdsAndDeploymentSearchAttributes(nil, nil, 1000)
	s.NoError(err)
	// Should not have added any new version (unversioned is skipped)
	s.Equal(beforeVersions, s.getUsedDeploymentVersionsFromMutableState())
}

func (s *mutableStateSuite) TestAddResetPointFromCompletion() {
	dbState := s.buildWorkflowMutableState()
	var err error
	s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, dbState, 123)
	s.NoError(err)

	s.Nil(s.cleanedResetPoints().GetPoints())

	s.mutableState.addResetPointFromCompletion("checksum1", "buildid1", 32, 10)
	p1 := &workflowpb.ResetPointInfo{
		BuildId:                      "buildid1",
		BinaryChecksum:               "checksum1",
		RunId:                        s.mutableState.executionState.RunId,
		FirstWorkflowTaskCompletedId: 32,
	}
	s.Equal([]*workflowpb.ResetPointInfo{p1}, s.cleanedResetPoints().GetPoints())

	// new checksum + buildid
	s.mutableState.addResetPointFromCompletion("checksum2", "buildid2", 35, 10)
	p2 := &workflowpb.ResetPointInfo{
		BuildId:                      "buildid2",
		BinaryChecksum:               "checksum2",
		RunId:                        s.mutableState.executionState.RunId,
		FirstWorkflowTaskCompletedId: 35,
	}
	s.Equal([]*workflowpb.ResetPointInfo{p1, p2}, s.cleanedResetPoints().GetPoints())

	// same checksum + buildid, does not add new point
	s.mutableState.addResetPointFromCompletion("checksum2", "buildid2", 42, 10)
	s.Equal([]*workflowpb.ResetPointInfo{p1, p2}, s.cleanedResetPoints().GetPoints())

	// back to 1, does not add new point
	s.mutableState.addResetPointFromCompletion("checksum1", "buildid1", 48, 10)
	s.Equal([]*workflowpb.ResetPointInfo{p1, p2}, s.cleanedResetPoints().GetPoints())

	// buildid changes
	s.mutableState.addResetPointFromCompletion("checksum2", "buildid3", 53, 10)
	p3 := &workflowpb.ResetPointInfo{
		BuildId:                      "buildid3",
		BinaryChecksum:               "checksum2",
		RunId:                        s.mutableState.executionState.RunId,
		FirstWorkflowTaskCompletedId: 53,
	}
	s.Equal([]*workflowpb.ResetPointInfo{p1, p2, p3}, s.cleanedResetPoints().GetPoints())

	// limit to 3, p1 gets dropped
	s.mutableState.addResetPointFromCompletion("checksum2", "buildid4", 55, 3)
	p4 := &workflowpb.ResetPointInfo{
		BuildId:                      "buildid4",
		BinaryChecksum:               "checksum2",
		RunId:                        s.mutableState.executionState.RunId,
		FirstWorkflowTaskCompletedId: 55,
	}
	s.Equal([]*workflowpb.ResetPointInfo{p2, p3, p4}, s.cleanedResetPoints().GetPoints())
}

func (s *mutableStateSuite) TestRolloverAutoResetPointsWithExpiringTime() {
	runID1 := uuid.NewString()
	runID2 := uuid.NewString()
	runID3 := uuid.NewString()

	retention := 3 * time.Hour
	base := time.Now()
	t1 := timestamppb.New(base)
	now := timestamppb.New(base.Add(1 * time.Hour))
	t2 := timestamppb.New(base.Add(2 * time.Hour))
	t3 := timestamppb.New(base.Add(4 * time.Hour))

	points := []*workflowpb.ResetPointInfo{
		{
			BuildId:                      "buildid1",
			RunId:                        runID1,
			FirstWorkflowTaskCompletedId: 32,
			ExpireTime:                   t1,
		},
		{
			BuildId:                      "buildid2",
			RunId:                        runID1,
			FirstWorkflowTaskCompletedId: 63,
			ExpireTime:                   t1,
		},
		{
			BuildId:                      "buildid3",
			RunId:                        runID2,
			FirstWorkflowTaskCompletedId: 94,
			ExpireTime:                   t2,
		},
		{
			BuildId:                      "buildid4",
			RunId:                        runID3,
			FirstWorkflowTaskCompletedId: 125,
		},
	}

	newPoints := rolloverAutoResetPointsWithExpiringTime(&workflowpb.ResetPoints{Points: points}, runID3, now.AsTime(), retention)
	expected := []*workflowpb.ResetPointInfo{
		{
			BuildId:                      "buildid3",
			RunId:                        runID2,
			FirstWorkflowTaskCompletedId: 94,
			ExpireTime:                   t2,
		},
		{
			BuildId:                      "buildid4",
			RunId:                        runID3,
			FirstWorkflowTaskCompletedId: 125,
			ExpireTime:                   t3,
		},
	}
	s.Equal(expected, newPoints.Points)
}

func (s *mutableStateSuite) TestCloseTransactionUpdateTransition() {
	namespaceEntry := tests.GlobalNamespaceEntry

	completWorkflowTaskFn := func(ms historyi.MutableState) {
		workflowTaskInfo := ms.GetStartedWorkflowTask()
		_, err := ms.AddWorkflowTaskCompletedEvent(
			workflowTaskInfo,
			&workflowservice.RespondWorkflowTaskCompletedRequest{},
			workflowTaskCompletionLimits,
		)
		s.NoError(err)
	}

	testCases := []struct {
		name                       string
		dbStateMutationFn          func(dbState *persistencespb.WorkflowMutableState)
		txFunc                     func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error)
		versionedTransitionUpdated bool
	}{
		{
			name: "CloseTransactionAsMutation_HistoryEvents",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				completWorkflowTaskFn(ms)

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
			versionedTransitionUpdated: true,
		},
		{
			name: "CloseTransactionAsMutation_BufferedEvents",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				var activityScheduleEventID int64
				for activityScheduleEventID = range s.mutableState.GetPendingActivityInfos() {
					break
				}
				_, err := s.mutableState.AddActivityTaskTimedOutEvent(
					activityScheduleEventID,
					common.EmptyEventID,
					failure.NewTimeoutFailure("test-timeout", enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START),
					enumspb.RETRY_STATE_TIMEOUT,
				)
				s.NoError(err)

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
			versionedTransitionUpdated: true,
		},
		{
			name: "CloseTransactionAsMutation_SyncActivity",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				for _, ai := range ms.GetPendingActivityInfos() {
					ms.UpdateActivityProgress(ai, &workflowservice.RecordActivityTaskHeartbeatRequest{})
					break
				}

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
			versionedTransitionUpdated: true,
		},
		{
			name: "CloseTransactionAsMutation_DirtyStateMachine",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				root := ms.HSM()
				err := hsm.MachineTransition(root, func(*MutableStateImpl) (hsm.TransitionOutput, error) {
					return hsm.TransitionOutput{}, nil
				})
				s.NoError(err)
				s.True(root.Dirty())

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
			versionedTransitionUpdated: true,
		},
		{
			name: "CloseTransactionAsMutation_SignalWorkflow",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				_, err := ms.AddWorkflowExecutionSignaledEvent(
					"signalName",
					&commonpb.Payloads{},
					"identity",
					&commonpb.Header{},
					nil,
					"",
					nil,
				)
				if err != nil {
					return nil, err
				}

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
			versionedTransitionUpdated: true,
		},
		{
			name: "CloseTransactionAsMutation_ChasmTree",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				mockChasmTree := historyi.NewMockChasmTree(s.controller)
				mockChasmTree.EXPECT().ArchetypeID().Return(chasm.ArchetypeID(1234)).AnyTimes()
				gomock.InOrder(
					mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil),
					mockChasmTree.EXPECT().IsStateDirty().Return(true).AnyTimes(),
					mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Any(), gomock.Any()).Return(chasm.NodesMutation{
						UpdatedNodes: map[string]*persistencespb.ChasmNode{
							"node-path": {
								Metadata: &persistencespb.ChasmNodeMetadata{
									Attributes: &persistencespb.ChasmNodeMetadata_DataAttributes{
										DataAttributes: &persistencespb.ChasmDataAttributes{},
									},
								},
								Data: &commonpb.DataBlob{Data: []byte("test-data")},
							},
						},
					}, nil),
				)
				ms.(*MutableStateImpl).chasmTree = mockChasmTree

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
			versionedTransitionUpdated: true,
		},
		{
			name: "CloseTransactionAsSnapshot",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				completWorkflowTaskFn(ms)

				mutation, _, err := ms.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
			versionedTransitionUpdated: true,
		},
		{
			name: "CloseTransactionAsSnapshot, from unknown to enable",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				ms.GetExecutionInfo().PreviousTransitionHistory = ms.GetExecutionInfo().TransitionHistory
				ms.GetExecutionInfo().TransitionHistory = nil
				completWorkflowTaskFn(ms)

				mutation, _, err := ms.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
			versionedTransitionUpdated: true,
		},
		// TODO: add a test for flushing buffered events using last event version.
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			dbState := s.buildWorkflowMutableState()
			if tc.dbStateMutationFn != nil {
				tc.dbStateMutationFn(dbState)
			}

			var err error
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, namespaceEntry, dbState, 123)
			s.NoError(err)
			err = s.mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
			s.NoError(err)

			s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(
				namespaceEntry.IsGlobalNamespace(),
				namespaceEntry.FailoverVersion(tests.WorkflowID),
			).Return(cluster.TestCurrentClusterName).AnyTimes()
			s.mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
			var expectedTransitionHistory []*persistencespb.VersionedTransition
			if s.mutableState.executionInfo.TransitionHistory == nil {
				expectedTransitionHistory = transitionhistory.CopyVersionedTransitions(s.mutableState.executionInfo.PreviousTransitionHistory)
			} else {
				expectedTransitionHistory = transitionhistory.CopyVersionedTransitions(s.mutableState.executionInfo.TransitionHistory)
			}

			if tc.versionedTransitionUpdated {
				expectedTransitionHistory = UpdatedTransitionHistory(expectedTransitionHistory, namespaceEntry.FailoverVersion(tests.WorkflowID))
			}

			execInfo, err := tc.txFunc(s.mutableState)
			s.Nil(err)

			protorequire.ProtoSliceEqual(t, expectedTransitionHistory, execInfo.TransitionHistory)
		})
	}
}

func (s *mutableStateSuite) TestCloseTransactionTrackLastUpdateVersionedTransition() {
	namespaceEntry := tests.GlobalNamespaceEntry
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	stateMachineDef := hsmtest.NewDefinition("test")
	err := s.mockShard.StateMachineRegistry().RegisterMachine(stateMachineDef)
	s.NoError(err)

	completWorkflowTaskFn := func(ms historyi.MutableState) *historypb.HistoryEvent {
		workflowTaskInfo := ms.GetStartedWorkflowTask()
		completedEvent, err := ms.AddWorkflowTaskCompletedEvent(
			workflowTaskInfo,
			&workflowservice.RespondWorkflowTaskCompletedRequest{},
			workflowTaskCompletionLimits,
		)
		s.NoError(err)
		return completedEvent
	}

	buildHSMFn := func(ms historyi.MutableState) {
		hsmRoot := ms.HSM()
		child1, err := hsmRoot.AddChild(hsm.Key{Type: stateMachineDef.Type(), ID: "child_1"}, hsmtest.NewData(hsmtest.State1))
		s.NoError(err)
		_, err = child1.AddChild(hsm.Key{Type: stateMachineDef.Type(), ID: "child_1_1"}, hsmtest.NewData(hsmtest.State2))
		s.NoError(err)
		_, err = hsmRoot.AddChild(hsm.Key{Type: stateMachineDef.Type(), ID: "child_2"}, hsmtest.NewData(hsmtest.State3))
		s.NoError(err)
	}

	testCases := []struct {
		name   string
		testFn func(ms historyi.MutableState)
	}{
		{
			name: "Activity",
			testFn: func(ms historyi.MutableState) {
				completedEvent := completWorkflowTaskFn(ms)
				scheduledEvent, _, err := ms.AddActivityTaskScheduledEvent(
					completedEvent.GetEventId(),
					&commandpb.ScheduleActivityTaskCommandAttributes{},
					false,
				)
				s.NoError(err)

				_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()

				s.Len(ms.GetPendingActivityInfos(), 2)
				for _, ai := range ms.GetPendingActivityInfos() {
					if ai.ScheduledEventId == scheduledEvent.EventId {
						protorequire.ProtoEqual(s.T(), currentVersionedTransition, ai.LastUpdateVersionedTransition)
					} else {
						protorequire.NotProtoEqual(s.T(), currentVersionedTransition, ai.LastUpdateVersionedTransition)
					}
				}
			},
		},
		{
			name: "UserTimer",
			testFn: func(ms historyi.MutableState) {
				completedEvent := completWorkflowTaskFn(ms)
				newTimerID := "new-timer-id"
				_, _, err := ms.AddTimerStartedEvent(
					completedEvent.GetEventId(),
					&commandpb.StartTimerCommandAttributes{
						TimerId: newTimerID,
					},
				)
				s.NoError(err)

				_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()

				s.Len(ms.GetPendingTimerInfos(), 2)
				for _, ti := range ms.GetPendingTimerInfos() {
					if ti.TimerId == newTimerID {
						protorequire.ProtoEqual(s.T(), currentVersionedTransition, ti.LastUpdateVersionedTransition)
					} else {
						protorequire.NotProtoEqual(s.T(), currentVersionedTransition, ti.LastUpdateVersionedTransition)
					}
				}
			},
		},
		{
			name: "ChildExecution",
			testFn: func(ms historyi.MutableState) {
				completedEvent := completWorkflowTaskFn(ms)
				initiatedEvent, _, err := ms.AddStartChildWorkflowExecutionInitiatedEvent(
					completedEvent.GetEventId(),
					&commandpb.StartChildWorkflowExecutionCommandAttributes{},
					ms.GetNamespaceEntry().ID(),
				)
				s.NoError(err)

				_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()

				s.Len(ms.GetPendingChildExecutionInfos(), 2)
				for _, ci := range ms.GetPendingChildExecutionInfos() {
					if ci.InitiatedEventId == initiatedEvent.EventId {
						protorequire.ProtoEqual(s.T(), currentVersionedTransition, ci.LastUpdateVersionedTransition)
					} else {
						protorequire.NotProtoEqual(s.T(), currentVersionedTransition, ci.LastUpdateVersionedTransition)
					}
				}
			},
		},
		{
			name: "RequestCancelExternal",
			testFn: func(ms historyi.MutableState) {
				completedEvent := completWorkflowTaskFn(ms)
				initiatedEvent, _, err := ms.AddRequestCancelExternalWorkflowExecutionInitiatedEvent(
					completedEvent.GetEventId(),
					uuid.NewString(),
					&commandpb.RequestCancelExternalWorkflowExecutionCommandAttributes{},
					ms.GetNamespaceEntry().ID(),
				)
				s.NoError(err)

				_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()

				s.Len(ms.GetPendingRequestCancelExternalInfos(), 2)
				for _, ci := range ms.GetPendingRequestCancelExternalInfos() {
					if ci.InitiatedEventId == initiatedEvent.EventId {
						protorequire.ProtoEqual(s.T(), currentVersionedTransition, ci.LastUpdateVersionedTransition)
					} else {
						protorequire.NotProtoEqual(s.T(), currentVersionedTransition, ci.LastUpdateVersionedTransition)
					}
				}
			},
		},
		{
			name: "SignalExternal",
			testFn: func(ms historyi.MutableState) {
				completedEvent := completWorkflowTaskFn(ms)
				initiatedEvent, _, err := ms.AddSignalExternalWorkflowExecutionInitiatedEvent(
					completedEvent.GetEventId(),
					uuid.NewString(),
					&commandpb.SignalExternalWorkflowExecutionCommandAttributes{
						Execution: &commonpb.WorkflowExecution{
							WorkflowId: "target-workflow-id",
							RunId:      "target-run-id",
						},
					},
					ms.GetNamespaceEntry().ID(),
				)
				s.NoError(err)

				_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()

				s.Len(ms.GetPendingSignalExternalInfos(), 2)
				for _, ci := range ms.GetPendingSignalExternalInfos() {
					if ci.InitiatedEventId == initiatedEvent.EventId {
						protorequire.ProtoEqual(s.T(), currentVersionedTransition, ci.LastUpdateVersionedTransition)
					} else {
						protorequire.NotProtoEqual(s.T(), currentVersionedTransition, ci.LastUpdateVersionedTransition)
					}
				}
			},
		},
		{
			name: "SignalRequestedID",
			testFn: func(ms historyi.MutableState) {
				ms.AddSignalRequested(uuid.NewString())

				_, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()
				protorequire.ProtoEqual(s.T(), currentVersionedTransition, ms.GetExecutionInfo().SignalRequestIdsLastUpdateVersionedTransition)
			},
		},
		{
			name: "UpdateInfo",
			testFn: func(ms historyi.MutableState) {
				updateID := "test-updateId"
				_, err := ms.AddWorkflowExecutionUpdateAcceptedEvent(
					updateID,
					"update-message-id",
					65,
					nil, // this is an optional field
				)
				s.NoError(err)

				_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()
				s.Len(ms.GetExecutionInfo().UpdateInfos, 1)
				protorequire.ProtoEqual(s.T(), currentVersionedTransition, ms.GetExecutionInfo().UpdateInfos[updateID].LastUpdateVersionedTransition)
			},
		},
		{
			name: "WorkflowTask/Completed",
			testFn: func(ms historyi.MutableState) {
				completWorkflowTaskFn(ms)

				_, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()
				protorequire.ProtoEqual(s.T(), currentVersionedTransition, ms.GetExecutionInfo().WorkflowTaskLastUpdateVersionedTransition)
			},
		},
		{
			name: "WorkflowTask/Scheduled",
			testFn: func(ms historyi.MutableState) {
				completWorkflowTaskFn(ms)
				_, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
				s.NoError(err)

				_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()
				protorequire.ProtoEqual(s.T(), currentVersionedTransition, ms.GetExecutionInfo().WorkflowTaskLastUpdateVersionedTransition)
			},
		},
		{
			name: "Visibility",
			testFn: func(ms historyi.MutableState) {
				completedEvent := completWorkflowTaskFn(ms)
				_, err := ms.AddUpsertWorkflowSearchAttributesEvent(
					completedEvent.EventId,
					&commandpb.UpsertWorkflowSearchAttributesCommandAttributes{},
				)
				s.NoError(err)

				_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()
				protorequire.ProtoEqual(s.T(), currentVersionedTransition, ms.GetExecutionInfo().VisibilityLastUpdateVersionedTransition)
			},
		},
		{
			name: "ExecutionState",
			testFn: func(ms historyi.MutableState) {
				completedEvent := completWorkflowTaskFn(ms)
				_, err := ms.AddCompletedWorkflowEvent(
					completedEvent.EventId,
					&commandpb.CompleteWorkflowExecutionCommandAttributes{},
					"",
				)
				s.NoError(err)

				_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()
				protorequire.ProtoEqual(s.T(), currentVersionedTransition, ms.GetExecutionState().LastUpdateVersionedTransition)
			},
		},
		{
			name: "HSM/CloseAsMutation",
			testFn: func(ms historyi.MutableState) {
				completWorkflowTaskFn(ms)
				buildHSMFn(ms)

				_, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()
				err = ms.HSM().Walk(func(n *hsm.Node) error {
					if n.Parent == nil {
						// skip root which is entire mutable state
						return nil
					}
					protorequire.ProtoEqual(s.T(), currentVersionedTransition, n.InternalRepr().LastUpdateVersionedTransition)
					return nil
				})
				s.NoError(err)
			},
		},
		{
			name: "HSM/CloseAsSnapshot",
			testFn: func(ms historyi.MutableState) {
				completWorkflowTaskFn(ms)
				buildHSMFn(ms)

				_, _, err := ms.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
				s.NoError(err)

				currentVersionedTransition := ms.CurrentVersionedTransition()
				err = ms.HSM().Walk(func(n *hsm.Node) error {
					if n.Parent == nil {
						// skip root which is entire mutable state
						return nil
					}
					protorequire.ProtoEqual(s.T(), currentVersionedTransition, n.InternalRepr().LastUpdateVersionedTransition)
					return nil
				})
				s.NoError(err)
			},
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {

			dbState := s.buildWorkflowMutableState()
			dbState.BufferedEvents = nil

			var err error
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, namespaceEntry, dbState, 123)
			s.NoError(err)
			err = s.mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
			s.NoError(err)

			s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(
				namespaceEntry.IsGlobalNamespace(),
				namespaceEntry.FailoverVersion(tests.WorkflowID),
			).Return(cluster.TestCurrentClusterName).AnyTimes()
			s.mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

			tc.testFn(s.mutableState)
		})
	}
}

func (s *mutableStateSuite) TestCloseTransactionHandleUnknownVersionedTransition() {
	namespaceEntry := tests.GlobalNamespaceEntry

	completWorkflowTaskFn := func(ms historyi.MutableState) {
		workflowTaskInfo := ms.GetStartedWorkflowTask()
		_, err := ms.AddWorkflowTaskCompletedEvent(
			workflowTaskInfo,
			&workflowservice.RespondWorkflowTaskCompletedRequest{},
			historyi.WorkflowTaskCompletionLimits{
				MaxResetPoints:              10,
				MaxSearchAttributeValueSize: 1024,
			},
		)
		s.NoError(err)
	}

	testCases := []struct {
		name              string
		dbStateMutationFn func(dbState *persistencespb.WorkflowMutableState)
		txFunc            func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error)
	}{
		{
			name: "CloseTransactionAsPassive", // this scenario simulate the case to clear the transition history (non state-based transition happened at passive side)
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				completWorkflowTaskFn(ms)

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyPassive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
		},
		{
			name: "CloseTransactionAsMutation_HistoryEvents",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				completWorkflowTaskFn(ms)

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
		},
		{
			name: "CloseTransactionAsMutation_BufferedEvents",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				var activityScheduleEventID int64
				for activityScheduleEventID = range s.mutableState.GetPendingActivityInfos() {
					break
				}
				_, err := s.mutableState.AddActivityTaskTimedOutEvent(
					activityScheduleEventID,
					common.EmptyEventID,
					failure.NewTimeoutFailure("test-timeout", enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START),
					enumspb.RETRY_STATE_TIMEOUT,
				)
				s.NoError(err)

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
		},
		{
			name: "CloseTransactionAsMutation_SyncActivity",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				for _, ai := range ms.GetPendingActivityInfos() {
					ms.UpdateActivityProgress(ai, &workflowservice.RecordActivityTaskHeartbeatRequest{})
					break
				}

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
		},
		{
			name: "CloseTransactionAsMutation_DirtyStateMachine",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				root := ms.HSM()
				err := hsm.MachineTransition(root, func(*MutableStateImpl) (hsm.TransitionOutput, error) {
					return hsm.TransitionOutput{}, nil
				})
				s.NoError(err)
				s.True(root.Dirty())

				mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
		},
		{
			name: "CloseTransactionAsSnapshot",
			dbStateMutationFn: func(dbState *persistencespb.WorkflowMutableState) {
				dbState.BufferedEvents = nil
			},
			txFunc: func(ms historyi.MutableState) (*persistencespb.WorkflowExecutionInfo, error) {
				completWorkflowTaskFn(ms)

				mutation, _, err := ms.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
				if err != nil {
					return nil, err
				}
				return mutation.ExecutionInfo, err
			},
		},
		// TODO: add a test for flushing buffered events using last event version.
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			dbState := s.buildWorkflowMutableState()
			if tc.dbStateMutationFn != nil {
				tc.dbStateMutationFn(dbState)
			}

			var err error
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, namespaceEntry, dbState, 123)
			s.NoError(err)
			err = s.mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
			s.NoError(err)
			s.mutableState.transitionHistoryEnabled = false

			s.mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(
				namespaceEntry.IsGlobalNamespace(),
				namespaceEntry.FailoverVersion(tests.WorkflowID),
			).Return(cluster.TestCurrentClusterName).AnyTimes()
			s.mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

			s.NotNil(s.mutableState.executionInfo.TransitionHistory)
			execInfo, err := tc.txFunc(s.mutableState)
			s.NotNil(execInfo.PreviousTransitionHistory)
			s.Nil(execInfo.TransitionHistory)
			s.Nil(err)
		})
	}
}

func (s *mutableStateSuite) getBuildIdsFromMutableState() []string {
	payload, found := s.mutableState.executionInfo.SearchAttributes[sadefs.BuildIds]
	if !found {
		return []string{}
	}
	decoded, err := sadefs.DecodeValue(payload, enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST, false)
	s.NoError(err)
	buildIDs, ok := decoded.([]string)
	s.True(ok)
	return buildIDs
}

func (s *mutableStateSuite) getUsedDeploymentVersionsFromMutableState() []string {
	payload, found := s.mutableState.executionInfo.SearchAttributes[sadefs.TemporalUsedWorkerDeploymentVersions]
	if !found {
		return []string{}
	}
	decoded, err := sadefs.DecodeValue(payload, enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST, false)
	s.NoError(err)
	usedDeploymentVersions, ok := decoded.([]string)
	s.True(ok)
	return usedDeploymentVersions
}

// return reset points minus a few fields that are hard to check for equality
func (s *mutableStateSuite) cleanedResetPoints() *workflowpb.ResetPoints {
	out := common.CloneProto(s.mutableState.executionInfo.GetAutoResetPoints())
	for _, point := range out.GetPoints() {
		point.CreateTime = nil // current time
		point.ExpireTime = nil
	}
	return out
}

func (s *mutableStateSuite) TestCollapseVisibilityTasks() {
	testCases := []struct {
		name  string
		tasks []tasks.Task
		res   []enumsspb.TaskType
	}{
		{
			name: "start upsert close delete",
			tasks: []tasks.Task{
				&tasks.StartExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.CloseExecutionVisibilityTask{},
				&tasks.DeleteExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_DELETE_EXECUTION,
			},
		},
		{
			name: "upsert close delete",
			tasks: []tasks.Task{
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.CloseExecutionVisibilityTask{},
				&tasks.DeleteExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_DELETE_EXECUTION,
			},
		},
		{
			name: "close delete",
			tasks: []tasks.Task{
				&tasks.CloseExecutionVisibilityTask{},
				&tasks.DeleteExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_DELETE_EXECUTION,
			},
		},
		{
			name: "delete",
			tasks: []tasks.Task{
				&tasks.DeleteExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_DELETE_EXECUTION,
			},
		},
		{
			name: "start upsert close",
			tasks: []tasks.Task{
				&tasks.StartExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.CloseExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_CLOSE_EXECUTION,
			},
		},
		{
			name: "upsert close",
			tasks: []tasks.Task{
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.CloseExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_CLOSE_EXECUTION,
			},
		},
		{
			name: "close",
			tasks: []tasks.Task{
				&tasks.CloseExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_CLOSE_EXECUTION,
			},
		},
		{
			name: "start upsert",
			tasks: []tasks.Task{
				&tasks.StartExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_UPSERT_EXECUTION,
			},
		},
		{
			name: "upsert",
			tasks: []tasks.Task{
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_UPSERT_EXECUTION,
			},
		},
		{
			name: "start",
			tasks: []tasks.Task{
				&tasks.StartExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_START_EXECUTION,
			},
		},
		{
			name: "upsert start delete close",
			tasks: []tasks.Task{
				&tasks.UpsertExecutionVisibilityTask{},
				&tasks.StartExecutionVisibilityTask{},
				&tasks.DeleteExecutionVisibilityTask{},
				&tasks.CloseExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_DELETE_EXECUTION,
			},
		},
		{
			name: "close upsert",
			tasks: []tasks.Task{
				&tasks.CloseExecutionVisibilityTask{},
				&tasks.UpsertExecutionVisibilityTask{},
			},
			res: []enumsspb.TaskType{
				enumsspb.TASK_TYPE_VISIBILITY_CLOSE_EXECUTION,
			},
		},
	}

	ms := s.mutableState

	for _, tc := range testCases {
		s.Run(
			tc.name,
			func() {
				ms.InsertTasks[tasks.CategoryVisibility] = []tasks.Task{}
				ms.AddTasks(tc.tasks...)
				ms.closeTransactionCollapseVisibilityTasks()
				visTasks := ms.InsertTasks[tasks.CategoryVisibility]
				s.Equal(len(tc.res), len(visTasks))
				for i, expectTaskType := range tc.res {
					s.Equal(expectTaskType, visTasks[i].GetType())
				}
			},
		)
	}
}

func (s *mutableStateSuite) TestStartChildWorkflowRequestID() {
	workflowTaskCompletionEventID := rand.Int63()
	attributes := &commandpb.StartChildWorkflowExecutionCommandAttributes{}
	event, _ := s.mutableState.hBuilder.AddStartChildWorkflowExecutionInitiatedEvent(
		workflowTaskCompletionEventID,
		attributes,
		tests.NamespaceID,
		nil,
		nil,
	)
	createRequestID := fmt.Sprintf("%s:%d:%d", s.mutableState.executionState.RunId, event.GetEventId(), event.GetVersion())
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	ci, err := s.mutableState.ApplyStartChildWorkflowExecutionInitiatedEvent(
		workflowTaskCompletionEventID,
		event,
	)
	s.NoError(err)
	s.Equal(createRequestID, ci.CreateRequestId)
}

func (s *mutableStateSuite) TestAddStartChildWorkflowExecutionInitiatedEvent_TimeSkippingSnapshot() {
	cases := []struct {
		name              string
		parentTSI         *persistencespb.TimeSkippingInfo
		expectNilCfg      bool
		expectCfg         *commonpb.TimeSkippingConfig
		expectInitialSkip *durationpb.Duration
	}{
		{
			name:         "no TimeSkippingInfo on parent",
			parentTSI:    nil,
			expectNilCfg: true,
		},
		{
			name: "config only",
			parentTSI: &persistencespb.TimeSkippingInfo{
				Config: &commonpb.TimeSkippingConfig{Enabled: true},
			},
			expectCfg:         &commonpb.TimeSkippingConfig{Enabled: true},
			expectInitialSkip: nil,
		},
		{
			name: "config + accumulated skip",
			parentTSI: &persistencespb.TimeSkippingInfo{
				Config:                     &commonpb.TimeSkippingConfig{Enabled: true},
				AccumulatedSkippedDuration: durationpb.New(time.Hour),
			},
			expectCfg:         &commonpb.TimeSkippingConfig{Enabled: true},
			expectInitialSkip: durationpb.New(time.Hour),
		},
		{
			name: "disabled parent config still propagates a disabled child config",
			parentTSI: &persistencespb.TimeSkippingInfo{
				Config:                     &commonpb.TimeSkippingConfig{Enabled: false},
				AccumulatedSkippedDuration: durationpb.New(15 * time.Minute),
			},
			expectCfg:         &commonpb.TimeSkippingConfig{Enabled: false},
			expectInitialSkip: durationpb.New(15 * time.Minute),
		},
		{
			name: "MaxElapsedDuration is never propagated to children → cleared from child snapshot",
			parentTSI: &persistencespb.TimeSkippingInfo{
				Config: &commonpb.TimeSkippingConfig{
					Enabled:           true,
					FastForwardConfig: &commonpb.FastForwardConfig{Duration: durationpb.New(3 * time.Hour)}},
				AccumulatedSkippedDuration: durationpb.New(time.Hour),
			},
			expectCfg:         &commonpb.TimeSkippingConfig{Enabled: true},
			expectInitialSkip: durationpb.New(time.Hour),
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
			s.mutableState.executionInfo.TimeSkippingInfo = tc.parentTSI

			event, _, err := s.mutableState.AddStartChildWorkflowExecutionInitiatedEvent(
				rand.Int63(),
				&commandpb.StartChildWorkflowExecutionCommandAttributes{
					WorkflowId:   "child-wf",
					WorkflowType: &commonpb.WorkflowType{Name: "ChildWF"},
				},
				tests.NamespaceID,
			)
			s.NoError(err)

			gotAttrs := event.GetStartChildWorkflowExecutionInitiatedEventAttributes()

			// forever nil
			gotFastForward := gotAttrs.GetTimeSkippingStatePropagation().GetFastForwardTargetTime()
			s.Nil(gotFastForward)

			gotTSC := gotAttrs.GetTimeSkippingConfig()
			gotInitialSkip := gotAttrs.GetTimeSkippingStatePropagation().GetInitialSkippedDuration()
			if tc.expectInitialSkip == nil {
				s.Nil(gotInitialSkip)
			} else {
				s.NotNil(gotInitialSkip)
				s.Equal(tc.expectInitialSkip.AsDuration(), gotInitialSkip.AsDuration())
			}

			if tc.expectNilCfg {
				s.Nil(gotTSC)
				return
			}
			s.NotNil(gotTSC)
			s.True(proto.Equal(tc.expectCfg, gotTSC),
				"expected %v, got %v", tc.expectCfg, gotTSC)

			// The snapshot must be a clone — mutating it must not leak back into parent state.
			if tc.parentTSI.GetConfig() != nil {
				origEnabled := tc.parentTSI.GetConfig().GetEnabled()
				gotTSC.Enabled = !gotTSC.GetEnabled()
				s.Equal(origEnabled, tc.parentTSI.GetConfig().GetEnabled(),
					"mutation of snapshot leaked into parent's Config")
			}
		})
	}
}

func (s *mutableStateSuite) TestGetCloseVersion() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		&historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{},
		},
	)
	s.NoError(err)
	_, err = s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, _, err = s.mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	_, err = s.mutableState.GetCloseVersion()
	s.Error(err) // workflow still open

	namespaceEntry, err := s.mockShard.GetNamespaceRegistry().GetNamespaceByID(tests.NamespaceID)
	s.NoError(err)
	expectedVersion := namespaceEntry.FailoverVersion(tests.WorkflowID)

	_, err = s.mutableState.AddCompletedWorkflowEvent(
		5,
		&commandpb.CompleteWorkflowExecutionCommandAttributes{},
		"",
	)
	s.NoError(err)
	// get close version in the transaction that closes the workflow
	closeVersion, err := s.mutableState.GetCloseVersion()
	s.NoError(err)
	s.Equal(expectedVersion, closeVersion)

	_, _, err = s.mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	// get close version after workflow is closed
	closeVersion, err = s.mutableState.GetCloseVersion()
	s.NoError(err)
	s.Equal(expectedVersion, closeVersion)

	// verify close version doesn't change after workflow is closed
	err = s.mutableState.UpdateCurrentVersion(12345, true)
	s.NoError(err)
	closeVersion, err = s.mutableState.GetCloseVersion()
	s.NoError(err)
	s.Equal(expectedVersion, closeVersion)
}

func (s *mutableStateSuite) TestCloseTransactionPrepareReplicationTasks_HistoryTask() {
	version := int64(777)
	firstEventID := int64(2)
	lastEventID := int64(3)
	now := time.Now().UTC()
	taskqueue := "taskqueue for test"
	workflowTaskTimeout := 11 * time.Second
	workflowTaskAttempt := int32(1)
	eventBatches := [][]*historypb.HistoryEvent{
		{
			&historypb.HistoryEvent{
				Version:   version,
				EventId:   firstEventID,
				EventTime: timestamppb.New(now),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
				Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{
					TaskQueue:           &taskqueuepb.TaskQueue{Name: taskqueue},
					StartToCloseTimeout: durationpb.New(workflowTaskTimeout),
					Attempt:             workflowTaskAttempt,
				}},
			},
		},
		{
			&historypb.HistoryEvent{
				Version:   version,
				EventId:   lastEventID,
				EventTime: timestamppb.New(now),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
				Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{
					ScheduledEventId: firstEventID,
					RequestId:        uuid.NewString(),
				}},
			},
		},
	}

	testCases := []struct {
		name                       string
		replicationMultipleBatches bool
		tasks                      []tasks.Task
	}{
		{
			name:                       "multiple event batches disabled",
			replicationMultipleBatches: false,
			tasks: []tasks.Task{
				&tasks.HistoryReplicationTask{
					WorkflowKey:  s.mutableState.GetWorkflowKey(),
					FirstEventID: firstEventID,
					NextEventID:  firstEventID + 1,
					Version:      version,
				},
				&tasks.HistoryReplicationTask{
					WorkflowKey:  s.mutableState.GetWorkflowKey(),
					FirstEventID: lastEventID,
					NextEventID:  lastEventID + 1,
					Version:      version,
				},
			},
		},
		{
			name:                       "multiple event batches enabled",
			replicationMultipleBatches: true,
			tasks: []tasks.Task{
				&tasks.HistoryReplicationTask{
					WorkflowKey:  s.mutableState.GetWorkflowKey(),
					FirstEventID: firstEventID,
					NextEventID:  lastEventID + 1,
					Version:      version,
				},
			},
		},
	}

	ms := s.mutableState
	ms.transitionHistoryEnabled = false
	for _, tc := range testCases {
		s.Run(
			tc.name,
			func() {
				if s.replicationMultipleBatches != tc.replicationMultipleBatches {
					return
				}
				ms.InsertTasks[tasks.CategoryReplication] = []tasks.Task{}
				err := ms.closeTransactionPrepareReplicationTasks(historyi.TransactionPolicyActive, eventBatches, false)
				if err != nil {
					s.Fail("closeTransactionPrepareReplicationTasks failed", err)
				}
				repicationTasks := ms.InsertTasks[tasks.CategoryReplication]
				s.Equal(len(tc.tasks), len(repicationTasks))
				for i, task := range tc.tasks {
					s.Equal(task, repicationTasks[i])
				}
			},
		)
	}
}

func (s *mutableStateSuite) TestCloseTransactionPrepareReplicationTasks_SyncVersionedTransitionTask() {
	if s.replicationMultipleBatches == true {
		return
	}
	version := int64(777)
	firstEventID := int64(2)
	lastEventID := int64(3)
	now := time.Now().UTC()
	taskqueue := "taskqueue for test"
	workflowTaskTimeout := 11 * time.Second
	workflowTaskAttempt := int32(1)
	eventBatches := [][]*historypb.HistoryEvent{
		{
			&historypb.HistoryEvent{
				Version:   version,
				EventId:   firstEventID,
				EventTime: timestamppb.New(now),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
				Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{
					TaskQueue:           &taskqueuepb.TaskQueue{Name: taskqueue},
					StartToCloseTimeout: durationpb.New(workflowTaskTimeout),
					Attempt:             workflowTaskAttempt,
				}},
			},
		},
		{
			&historypb.HistoryEvent{
				Version:   version,
				EventId:   lastEventID,
				EventTime: timestamppb.New(now),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
				Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{
					ScheduledEventId: firstEventID,
					RequestId:        uuid.NewString(),
				}},
			},
		},
	}

	ms := s.mutableState
	ms.transitionHistoryEnabled = true
	ms.syncActivityTasks[1] = struct{}{}
	ms.pendingActivityInfoIDs[1] = &persistencespb.ActivityInfo{
		Version:          version,
		ScheduledEventId: 1,
	}
	ms.InsertTasks[tasks.CategoryReplication] = []tasks.Task{}
	transitionHistory := []*persistencespb.VersionedTransition{
		{
			NamespaceFailoverVersion: 1,
			TransitionCount:          10,
		},
	}
	ms.executionInfo.TransitionHistory = transitionHistory
	err := ms.closeTransactionPrepareReplicationTasks(historyi.TransactionPolicyActive, eventBatches, false)
	s.NoError(err)
	replicationTasks := ms.InsertTasks[tasks.CategoryReplication]
	s.Equal(1, len(replicationTasks))
	historyTasks := []tasks.Task{
		&tasks.HistoryReplicationTask{
			WorkflowKey:  s.mutableState.GetWorkflowKey(),
			FirstEventID: firstEventID,
			NextEventID:  firstEventID + 1,
			Version:      version,
		},
		&tasks.HistoryReplicationTask{
			WorkflowKey:  s.mutableState.GetWorkflowKey(),
			FirstEventID: lastEventID,
			NextEventID:  lastEventID + 1,
			Version:      version,
		},
	}
	expectedTask := &tasks.SyncVersionedTransitionTask{
		WorkflowKey:         s.mutableState.GetWorkflowKey(),
		ArchetypeID:         chasm.WorkflowArchetypeID,
		VisibilityTimestamp: now,
		Priority:            enumsspb.TASK_PRIORITY_HIGH,
		VersionedTransition: transitionHistory[0],
		FirstEventID:        firstEventID,
		NextEventID:         lastEventID + 1,
	}
	s.Equal(enumsspb.TASK_TYPE_REPLICATION_SYNC_VERSIONED_TRANSITION, replicationTasks[0].GetType())
	actualTask, ok := replicationTasks[0].(*tasks.SyncVersionedTransitionTask)
	s.True(ok)
	s.Equal(expectedTask.WorkflowKey, actualTask.WorkflowKey)
	s.Equal(expectedTask.VersionedTransition, actualTask.VersionedTransition)
	s.Equal(expectedTask.ArchetypeID, actualTask.ArchetypeID)
	s.True(proto.Equal(&historyspb.VersionHistory{
		Items: versionhistory.CopyVersionHistoryItems(ms.executionInfo.VersionHistories.Histories[0].Items),
	}, actualTask.CurrentVersionHistory))
	s.Empty(actualTask.CurrentVersionHistory.BranchToken)
	s.Equal(3, len(actualTask.TaskEquivalents))
	s.Equal(historyTasks[0], actualTask.TaskEquivalents[0])
	s.Equal(historyTasks[1], actualTask.TaskEquivalents[1])
	s.Equal(enumsspb.TASK_TYPE_REPLICATION_SYNC_ACTIVITY, actualTask.TaskEquivalents[2].GetType())
}

func (s *mutableStateSuite) TestMaxAllowedTimer() {
	testCases := []struct {
		name                   string
		runTimeout             time.Duration
		runTimeoutTimerDropped bool
	}{
		{
			name:                   "run timeout timer preserved",
			runTimeout:             time.Hour * 24 * 365,
			runTimeoutTimerDropped: false,
		},
		{
			name:                   "run timeout timer dropped",
			runTimeout:             time.Hour * 24 * 365 * 100,
			runTimeoutTimerDropped: true,
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).Times(1)
			s.mutableState = NewMutableState(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, tests.WorkflowID, tests.RunID, time.Now().UTC())

			workflowKey := s.mutableState.GetWorkflowKey()
			_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
				&commonpb.WorkflowExecution{
					WorkflowId: workflowKey.WorkflowID,
					RunId:      workflowKey.RunID,
				},
				&historyservice.StartWorkflowExecutionRequest{
					NamespaceId: workflowKey.NamespaceID,
					StartRequest: &workflowservice.StartWorkflowExecutionRequest{
						Namespace:  s.mutableState.GetNamespaceEntry().Name().String(),
						WorkflowId: workflowKey.WorkflowID,
						WorkflowType: &commonpb.WorkflowType{
							Name: "test-workflow-type",
						},
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: "test-task-queue",
						},
						WorkflowRunTimeout: durationpb.New(tc.runTimeout),
					},
				},
			)
			s.NoError(err)

			snapshot, _, err := s.mutableState.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
			s.NoError(err)

			timerTasks := snapshot.Tasks[tasks.CategoryTimer]
			if tc.runTimeoutTimerDropped {
				s.Empty(timerTasks)
			} else {
				s.Len(timerTasks, 1)
				s.Equal(enumsspb.TASK_TYPE_WORKFLOW_RUN_TIMEOUT, timerTasks[0].GetType())
			}
		})
	}
}

func (s *mutableStateSuite) TestCloseTransactionPrepareReplicationTasks_SyncHSMTask() {
	version := s.mutableState.GetCurrentVersion()
	stateMachineDef := hsmtest.NewDefinition("test")
	err := s.mockShard.StateMachineRegistry().RegisterMachine(stateMachineDef)
	s.NoError(err)

	testCases := []struct {
		name                    string
		hsmEmpty                bool
		hsmDirty                bool
		eventBatches            [][]*historypb.HistoryEvent
		clearBufferEvents       bool
		expectedReplicationTask tasks.Task
	}{
		{
			name:     "WithEvents",
			hsmEmpty: false,
			hsmDirty: true,
			eventBatches: [][]*historypb.HistoryEvent{
				{
					&historypb.HistoryEvent{
						Version:   version,
						EventId:   5,
						EventTime: timestamppb.New(time.Now()),
						EventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
						Attributes: &historypb.HistoryEvent_NexusOperationScheduledEventAttributes{
							NexusOperationScheduledEventAttributes: &historypb.NexusOperationScheduledEventAttributes{},
						},
					},
				},
			},
			clearBufferEvents: false,
			expectedReplicationTask: &tasks.HistoryReplicationTask{
				WorkflowKey:  s.mutableState.GetWorkflowKey(),
				FirstEventID: 5,
				NextEventID:  6,
				Version:      version,
			},
		},
		{
			name:              "NoEvents",
			hsmEmpty:          false,
			hsmDirty:          true,
			eventBatches:      nil,
			clearBufferEvents: false,
			expectedReplicationTask: &tasks.SyncHSMTask{
				WorkflowKey: s.mutableState.GetWorkflowKey(),
			},
		},
		{
			name:                    "NoChildren/ClearBufferFalse",
			hsmEmpty:                true,
			hsmDirty:                false,
			eventBatches:            nil,
			clearBufferEvents:       false,
			expectedReplicationTask: nil,
		},
		{
			name:                    "NoChildren/ClearBufferTrue",
			hsmEmpty:                true,
			hsmDirty:                false,
			eventBatches:            nil,
			clearBufferEvents:       true,
			expectedReplicationTask: nil,
		},
		{
			name:                    "CleanChildren/ClearBufferFalse",
			hsmEmpty:                false,
			hsmDirty:                false,
			clearBufferEvents:       false,
			expectedReplicationTask: nil,
		},
		{
			name:              "CleanChildren/ClearBufferTrue",
			hsmEmpty:          false,
			hsmDirty:          false,
			clearBufferEvents: true,
			expectedReplicationTask: &tasks.SyncHSMTask{
				WorkflowKey: s.mutableState.GetWorkflowKey(),
			},
		},
	}

	for _, tc := range testCases {
		s.Run(
			tc.name,
			func() {
				if !tc.hsmEmpty {
					_, err = s.mutableState.HSM().AddChild(
						hsm.Key{Type: stateMachineDef.Type(), ID: "child_1"},
						hsmtest.NewData(hsmtest.State1),
					)
					s.NoError(err)

					if !tc.hsmDirty {
						s.mutableState.HSM().ClearTransactionState()
					}
				}
				s.mutableState.transitionHistoryEnabled = false
				err := s.mutableState.closeTransactionPrepareReplicationTasks(historyi.TransactionPolicyActive, tc.eventBatches, tc.clearBufferEvents)
				s.NoError(err)

				repicationTasks := s.mutableState.PopTasks()[tasks.CategoryReplication]

				if tc.expectedReplicationTask != nil {
					s.Len(repicationTasks, 1)
					s.Equal(tc.expectedReplicationTask, repicationTasks[0])
				} else {
					s.Empty(repicationTasks)
				}
			},
		)
	}
}

func (s *mutableStateSuite) setDisablingTransitionHistory(ms *MutableStateImpl) {
	ms.versionedTransitionInDB = &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: s.namespaceEntry.FailoverVersion(tests.WorkflowID),
		TransitionCount:          1025,
	}
	ms.executionInfo.TransitionHistory = nil
}

func (s *mutableStateSuite) TestCloseTransactionPrepareReplicationTasks_SyncActivityTask() {
	testCases := []struct {
		name                       string
		disablingTransitionHistory bool
		expectedReplicationTask    []tasks.SyncActivityTask
	}{
		{
			name:                       "NoDisablingTransitionHistory",
			disablingTransitionHistory: false,
			expectedReplicationTask: []tasks.SyncActivityTask{
				{
					ScheduledEventID: 100,
				},
			},
		},
		{
			name:                       "DisablingTransitionHistory",
			disablingTransitionHistory: true,
			expectedReplicationTask: []tasks.SyncActivityTask{
				{
					ScheduledEventID: 90,
				},
				{
					ScheduledEventID: 100,
				},
			},
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			dbState := s.buildWorkflowMutableState()
			dbState.ActivityInfos[100] = &persistencespb.ActivityInfo{
				ScheduledEventId: 100,
			}
			ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
			s.NoError(err)

			if tc.disablingTransitionHistory {
				s.setDisablingTransitionHistory(ms)
			}

			ms.UpdateActivityProgress(ms.pendingActivityInfoIDs[100], &workflowservice.RecordActivityTaskHeartbeatRequest{})

			repicationTasks := ms.syncActivityToReplicationTask(historyi.TransactionPolicyActive)
			s.Len(repicationTasks, len(tc.expectedReplicationTask))
			sort.Slice(repicationTasks, func(i, j int) bool {
				return repicationTasks[i].(*tasks.SyncActivityTask).ScheduledEventID < repicationTasks[j].(*tasks.SyncActivityTask).ScheduledEventID
			})
			for i, task := range tc.expectedReplicationTask {
				s.Equal(task.ScheduledEventID, repicationTasks[i].(*tasks.SyncActivityTask).ScheduledEventID)
			}
		})
	}
}

func (s *mutableStateSuite) TestVersionedTransitionInDB() {
	// case 1: versionedTransitionInDB is not nil
	dbState := s.buildWorkflowMutableState()
	ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)

	s.True(proto.Equal(ms.CurrentVersionedTransition(), ms.versionedTransitionInDB))

	s.NoError(ms.cleanupTransaction())
	s.True(proto.Equal(ms.CurrentVersionedTransition(), ms.versionedTransitionInDB))

	ms.executionInfo.TransitionHistory = nil
	s.NoError(ms.cleanupTransaction())
	s.Nil(ms.versionedTransitionInDB)

	// case 2: versionedTransitionInDB is nil
	dbState = s.buildWorkflowMutableState()
	dbState.ExecutionInfo.TransitionHistory = nil
	ms, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)

	s.Nil(ms.versionedTransitionInDB)

	ms.executionInfo.TransitionHistory = UpdatedTransitionHistory(ms.executionInfo.TransitionHistory, s.namespaceEntry.FailoverVersion(tests.WorkflowID))
	s.NoError(ms.cleanupTransaction())
	s.True(proto.Equal(ms.CurrentVersionedTransition(), ms.versionedTransitionInDB))
}

func (s *mutableStateSuite) TestCloseTransactionTrackTombstones() {
	testCases := []struct {
		name        string
		tombstoneFn func(ms historyi.MutableState) (*persistencespb.StateMachineTombstone, error)
	}{
		{
			name: "Activity",
			tombstoneFn: func(mutableState historyi.MutableState) (*persistencespb.StateMachineTombstone, error) {
				var activityScheduleEventID int64
				for activityScheduleEventID = range mutableState.GetPendingActivityInfos() {
					break
				}
				_, err := mutableState.AddActivityTaskTimedOutEvent(
					activityScheduleEventID,
					common.EmptyEventID,
					failure.NewTimeoutFailure("test-timeout", enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START),
					enumspb.RETRY_STATE_TIMEOUT,
				)
				return &persistencespb.StateMachineTombstone{
					StateMachineKey: &persistencespb.StateMachineTombstone_ActivityScheduledEventId{
						ActivityScheduledEventId: activityScheduleEventID,
					},
				}, err
			},
		},
		{
			name: "UserTimer",
			tombstoneFn: func(mutableState historyi.MutableState) (*persistencespb.StateMachineTombstone, error) {
				var timerID string
				for timerID = range mutableState.GetPendingTimerInfos() {
					break
				}
				_, err := mutableState.AddTimerFiredEvent(timerID)
				return &persistencespb.StateMachineTombstone{
					StateMachineKey: &persistencespb.StateMachineTombstone_TimerId{
						TimerId: timerID,
					},
				}, err
			},
		},
		{
			name: "ChildWorkflow",
			tombstoneFn: func(mutableState historyi.MutableState) (*persistencespb.StateMachineTombstone, error) {
				var initiatedEventId int64
				var ci *persistencespb.ChildExecutionInfo
				for initiatedEventId, ci = range mutableState.GetPendingChildExecutionInfos() {
					break
				}
				childExecution := &commonpb.WorkflowExecution{
					WorkflowId: uuid.NewString(),
					RunId:      uuid.NewString(),
				}
				_, err := mutableState.AddChildWorkflowExecutionStartedEvent(
					childExecution,
					&commonpb.WorkflowType{Name: ci.WorkflowTypeName},
					initiatedEventId,
					nil,
					nil,
				)
				if err != nil {
					return nil, err
				}
				_, err = mutableState.AddChildWorkflowExecutionTerminatedEvent(
					initiatedEventId,
					childExecution,
				)
				return &persistencespb.StateMachineTombstone{
					StateMachineKey: &persistencespb.StateMachineTombstone_ChildExecutionInitiatedEventId{
						ChildExecutionInitiatedEventId: initiatedEventId,
					},
				}, err
			},
		},
		{
			name: "RequestCancelExternal",
			tombstoneFn: func(mutableState historyi.MutableState) (*persistencespb.StateMachineTombstone, error) {
				var initiatedEventId int64
				for initiatedEventId = range mutableState.GetPendingRequestCancelExternalInfos() {
					break
				}
				_, err := mutableState.AddRequestCancelExternalWorkflowExecutionFailedEvent(
					initiatedEventId,
					s.namespaceEntry.Name(),
					s.namespaceEntry.ID(),
					uuid.NewString(),
					uuid.NewString(),
					enumspb.CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND,
				)
				return &persistencespb.StateMachineTombstone{
					StateMachineKey: &persistencespb.StateMachineTombstone_RequestCancelInitiatedEventId{
						RequestCancelInitiatedEventId: initiatedEventId,
					},
				}, err
			},
		},
		{
			name: "SignalExternal",
			tombstoneFn: func(mutableState historyi.MutableState) (*persistencespb.StateMachineTombstone, error) {
				var initiatedEventId int64
				for initiatedEventId = range mutableState.GetPendingSignalExternalInfos() {
					break
				}
				_, err := mutableState.AddSignalExternalWorkflowExecutionFailedEvent(
					initiatedEventId,
					s.namespaceEntry.Name(),
					s.namespaceEntry.ID(),
					uuid.NewString(),
					uuid.NewString(),
					"",
					enumspb.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND,
				)
				return &persistencespb.StateMachineTombstone{
					StateMachineKey: &persistencespb.StateMachineTombstone_SignalExternalInitiatedEventId{
						SignalExternalInitiatedEventId: initiatedEventId,
					},
				}, err
			},
		},
		{
			name: "CHASM",
			tombstoneFn: func(mutableState historyi.MutableState) (*persistencespb.StateMachineTombstone, error) {
				deletedNodePath := "deleted-node-path"
				tombstone := &persistencespb.StateMachineTombstone{
					StateMachineKey: &persistencespb.StateMachineTombstone_ChasmNodePath{
						ChasmNodePath: deletedNodePath,
					},
				}

				mockChasmTree := historyi.NewMockChasmTree(s.controller)
				mockChasmTree.EXPECT().ArchetypeID().Return(chasm.ArchetypeID(1234)).AnyTimes()
				gomock.InOrder(
					mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil),
					mockChasmTree.EXPECT().IsStateDirty().Return(true).AnyTimes(),
					mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Any(), gomock.Any()).Return(chasm.NodesMutation{
						DeletedNodes: map[string]struct{}{deletedNodePath: {}},
					}, nil),
				)
				mutableState.(*MutableStateImpl).pendingActivityInfoIDs = nil
				mutableState.(*MutableStateImpl).chasmTree = mockChasmTree

				return tombstone, nil
			},
		},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			dbState := s.buildWorkflowMutableState()

			mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
			s.NoError(err)

			currentVersionedTransition := mutableState.CurrentVersionedTransition()
			newVersionedTranstion := common.CloneProto(currentVersionedTransition)
			newVersionedTranstion.TransitionCount += 1

			_, err = mutableState.StartTransaction(s.namespaceEntry)
			s.NoError(err)

			expectedTombstone, err := tc.tombstoneFn(mutableState)
			s.NoError(err)

			_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
			s.NoError(err)

			tombstoneBatches := mutableState.GetExecutionInfo().SubStateMachineTombstoneBatches
			s.Len(tombstoneBatches, 1)
			tombstoneBatch := tombstoneBatches[0]
			protorequire.ProtoEqual(s.T(), newVersionedTranstion, tombstoneBatch.VersionedTransition)
			s.True(tombstoneExists(tombstoneBatch.StateMachineTombstones, expectedTombstone))
		})
	}
}

func tombstoneExists(
	tombstones []*persistencespb.StateMachineTombstone,
	expectedTombstone *persistencespb.StateMachineTombstone,
) bool {
	for _, tombstone := range tombstones {
		if tombstone.Equal(expectedTombstone) {
			return true
		}
	}
	return false
}

func (s *mutableStateSuite) TestCloseTransactionTrackTombstones_CapIfLargerThanLimit() {
	dbState := s.buildWorkflowMutableState()

	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)
	mutableState.executionInfo.SubStateMachineTombstoneBatches = []*persistencespb.StateMachineTombstoneBatch{
		{
			VersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: s.namespaceEntry.FailoverVersion(tests.WorkflowID),
				TransitionCount:          1,
			},
		},
	}

	currentVersionedTransition := mutableState.CurrentVersionedTransition()
	newVersionedTranstion := common.CloneProto(currentVersionedTransition)
	newVersionedTranstion.TransitionCount += 1
	signalMap := mutableState.GetPendingSignalExternalInfos()
	for i := 0; i < s.mockConfig.MutableStateTombstoneCountLimit(); i++ {
		signalMap[int64(76+i)] = &persistencespb.SignalInfo{

			Version:               s.namespaceEntry.FailoverVersion(tests.WorkflowID),
			InitiatedEventId:      int64(76 + i),
			InitiatedEventBatchId: 17,
			RequestId:             uuid.NewString(),
		}
	}

	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)
	var initiatedEventId int64
	for initiatedEventId = range signalMap {
		_, err := mutableState.AddSignalExternalWorkflowExecutionFailedEvent(
			initiatedEventId,
			s.namespaceEntry.Name(),
			s.namespaceEntry.ID(),
			uuid.NewString(),
			uuid.NewString(),
			"",
			enumspb.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND,
		)
		s.NoError(err)
	}

	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	tombstoneBatches := mutableState.GetExecutionInfo().SubStateMachineTombstoneBatches
	s.Len(tombstoneBatches, 0)
}

func (s *mutableStateSuite) TestCloseTransactionTrackTombstones_OnlyTrackFirstEmpty() {
	dbState := s.buildWorkflowMutableState()

	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)
	mutableState.executionInfo.SubStateMachineTombstoneBatches = []*persistencespb.StateMachineTombstoneBatch{
		{
			VersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: s.namespaceEntry.FailoverVersion(tests.WorkflowID),
				TransitionCount:          1,
			},
		},
	}

	currentVersionedTransition := mutableState.CurrentVersionedTransition()
	newVersionedTranstion := common.CloneProto(currentVersionedTransition)
	newVersionedTranstion.TransitionCount += 1

	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)

	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	tombstoneBatches := mutableState.GetExecutionInfo().SubStateMachineTombstoneBatches
	s.Len(tombstoneBatches, 1)
	s.Equal(int64(1), tombstoneBatches[0].VersionedTransition.TransitionCount)
}

func (s *mutableStateSuite) TestCloseTransactionGenerateCHASMRetentionTask_Workflow() {
	dbState := s.buildWorkflowMutableState()

	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)

	// First close transaction once to get rid of unrelated tasks like UserTimer and ActivityTimeout
	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	// Switch to a mock CHASM tree
	mockChasmTree := historyi.NewMockChasmTree(s.controller)
	mutableState.pendingActivityInfoIDs = nil
	mutableState.chasmTree = mockChasmTree

	// Is workflow, should not generate retention task
	mockChasmTree.EXPECT().IsStateDirty().Return(true).AnyTimes()
	mockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID).AnyTimes()
	mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Any(), gomock.Any()).Return(chasm.NodesMutation{}, nil).AnyTimes()
	mutation, _, err := mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	s.Empty(mutation.Tasks[tasks.CategoryTimer])
}

// newCleanCheckMutableState returns a mutable state in an open transaction with nothing pending, whose CHASM tree is a
// mock reporting the given archetype. Verify mode is on, so the transaction has a clean-transaction baseline unless the
// archetype is the workflow's.
func (s *mutableStateSuite) newCleanCheckMutableState(
	archetypeID chasm.ArchetypeID,
) (*MutableStateImpl, *historyi.MockChasmTree) {
	dbState := s.buildWorkflowMutableState()
	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)
	// Close a transaction first to clear unrelated tasks like UserTimer and ActivityTimeout.
	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)

	mockChasmTree := historyi.NewMockChasmTree(s.controller)
	mutableState.chasmTree = mockChasmTree
	mockChasmTree.EXPECT().ArchetypeID().Return(archetypeID).AnyTimes()
	mockChasmTree.EXPECT().IsStateDirty().Return(true).AnyTimes()

	// StartTransaction ran with the real tree, so capture the baseline again now that the archetype is the mock's.
	original := s.mockConfig.VerifyCHASMSkipCleanUpdates
	s.mockConfig.VerifyCHASMSkipCleanUpdates = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.T().Cleanup(func() { s.mockConfig.VerifyCHASMSkipCleanUpdates = original })
	mutableState.captureCleanTransactionBaseline(s.namespaceEntry)
	return mutableState, mockChasmTree
}

func (s *mutableStateSuite) TestCloseTransactionIfClean() {
	nonWorkflowArchetypeID := chasm.WorkflowArchetypeID + 101

	testCases := []struct {
		name        string
		archetypeID chasm.ArchetypeID
		// change is made in the transaction, outside the CHASM tree.
		change func(*MutableStateImpl)
		// treeClean is what the tree's CloseTransactionIfClean returns. It's nil when the tree isn't asked.
		treeClean *bool
		wantClean bool
	}{
		{name: "clean", archetypeID: nonWorkflowArchetypeID, treeClean: new(true), wantClean: true},
		{name: "tree not clean", archetypeID: nonWorkflowArchetypeID, treeClean: new(false)},
		{name: "workflow", archetypeID: chasm.WorkflowArchetypeID},
		{
			name:        "tasks added",
			archetypeID: nonWorkflowArchetypeID,
			change: func(ms *MutableStateImpl) {
				ms.AddTasks(&tasks.ChasmTaskPure{WorkflowKey: ms.GetWorkflowKey(), VisibilityTimestamp: time.Now()})
			},
		},
		{
			name:        "request ID attached",
			archetypeID: nonWorkflowArchetypeID,
			change: func(ms *MutableStateImpl) {
				ms.AttachChasmRequestID("request-id")
			},
		},
		{
			name:        "time-skipping config set",
			archetypeID: nonWorkflowArchetypeID,
			change: func(ms *MutableStateImpl) {
				ms.SetTimeSkippingConfig(&commonpb.TimeSkippingConfig{Enabled: true})
			},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			mutableState, mockChasmTree := s.newCleanCheckMutableState(tc.archetypeID)
			if tc.treeClean != nil {
				mockChasmTree.EXPECT().CloseTransactionIfClean(false).Return(*tc.treeClean, nil).Times(1)
			}
			if tc.change != nil {
				tc.change(mutableState)
			}

			clean, err := mutableState.CloseTransactionIfClean(false)
			s.NoError(err)
			s.Equal(tc.wantClean, clean)
			s.False(mutableState.verifyCleanTransaction)
		})
	}
}

func (s *mutableStateSuite) TestCloseTransactionIfClean_VerifyOnly() {
	testCases := []struct {
		name string
		// changeDuringClose is made after the transaction was judged clean, as a step of the close could.
		changeDuringClose func(*MutableStateImpl)
		wantAssertion     bool
	}{
		{name: "clean close"},
		{
			name: "close changes state without a dirty flag",
			changeDuringClose: func(ms *MutableStateImpl) {
				ms.executionInfo.TaskQueue = "changed-during-close"
			},
			wantAssertion: true,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			mutableState, mockChasmTree := s.newCleanCheckMutableState(chasm.WorkflowArchetypeID + 101)
			logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
			failedAssertion := logger.Expect(testlogger.Error, "judged clean", softassert.FailedAssertion)
			mutableState.logger = logger
			mockChasmTree.EXPECT().CloseTransactionIfClean(true).Return(true, nil).Times(1)

			// A clean transaction isn't skipped, but its close is verified.
			clean, err := mutableState.CloseTransactionIfClean(true)
			s.NoError(err)
			s.False(clean)
			s.True(mutableState.verifyCleanTransaction)

			if tc.changeDuringClose != nil {
				tc.changeDuringClose(mutableState)
			}
			mockChasmTree.EXPECT().IsDirty().Return(false).AnyTimes()
			mockChasmTree.EXPECT().SpeculativeTransitionFailoverVersion().Return(int64(0), false).AnyTimes()
			mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil).Times(1)
			mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Any(), true).Return(chasm.NodesMutation{}, nil).Times(1)
			_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
			s.NoError(err)
			s.False(mutableState.verifyCleanTransaction)
			s.Equal(tc.wantAssertion, failedAssertion.Matched())
		})
	}
}

func (s *mutableStateSuite) TestCloseTransactionIfClean_VerifyOnlyWithoutBaseline() {
	mutableState, _ := s.newCleanCheckMutableState(chasm.WorkflowArchetypeID + 101)
	// Verify mode was turned on during the transaction, so there is nothing to compare the close with. The strict
	// mock tree fails the test if it's asked.
	mutableState.cleanTransactionBaseline = nil

	clean, err := mutableState.CloseTransactionIfClean(true)
	s.NoError(err)
	s.False(clean)
	s.False(mutableState.verifyCleanTransaction)
}

func (s *mutableStateSuite) TestCleanTransactionViolations() {
	testCases := []struct {
		name           string
		change         func(*MutableStateImpl)
		mutation       chasm.NodesMutation
		wantViolations []string
	}{
		{name: "none"},
		{
			name:           "updated CHASM nodes",
			mutation:       chasm.NodesMutation{UpdatedNodes: map[string]*persistencespb.ChasmNode{"": {}}},
			wantViolations: []string{"updated CHASM nodes"},
		},
		{
			name:           "deleted CHASM nodes",
			mutation:       chasm.NodesMutation{DeletedNodes: map[string]struct{}{"child": {}}},
			wantViolations: []string{"deleted CHASM nodes"},
		},
		{
			name: "tasks",
			change: func(ms *MutableStateImpl) {
				ms.AddTasks(&tasks.ChasmTaskPure{WorkflowKey: ms.GetWorkflowKey(), VisibilityTimestamp: time.Now()})
			},
			wantViolations: []string{"tasks"},
		},
		{
			name: "state outside the CHASM tree",
			change: func(ms *MutableStateImpl) {
				ms.AttachChasmRequestID("request-id")
			},
			// The request ID both sets a dirty flag and changes the execution state.
			wantViolations: []string{"state outside the CHASM tree", "execution state"},
		},
		{
			// A change that sets no dirty flag is still caught by comparing with the baseline.
			name: "execution info",
			change: func(ms *MutableStateImpl) {
				ms.executionInfo.TaskQueue = "changed-without-dirty-flag"
				s.False(ms.isNonChasmStateDirty())
			},
			wantViolations: []string{"execution info"},
		},
		{
			// Turning a run into a zombie doesn't set a dirty flag.
			name: "execution state",
			change: func(ms *MutableStateImpl) {
				_, err := ms.UpdateWorkflowStateStatus(
					enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE,
					enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				)
				s.NoError(err)
			},
			wantViolations: []string{"execution state"},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			mutableState, _ := s.newCleanCheckMutableState(chasm.WorkflowArchetypeID + 101)
			if tc.change != nil {
				tc.change(mutableState)
			}
			s.ElementsMatch(tc.wantViolations, mutableState.cleanTransactionViolations(tc.mutation))
		})
	}
}

func (s *mutableStateSuite) TestCloseTransactionGenerateCHASMRetentionTask_NonWorkflow_Active() {
	dbState := s.buildWorkflowMutableState()

	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)

	// First close transaction once to get rid of unrelated tasks like UserTimer and ActivityTimeout
	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	// Switch to a mock CHASM tree
	mockChasmTree := historyi.NewMockChasmTree(s.controller)
	mutableState.chasmTree = mockChasmTree

	mockChasmTree.EXPECT().IsStateDirty().Return(true).AnyTimes()
	mockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID + 101).AnyTimes()
	mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Any(), gomock.Any()).Return(chasm.NodesMutation{}, nil).AnyTimes()
	_, err = mutableState.UpdateWorkflowStateStatus(
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	)
	s.NoError(err)
	mutation, _, err := mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	s.Len(mutation.Tasks[tasks.CategoryTimer], 1)
	s.Equal(enumsspb.TASK_TYPE_DELETE_HISTORY_EVENT, mutation.Tasks[tasks.CategoryTimer][0].GetType())
	actualCloseTime, err := mutableState.GetWorkflowCloseTime(context.Background())
	s.NoError(err)
	s.False(actualCloseTime.IsZero())

	// Already closed before, should not generate retention task again.
	mutation, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	s.Empty(mutation.Tasks[tasks.CategoryTimer])
}

func (s *mutableStateSuite) TestCloseTransactionGenerateCHASMRetentionTask_NonWorkflow_Passive() {
	dbState := s.buildWorkflowMutableState()

	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)

	// First close transaction once to get rid of unrelated tasks like UserTimer and ActivityTimeout
	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	// Switch to a mock CHASM tree
	mockChasmTree := historyi.NewMockChasmTree(s.controller)
	mutableState.chasmTree = mockChasmTree

	mockChasmTree.EXPECT().IsStateDirty().Return(true).AnyTimes()
	mockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID + 101).AnyTimes()
	mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Any(), gomock.Any()).Return(chasm.NodesMutation{}, nil).AnyTimes()
	mockChasmTree.EXPECT().ApplyMutation(gomock.Any()).Return(nil).AnyTimes()

	// On standby side, multiple transactions can be applied at the same time,
	// the latest VT may be larger than execution state's LastUpdateVT, we still need to
	// generate retention task in this case.
	updatedExecutionInfo := common.CloneProto(mutableState.GetExecutionInfo())
	closeTime := time.Now()
	currentTransitionCount := updatedExecutionInfo.TransitionHistory[0].TransitionCount
	updatedExecutionInfo.TransitionHistory[0].TransitionCount += 10
	updatedExecutionInfo.CloseTime = timestamppb.New(closeTime)

	updatedExecutionState := common.CloneProto(mutableState.GetExecutionState())
	updatedExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	updatedExecutionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	updatedExecutionState.LastUpdateVersionedTransition = &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: s.namespaceEntry.FailoverVersion(s.mutableState.executionInfo.WorkflowId),
		TransitionCount:          currentTransitionCount + 1,
	}

	err = mutableState.ApplyMutation(&persistencespb.WorkflowMutableStateMutation{
		ExecutionInfo:  updatedExecutionInfo,
		ExecutionState: updatedExecutionState,
	})
	s.NoError(err)

	mutation, _, err := mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyPassive)
	s.NoError(err)
	s.Len(mutation.Tasks[tasks.CategoryTimer], 1)
	s.Equal(enumsspb.TASK_TYPE_DELETE_HISTORY_EVENT, mutation.Tasks[tasks.CategoryTimer][0].GetType())
	actualCloseTime, err := mutableState.GetWorkflowCloseTime(context.Background())
	s.NoError(err)
	s.True(actualCloseTime.Equal(closeTime))

	// Already closed before, should not generate retention task again.
	mutation, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyPassive)
	s.NoError(err)
	s.Empty(mutation.Tasks[tasks.CategoryTimer])
}

func (s *mutableStateSuite) TestExecutionInfoClone() {
	newInstance := reflect.New(reflect.TypeFor[persistencespb.WorkflowExecutionInfo]()).Interface()
	clone, ok := newInstance.(*persistencespb.WorkflowExecutionInfo)
	if !ok {
		s.T().Fatal("type assertion to *persistencespb.WorkflowExecutionInfo failed")
	}
	clone.NamespaceId = "namespace-id"
	clone.WorkflowId = "workflow-id"
	err := common.MergeProtoExcludingFields(s.mutableState.executionInfo, clone, func(v any) []any {
		info, ok := v.(*persistencespb.WorkflowExecutionInfo)
		if !ok || info == nil {
			return nil
		}
		return []any{
			&info.NamespaceId,
		}
	})
	s.Nil(err)
}

var localStorageUsageForStateReplication = &persistencespb.StorageUsage{MutableStateByteSeconds: 111, HistoryByteSeconds: 222}

func (s *mutableStateSuite) addChangesForStateReplication(state *persistencespb.WorkflowMutableState) {
	// These fields will be updated during ApplySnapshot
	proto.Merge(state.ExecutionInfo, &persistencespb.WorkflowExecutionInfo{
		LastUpdateTime: timestamp.TimeNowPtrUtc(),
		ExecutionStats: &persistencespb.ExecutionStats{StorageUsage: common.CloneProto(localStorageUsageForStateReplication)},
	})
	proto.Merge(state.ExecutionState, &persistencespb.WorkflowExecutionState{
		State: enumsspb.WORKFLOW_EXECUTION_STATE_CREATED,
	})
	state.ExecutionInfo.PersistenceMetadata = localPersistenceMetadata

	state.ActivityInfos[90].TimerTaskStatus = TimerTaskStatusCreated
	state.TimerInfos["25"].ExpiryTime = timestamp.TimeNowPtrUtcAddDuration(time.Hour)
	state.ChildExecutionInfos[80].StartedEventId = 84
	state.RequestCancelInfos[70].CancelRequestId = uuid.NewString()
	state.SignalInfos[75].RequestId = uuid.NewString()

	// These infos will be deleted during ApplySnapshot
	state.ActivityInfos[89] = &persistencespb.ActivityInfo{}
	state.TimerInfos["to-be-deleted"] = &persistencespb.TimerInfo{}
	state.ChildExecutionInfos[79] = &persistencespb.ChildExecutionInfo{}
	state.RequestCancelInfos[69] = &persistencespb.RequestCancelInfo{}
	state.SignalInfos[74] = &persistencespb.SignalInfo{}
	state.SignalRequestedIds = []string{"to-be-deleted"}
}

func compareMapOfProto[K comparable, V proto.Message](s *mutableStateSuite, expected, actual map[K]V) {
	s.Equal(len(expected), len(actual))
	for k, v := range expected {
		s.True(proto.Equal(v, actual[k]))
	}
}

func (s *mutableStateSuite) verifyChildExecutionInfos(expectedMap, actualMap, originMap map[int64]*persistencespb.ChildExecutionInfo) {
	s.Equal(len(expectedMap), len(actualMap))
	for k, expected := range expectedMap {
		actual, ok := actualMap[k]
		s.True(ok)
		origin := originMap[k]

		s.Equal(expected.Version, actual.Version, "Version mismatch")
		s.Equal(expected.InitiatedEventBatchId, actual.InitiatedEventBatchId, "InitiatedEventBatchId mismatch")
		s.Equal(expected.StartedEventId, actual.StartedEventId, "StartedEventId mismatch")
		s.Equal(expected.StartedWorkflowId, actual.StartedWorkflowId, "StartedWorkflowId mismatch")
		s.Equal(expected.StartedRunId, actual.StartedRunId, "StartedRunId mismatch")
		s.Equal(expected.CreateRequestId, actual.CreateRequestId, "CreateRequestId mismatch")
		s.Equal(expected.Namespace, actual.Namespace, "Namespace mismatch")
		s.Equal(expected.WorkflowTypeName, actual.WorkflowTypeName, "WorkflowTypeName mismatch")
		s.Equal(expected.ParentClosePolicy, actual.ParentClosePolicy, "ParentClosePolicy mismatch")
		s.Equal(expected.InitiatedEventId, actual.InitiatedEventId, "InitiatedEventId mismatch")
		s.Equal(expected.NamespaceId, actual.NamespaceId, "NamespaceId mismatch")
		s.True(proto.Equal(expected.LastUpdateVersionedTransition, actual.LastUpdateVersionedTransition), "LastUpdateVersionedTransition mismatch")

		// special handled fields
		if origin != nil {
			s.Equal(origin.Clock, actual.Clock, "Clock mismatch")
		}
	}
}

func (s *mutableStateSuite) verifyActivityInfos(expectedMap, actualMap, originMap map[int64]*persistencespb.ActivityInfo) {
	s.Equal(len(expectedMap), len(actualMap))
	for k, expected := range expectedMap {
		actual, ok := actualMap[k]
		s.True(ok)

		s.Equal(expected.Version, actual.Version, "Version mismatch")
		s.Equal(expected.ScheduledEventBatchId, actual.ScheduledEventBatchId, "ScheduledEventBatchId mismatch")
		s.True(proto.Equal(expected.ScheduledTime, actual.ScheduledTime), "ScheduledTime mismatch")
		s.Equal(expected.StartedEventId, actual.StartedEventId, "StartedEventId mismatch")
		s.True(proto.Equal(expected.StartedTime, actual.StartedTime), "StartedTime mismatch")
		s.Equal(expected.ActivityId, actual.ActivityId, "ActivityId mismatch")
		s.Equal(expected.RequestId, actual.RequestId, "RequestId mismatch")
		s.True(proto.Equal(expected.ScheduleToStartTimeout, actual.ScheduleToStartTimeout), "ScheduleToStartTimeout mismatch")
		s.True(proto.Equal(expected.ScheduleToCloseTimeout, actual.ScheduleToCloseTimeout), "ScheduleToCloseTimeout mismatch")
		s.True(proto.Equal(expected.StartToCloseTimeout, actual.StartToCloseTimeout), "StartToCloseTimeout mismatch")
		s.True(proto.Equal(expected.HeartbeatTimeout, actual.HeartbeatTimeout), "HeartbeatTimeout mismatch")
		s.Equal(expected.CancelRequested, actual.CancelRequested, "CancelRequested mismatch")
		s.Equal(expected.CancelRequestId, actual.CancelRequestId, "CancelRequestId mismatch")
		s.Equal(expected.Attempt, actual.Attempt, "Attempt mismatch")
		s.Equal(expected.TaskQueue, actual.TaskQueue, "TaskQueue mismatch")
		s.Equal(expected.StartedIdentity, actual.StartedIdentity, "StartedIdentity mismatch")
		s.Equal(expected.HasRetryPolicy, actual.HasRetryPolicy, "HasRetryPolicy mismatch")
		s.True(proto.Equal(expected.RetryInitialInterval, actual.RetryInitialInterval), "RetryInitialInterval mismatch")
		s.True(proto.Equal(expected.RetryMaximumInterval, actual.RetryMaximumInterval), "RetryMaximumInterval mismatch")
		s.Equal(expected.RetryMaximumAttempts, actual.RetryMaximumAttempts, "RetryMaximumAttempts mismatch")
		s.True(proto.Equal(expected.RetryExpirationTime, actual.RetryExpirationTime), "RetryExpirationTime mismatch")
		s.Equal(expected.RetryBackoffCoefficient, actual.RetryBackoffCoefficient, "RetryBackoffCoefficient mismatch")
		s.Equal(expected.RetryNonRetryableErrorTypes, actual.RetryNonRetryableErrorTypes, "RetryNonRetryableErrorTypes mismatch")
		s.True(proto.Equal(expected.RetryLastFailure, actual.RetryLastFailure), "RetryLastFailure mismatch")
		s.Equal(expected.RetryLastWorkerIdentity, actual.RetryLastWorkerIdentity, "RetryLastWorkerIdentity mismatch")
		s.Equal(expected.ScheduledEventId, actual.ScheduledEventId, "ScheduledEventId mismatch")
		s.True(proto.Equal(expected.LastHeartbeatDetails, actual.LastHeartbeatDetails), "LastHeartbeatDetails mismatch")
		s.True(proto.Equal(expected.LastHeartbeatUpdateTime, actual.LastHeartbeatUpdateTime), "LastHeartbeatUpdateTime mismatch")
		s.Equal(expected.UseCompatibleVersion, actual.UseCompatibleVersion, "UseCompatibleVersion mismatch")
		s.True(proto.Equal(expected.ActivityType, actual.ActivityType), "ActivityType mismatch")
		s.True(proto.Equal(expected.LastWorkerVersionStamp, actual.LastWorkerVersionStamp), "LastWorkerVersionStamp mismatch")
		s.True(proto.Equal(expected.LastStartedDeployment, actual.LastStartedDeployment), "LastStartedDeployment mismatch")
		s.True(proto.Equal(expected.LastUpdateVersionedTransition, actual.LastUpdateVersionedTransition), "LastUpdateVersionedTransition mismatch")

		// special handled fields
		// TimerTaskStatus is not replicated state: it records which timer tasks this
		// cluster created locally. Applying an update may carry over or drop those local
		// bits (see getActivityTimerTaskStatus), but must never introduce a bit that was
		// not already set locally, which would claim a task exists when none does.
		originStatus := int32(TimerTaskStatusNone)
		if origin, ok := originMap[k]; ok {
			originStatus = origin.TimerTaskStatus
		}
		s.Zero(actual.TimerTaskStatus&^originStatus, "TimerTaskStatus gained a bit that was not set locally")
	}
}

func (s *mutableStateSuite) verifyExecutionInfo(current, target, origin *persistencespb.WorkflowExecutionInfo) {
	// These fields should not change.
	s.Equal(origin.WorkflowTaskVersion, current.WorkflowTaskVersion, "WorkflowTaskVersion mismatch")
	s.Equal(origin.WorkflowTaskScheduledEventId, current.WorkflowTaskScheduledEventId, "WorkflowTaskScheduledEventId mismatch")
	s.Equal(origin.WorkflowTaskStartedEventId, current.WorkflowTaskStartedEventId, "WorkflowTaskStartedEventId mismatch")
	s.Equal(origin.WorkflowTaskRequestId, current.WorkflowTaskRequestId, "WorkflowTaskRequestId mismatch")
	s.Equal(origin.WorkflowTaskTimeout, current.WorkflowTaskTimeout, "WorkflowTaskTimeout mismatch")
	s.Equal(origin.WorkflowTaskAttempt, current.WorkflowTaskAttempt, "WorkflowTaskAttempt mismatch")
	s.Equal(origin.WorkflowTaskStartedTime, current.WorkflowTaskStartedTime, "WorkflowTaskStartedTime mismatch")
	s.Equal(origin.WorkflowTaskScheduledTime, current.WorkflowTaskScheduledTime, "WorkflowTaskScheduledTime mismatch")
	s.Equal(origin.WorkflowTaskOriginalScheduledTime, current.WorkflowTaskOriginalScheduledTime, "WorkflowTaskOriginalScheduledTime mismatch")
	s.Equal(origin.WorkflowTaskType, current.WorkflowTaskType, "WorkflowTaskType mismatch")
	s.Equal(origin.WorkflowTaskSuggestContinueAsNew, current.WorkflowTaskSuggestContinueAsNew, "WorkflowTaskSuggestContinueAsNew mismatch")
	s.Equal(origin.WorkflowTaskSuggestContinueAsNewReasons, current.WorkflowTaskSuggestContinueAsNewReasons, "WorkflowTaskSuggestContinueAsNewReasons mismatch")
	s.Equal(origin.WorkflowTaskHistorySizeBytes, current.WorkflowTaskHistorySizeBytes, "WorkflowTaskHistorySizeBytes mismatch")
	s.Equal(origin.WorkflowTaskBuildId, current.WorkflowTaskBuildId, "WorkflowTaskBuildId mismatch")
	s.Equal(origin.WorkflowTaskBuildIdRedirectCounter, current.WorkflowTaskBuildIdRedirectCounter, "WorkflowTaskBuildIdRedirectCounter mismatch")
	s.True(proto.Equal(origin.VersioningInfo, current.VersioningInfo), "VersioningInfo mismatch")
	s.True(proto.Equal(origin.VersionHistories, current.VersionHistories), "VersionHistories mismatch")
	s.True(proto.Equal(origin.ExecutionStats, current.ExecutionStats), "ExecutionStats mismatch")
	s.Equal(origin.LastFirstEventTxnId, current.LastFirstEventTxnId, "LastFirstEventTxnId mismatch")
	s.True(proto.Equal(origin.ParentClock, current.ParentClock), "ParentClock mismatch")
	s.Equal(origin.CloseTransferTaskId, current.CloseTransferTaskId, "CloseTransferTaskId mismatch")
	s.Equal(origin.CloseVisibilityTaskId, current.CloseVisibilityTaskId, "CloseVisibilityTaskId mismatch")
	s.Equal(origin.RelocatableAttributesRemoved, current.RelocatableAttributesRemoved, "RelocatableAttributesRemoved mismatch")
	s.Equal(origin.WorkflowExecutionTimerTaskStatus, current.WorkflowExecutionTimerTaskStatus, "WorkflowExecutionTimerTaskStatus mismatch")
	s.Equal(origin.SubStateMachinesByType, current.SubStateMachinesByType, "SubStateMachinesByType mismatch")
	s.Equal(origin.StateMachineTimers, current.StateMachineTimers, "StateMachineTimers mismatch")
	s.Equal(origin.TaskGenerationShardClockTimestamp, current.TaskGenerationShardClockTimestamp, "TaskGenerationShardClockTimestamp mismatch")
	s.Equal(origin.UpdateInfos, current.UpdateInfos, "UpdateInfos mismatch")

	// These fields should be updated.
	s.Equal(target.NamespaceId, current.NamespaceId, "NamespaceId mismatch")
	s.Equal(target.WorkflowId, current.WorkflowId, "WorkflowId mismatch")
	s.Equal(target.ParentNamespaceId, current.ParentNamespaceId, "ParentNamespaceId mismatch")
	s.Equal(target.ParentWorkflowId, current.ParentWorkflowId, "ParentWorkflowId mismatch")
	s.Equal(target.ParentRunId, current.ParentRunId, "ParentRunId mismatch")
	s.Equal(target.ParentInitiatedId, current.ParentInitiatedId, "ParentInitiatedId mismatch")
	s.Equal(target.CompletionEventBatchId, current.CompletionEventBatchId, "CompletionEventBatchId mismatch")
	s.Equal(target.TaskQueue, current.TaskQueue, "TaskQueue mismatch")
	s.Equal(target.WorkflowTypeName, current.WorkflowTypeName, "WorkflowTypeName mismatch")
	s.True(proto.Equal(target.WorkflowExecutionTimeout, current.WorkflowExecutionTimeout), "WorkflowExecutionTimeout mismatch")
	s.True(proto.Equal(target.WorkflowRunTimeout, current.WorkflowRunTimeout), "WorkflowRunTimeout mismatch")
	s.True(proto.Equal(target.DefaultWorkflowTaskTimeout, current.DefaultWorkflowTaskTimeout), "DefaultWorkflowTaskTimeout mismatch")
	s.Equal(target.LastRunningClock, current.LastRunningClock, "LastRunningClock mismatch")
	s.Equal(target.LastFirstEventId, current.LastFirstEventId, "LastFirstEventId mismatch")
	s.Equal(target.LastCompletedWorkflowTaskStartedEventId, current.LastCompletedWorkflowTaskStartedEventId, "LastCompletedWorkflowTaskStartedEventId mismatch")
	s.True(proto.Equal(target.StartTime, current.StartTime), "StartTime mismatch")
	s.True(proto.Equal(target.LastUpdateTime, current.LastUpdateTime), "LastUpdateTime mismatch")
	s.Equal(target.CancelRequested, current.CancelRequested, "CancelRequested mismatch")
	s.Equal(target.CancelRequestId, current.CancelRequestId, "CancelRequestId mismatch")
	s.True(proto.Equal(target.GetSessionState(), current.GetSessionState()), "SessionState mismatch")
	s.Equal(target.StickyTaskQueue, current.StickyTaskQueue, "StickyTaskQueue mismatch")
	s.True(proto.Equal(target.StickyScheduleToStartTimeout, current.StickyScheduleToStartTimeout), "StickyScheduleToStartTimeout mismatch")
	s.Equal(target.Attempt, current.Attempt, "Attempt mismatch")
	s.Equal(target.WorkflowTaskStamp, current.WorkflowTaskStamp, "WorkflowTaskStamp mismatch")
	s.True(proto.Equal(target.RetryInitialInterval, current.RetryInitialInterval), "RetryInitialInterval mismatch")
	s.True(proto.Equal(target.RetryMaximumInterval, current.RetryMaximumInterval), "RetryMaximumInterval mismatch")
	s.Equal(target.RetryMaximumAttempts, current.RetryMaximumAttempts, "RetryMaximumAttempts mismatch")
	s.Equal(target.RetryBackoffCoefficient, current.RetryBackoffCoefficient, "RetryBackoffCoefficient mismatch")
	s.True(proto.Equal(target.WorkflowExecutionExpirationTime, current.WorkflowExecutionExpirationTime), "WorkflowExecutionExpirationTime mismatch")
	s.Equal(target.RetryNonRetryableErrorTypes, current.RetryNonRetryableErrorTypes, "RetryNonRetryableErrorTypes mismatch")
	s.Equal(target.HasRetryPolicy, current.HasRetryPolicy, "HasRetryPolicy mismatch")
	s.Equal(target.CronSchedule, current.CronSchedule, "CronSchedule mismatch")
	s.Equal(target.SignalCount, current.SignalCount, "SignalCount mismatch")
	s.Equal(target.ActivityCount, current.ActivityCount, "ActivityCount mismatch")
	s.Equal(target.ChildExecutionCount, current.ChildExecutionCount, "ChildExecutionCount mismatch")
	s.Equal(target.UserTimerCount, current.UserTimerCount, "UserTimerCount mismatch")
	s.Equal(target.RequestCancelExternalCount, current.RequestCancelExternalCount, "RequestCancelExternalCount mismatch")
	s.Equal(target.SignalExternalCount, current.SignalExternalCount, "SignalExternalCount mismatch")
	s.Equal(target.UpdateCount, current.UpdateCount, "UpdateCount mismatch")
	s.True(proto.Equal(target.AutoResetPoints, current.AutoResetPoints), "AutoResetPoints mismatch")
	s.Equal(target.SearchAttributes, current.SearchAttributes, "SearchAttributes mismatch")
	s.Equal(target.Memo, current.Memo, "Memo mismatch")
	s.Equal(target.FirstExecutionRunId, current.FirstExecutionRunId, "FirstExecutionRunId mismatch")
	s.True(proto.Equal(target.WorkflowRunExpirationTime, current.WorkflowRunExpirationTime), "WorkflowRunExpirationTime mismatch")
	s.Equal(target.StateTransitionCount, current.StateTransitionCount, "StateTransitionCount mismatch")
	s.True(proto.Equal(target.ExecutionTime, current.ExecutionTime), "ExecutionTime mismatch")
	s.Equal(target.NewExecutionRunId, current.NewExecutionRunId, "NewExecutionRunId mismatch")
	s.Equal(target.ParentInitiatedVersion, current.ParentInitiatedVersion, "ParentInitiatedVersion mismatch")
	s.True(proto.Equal(target.CloseTime, current.CloseTime), "CloseTime mismatch")
	s.True(proto.Equal(target.BaseExecutionInfo, current.BaseExecutionInfo), "BaseExecutionInfo mismatch")
	s.True(proto.Equal(target.MostRecentWorkerVersionStamp, current.MostRecentWorkerVersionStamp), "MostRecentWorkerVersionStamp mismatch")
	s.Equal(target.AssignedBuildId, current.AssignedBuildId, "AssignedBuildId mismatch")
	s.Equal(target.InheritedBuildId, current.InheritedBuildId, "InheritedBuildId mismatch")
	s.Equal(target.BuildIdRedirectCounter, current.BuildIdRedirectCounter, "BuildIdRedirectCounter mismatch")
	s.Equal(target.SubStateMachinesByType, current.SubStateMachinesByType, "SubStateMachinesByType mismatch")
	s.Equal(target.RootWorkflowId, current.RootWorkflowId, "RootWorkflowId mismatch")
	s.Equal(target.RootRunId, current.RootRunId, "RootRunId mismatch")
	s.Equal(target.StateMachineTimers, current.StateMachineTimers, "StateMachineTimers mismatch")
	s.True(proto.Equal(target.WorkflowTaskLastUpdateVersionedTransition, current.WorkflowTaskLastUpdateVersionedTransition), "WorkflowTaskLastUpdateVersionedTransition mismatch")
	s.True(proto.Equal(target.VisibilityLastUpdateVersionedTransition, current.VisibilityLastUpdateVersionedTransition), "VisibilityLastUpdateVersionedTransition mismatch")
	s.True(proto.Equal(target.SignalRequestIdsLastUpdateVersionedTransition, current.SignalRequestIdsLastUpdateVersionedTransition), "SignalRequestIdsLastUpdateVersionedTransition mismatch")
	s.Equal(target.SubStateMachineTombstoneBatches, current.SubStateMachineTombstoneBatches, "SubStateMachineTombstoneBatches mismatch")
	// Storage usage is per cluster: the local value set by addChangesForStateReplication is kept,
	// not overwritten by the source's.
	s.True(proto.Equal(localStorageUsageForStateReplication, current.GetExecutionStats().GetStorageUsage()), "StorageUsage mismatch")
}

func (s *mutableStateSuite) verifyMutableState(current, target, origin *MutableStateImpl) {
	s.verifyExecutionInfo(current.executionInfo, target.executionInfo, origin.executionInfo)
	s.True(proto.Equal(target.executionState, current.executionState), "executionState mismatch")

	s.Equal(target.pendingActivityTimerHeartbeats, current.pendingActivityTimerHeartbeats, "pendingActivityTimerHeartbeats mismatch")
	s.verifyActivityInfos(target.pendingActivityInfoIDs, current.pendingActivityInfoIDs, origin.pendingActivityInfoIDs)
	s.Equal(target.pendingActivityIDToEventID, current.pendingActivityIDToEventID, "pendingActivityIDToEventID mismatch")
	compareMapOfProto(s, current.pendingActivityInfoIDs, current.updateActivityInfos)
	s.Equal(map[int64]struct{}{89: {}}, current.deleteActivityInfos, "deleteActivityInfos mismatch")

	compareMapOfProto(s, target.pendingTimerInfoIDs, current.pendingTimerInfoIDs)
	s.Equal(target.pendingTimerEventIDToID, current.pendingTimerEventIDToID, "pendingTimerEventIDToID mismatch")
	compareMapOfProto(s, target.pendingTimerInfoIDs, current.updateTimerInfos)
	s.Equal(map[string]struct{}{"to-be-deleted": {}}, current.deleteTimerInfos, "deleteTimerInfos mismatch")

	s.verifyChildExecutionInfos(target.pendingChildExecutionInfoIDs, current.pendingChildExecutionInfoIDs, origin.pendingChildExecutionInfoIDs)
	s.verifyChildExecutionInfos(target.pendingChildExecutionInfoIDs, current.updateChildExecutionInfos, origin.pendingChildExecutionInfoIDs)
	s.Equal(map[int64]struct{}{79: {}}, current.deleteChildExecutionInfos, "deleteChildExecutionInfos mismatch")

	compareMapOfProto(s, target.pendingRequestCancelInfoIDs, current.pendingRequestCancelInfoIDs)
	compareMapOfProto(s, target.pendingRequestCancelInfoIDs, current.updateRequestCancelInfos)
	s.Equal(map[int64]struct{}{69: {}}, current.deleteRequestCancelInfos, "deleteRequestCancelInfos mismatch")

	compareMapOfProto(s, target.pendingSignalInfoIDs, current.pendingSignalInfoIDs)
	compareMapOfProto(s, target.pendingSignalInfoIDs, current.updateSignalInfos)
	s.Equal(map[int64]struct{}{74: {}}, current.deleteSignalInfos, "deleteSignalInfos mismatch")

	s.Equal(target.pendingSignalRequestedIDs, current.pendingSignalRequestedIDs, "pendingSignalRequestedIDs mismatch")
	s.Equal(target.pendingSignalRequestedIDs, current.updateSignalRequestedIDs, "updateSignalRequestedIDs mismatch")
	s.Equal(map[string]struct{}{"to-be-deleted": {}}, current.deleteSignalRequestedIDs, "deleteSignalRequestedIDs mismatch")

	s.Equal(target.currentVersion, current.currentVersion, "currentVersion mismatch")
	s.Equal(target.totalTombstones, current.totalTombstones, "totalTombstones mismatch")
	s.Equal(target.dbRecordVersion, current.dbRecordVersion, "dbRecordVersion mismatch")
	s.True(proto.Equal(target.checksum, current.checksum), "checksum mismatch")
}

func (s *mutableStateSuite) buildSnapshot(state *MutableStateImpl) *persistencespb.WorkflowMutableState {
	snapshot := &persistencespb.WorkflowMutableState{
		ActivityInfos: map[int64]*persistencespb.ActivityInfo{
			90: {
				Version:                       1234,
				ScheduledTime:                 state.pendingActivityInfoIDs[90].ScheduledTime,
				StartedTime:                   state.pendingActivityInfoIDs[90].StartedTime,
				ActivityId:                    "activityID_5",
				ScheduleToStartTimeout:        timestamp.DurationPtr(time.Second * 100),
				ScheduleToCloseTimeout:        timestamp.DurationPtr(time.Second * 200),
				StartToCloseTimeout:           timestamp.DurationPtr(time.Second * 300),
				HeartbeatTimeout:              timestamp.DurationPtr(time.Second * 50),
				ScheduledEventId:              90,
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
			91: {
				ActivityId:                    "activity_id_91",
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
		},
		TimerInfos: map[string]*persistencespb.TimerInfo{
			"25": {
				Version:                       1234,
				StartedEventId:                85,
				ExpiryTime:                    state.pendingTimerInfoIDs["25"].ExpiryTime,
				TimerId:                       "25",
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
			"26": {
				TimerId:                       "26",
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
		},
		ChildExecutionInfos: map[int64]*persistencespb.ChildExecutionInfo{
			80: {
				Version:                       1234,
				InitiatedEventBatchId:         20,
				CreateRequestId:               state.pendingChildExecutionInfoIDs[80].CreateRequestId,
				Namespace:                     "mock namespace name",
				WorkflowTypeName:              "code.uber.internal/test/foobar",
				InitiatedEventId:              80,
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
			81: {
				InitiatedEventBatchId:         81,
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
		},
		RequestCancelInfos: map[int64]*persistencespb.RequestCancelInfo{
			70: {
				Version:                       1234,
				InitiatedEventBatchId:         20,
				CancelRequestId:               state.pendingRequestCancelInfoIDs[70].CancelRequestId,
				InitiatedEventId:              70,
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
			71: {
				InitiatedEventBatchId:         71,
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
		},
		SignalInfos: map[int64]*persistencespb.SignalInfo{
			75: {
				Version:                       1234,
				InitiatedEventBatchId:         17,
				RequestId:                     state.pendingSignalInfoIDs[75].RequestId,
				InitiatedEventId:              75,
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
			76: {
				InitiatedEventBatchId:         76,
				LastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			},
		},
		ChasmNodes:         state.chasmTree.Snapshot(nil).Nodes,
		SignalRequestedIds: []string{"signal_request_id_1", "signal_requested_id_2"},
		ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
			NamespaceId:                             "deadbeef-0123-4567-890a-bcdef0123456",
			WorkflowId:                              "wId",
			TaskQueue:                               "testTaskQueue",
			WorkflowTypeName:                        "wType",
			WorkflowRunTimeout:                      timestamp.DurationPtr(time.Second * 200),
			DefaultWorkflowTaskTimeout:              timestamp.DurationPtr(time.Second * 100),
			LastCompletedWorkflowTaskStartedEventId: 99,
			LastUpdateTime:                          state.executionInfo.LastUpdateTime,
			WorkflowTaskVersion:                     1234,
			WorkflowTaskScheduledEventId:            101,
			WorkflowTaskStartedEventId:              102,
			WorkflowTaskTimeout:                     timestamp.DurationPtr(time.Second * 100),
			WorkflowTaskAttempt:                     1,
			WorkflowTaskType:                        enumsspb.WORKFLOW_TASK_TYPE_NORMAL,
			VersionHistories: &historyspb.VersionHistories{
				Histories: []*historyspb.VersionHistory{
					{
						BranchToken: []byte("token#1"),
						Items: []*historyspb.VersionHistoryItem{
							{EventId: 102, Version: 1234},
						},
					},
				},
			},
			FirstExecutionRunId: state.executionInfo.FirstExecutionRunId,
			ExecutionTime:       state.executionInfo.ExecutionTime,
			TransitionHistory: []*persistencespb.VersionedTransition{
				{NamespaceFailoverVersion: 1234, TransitionCount: 1024},
				{TransitionCount: 1025},
			},
			SignalRequestIdsLastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
			WorkflowTaskLastUpdateVersionedTransition:     state.executionInfo.WorkflowTaskLastUpdateVersionedTransition,
			TimeSkippingInfo: state.executionInfo.TimeSkippingInfo,
			UpdateInfos:      state.executionInfo.UpdateInfos,
			UpdateCount:      state.executionInfo.UpdateCount,
		},
		ExecutionState: &persistencespb.WorkflowExecutionState{
			RunId:               state.executionState.RunId,
			State:               enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			Status:              enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			StartTime:           state.executionState.StartTime,
			FirstExecutionRunId: state.executionState.FirstExecutionRunId,
		},
		NextEventId: 103,
	}
	return snapshot
}

func (s *mutableStateSuite) TestApplySnapshot() {
	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	testCases := []struct {
		name                        string
		updateWorkflowTask          bool
		speculativeTask             bool
		expectedWorkflowTaskUpdated bool
	}{
		{
			name:                        "update workflow task",
			updateWorkflowTask:          true,
			speculativeTask:             false,
			expectedWorkflowTaskUpdated: true,
		},
		{
			name:                        "not update workflow task",
			updateWorkflowTask:          false,
			speculativeTask:             false,
			expectedWorkflowTaskUpdated: false,
		},
		{
			name:                        "update speculative workflow task",
			updateWorkflowTask:          true,
			speculativeTask:             true,
			expectedWorkflowTaskUpdated: true,
		},
		{
			name:                        "not update speculative workflow task",
			updateWorkflowTask:          false,
			speculativeTask:             true,
			expectedWorkflowTaskUpdated: false,
		},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			state := s.buildWorkflowMutableState()
			s.addChangesForStateReplication(state)

			chasmNodesSnapshot := chasm.NodesSnapshot{
				Nodes: state.ChasmNodes,
			}

			originMS, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, state, 123)
			s.NoError(err)

			currentMS, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, state, 123)
			s.NoError(err)
			currentMockChasmTree := historyi.NewMockChasmTree(s.controller)
			currentMockChasmTree.EXPECT().ApplySnapshot(chasmNodesSnapshot).Return(nil).Times(1)
			currentMockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID).AnyTimes()
			currentMS.chasmTree = currentMockChasmTree

			state = s.buildWorkflowMutableState()
			state.ExecutionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
				AccumulatedSkippedDuration: durationpb.New(2 * time.Hour),
			}
			state.ExecutionInfo.UpdateCount = 1
			state.ExecutionInfo.UpdateInfos = map[string]*persistencespb.UpdateInfo{
				"replicated-update": {
					Value: &persistencespb.UpdateInfo_Acceptance{
						Acceptance: &persistencespb.UpdateAcceptanceInfo{EventId: 100},
					},
				},
			}
			state.ActivityInfos[91] = &persistencespb.ActivityInfo{
				ActivityId: "activity_id_91",
			}
			state.TimerInfos["26"] = &persistencespb.TimerInfo{
				TimerId: "26",
			}
			state.ChildExecutionInfos[81] = &persistencespb.ChildExecutionInfo{
				InitiatedEventBatchId: 81,
			}
			state.RequestCancelInfos[71] = &persistencespb.RequestCancelInfo{
				InitiatedEventBatchId: 71,
			}
			state.SignalInfos[76] = &persistencespb.SignalInfo{
				InitiatedEventBatchId: 76,
			}
			state.SignalRequestedIds = append(state.SignalRequestedIds, "signal_requested_id_2")

			targetMS, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, state, 123)
			s.NoError(err)
			targetMockChasmTree := historyi.NewMockChasmTree(s.controller)
			targetMockChasmTree.EXPECT().Snapshot(nil).Return(chasmNodesSnapshot).Times(1)
			targetMS.chasmTree = targetMockChasmTree

			targetMS.GetExecutionInfo().TransitionHistory = UpdatedTransitionHistory(targetMS.GetExecutionInfo().TransitionHistory, targetMS.GetCurrentVersion())

			// set updateXXX so LastUpdateVersionedTransition will be updated
			targetMS.updateActivityInfos = targetMS.pendingActivityInfoIDs
			for key := range targetMS.updateActivityInfos {
				targetMS.activityInfosUserDataUpdated[key] = struct{}{}
			}
			targetMS.updateTimerInfos = targetMS.pendingTimerInfoIDs
			for key := range targetMS.updateTimerInfos {
				targetMS.timerInfosUserDataUpdated[key] = struct{}{}
			}
			targetMS.updateChildExecutionInfos = targetMS.pendingChildExecutionInfoIDs
			targetMS.updateRequestCancelInfos = targetMS.pendingRequestCancelInfoIDs
			targetMS.updateSignalInfos = targetMS.pendingSignalInfoIDs
			targetMS.updateSignalRequestedIDs = targetMS.pendingSignalRequestedIDs

			if tc.updateWorkflowTask {
				// test mutation with workflow task update
				workflowTask := &historyi.WorkflowTaskInfo{
					ScheduledEventID: 1234,
				}
				targetMS.workflowTaskManager.UpdateWorkflowTask(workflowTask)
			}

			if tc.speculativeTask {
				targetMS.executionInfo.WorkflowTaskType = enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE
			}

			targetMS.closeTransactionTrackLastUpdateVersionedTransition(historyi.TransactionPolicyActive)

			snapshot := s.buildSnapshot(targetMS)
			s.Nil(snapshot.ExecutionInfo.SubStateMachinesByType)
			// Applying an activity update consults the cluster of the local activity info.
			s.mockShard.Resource.ClusterMetadata.EXPECT().
				IsVersionFromSameCluster(gomock.Any(), gomock.Any()).Return(true).AnyTimes()

			err = currentMS.ApplySnapshot(snapshot)
			s.NoError(err)
			s.NotNil(currentMS.GetExecutionInfo().SubStateMachinesByType)
			_, isTimeSkippingTimeSource := currentMS.timeSource.(*clock.TimeSkippingTimeSourceWrapper)
			s.True(isTimeSkippingTimeSource)

			s.verifyMutableState(currentMS, targetMS, originMS)
			s.Equal(localPersistenceMetadata, currentMS.GetExecutionInfo().PersistenceMetadata)
			s.Equal(tc.expectedWorkflowTaskUpdated, currentMS.workflowTaskUpdated)
		})
	}
}

func (s *mutableStateSuite) buildMutation(
	state *MutableStateImpl,
	tombstones []*persistencespb.StateMachineTombstoneBatch,
) *persistencespb.WorkflowMutableStateMutation {
	executionInfoClone := common.CloneProto(state.executionInfo)
	executionInfoClone.SubStateMachineTombstoneBatches = nil
	executionInfoClone.UpdateInfos = nil
	mutation := &persistencespb.WorkflowMutableStateMutation{
		UpdatedActivityInfos:            state.pendingActivityInfoIDs,
		UpdatedTimerInfos:               state.pendingTimerInfoIDs,
		UpdatedChildExecutionInfos:      state.pendingChildExecutionInfoIDs,
		UpdatedRequestCancelInfos:       state.pendingRequestCancelInfoIDs,
		UpdatedSignalInfos:              state.pendingSignalInfoIDs,
		UpdatedUpdateInfos:              state.executionInfo.UpdateInfos,
		UpdatedChasmNodes:               state.chasmTree.Snapshot(nil).Nodes,
		SignalRequestedIds:              state.GetPendingSignalRequestedIds(),
		SubStateMachineTombstoneBatches: tombstones,
		ExecutionInfo:                   executionInfoClone,
		ExecutionState:                  state.executionState,
	}
	return mutation
}

func (s *mutableStateSuite) TestApplyMutation() {
	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	testCases := []struct {
		name                        string
		updateWorkflowTask          bool
		speculativeTask             bool
		expectedWorkflowTaskUpdated bool
	}{
		{
			name:                        "update workflow task",
			updateWorkflowTask:          true,
			speculativeTask:             false,
			expectedWorkflowTaskUpdated: true,
		},
		{
			name:                        "not update workflow task",
			updateWorkflowTask:          false,
			speculativeTask:             false,
			expectedWorkflowTaskUpdated: false,
		},
		{
			name:                        "update speculative workflow task",
			updateWorkflowTask:          true,
			speculativeTask:             true,
			expectedWorkflowTaskUpdated: true,
		},
		{
			name:                        "not update speculative workflow task",
			updateWorkflowTask:          false,
			speculativeTask:             true,
			expectedWorkflowTaskUpdated: false,
		},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			state := s.buildWorkflowMutableState()
			s.addChangesForStateReplication(state)

			originMS, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, state, 123)
			s.NoError(err)
			tombstones := []*persistencespb.StateMachineTombstoneBatch{
				{
					VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
					StateMachineTombstones: []*persistencespb.StateMachineTombstone{
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_ActivityScheduledEventId{
								ActivityScheduledEventId: 10,
							},
						},
					},
				},
			}
			originMS.GetExecutionInfo().SubStateMachineTombstoneBatches = tombstones

			currentMS, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, state, 123)
			s.NoError(err)
			currentMockChasmTree := historyi.NewMockChasmTree(s.controller)
			currentMockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID).AnyTimes()
			currentMS.chasmTree = currentMockChasmTree

			currentMS.GetExecutionInfo().SubStateMachineTombstoneBatches = tombstones

			state = s.buildWorkflowMutableState()
			state.ExecutionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
				AccumulatedSkippedDuration: durationpb.New(2 * time.Hour),
			}
			state.ExecutionInfo.UpdateCount = 1
			state.ExecutionInfo.UpdateInfos = map[string]*persistencespb.UpdateInfo{
				"replicated-update": {
					Value: &persistencespb.UpdateInfo_Acceptance{
						Acceptance: &persistencespb.UpdateAcceptanceInfo{EventId: 100},
					},
				},
			}

			targetMS, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.LocalNamespaceEntry, state, 123)
			s.NoError(err)

			targetMockChasmTree := historyi.NewMockChasmTree(s.controller)
			updateChasmNodes := map[string]*persistencespb.ChasmNode{
				"node-path": {
					Metadata: &persistencespb.ChasmNodeMetadata{
						InitialVersionedTransition:    &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
						LastUpdateVersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
						Attributes:                    &persistencespb.ChasmNodeMetadata_DataAttributes{},
					},
					Data: &commonpb.DataBlob{Data: []byte("test-data")},
				},
				"node-path/collection-node": {
					Metadata: &persistencespb.ChasmNodeMetadata{
						InitialVersionedTransition:    &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
						LastUpdateVersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
						Attributes:                    &persistencespb.ChasmNodeMetadata_CollectionAttributes{},
					},
				},
			}
			targetMockChasmTree.EXPECT().Snapshot(nil).Return(chasm.NodesSnapshot{
				Nodes: updateChasmNodes,
			})
			targetMS.chasmTree = targetMockChasmTree

			transitionHistory := targetMS.executionInfo.TransitionHistory
			failoverVersion := transitionhistory.LastVersionedTransition(transitionHistory).NamespaceFailoverVersion
			targetMS.executionInfo.TransitionHistory = UpdatedTransitionHistory(transitionHistory, failoverVersion)

			// set updateXXX so LastUpdateVersionedTransition will be updated
			targetMS.updateActivityInfos = targetMS.pendingActivityInfoIDs
			for key := range targetMS.updateActivityInfos {
				targetMS.activityInfosUserDataUpdated[key] = struct{}{}
			}
			targetMS.updateTimerInfos = targetMS.pendingTimerInfoIDs
			for key := range targetMS.updateTimerInfos {
				targetMS.timerInfosUserDataUpdated[key] = struct{}{}
			}
			targetMS.updateChildExecutionInfos = targetMS.pendingChildExecutionInfoIDs
			targetMS.updateRequestCancelInfos = targetMS.pendingRequestCancelInfoIDs
			targetMS.updateSignalInfos = targetMS.pendingSignalInfoIDs
			targetMS.updateSignalRequestedIDs = targetMS.pendingSignalRequestedIDs

			if tc.updateWorkflowTask {
				// test mutation with workflow task update
				workflowTask := &historyi.WorkflowTaskInfo{
					ScheduledEventID: 1234,
				}
				targetMS.workflowTaskManager.UpdateWorkflowTask(workflowTask)
			}

			if tc.speculativeTask {
				targetMS.executionInfo.WorkflowTaskType = enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE
			}

			targetMS.closeTransactionTrackLastUpdateVersionedTransition(historyi.TransactionPolicyActive)

			tombstonesToAdd := []*persistencespb.StateMachineTombstoneBatch{
				{
					VersionedTransition: targetMS.CurrentVersionedTransition(),
					StateMachineTombstones: []*persistencespb.StateMachineTombstone{
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_ActivityScheduledEventId{
								ActivityScheduledEventId: 89,
							},
						},
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_ActivityScheduledEventId{
								ActivityScheduledEventId: 9999, // not exist
							},
						},
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_TimerId{
								TimerId: "to-be-deleted",
							},
						},
						{

							StateMachineKey: &persistencespb.StateMachineTombstone_TimerId{
								TimerId: "not-exist",
							},
						},
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_ChildExecutionInitiatedEventId{
								ChildExecutionInitiatedEventId: 79,
							},
						},
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_ChildExecutionInitiatedEventId{
								ChildExecutionInitiatedEventId: 9998, // not exist
							},
						},
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_RequestCancelInitiatedEventId{
								RequestCancelInitiatedEventId: 69,
							},
						},
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_RequestCancelInitiatedEventId{
								RequestCancelInitiatedEventId: 9997, // not exist
							},
						},
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_SignalExternalInitiatedEventId{
								SignalExternalInitiatedEventId: 74,
							},
						},
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_SignalExternalInitiatedEventId{
								SignalExternalInitiatedEventId: 9996, // not exist
							},
						},
						{
							StateMachineKey: &persistencespb.StateMachineTombstone_ChasmNodePath{
								ChasmNodePath: "deleted-node-path",
							},
						},
					},
				},
			}
			targetMS.GetExecutionInfo().SubStateMachineTombstoneBatches = append(tombstones, tombstonesToAdd...)
			targetMS.totalTombstones = len(tombstones[0].StateMachineTombstones) + len(tombstonesToAdd[0].StateMachineTombstones)
			mutation := s.buildMutation(targetMS, tombstonesToAdd)

			currentMockChasmTree.EXPECT().ApplyMutation(chasm.NodesMutation{
				DeletedNodes: map[string]struct{}{"deleted-node-path": {}},
			}).Return(nil).Times(1)
			currentMockChasmTree.EXPECT().ApplyMutation(chasm.NodesMutation{
				UpdatedNodes: updateChasmNodes,
			}).Return(nil).Times(1)

			// Applying an activity update consults the cluster of the local activity info.
			s.mockShard.Resource.ClusterMetadata.EXPECT().
				IsVersionFromSameCluster(gomock.Any(), gomock.Any()).Return(true).AnyTimes()

			err = currentMS.ApplyMutation(mutation)
			s.NoError(err)
			_, isTimeSkippingTimeSource := currentMS.timeSource.(*clock.TimeSkippingTimeSourceWrapper)
			s.True(isTimeSkippingTimeSource)
			s.verifyMutableState(currentMS, targetMS, originMS)
			s.Equal(localPersistenceMetadata, currentMS.GetExecutionInfo().PersistenceMetadata)
			s.Equal(tc.expectedWorkflowTaskUpdated, currentMS.workflowTaskUpdated)
		})
	}
}

func (s *mutableStateSuite) TestRefreshTask_DiffCluster() {
	version := int64(99)
	attempt := int32(1)
	incomingActivityInfo := &persistencespb.ActivityInfo{
		Version: version,
		Attempt: attempt,
	}
	localActivityInfo := &persistencespb.ActivityInfo{
		Version: int64(100),
		Attempt: incomingActivityInfo.Attempt,
	}

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(localActivityInfo.Version, version).Return(false)

	shouldReset := s.mutableState.ShouldResetActivityTimerTaskMask(
		localActivityInfo,
		incomingActivityInfo,
	)
	s.True(shouldReset)
}

func (s *mutableStateSuite) TestRefreshTask_SameCluster_DiffAttempt() {
	version := int64(99)
	attempt := int32(1)
	incomingActivityInfo := &persistencespb.ActivityInfo{
		Version: version,
		Attempt: attempt,
	}
	localActivityInfo := &persistencespb.ActivityInfo{
		Version: version,
		Attempt: attempt + 1,
	}

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	shouldReset := s.mutableState.ShouldResetActivityTimerTaskMask(
		localActivityInfo,
		incomingActivityInfo,
	)
	s.True(shouldReset)
}

func (s *mutableStateSuite) TestRefreshTask_SameCluster_SameAttempt() {
	version := int64(99)
	attempt := int32(1)
	incomingActivityInfo := &persistencespb.ActivityInfo{
		Version: version,
		Attempt: attempt,
	}
	localActivityInfo := &persistencespb.ActivityInfo{
		Version: version,
		Attempt: attempt,
	}

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	shouldReset := s.mutableState.ShouldResetActivityTimerTaskMask(
		localActivityInfo,
		incomingActivityInfo,
	)
	s.False(shouldReset)
}

// startedActivityInfoForMask builds a started activity that has all four timer bits
// set, so a test can assert precisely which ones survive an update.
func startedActivityInfoForMask(version int64, attempt, stamp int32) *persistencespb.ActivityInfo {
	scheduledTime := time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC)
	return &persistencespb.ActivityInfo{
		Version:                version,
		Attempt:                attempt,
		Stamp:                  stamp,
		ScheduledEventId:       int64(7),
		StartedEventId:         int64(8),
		ScheduledTime:          timestamppb.New(scheduledTime),
		FirstScheduledTime:     timestamppb.New(scheduledTime),
		StartedTime:            timestamppb.New(scheduledTime.Add(time.Second)),
		ScheduleToCloseTimeout: durationpb.New(time.Hour),
		StartToCloseTimeout:    durationpb.New(10 * time.Minute),
		HeartbeatTimeout:       durationpb.New(time.Minute),
		// Schedule-to-start no longer applies once the activity has started, so only the
		// other three timers can have a task outstanding.
		TimerTaskStatus: TimerTaskStatusCreatedScheduleToClose |
			TimerTaskStatusCreatedStartToClose |
			TimerTaskStatusCreatedHeartbeat,
	}
}

func (s *mutableStateSuite) TestNextActivityTimerTaskMask_DiffCluster_ResetsEverything() {
	current := startedActivityInfoForMask(int64(100), 1, 1)
	incoming := startedActivityInfoForMask(int64(99), 1, 1)

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(current.Version, incoming.Version).Return(false)

	// Tasks from the previous owning cluster are stale, so everything is recreated.
	s.Equal(int32(TimerTaskStatusNone), s.mutableState.getActivityTimerTaskStatus(current, incoming))
}

// retryActivityInfoForMask applies to `ai` the same field changes the active side makes
// on a retry (UpdateActivityInfoForRetries): next attempt, started state cleared, and
// the schedule time advanced by the retry backoff. FirstScheduledTime is untouched.
func retryActivityInfoForMask(ai *persistencespb.ActivityInfo, backoff time.Duration) *persistencespb.ActivityInfo {
	ai.Attempt++
	ai.StartedEventId = common.EmptyEventID
	ai.StartedTime = nil
	ai.ScheduledTime = timestamppb.New(ai.ScheduledTime.AsTime().Add(backoff))
	return ai
}

func (s *mutableStateSuite) TestNextActivityTimerTaskMask_Retry_KeepsOnlyScheduleToClose() {
	version := int64(99)
	current := startedActivityInfoForMask(version, 1, 1)
	incoming := retryActivityInfoForMask(startedActivityInfoForMask(version, 1, 1), 10*time.Second)

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	// Clearing the started state removes the start-to-close and heartbeat timers, so
	// their tasks are useless and the bits go. Schedule-to-close is anchored to the
	// untouched FirstScheduledTime, so its pending task is still correct and survives.
	// Note the attempt itself is never consulted: the deadlines carry the decision.
	s.Equal(
		int32(TimerTaskStatusCreatedScheduleToClose),
		s.mutableState.getActivityTimerTaskStatus(current, incoming),
	)
}

// Pre-FirstScheduledTime mutable state falls back to anchoring schedule-to-close on
// ScheduledTime, which a retry does move. The deadline comparison notices and clears the
// bit, where keying off the attempt alone would have preserved a task pointing at the
// old, earlier instant.
func (s *mutableStateSuite) TestNextActivityTimerTaskMask_Retry_LegacyAnchor_ClearsScheduleToClose() {
	version := int64(99)
	current := startedActivityInfoForMask(version, 1, 1)
	current.FirstScheduledTime = nil
	incoming := retryActivityInfoForMask(startedActivityInfoForMask(version, 1, 1), 10*time.Second)
	incoming.FirstScheduledTime = nil

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	s.Equal(int32(TimerTaskStatusNone), s.mutableState.getActivityTimerTaskStatus(current, incoming))
}

// Attempt moving on its own decides nothing; an unchanged deadline keeps its task.
func (s *mutableStateSuite) TestNextActivityTimerTaskMask_AttemptChangedWithoutDeadlineMove_KeepsMask() {
	version := int64(99)
	current := startedActivityInfoForMask(version, 1, 1)
	incoming := startedActivityInfoForMask(version, 2, 1)

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	s.Equal(current.TimerTaskStatus, s.mutableState.getActivityTimerTaskStatus(current, incoming))
}

func (s *mutableStateSuite) TestNextActivityTimerTaskMask_ClearsOnlyMovedDeadlines() {
	version := int64(99)
	current := startedActivityInfoForMask(version, 1, 1)
	// Activity options were updated, bumping the stamp; only the heartbeat timeout was
	// shortened, so only that deadline moves.
	incoming := startedActivityInfoForMask(version, 1, 2)
	incoming.HeartbeatTimeout = durationpb.New(30 * time.Second)

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	s.Equal(
		int32(TimerTaskStatusCreatedScheduleToClose|TimerTaskStatusCreatedStartToClose),
		s.mutableState.getActivityTimerTaskStatus(current, incoming),
	)
}

func (s *mutableStateSuite) TestNextActivityTimerTaskMask_HeartbeatProgressKeepsPendingWakeup() {
	version := int64(99)
	current := startedActivityInfoForMask(version, 1, 1)
	incoming := startedActivityInfoForMask(version, 1, 1)
	incoming.LastHeartbeatUpdateTime = timestamppb.New(
		incoming.StartedTime.AsTime().Add(30 * time.Second),
	)

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	// Recording heartbeat progress moves its timeout deadline, but the active path
	// deliberately relies on the already-pending earlier task as the next wake-up.
	s.Equal(current.TimerTaskStatus, s.mutableState.getActivityTimerTaskStatus(current, incoming))
}

func (s *mutableStateSuite) TestNextActivityTimerTaskMask_UnrelatedOptionChanged_KeepsMask() {
	version := int64(99)
	current := startedActivityInfoForMask(version, 1, 1)
	// Stamp moved because some unrelated option changed; no deadline is affected, so
	// every pending task is still correct.
	incoming := startedActivityInfoForMask(version, 1, 2)

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	s.Equal(current.TimerTaskStatus, s.mutableState.getActivityTimerTaskStatus(current, incoming))
}

func (s *mutableStateSuite) TestNextActivityTimerTaskMask_TimerDisappears() {
	version := int64(99)
	current := startedActivityInfoForMask(version, 1, 1)
	incoming := startedActivityInfoForMask(version, 1, 2)
	// Heartbeat timeout removed entirely: the timer no longer applies, so its bit goes.
	incoming.HeartbeatTimeout = nil

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	s.Equal(
		int32(TimerTaskStatusCreatedScheduleToClose|TimerTaskStatusCreatedStartToClose),
		s.mutableState.getActivityTimerTaskStatus(current, incoming),
	)
}

func (s *mutableStateSuite) TestNextActivityTimerTaskMask_Unchanged_KeepsMask() {
	version := int64(99)
	current := startedActivityInfoForMask(version, 1, 1)
	incoming := startedActivityInfoForMask(version, 1, 1)

	s.mockShard.Resource.ClusterMetadata.EXPECT().IsVersionFromSameCluster(version, version).Return(true)

	s.Equal(current.TimerTaskStatus, s.mutableState.getActivityTimerTaskStatus(current, incoming))
}

func (s *mutableStateSuite) TestNextActivityTimerTaskMask_NewActivity_NoMask() {
	s.Equal(
		int32(TimerTaskStatusNone),
		s.mutableState.getActivityTimerTaskStatus(nil, startedActivityInfoForMask(int64(99), 1, 1)),
	)
}

// TestApplyUpdatesToSubStateMachines_ActivityTimerTaskStatusCarriedOver covers the wiring
// between applyUpdatesToSubStateMachines and getActivityTimerTaskStatus, rather than the
// decision function on its own.
//
// The getActivityTimerTaskStatus tests above call it directly with a non-nil `current`, so
// they cannot catch a caller that fails to hand over the local activity info. If `current`
// arrives nil the function short-circuits to TimerTaskStatusNone and the entire deadline
// comparison silently degrades to "always reset every bit", which is invisible at the unit
// level but is the whole behavior in production.
func (s *mutableStateSuite) TestApplyUpdatesToSubStateMachines_ActivityTimerTaskStatusCarriedOver() {
	scheduledEventID := int64(90)
	failoverVersion := s.namespaceEntry.FailoverVersion(tests.WorkflowID)
	scheduledTime := time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC)

	// A started activity with a task outstanding for each timer that applies to it.
	expectedStatus := int32(TimerTaskStatusCreatedScheduleToClose |
		TimerTaskStatusCreatedStartToClose |
		TimerTaskStatusCreatedHeartbeat)
	local := &persistencespb.ActivityInfo{
		Version:                       failoverVersion,
		ScheduledEventId:              scheduledEventID,
		ActivityId:                    "activityID_timer_task_status",
		ScheduledTime:                 timestamppb.New(scheduledTime),
		FirstScheduledTime:            timestamppb.New(scheduledTime),
		StartedEventId:                int64(91),
		StartedTime:                   timestamppb.New(scheduledTime.Add(time.Second)),
		ScheduleToCloseTimeout:        durationpb.New(time.Hour),
		StartToCloseTimeout:           durationpb.New(10 * time.Minute),
		HeartbeatTimeout:              durationpb.New(time.Minute),
		TimerTaskStatus:               expectedStatus,
		LastUpdateVersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: failoverVersion, TransitionCount: 1},
	}

	dbState := s.buildWorkflowMutableState()
	dbState.ActivityInfos[scheduledEventID] = local
	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)

	// The replicated copy advances the versioned transition (otherwise the update is
	// skipped as already applied) but leaves every deadline input untouched.
	incoming := common.CloneProto(local)
	incoming.LastUpdateVersionedTransition = &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: failoverVersion,
		TransitionCount:          2,
	}
	incoming.TimerTaskStatus = TimerTaskStatusNone // replicated state carries the peer's bits

	s.mockShard.Resource.ClusterMetadata.EXPECT().
		IsVersionFromSameCluster(failoverVersion, failoverVersion).Return(true).AnyTimes()

	err = mutableState.applyUpdatesToSubStateMachines(
		map[int64]*persistencespb.ActivityInfo{scheduledEventID: incoming},
		nil, nil, nil, nil,
		false,
	)
	s.NoError(err)

	// No deadline moved, so every pending timer task is still valid and its bit must be
	// carried over from the local activity info.
	applied, ok := mutableState.pendingActivityInfoIDs[scheduledEventID]
	s.True(ok)
	s.Equal(expectedStatus, applied.TimerTaskStatus)
}

// TestApplyUpdatesToSubStateMachines_ChildExecutionClockCarriedOver covers the other
// sanitizeFn that depends on the local sub state machine, alongside the activity one.
//
// ChildExecutionInfo.Clock is a local shard vector clock, and sanitizeChildExecutionInfo
// strips it before replicating, so the incoming copy always arrives nil. The local value
// therefore has to be restored on apply, otherwise every replicated update to an existing
// child execution erases it.
func (s *mutableStateSuite) TestApplyUpdatesToSubStateMachines_ChildExecutionClockCarriedOver() {
	initiatedEventID := int64(80)
	localClock := &clockspb.VectorClock{ClusterId: 1, ShardId: 2, Clock: 3}

	dbState := s.buildWorkflowMutableState()
	local := dbState.ChildExecutionInfos[initiatedEventID]
	s.NotNil(local, "expected the fixture to have a pending child execution")
	local.Clock = localClock
	local.LastUpdateVersionedTransition = &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: local.Version,
		TransitionCount:          1,
	}

	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)

	// The replicated copy advances the versioned transition and, as the sender sanitized
	// it, carries no clock.
	incoming := common.CloneProto(local)
	incoming.Clock = nil
	incoming.LastUpdateVersionedTransition = &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: local.Version,
		TransitionCount:          2,
	}

	err = mutableState.applyUpdatesToSubStateMachines(
		nil,
		nil,
		map[int64]*persistencespb.ChildExecutionInfo{initiatedEventID: incoming},
		nil, nil,
		false,
	)
	s.NoError(err)

	applied, ok := mutableState.pendingChildExecutionInfoIDs[initiatedEventID]
	s.True(ok)
	s.True(proto.Equal(localClock, applied.Clock), "local child execution clock was not carried over")
}

func (s *mutableStateSuite) TestUpdateActivityTaskStatusWithTimerHeartbeat() {
	dbState := s.buildWorkflowMutableState()
	scheduleEventId := int64(781)
	dbState.ActivityInfos[scheduleEventId] = &persistencespb.ActivityInfo{
		Version:                5,
		ScheduledEventId:       int64(90),
		ScheduledTime:          timestamppb.New(time.Now().UTC()),
		StartedEventId:         common.EmptyEventID,
		StartedTime:            timestamppb.New(time.Now().UTC()),
		ActivityId:             "activityID_5",
		TimerTaskStatus:        0,
		ScheduleToStartTimeout: timestamp.DurationFromSeconds(100),
		ScheduleToCloseTimeout: timestamp.DurationFromSeconds(200),
		StartToCloseTimeout:    timestamp.DurationFromSeconds(300),
		HeartbeatTimeout:       timestamp.DurationFromSeconds(50),
	}
	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)
	originalTime := time.Now().UTC().Add(time.Second * 60)
	mutableState.pendingActivityTimerHeartbeats[scheduleEventId] = originalTime
	status := int32(1)
	err = mutableState.UpdateActivityTaskStatusWithTimerHeartbeat(scheduleEventId, status, nil)
	s.NoError(err)
	s.Equal(status, dbState.ActivityInfos[scheduleEventId].TimerTaskStatus)
	s.Equal(originalTime, mutableState.pendingActivityTimerHeartbeats[scheduleEventId])
}

func (s *mutableStateSuite) TestHasRequestID() {
	testCases := []struct {
		name          string
		requestID     string
		setupFunc     func(ms *MutableStateImpl) // Setup function to prepare the mutable state
		expectedFound bool
	}{
		{
			name:      "empty_request_id",
			requestID: "",
			setupFunc: func(ms *MutableStateImpl) {
				// No setup needed
			},
			expectedFound: false,
		},
		{
			name:      "request_id_not_found",
			requestID: "non-existent-request-id",
			setupFunc: func(ms *MutableStateImpl) {
				// No setup needed
			},
			expectedFound: false,
		},
		{
			name:      "request_id_found",
			requestID: "existing-request-id",
			setupFunc: func(ms *MutableStateImpl) {
				// Add request ID to execution state
				ms.AttachRequestID("existing-request-id", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 100)
			},
			expectedFound: true,
		},
		{
			name:      "multiple_request_ids_found_target",
			requestID: "target-request-id",
			setupFunc: func(ms *MutableStateImpl) {
				// Add multiple request IDs
				ms.AttachRequestID("request-id-1", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 101)
				ms.AttachRequestID("target-request-id", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 102)
				ms.AttachRequestID("request-id-3", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 103)
			},
			expectedFound: true,
		},
		{
			name:      "multiple_request_ids_not_found_target",
			requestID: "missing-request-id",
			setupFunc: func(ms *MutableStateImpl) {
				// Add multiple request IDs, but not the target one
				ms.AttachRequestID("request-id-1", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 104)
				ms.AttachRequestID("request-id-2", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 105)
				ms.AttachRequestID("request-id-3", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 106)
			},
			expectedFound: false,
		},
		{
			name:      "request_id_case_sensitive",
			requestID: "Case-Sensitive-ID",
			setupFunc: func(ms *MutableStateImpl) {
				// Add request ID with different case
				ms.AttachRequestID("case-sensitive-id", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 107)
			},
			expectedFound: false,
		},
		{
			name:      "request_id_exact_match",
			requestID: "exact-match-id",
			setupFunc: func(ms *MutableStateImpl) {
				// Add exact match
				ms.AttachRequestID("exact-match-id", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 108)
			},
			expectedFound: true,
		},
		{
			name:      "request_id_with_special_characters",
			requestID: "request-id-with-$pecial-ch@racters_123",
			setupFunc: func(ms *MutableStateImpl) {
				ms.AttachRequestID("request-id-with-$pecial-ch@racters_123", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 109)
			},
			expectedFound: true,
		},
		{
			name:      "uuid_style_request_id",
			requestID: "12345678-1234-1234-1234-123456789abc",
			setupFunc: func(ms *MutableStateImpl) {
				ms.AttachRequestID("12345678-1234-1234-1234-123456789abc", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 110)
			},
			expectedFound: true,
		},
		{
			name:      "very_long_request_id",
			requestID: "very-long-request-id-" + strings.Repeat("x", 100),
			setupFunc: func(ms *MutableStateImpl) {
				ms.AttachRequestID("very-long-request-id-"+strings.Repeat("x", 100), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 111)
			},
			expectedFound: true,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.SetupSubTest()

			// Setup the mutable state
			tc.setupFunc(s.mutableState)

			// Test HasRequestID
			found := s.mutableState.HasRequestID(tc.requestID)
			s.Equal(tc.expectedFound, found, "HasRequestID result should match expected")

			// Verify the request ID existence directly in the execution state if expected to be found
			if tc.expectedFound && tc.requestID != "" {
				_, exists := s.mutableState.executionState.RequestIds[tc.requestID]
				s.True(exists, "Request ID should exist in execution state RequestIds map")
			}
		})
	}
}

func (s *mutableStateSuite) TestHasRequestID_StateConsistency() {
	// Test that HasRequestID is consistent with AttachRequestID
	requestID := "consistency-test-request-id"

	// Initially should not exist
	s.False(s.mutableState.HasRequestID(requestID))

	// After attaching, should exist
	s.mutableState.AttachRequestID(requestID, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 200)
	s.True(s.mutableState.HasRequestID(requestID))

	// Should still exist after multiple calls
	s.True(s.mutableState.HasRequestID(requestID))
	s.True(s.mutableState.HasRequestID(requestID))
}

func (s *mutableStateSuite) TestHasRequestID_EmptyExecutionState() {
	// Ensure execution state has no request IDs initially
	if s.mutableState.executionState.RequestIds == nil {
		s.mutableState.executionState.RequestIds = make(map[string]*persistencespb.RequestIDInfo)
	}

	// Clear any existing request IDs
	for k := range s.mutableState.executionState.RequestIds {
		delete(s.mutableState.executionState.RequestIds, k)
	}

	// Test various request IDs on empty state
	testRequestIDs := []string{
		"",
		"test-id",
		"another-id",
	}

	for _, requestID := range testRequestIDs {
		s.False(s.mutableState.HasRequestID(requestID), "Should return false for request ID: %s", requestID)
	}
}

func (s *mutableStateSuite) TestAttachChasmRequestID() {
	ts := clock.NewEventTimeSource()
	baseTime := time.Now().UTC().Truncate(time.Second)
	ts.Update(baseTime)
	s.mutableState.timeSource = ts

	// A pre-existing create request ID must never be treated as CHASM-attached.
	s.mutableState.AttachRequestID("create-req", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 1)
	s.Equal("create-req", s.mutableState.executionState.CreateRequestId)

	sizeBefore := s.mutableState.approximateSize
	s.mutableState.AttachChasmRequestID("chasm-req")

	info, ok := s.mutableState.executionState.RequestIds["chasm-req"]
	s.True(ok)
	s.NotNil(info.GetAttachTime(), "CHASM-attached entry must carry an attach time (the sweepable marker)")
	s.Equal(baseTime, info.GetAttachTime().AsTime())
	s.Equal(enumspb.EVENT_TYPE_UNSPECIFIED, info.GetEventType())
	s.Zero(info.GetEventId())

	// CreateRequestId is left untouched.
	s.Equal("create-req", s.mutableState.executionState.CreateRequestId)

	// Forces persistence and gates the lazy sweep on this transaction.
	s.True(s.mutableState.executionStateUpdated)
	s.True(s.mutableState.chasmRequestIDsAdded)
	s.Greater(s.mutableState.approximateSize, sizeBefore)

	// An empty request ID is a no-op.
	s.mutableState.AttachChasmRequestID("")
	_, ok = s.mutableState.executionState.RequestIds[""]
	s.False(ok)
}

func (s *mutableStateSuite) TestCloseTransactionSweepChasmRequestIDs() {
	baseTime := time.Now().UTC().Truncate(time.Second)

	// seedPriorRequestIDs records n sweepable CHASM request IDs "prior-00".."prior-(n-1)" directly,
	// with strictly increasing attach times, as if attached in earlier (already-closed) transactions.
	seedPriorRequestIDs := func(n int) {
		if s.mutableState.executionState.RequestIds == nil {
			s.mutableState.executionState.RequestIds = make(map[string]*persistencespb.RequestIDInfo)
		}
		for i := range n {
			s.mutableState.executionState.RequestIds[fmt.Sprintf("prior-%02d", i)] = &persistencespb.RequestIDInfo{
				AttachTime: timestamppb.New(baseTime.Add(time.Duration(i) * time.Second)),
			}
		}
	}
	// seedPriorAt records a single sweepable CHASM request ID at attach time t, as if attached in an
	// earlier (already-closed) transaction.
	seedPriorAt := func(id string, t time.Time) {
		if s.mutableState.executionState.RequestIds == nil {
			s.mutableState.executionState.RequestIds = make(map[string]*persistencespb.RequestIDInfo)
		}
		s.mutableState.executionState.RequestIds[id] = &persistencespb.RequestIDInfo{
			AttachTime: timestamppb.New(t),
		}
	}
	// attachNow records a request ID via the real path at time t, marking it attached-this-transaction
	// (satisfying the sweep gate).
	attachNow := func(id string, t time.Time) {
		ts := clock.NewEventTimeSource()
		ts.Update(t)
		s.mutableState.timeSource = ts
		s.mutableState.AttachChasmRequestID(id)
	}
	countSweepable := func() int {
		n := 0
		for _, info := range s.mutableState.executionState.RequestIds {
			if info.GetAttachTime() != nil {
				n++
			}
		}
		return n
	}
	// setLimits sets both sweep knobs. Count-focused subtests pass a large maxAge (nothing is old
	// enough to be aged out); age-focused subtests pass a small one. Set explicitly in every subtest
	// because SetupSubTest resets only the mutable state, not mockConfig, so values leak otherwise.
	setLimits := func(count int, maxAge time.Duration) {
		s.mockConfig.MaximumRequestIDsPerExecution = func(string) int { return count }
		s.mockConfig.RequestIDMaxAge = func(string) time.Duration { return maxAge }
	}
	const nonTriggeringAge = 7 * 24 * time.Hour

	s.Run("active + attached: count cap evicts oldest, never create/event-backed", func() {
		s.SetupSubTest()
		setLimits(3, nonTriggeringAge)
		s.mutableState.AttachRequestID("create-req", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 1)
		s.mutableState.AttachRequestID("event-req", enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 5)
		seedPriorRequestIDs(4)
		attachNow("current-req", baseTime.Add(time.Hour)) // newest

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		// limit=3: the 3 newest sweepable entries are kept (current-req plus the two newest priors).
		s.False(s.mutableState.HasRequestID("prior-00"))
		s.False(s.mutableState.HasRequestID("prior-01"))
		s.True(s.mutableState.HasRequestID("prior-02"))
		s.True(s.mutableState.HasRequestID("prior-03"))
		s.True(s.mutableState.HasRequestID("current-req"))
		// Create and event-backed request IDs (nil attach time) are never swept.
		s.True(s.mutableState.HasRequestID("create-req"))
		s.True(s.mutableState.HasRequestID("event-req"))
		s.Equal(3, countSweepable())
	})

	s.Run("active + attached but at count cap: no sweep", func() {
		s.SetupSubTest()
		setLimits(3, nonTriggeringAge)
		seedPriorRequestIDs(2)                            // 2 priors
		attachNow("current-req", baseTime.Add(time.Hour)) // + 1 attached = 3 sweepable == limit

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		// The gate fires, but the total is at the cap and nothing is aged, so nothing is evicted.
		s.True(s.mutableState.HasRequestID("prior-00"))
		s.True(s.mutableState.HasRequestID("prior-01"))
		s.True(s.mutableState.HasRequestID("current-req"))
		s.Equal(3, countSweepable())
	})

	s.Run("age batch evicts entries below the count cap", func() {
		s.SetupSubTest()
		setLimits(100, 30*time.Minute) // count cap never binds
		seedPriorRequestIDs(4)         // attached near baseTime, so older than the cutoff
		attachNow("current-req", baseTime.Add(time.Hour))

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		// cutoff = now(baseTime+1h) - 30m: the priors are older and swept even though we're far under
		// the count cap; current-req is younger and kept.
		for i := range 4 {
			s.False(s.mutableState.HasRequestID(fmt.Sprintf("prior-%02d", i)))
		}
		s.True(s.mutableState.HasRequestID("current-req"))
		s.Equal(1, countSweepable())
	})

	s.Run("age batch exceeds count overflow: reclaims whole batch, drops below cap", func() {
		s.SetupSubTest()
		setLimits(3, 30*time.Minute)
		seedPriorRequestIDs(6) // all older than the cutoff
		attachNow("current-req", baseTime.Add(time.Hour))

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		// overLimit=7-3=4, aged=6; max(4,6)=6 evicts the whole aged batch, leaving 1 (below the cap).
		// This is the point of the age knob: headroom, not one-at-a-time eviction while pinned at the cap.
		for i := range 6 {
			s.False(s.mutableState.HasRequestID(fmt.Sprintf("prior-%02d", i)))
		}
		s.True(s.mutableState.HasRequestID("current-req"))
		s.Equal(1, countSweepable())
	})

	s.Run("count overflow exceeds age batch: count cap dominates", func() {
		s.SetupSubTest()
		setLimits(3, 30*time.Minute)
		seedPriorAt("aged-0", baseTime)                       // older than cutoff
		seedPriorAt("aged-1", baseTime.Add(time.Second))      // older than cutoff
		seedPriorAt("recent-0", baseTime.Add(40*time.Minute)) // younger than cutoff
		seedPriorAt("recent-1", baseTime.Add(41*time.Minute)) // younger than cutoff
		seedPriorAt("recent-2", baseTime.Add(42*time.Minute)) // younger than cutoff
		attachNow("current-req", baseTime.Add(time.Hour))

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		// overLimit=6-3=3, aged=2; max(3,2)=3 evicts the 3 oldest - both aged entries plus the oldest
		// still-fresh one - to hold the hard cap.
		s.False(s.mutableState.HasRequestID("aged-0"))
		s.False(s.mutableState.HasRequestID("aged-1"))
		s.False(s.mutableState.HasRequestID("recent-0"))
		s.True(s.mutableState.HasRequestID("recent-1"))
		s.True(s.mutableState.HasRequestID("recent-2"))
		s.True(s.mutableState.HasRequestID("current-req"))
		s.Equal(3, countSweepable())
	})

	s.Run("count cap disabled (limit<=0): age still sweeps", func() {
		s.SetupSubTest()
		setLimits(0, 30*time.Minute)
		seedPriorRequestIDs(4) // older than the cutoff
		attachNow("current-req", baseTime.Add(time.Hour))

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		for i := range 4 {
			s.False(s.mutableState.HasRequestID(fmt.Sprintf("prior-%02d", i)))
		}
		s.True(s.mutableState.HasRequestID("current-req"))
		s.Equal(1, countSweepable())
	})

	s.Run("age disabled (maxAge<=0): count cap only", func() {
		s.SetupSubTest()
		setLimits(100, 0)      // count cap never binds, age disabled
		seedPriorRequestIDs(4) // old, but age sweeping is off
		attachNow("current-req", baseTime.Add(time.Hour))

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		for i := range 4 {
			s.True(s.mutableState.HasRequestID(fmt.Sprintf("prior-%02d", i)))
		}
		s.True(s.mutableState.HasRequestID("current-req"))
		s.Equal(5, countSweepable())
	})

	s.Run("count cap and age both disabled: no sweep", func() {
		s.SetupSubTest()
		setLimits(0, 0)
		seedPriorRequestIDs(4)
		attachNow("current-req", baseTime.Add(time.Hour))

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		for i := range 4 {
			s.True(s.mutableState.HasRequestID(fmt.Sprintf("prior-%02d", i)))
		}
		s.True(s.mutableState.HasRequestID("current-req"))
	})

	s.Run("passive: no sweep", func() {
		s.SetupSubTest()
		setLimits(1, 30*time.Minute)
		seedPriorRequestIDs(4)
		attachNow("current-req", baseTime.Add(time.Hour))

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyPassive)

		for i := range 4 {
			s.True(s.mutableState.HasRequestID(fmt.Sprintf("prior-%02d", i)))
		}
		s.True(s.mutableState.HasRequestID("current-req"))
	})

	s.Run("active but nothing attached this transaction: no sweep", func() {
		s.SetupSubTest()
		setLimits(1, 30*time.Minute)
		seedPriorRequestIDs(4) // over both limits, but none attached this transaction

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		for i := range 4 {
			s.True(s.mutableState.HasRequestID(fmt.Sprintf("prior-%02d", i)))
		}
	})

	s.Run("deterministic tie-break on equal attach time", func() {
		s.SetupSubTest()
		setLimits(3, nonTriggeringAge)
		// All priors share one attach time; ties break lexicographically (largest survive).
		s.mutableState.executionState.RequestIds = make(map[string]*persistencespb.RequestIDInfo)
		for _, id := range []string{"c", "a", "e", "b", "d"} {
			s.mutableState.executionState.RequestIds[id] = &persistencespb.RequestIDInfo{
				AttachTime: timestamppb.New(baseTime),
			}
		}
		attachNow("current-req", baseTime.Add(time.Hour))

		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		// limit=3: current-req is strictly newest; among the equal-time priors the lexicographically
		// largest ("d", "e") survive and the rest are evicted.
		s.True(s.mutableState.HasRequestID("d"))
		s.True(s.mutableState.HasRequestID("e"))
		s.False(s.mutableState.HasRequestID("a"))
		s.False(s.mutableState.HasRequestID("b"))
		s.False(s.mutableState.HasRequestID("c"))
		s.True(s.mutableState.HasRequestID("current-req"))
	})

	s.Run("eviction shrinks approximateSize", func() {
		s.SetupSubTest()
		setLimits(1, nonTriggeringAge)
		seedPriorRequestIDs(4)
		attachNow("current-req", baseTime.Add(time.Hour))

		sizeBefore := s.mutableState.approximateSize
		s.mutableState.closeTransactionSweepChasmRequestIDs(historyi.TransactionPolicyActive)

		s.Less(s.mutableState.approximateSize, sizeBefore)
	})
}

func (s *mutableStateSuite) TestAddTasks_CHASMPureTask() {
	s.mockConfig.ChasmMaxInMemoryPureTasks = dynamicconfig.GetIntPropertyFn(5)
	totalTasks := 2 * s.mockConfig.ChasmMaxInMemoryPureTasks()

	visTimestamp := s.mockShard.GetTimeSource().Now()
	for range totalTasks {
		task := &tasks.ChasmTaskPure{
			VisibilityTimestamp: visTimestamp,
		}
		s.mutableState.AddTasks(task)
		s.LessOrEqual(len(s.mutableState.chasmPureTasks), s.mockConfig.ChasmMaxInMemoryPureTasks())

		visTimestamp = visTimestamp.Add(-time.Minute)
	}

	s.mockConfig.ChasmMaxInMemoryPureTasks = dynamicconfig.GetIntPropertyFn(2)
	s.mutableState.AddTasks(&tasks.ChasmTaskPure{
		VisibilityTimestamp: visTimestamp,
	})
	s.Len(s.mutableState.chasmPureTasks, 2)
}

func (s *mutableStateSuite) TestDeletePhysicalCHASMPureTasks() {
	now := s.mockShard.GetTimeSource().Now()

	testCases := []struct {
		name              string
		maxScheduledTime  time.Time
		expectedRemaining int
	}{
		{
			name:              "none",
			maxScheduledTime:  now,
			expectedRemaining: 3,
		},
		{
			name:              "paritial",
			maxScheduledTime:  now.Add(2 * time.Minute),
			expectedRemaining: 2,
		},
		{
			name:              "all",
			maxScheduledTime:  now.Add(5 * time.Minute),
			expectedRemaining: 0,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.mutableState.chasmPureTasks = []*tasks.ChasmTaskPure{
				{
					VisibilityTimestamp: now.Add(3 * time.Minute),
				},
				{
					VisibilityTimestamp: now.Add(2 * time.Minute),
				},
				{
					VisibilityTimestamp: now.Add(time.Minute),
				},
			}
			s.mutableState.BestEffortDeleteTasks = make(map[tasks.Category][]tasks.Key)

			s.mutableState.DeletePhysicalCHASMPureTasks(tc.maxScheduledTime)

			s.Len(s.mutableState.chasmPureTasks, tc.expectedRemaining)
			for _, task := range s.mutableState.chasmPureTasks {
				s.False(task.VisibilityTimestamp.Before(tc.maxScheduledTime))
			}

			s.Len(s.mutableState.BestEffortDeleteTasks[tasks.CategoryTimer], 3-tc.expectedRemaining)
		})
	}
}

func TestDeletePhysicalCHASMPureTasksTimeSkipping(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	for _, clockConfig := range []struct {
		name    string
		skipped time.Duration
		enabled bool
	}{
		{name: "NoOffset"},
		{name: "TimeSkippingEnabled", skipped: time.Hour, enabled: true},
		{name: "TimeSkippingDisabledWithOffset", skipped: time.Hour},
	} {
		t.Run(clockConfig.name, func(t *testing.T) {
			t.Parallel()

			for _, tc := range []struct {
				name              string
				maxScheduledTime  time.Time
				expectedRemaining int
			}{
				{name: "BeforeAll", maxScheduledTime: now.Add(clockConfig.skipped), expectedRemaining: 3},
				{name: "AtEarliest", maxScheduledTime: now.Add(clockConfig.skipped + time.Minute), expectedRemaining: 3},
				{name: "Partial", maxScheduledTime: now.Add(clockConfig.skipped + 2*time.Minute), expectedRemaining: 2},
				{name: "AfterAll", maxScheduledTime: now.Add(clockConfig.skipped + 4*time.Minute)},
				{name: "DeleteAll", maxScheduledTime: tasks.MaximumKey.FireTime},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					taskBaseTime := now
					if tc.maxScheduledTime.Equal(tasks.MaximumKey.FireTime) {
						// Keep tasks close to the sentinel to catch an incorrectly shifted delete-all threshold.
						taskBaseTime = tasks.MaximumKey.FireTime.Add(-10 * time.Minute)
					}
					timeSource := clock.NewEventTimeSource()
					timeSource.Update(taskBaseTime.Add(clockConfig.skipped))
					ms := &MutableStateImpl{
						timeSource: timeSource,
						executionInfo: &persistencespb.WorkflowExecutionInfo{
							TimeSkippingInfo: &persistencespb.TimeSkippingInfo{
								Config:                     &commonpb.TimeSkippingConfig{Enabled: clockConfig.enabled},
								AccumulatedSkippedDuration: durationpb.New(clockConfig.skipped),
							},
						},
						config: &configs.Config{
							ChasmMaxInMemoryPureTasks: dynamicconfig.GetIntPropertyFn(3),
						},
						InsertTasks:           make(map[tasks.Category][]tasks.Task),
						BestEffortDeleteTasks: make(map[tasks.Category][]tasks.Key),
					}
					var pureTasks []*tasks.ChasmTaskPure
					for i := 3; i > 0; i-- {
						task := &tasks.ChasmTaskPure{
							TaskID:              int64(i),
							VisibilityTimestamp: taskBaseTime.Add(clockConfig.skipped + time.Duration(i)*time.Minute),
						}
						ms.AddTasks(task)
						pureTasks = append(pureTasks, task)
					}

					ms.DeletePhysicalCHASMPureTasks(tc.maxScheduledTime)

					require.Equal(t, pureTasks[:tc.expectedRemaining], ms.chasmPureTasks)
					expectedDeletions := make(map[tasks.Category][]tasks.Key)
					for i := len(pureTasks) - 1; i >= tc.expectedRemaining; i-- {
						expectedDeletions[tasks.CategoryTimer] = append(expectedDeletions[tasks.CategoryTimer], pureTasks[i].GetKey())
					}
					require.Equal(t, expectedDeletions, ms.BestEffortDeleteTasks)
				})
			}
		})
	}
}

func (s *mutableStateSuite) TestCHASMNodeSize() {
	dbState := s.buildWorkflowMutableState()
	dbState = &persistencespb.WorkflowMutableState{
		ExecutionInfo:  dbState.ExecutionInfo,
		ExecutionState: dbState.ExecutionState,
		ChasmNodes:     dbState.ChasmNodes,
	}

	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)

	chasmNodesSize := 0
	for key, node := range dbState.ChasmNodes {
		chasmNodesSize += len(key) + node.Size()
	}
	expectedTotalSize := chasmNodesSize + dbState.ExecutionInfo.Size() + dbState.ExecutionState.Size()
	s.Equal(expectedTotalSize, mutableState.GetApproximatePersistedSize())

	// Switch to a mock CHASM tree
	mockChasmTree := historyi.NewMockChasmTree(s.controller)
	mutableState.chasmTree = mockChasmTree

	var nodeKeyToDelete string
	for nodeKeyToDelete = range dbState.ChasmNodes {
		break
	}

	var nodeKeyToUpdate string
	for nodeKeyToUpdate = range dbState.ChasmNodes {
		if nodeKeyToUpdate != nodeKeyToDelete {
			break
		}
	}
	var updateNode persistencespb.ChasmNode
	_ = fakedata.FakeStruct(&updateNode)

	newNodeKey := "new-node-path"
	var newNode persistencespb.ChasmNode
	_ = fakedata.FakeStruct(&newNode)

	mockChasmTree.EXPECT().IsDirty().Return(false).Times(1)
	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)

	mockChasmTree.EXPECT().IsStateDirty().Return(true).AnyTimes()
	mockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID + 101).AnyTimes()
	mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Any(), gomock.Any()).Return(chasm.NodesMutation{
		UpdatedNodes: map[string]*persistencespb.ChasmNode{
			nodeKeyToUpdate: &updateNode,
			newNodeKey:      &newNode,
		},
		DeletedNodes: map[string]struct{}{
			nodeKeyToDelete: {},
		},
	}, nil).Times(1)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	expectedTotalSize -= len(nodeKeyToDelete) + dbState.ChasmNodes[nodeKeyToDelete].Size()
	expectedTotalSize += updateNode.Size() - dbState.ChasmNodes[nodeKeyToUpdate].Size()
	expectedTotalSize += len(newNodeKey) + newNode.Size()
	s.Equal(expectedTotalSize, mutableState.GetApproximatePersistedSize())
}

func (s *mutableStateSuite) TestSetContextMetadata() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).Times(1)

	ctx := contextutil.WithMetadataContext(context.Background())
	workflowType := "test-workflow-type"
	taskQueue := "test-task-queue"

	execution := &commonpb.WorkflowExecution{
		WorkflowId: tests.WorkflowID,
		RunId:      tests.RunID,
	}

	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		execution,
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowId:   tests.WorkflowID,
				WorkflowType: &commonpb.WorkflowType{Name: workflowType},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: taskQueue},
			},
		},
	)
	s.NoError(err)

	s.mutableState.SetContextMetadata(ctx)

	// Verify metadata was set correctly
	wfType, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowType)
	s.True(ok)
	s.Equal(workflowType, wfType)

	tq, ok := contextutil.ContextMetadataGet(ctx, contextutil.MetadataKeyWorkflowTaskQueue)
	s.True(ok)
	s.Equal(taskQueue, tq)
}

func (s *mutableStateSuite) TestWorkflowStartPersistsNexusSerializationContext() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).Times(1)
	serializationContext := &nexuspb.PropagatedSerializationContext{
		Endpoint:  "endpoint",
		Service:   "service",
		Operation: "operation",
	}
	event, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:                        &commonpb.WorkflowType{Name: "workflow"},
				TaskQueue:                           &taskqueuepb.TaskQueue{Name: "task-queue"},
				PropagatedNexusSerializationContext: serializationContext,
			},
		},
	)
	s.Require().NoError(err)
	protorequire.ProtoEqual(s.T(), serializationContext, event.GetWorkflowExecutionStartedEventAttributes().GetPropagatedNexusSerializationContext())
	protorequire.ProtoEqual(s.T(), serializationContext, s.mutableState.GetExecutionInfo().GetPropagatedNexusSerializationContext())
}

func (s *mutableStateSuite) TestSetContextMetadata_ActivityResolution() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	ctx := contextutil.WithMetadataContext(context.Background())

	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: "test-workflow"},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: "test-queue"},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	di, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
		di.ScheduledEventID, di.RequestID, di.TaskQueue, "identity", nil, nil, nil, false, nil, 0,
		"",
		nil,
	)
	s.NoError(err)
	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		di, &workflowservice.RespondWorkflowTaskCompletedRequest{Identity: "identity"}, workflowTaskCompletionLimits,
	)
	s.NoError(err)

	workflowTaskCompletedEventID := int64(4)
	scheduledEvent, _, err := s.mutableState.AddActivityTaskScheduledEvent(
		workflowTaskCompletedEventID,
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:   "act-1",
			ActivityType: &commonpb.ActivityType{Name: "SendEmail"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "email-queue"},
		},
		false,
	)
	s.NoError(err)

	// Mark the activity ID and resolve
	contextutil.ContextMetadataMarkActivityID(ctx, "act-1")
	s.mutableState.SetContextMetadata(ctx)

	actType, ok := contextutil.ContextMetadataGet(ctx, contextutil.ActivityTypeKey(scheduledEvent.GetEventId()))
	s.True(ok)
	s.Equal("SendEmail", actType)

	actQueue, ok := contextutil.ContextMetadataGet(ctx, contextutil.ActivityTaskQueueKey(scheduledEvent.GetEventId()))
	s.True(ok)
	s.Equal("email-queue", actQueue)
}

func (s *mutableStateSuite) TestSetContextMetadata_ActivityNotFound() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	ctx := contextutil.WithMetadataContext(context.Background())

	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: "test-workflow"},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: "test-queue"},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	// Mark a non-existent activity ID
	contextutil.ContextMetadataMarkActivityID(ctx, "nonexistent")
	s.mutableState.SetContextMetadata(ctx)

	// Neither type nor task queue should be set for non-existent activity
	_, ok := contextutil.ContextMetadataGet(ctx, contextutil.ActivityTypeKey(999))
	s.False(ok)
	_, ok = contextutil.ContextMetadataGet(ctx, contextutil.ActivityTaskQueueKey(999))
	s.False(ok)
}

func (s *mutableStateSuite) TestAddActivityTaskStartedEventStoresWorkerControlTaskQueueAndClearsUnversionedDeployment() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	// Setup workflow execution
	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: "workflow-type"},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: "task-queue"},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	di, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
		di.ScheduledEventID,
		di.RequestID,
		di.TaskQueue,
		"identity",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		di,
		&workflowservice.RespondWorkflowTaskCompletedRequest{Identity: "identity"},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)

	// Schedule activity
	workflowTaskCompletedEventID := int64(4)
	_, activityInfo, err := s.mutableState.AddActivityTaskScheduledEvent(
		workflowTaskCompletedEventID,
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:   "test-activity-1",
			ActivityType: &commonpb.ActivityType{Name: "test-activity-type"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "test-task-queue"},
		},
		false,
	)
	s.NoError(err)
	s.Empty(activityInfo.WorkerControlTaskQueue, "WorkerControlTaskQueue should be empty before activity starts")
	activityInfo.LastWorkerDeploymentVersion = "previous-deployment:previous-build"
	activityInfo.LastDeploymentVersion = &deploymentpb.WorkerDeploymentVersion{
		DeploymentName: "previous-deployment",
		BuildId:        "previous-build",
	}

	// Start activity with workerControlTaskQueue
	expectedWorkerControlTaskQueue := "test-control-queue"
	_, err = s.mutableState.AddActivityTaskStartedEvent(
		activityInfo,
		activityInfo.ScheduledEventId,
		uuid.NewString(),
		"worker-identity",
		nil,
		nil,
		nil,
		expectedWorkerControlTaskQueue,
		nil,
	)
	s.NoError(err)

	// Verify workerControlTaskQueue is stored
	updatedActivityInfo, ok := s.mutableState.GetActivityInfo(activityInfo.ScheduledEventId)
	s.True(ok)
	s.Equal(expectedWorkerControlTaskQueue, updatedActivityInfo.WorkerControlTaskQueue)
	s.Empty(updatedActivityInfo.LastWorkerDeploymentVersion)
	s.Nil(updatedActivityInfo.LastDeploymentVersion)
}

func (s *mutableStateSuite) TestAddActivityTaskStartedEventApproximateSize() {
	for _, tc := range []struct {
		name        string
		retryPolicy *commonpb.RetryPolicy
	}{
		{
			// Transient start: routes through UpdateActivity.
			name:        "WithRetryPolicy",
			retryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 5},
		},
		{
			// Routes through ApplyActivityTaskStartedEvent instead; no UpdateActivity callback.
			name:        "WithoutRetryPolicy",
			retryPolicy: nil,
		},
	} {
		s.Run(tc.name, func() {
			s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

			_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
				&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
				&historyservice.StartWorkflowExecutionRequest{
					NamespaceId: tests.NamespaceID.String(),
					StartRequest: &workflowservice.StartWorkflowExecutionRequest{
						WorkflowType:        &commonpb.WorkflowType{Name: "workflow-type"},
						TaskQueue:           &taskqueuepb.TaskQueue{Name: "task-queue"},
						WorkflowRunTimeout:  durationpb.New(200 * time.Second),
						WorkflowTaskTimeout: durationpb.New(1 * time.Second),
					},
				},
			)
			s.NoError(err)

			di, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
			s.NoError(err)
			_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
				di.ScheduledEventID,
				di.RequestID,
				di.TaskQueue,
				"identity",
				nil,
				nil,
				nil,
				false,
				nil,
				0,
				"",
				nil,
			)
			s.NoError(err)
			completedEvent, err := s.mutableState.AddWorkflowTaskCompletedEvent(
				di,
				&workflowservice.RespondWorkflowTaskCompletedRequest{Identity: "identity"},
				workflowTaskCompletionLimits,
			)
			s.NoError(err)

			_, ai, err := s.mutableState.AddActivityTaskScheduledEvent(
				completedEvent.GetEventId(),
				&commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:   "test-activity-1",
					ActivityType: &commonpb.ActivityType{Name: "test-activity-type"},
					TaskQueue:    &taskqueuepb.TaskQueue{Name: "test-task-queue"},
					RetryPolicy:  tc.retryPolicy,
				},
				false,
			)
			s.NoError(err)
			s.Equal(tc.retryPolicy != nil, ai.HasRetryPolicy)

			sizeBeforeWithoutActivityInfo := s.mutableState.approximateSize - ai.Size()

			_, err = s.mutableState.AddActivityTaskStartedEvent(
				ai,
				ai.ScheduledEventId,
				uuid.NewString(),
				"worker-identity",
				nil,
				deployment1,
				nil,
				"worker-control-task-queue",
				&clockspb.VectorClock{},
			)
			s.NoError(err)

			s.Equal(
				sizeBeforeWithoutActivityInfo+ai.Size(),
				s.mutableState.approximateSize,
			)
		})
	}
}

func (s *mutableStateSuite) TestUpdateActivityProgressApproximateSize() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: "workflow-type"},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: "task-queue"},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	s.NoError(err)

	di, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, _, err = s.mutableState.AddWorkflowTaskStartedEvent(
		di.ScheduledEventID,
		di.RequestID,
		di.TaskQueue,
		"identity",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
		"",
		nil,
	)
	s.NoError(err)
	completedEvent, err := s.mutableState.AddWorkflowTaskCompletedEvent(
		di,
		&workflowservice.RespondWorkflowTaskCompletedRequest{Identity: "identity"},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)

	_, ai, err := s.mutableState.AddActivityTaskScheduledEvent(
		completedEvent.GetEventId(),
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:   "test-activity-1",
			ActivityType: &commonpb.ActivityType{Name: "test-activity-type"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "test-task-queue"},
			RetryPolicy:  &commonpb.RetryPolicy{MaximumAttempts: 5},
		},
		false,
	)
	s.NoError(err)
	s.Empty(ai.RetryLastWorkerIdentity)

	sizeBeforeWithoutActivityInfo := s.mutableState.approximateSize - ai.Size()

	s.mutableState.UpdateActivityProgress(ai, &workflowservice.RecordActivityTaskHeartbeatRequest{
		Identity: "worker-identity",
		Details:  payloads.EncodeString("heartbeat-details"),
	})

	s.Equal("worker-identity", ai.RetryLastWorkerIdentity)
	s.Equal(
		sizeBeforeWithoutActivityInfo+ai.Size(),
		s.mutableState.approximateSize,
	)
}

func (s *mutableStateSuite) principalSizeCounter(name string) int64 {
	var total int64
	for _, c := range s.testScope.Snapshot().Counters() {
		if c.Name() == "test."+name {
			total += c.Value()
		}
	}
	return total
}

func (s *mutableStateSuite) TestCloseTransaction_PrincipalStamped() {
	for _, tc := range []struct {
		name               string
		policy             historyi.TransactionPolicy
		propagationEnabled bool
	}{
		{"ActivePropagationEnabled", historyi.TransactionPolicyActive, true},
		{"ActivePropagationDisabled", historyi.TransactionPolicyActive, false},
		{"Passive", historyi.TransactionPolicyPassive, true},
	} {
		s.Run(tc.name, func() {
			s.mockConfig.EnablePrincipalPropagation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.propagationEnabled)
			namespaceEntry := tests.GlobalNamespaceEntry
			s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

			dbState := s.buildWorkflowMutableState()
			dbState.BufferedEvents = nil

			var err error
			s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, namespaceEntry, dbState, 123)
			s.NoError(err)
			err = s.mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
			s.NoError(err)

			// Complete the workflow task to generate events in workflowEventsSeq.
			workflowTaskInfo := s.mutableState.GetStartedWorkflowTask()
			_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
				workflowTaskInfo,
				&workflowservice.RespondWorkflowTaskCompletedRequest{},
				workflowTaskCompletionLimits,
			)
			s.NoError(err)

			writtenBefore := s.principalSizeCounter(metrics.HistoryPrincipalSize.Name())
			skippedBefore := s.principalSizeCounter(metrics.HistoryPrincipalSizeSkipped.Name())

			// Close the transaction with a principal in context.
			principal := &commonpb.Principal{Type: "user", Name: "alice"}
			ctx := headers.SetPrincipal(context.Background(), principal)
			_, eventsSeq, err := s.mutableState.CloseTransactionAsMutation(ctx, tc.policy)
			s.NoError(err)

			s.NotEmpty(eventsSeq)
			var eventCount int
			for _, we := range eventsSeq {
				for _, event := range we.Events {
					eventCount++
					if tc.policy == historyi.TransactionPolicyActive && tc.propagationEnabled {
						s.Equal("user", event.Principal.GetType(), "event %s should have principal type 'user'", event.EventType)
						s.Equal("alice", event.Principal.GetName(), "event %s should have principal name 'alice'", event.EventType)
					} else {
						s.Nil(event.Principal, "event %s should not have principal stamped", event.EventType)
					}
				}
			}

			expectedSize := int64(eventCount * proto.Size(&historypb.HistoryEvent{Principal: principal}))
			var expectedWritten, expectedSkipped int64
			if tc.policy == historyi.TransactionPolicyActive {
				if tc.propagationEnabled {
					expectedWritten = expectedSize
				} else {
					expectedSkipped = expectedSize
				}
			}
			s.Equal(expectedWritten, s.principalSizeCounter(metrics.HistoryPrincipalSize.Name())-writtenBefore)
			s.Equal(expectedSkipped, s.principalSizeCounter(metrics.HistoryPrincipalSizeSkipped.Name())-skippedBefore)
		})
	}
}

func (s *mutableStateSuite) TestCloseTransaction_PrincipalSkippedCountsBufferedEventsOnFlush() {
	s.mockConfig.EnablePrincipalPropagation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
	namespaceEntry := tests.GlobalNamespaceEntry
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	dbState := s.buildWorkflowMutableState()
	dbState.BufferedEvents = nil

	var err error
	s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, namespaceEntry, dbState, 123)
	s.NoError(err)
	err = s.mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
	s.NoError(err)

	principal := &commonpb.Principal{Type: "user", Name: "alice"}
	ctx := headers.SetPrincipal(context.Background(), principal)
	eventSize := int64(proto.Size(&historypb.HistoryEvent{Principal: principal}))

	// The signal is buffered while a workflow task is started; it is not counted yet.
	_, err = s.mutableState.AddWorkflowExecutionSignaledEvent(
		"signal-from-alice",
		&commonpb.Payloads{},
		"alice-identity",
		&commonpb.Header{},
		nil,
		"",
		nil,
	)
	s.NoError(err)
	skippedBefore := s.principalSizeCounter(metrics.HistoryPrincipalSizeSkipped.Name())
	mutation, _, err := s.mutableState.CloseTransactionAsMutation(ctx, historyi.TransactionPolicyActive)
	s.NoError(err)
	s.Len(mutation.NewBufferedEvents, 1)
	s.Nil(mutation.NewBufferedEvents[0].Principal)
	s.Equal(skippedBefore, s.principalSizeCounter(metrics.HistoryPrincipalSizeSkipped.Name()))

	// Completing the workflow task flushes the signal into history, where it is counted.
	workflowTaskInfo := s.mutableState.GetStartedWorkflowTask()
	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		workflowTaskInfo,
		&workflowservice.RespondWorkflowTaskCompletedRequest{},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)
	_, eventsSeq, err := s.mutableState.CloseTransactionAsMutation(ctx, historyi.TransactionPolicyActive)
	s.NoError(err)

	var eventCount int
	foundSignal := false
	for _, we := range eventsSeq {
		for _, event := range we.Events {
			eventCount++
			s.Nil(event.Principal)
			if event.EventType == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
				foundSignal = true
			}
		}
	}
	s.True(foundSignal)
	s.Equal(int64(eventCount)*eventSize, s.principalSizeCounter(metrics.HistoryPrincipalSizeSkipped.Name())-skippedBefore)
}

func (s *mutableStateSuite) TestCloseTransactionChasmPhaseErrors() {
	for _, phase := range []string{"Prepare", "Events", "Finish"} {
		s.Run(phase, func() {
			r := require.New(s.T())
			ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, s.buildWorkflowMutableState(), 123)
			r.NoError(err)
			tree := historyi.NewMockChasmTree(gomock.NewController(s.T()))
			ms.chasmTree = tree
			tree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID).AnyTimes()
			tree.EXPECT().IsStateDirty().Return(false).AnyTimes()
			expectedErr := errors.New("close transaction phase failed")
			switch phase {
			case "Prepare":
				tree.EXPECT().PrepareCloseTransaction(gomock.Any(), false).Return(expectedErr)
			case "Events":
				tree.EXPECT().PrepareCloseTransaction(gomock.Any(), false).DoAndReturn(func(context.Context, bool) error {
					ms.executionInfo.VersionHistories = &historyspb.VersionHistories{}
					return nil
				})
			case "Finish":
				tree.EXPECT().PrepareCloseTransaction(gomock.Any(), false).Return(nil)
				tree.EXPECT().FinishCloseTransaction(gomock.Any(), false).Return(chasm.NodesMutation{}, expectedErr)
			default:
				r.FailNow("unknown close transaction phase")
			}

			_, err = ms.closeTransaction(s.T().Context(), historyi.TransactionPolicyPassive)
			if phase == "Events" {
				r.Error(err)
			} else {
				r.ErrorIs(err, expectedErr)
			}
		})
	}
}

func (s *mutableStateSuite) TestCloseTransactionPersistsChasmSignalEventID() {
	s.mockConfig.EnableCHASMSignalBacklinks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	dbState := s.buildWorkflowMutableState()
	dbState.ExecutionInfo.WorkflowTaskScheduledEventId = common.EmptyEventID
	dbState.ExecutionInfo.WorkflowTaskStartedEventId = common.EmptyEventID
	requestID := testvars.New(s).RequestID()
	dbState.BufferedEvents[0].GetWorkflowExecutionSignaledEventAttributes().RequestId = requestID
	ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)
	s.NoError(ms.UpdateCurrentVersion(s.namespaceEntry.FailoverVersion(tests.WorkflowID), false))
	registry := chasm.NewRegistry(s.logger)
	s.NoError(registry.Register(&chasm.CoreLibrary{}))
	s.NoError(registry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry())))
	tree := chasm.NewEmptyTree(registry, ms, chasm.DefaultPathEncoder, s.logger, metrics.NoopMetricsHandler)
	ms.chasmTree = tree
	ctx := chasm.NewMutableContext(s.T().Context(), tree)
	wf := chasmworkflow.NewWorkflow(ctx, chasm.NewMSPointer(ms))
	s.NoError(tree.SetRootComponent(wf))
	s.NoError(wf.AddIncomingSignalEvent(ctx, requestID, common.BufferedEventID))

	mutation, workflowEvents, err := ms.CloseTransactionAsMutation(s.T().Context(), historyi.TransactionPolicyActive)
	s.NoError(err)
	var signalEventID int64
	for _, batch := range workflowEvents {
		for _, event := range batch.Events {
			if event.GetWorkflowExecutionSignaledEventAttributes().GetRequestId() == requestID {
				signalEventID = event.GetEventId()
			}
		}
	}
	s.Positive(signalEventID)
	reloaded, err := chasm.NewTreeFromDB(mutation.UpsertChasmNodes, registry, ms, chasm.DefaultPathEncoder, s.logger, metrics.NoopMetricsHandler)
	s.NoError(err)
	readCtx := chasm.NewContext(s.T().Context(), reloaded)
	component, err := reloaded.ComponentByPath(readCtx, nil)
	s.NoError(err)
	s.Equal(signalEventID, component.(*chasmworkflow.Workflow).IncomingSignals[requestID].Get(readCtx).EventId,
		"event-ID updates after preparation must be serialized before finishing")
}

func (s *mutableStateSuite) TestCloseTransaction_ChasmTreeReceivesPrincipal() {
	principal := &commonpb.Principal{Type: "user", Name: "alice"}
	for _, tc := range []struct {
		name             string
		policy           historyi.TransactionPolicy
		expectedIsActive bool
	}{
		{"Active", historyi.TransactionPolicyActive, true},
		{"Passive", historyi.TransactionPolicyPassive, false},
	} {
		s.Run(tc.name, func() {
			namespaceEntry := tests.GlobalNamespaceEntry
			dbState := s.buildWorkflowMutableState()
			mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, namespaceEntry, dbState, 123)
			s.NoError(err)
			err = mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
			s.NoError(err)

			mockChasmTree := historyi.NewMockChasmTree(s.controller)
			mutableState.pendingActivityInfoIDs = nil
			mutableState.chasmTree = mockChasmTree
			mockChasmTree.EXPECT().IsStateDirty().Return(false).AnyTimes()
			mockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID).AnyTimes()
			mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Cond(func(ctx context.Context) bool {
				return proto.Equal(principal, headers.GetPrincipal(ctx))
			}), tc.expectedIsActive).Return(chasm.NodesMutation{}, nil).Times(1)

			ctx := headers.SetPrincipal(context.Background(), principal)
			_, _, err = mutableState.CloseTransactionAsMutation(ctx, tc.policy)
			s.NoError(err)
		})
	}
}

// newMutableStateWithDirtyChasmTree returns a mutable state whose CHASM tree reports pending changes.
func (s *mutableStateSuite) newMutableStateWithDirtyChasmTree() (*MutableStateImpl, *historyi.MockChasmTree) {
	namespaceEntry := tests.GlobalNamespaceEntry
	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, namespaceEntry, s.buildWorkflowMutableState(), 123)
	s.NoError(err)
	s.NoError(mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false))

	mockChasmTree := historyi.NewMockChasmTree(s.controller)
	mockChasmTree.EXPECT().IsDirty().Return(true).AnyTimes()
	mutableState.chasmTree = mockChasmTree
	return mutableState, mockChasmTree
}

func (s *mutableStateSuite) TestIsDirty_SpeculativeChasmTransition() {
	for _, tc := range []struct {
		name        string
		speculative bool
		expected    bool
	}{
		{name: "speculative changes are ignored", speculative: true, expected: false},
		{name: "regular changes are dirty", speculative: false, expected: true},
	} {
		s.Run(tc.name, func() {
			mutableState, mockChasmTree := s.newMutableStateWithDirtyChasmTree()
			mockChasmTree.EXPECT().SpeculativeTransitionFailoverVersion().Return(int64(0), tc.speculative).AnyTimes()
			s.Require().Equal(tc.expected, mutableState.IsDirty())
		})
	}
}

func (s *mutableStateSuite) TestValidateChasmSpeculativeTransition() {
	mutableState, _ := s.newMutableStateWithDirtyChasmTree()
	s.NoError(mutableState.ValidateChasmSpeculativeTransition())
}

func (s *mutableStateSuite) TestValidateChasmSpeculativeTransition_RejectsNonChasmChanges() {
	mutableState, _ := s.newMutableStateWithDirtyChasmTree()
	mutableState.AddTasks(&tasks.ChasmTask{WorkflowKey: mutableState.GetWorkflowKey()})

	err := mutableState.ValidateChasmSpeculativeTransition()
	var internalErr *serviceerror.Internal
	s.ErrorAs(err, &internalErr)
}

func (s *mutableStateSuite) TestCloseTransaction_PrincipalPreserved() {
	s.mockConfig.EnablePrincipalPropagation = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	namespaceEntry := tests.GlobalNamespaceEntry
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	dbState := s.buildWorkflowMutableState()

	var err error
	s.mutableState, err = NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, namespaceEntry, dbState, 123)
	s.NoError(err)
	err = s.mutableState.UpdateCurrentVersion(namespaceEntry.FailoverVersion(tests.WorkflowID), false)
	s.NoError(err)

	s.mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	// Transaction 1: First signal arrives while a workflow task is started.
	// The signal gets buffered and stamped with alice's principal.
	_, err = s.mutableState.AddWorkflowExecutionSignaledEvent(
		"signal-from-alice",
		&commonpb.Payloads{},
		"alice-identity",
		&commonpb.Header{},
		nil,
		"",
		nil,
	)
	s.NoError(err)

	aliceCtx := headers.SetPrincipal(context.Background(), &commonpb.Principal{Type: "user", Name: "alice"})
	mutation, _, err := s.mutableState.CloseTransactionAsMutation(aliceCtx, historyi.TransactionPolicyActive)
	s.NoError(err)
	s.Len(mutation.NewBufferedEvents, 1)
	s.Equal("alice", mutation.NewBufferedEvents[0].Principal.GetName())

	// Transaction 2: Second signal arrives from a different caller.
	// It gets buffered and stamped with bob's principal. Alice's buffered
	// signal must not be overwritten.
	_, err = s.mutableState.AddWorkflowExecutionSignaledEvent(
		"signal-from-bob",
		&commonpb.Payloads{},
		"bob-identity",
		&commonpb.Header{},
		nil,
		"",
		nil,
	)
	s.NoError(err)

	bobCtx := headers.SetPrincipal(context.Background(), &commonpb.Principal{Type: "user", Name: "bob"})
	mutation, _, err = s.mutableState.CloseTransactionAsMutation(bobCtx, historyi.TransactionPolicyActive)
	s.NoError(err)
	s.Len(mutation.NewBufferedEvents, 1)
	s.Equal("bob", mutation.NewBufferedEvents[0].Principal.GetName())

	// Transaction 3: A worker completes the workflow task. Both buffered
	// signals are flushed into history. Each should retain its original
	// principal.
	workflowTaskInfo := s.mutableState.GetStartedWorkflowTask()
	_, err = s.mutableState.AddWorkflowTaskCompletedEvent(
		workflowTaskInfo,
		&workflowservice.RespondWorkflowTaskCompletedRequest{},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)

	workerCtx := headers.SetPrincipal(context.Background(), &commonpb.Principal{Type: "worker", Name: "worker-1"})
	_, eventsSeq, err := s.mutableState.CloseTransactionAsMutation(workerCtx, historyi.TransactionPolicyActive)
	s.NoError(err)

	s.NotEmpty(eventsSeq)
	principalBySignalName := map[string]string{}
	foundWorkerEvent := false
	for _, we := range eventsSeq {
		for _, event := range we.Events {
			if event.EventType == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
				signalName := event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName()
				principalBySignalName[signalName] = event.Principal.GetName()
			} else {
				foundWorkerEvent = true
				s.Equal("worker", event.Principal.GetType(), "event %s should have worker's principal type", event.EventType)
				s.Equal("worker-1", event.Principal.GetName(), "event %s should have worker's principal name", event.EventType)
			}
		}
	}
	s.True(foundWorkerEvent, "expected to find non-signal events in workflowEventsSeq")
	s.Equal("alice", principalBySignalName["signal-from-alice"], "alice's signal should retain her principal")
	s.Equal("bob", principalBySignalName["signal-from-bob"], "bob's signal should retain his principal")
}

func (s *mutableStateSuite) TestAddTasks_SubtractsSkipFromTimerTasks() {
	skipped := 30 * time.Minute
	virtualTime := s.mockShard.GetTimeSource().Now().Add(2 * time.Hour)

	s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
		AccumulatedSkippedDuration: durationpb.New(skipped),
	}

	timerTask := &tasks.UserTimerTask{
		WorkflowKey:         s.mutableState.GetWorkflowKey(),
		VisibilityTimestamp: virtualTime,
		EventID:             42,
	}
	activityTimeoutTask := &tasks.ActivityTimeoutTask{
		WorkflowKey:         s.mutableState.GetWorkflowKey(),
		VisibilityTimestamp: virtualTime,
		TimeoutType:         enumspb.TIMEOUT_TYPE_HEARTBEAT,
		EventID:             5,
	}
	archivalTask := &tasks.ArchiveExecutionTask{
		WorkflowKey:         s.mutableState.GetWorkflowKey(),
		VisibilityTimestamp: virtualTime,
	}
	transferTask := &tasks.ActivityTask{
		WorkflowKey:         s.mutableState.GetWorkflowKey(),
		VisibilityTimestamp: virtualTime,
		ScheduledEventID:    42,
	}

	s.mutableState.AddTasks(timerTask, activityTimeoutTask, archivalTask, transferTask)

	// Scheduled-category VisibilityTimestamps (Timer, Archival, MemoryTimer) are shifted back
	// to real wall-clock because producers stamp them in the workflow's virtual frame.
	// Immediate categories (Transfer, Visibility, Outbound) are left alone — their visibility
	// timestamp is set by the shard at write time.
	s.Equal(virtualTime.Add(-skipped), timerTask.VisibilityTimestamp)
	s.Equal(virtualTime.Add(-skipped), activityTimeoutTask.VisibilityTimestamp)
	s.Equal(virtualTime.Add(-skipped), archivalTask.VisibilityTimestamp)
	s.Equal(virtualTime, transferTask.VisibilityTimestamp)

	inserted := s.mutableState.InsertTasks
	s.Require().Len(inserted[tasks.CategoryTimer], 2,
		"UserTimerTask and ActivityTimeoutTask both live in CategoryTimer")
	for _, t := range inserted[tasks.CategoryTimer] {
		s.Equal(virtualTime.Add(-skipped), t.GetVisibilityTime())
	}
	s.Require().Len(inserted[tasks.CategoryArchival], 1)
	s.Equal(virtualTime.Add(-skipped), inserted[tasks.CategoryArchival][0].GetVisibilityTime())
	s.Require().Len(inserted[tasks.CategoryTransfer], 1)
	s.Equal(virtualTime, inserted[tasks.CategoryTransfer][0].GetVisibilityTime())
}

// TestAddCompletedWorkflowEvent_ArchivalConvertsVirtualToWall exercises the full
// close→archival path end-to-end: starting a workflow with accumulated skip
// installs the time-skipping wrapper on the MS time source, the close event is
// then stamped in virtual time by hBuilder, GenerateWorkflowCloseTasks computes
// archiveTime in virtual time, and AddTasks shifts it back to wall time. A
// regression in any of those layers (producer using wall-clock, hBuilder losing
// its wrapped time source, the shift removed from AddTasks) lets a year of
// virtual skip leak into the persisted ArchiveExecutionTask's VisibilityTimestamp.
func (s *mutableStateSuite) TestAddCompletedWorkflowEvent_ArchivalConvertsVirtualToWall() {
	const skipped = 365 * 24 * time.Hour

	// tests.GlobalNamespaceEntry already has VisibilityArchivalState=ENABLED;
	// the cluster-side mock has to agree for archivalEnabled() to return true.
	s.mockShard.Resource.ArchivalMetadata.SetVisibilityEnabledByDefault()
	// Pin the jitter delay to 0 so `closeTime + delay` is deterministic — without
	// this the archive task lands in a ~5-minute window which smears the assertion.
	s.mockConfig.ArchivalProcessorArchiveDelay = func() time.Duration { return 0 }

	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	realLowerBound := s.mockShard.GetTimeSource().Now()

	// Start with time-skipping enabled and 1 year of inherited skip. This
	// installs the time-skipping wrapper on ms.timeSource and ms.hBuilder, so
	// every subsequent event is stamped in virtual time.
	_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{
			WorkflowId: tests.WorkflowID,
			RunId:      tests.RunID,
		},
		&historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
			},
			TimeSkippingStatePropagation: &commonpb.TimeSkippingStatePropagation{
				InitialSkippedDuration: durationpb.New(skipped),
			},
		},
	)
	s.NoError(err)

	// Sanity: the wrapper landed and virtual now is ~1 year ahead of wall now.
	s.InDelta(float64(skipped), float64(s.mutableState.Now().Sub(realLowerBound)), float64(time.Minute))

	_, err = s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	// Clear InsertTasks so we only inspect what the close path produces.
	_, _, err = s.mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	// Run the actual close path. event.EventTime is stamped at virtual close
	// (~ wall + 1 year) by hBuilder; GenerateWorkflowCloseTasks computes
	// archiveTime = virtualCloseTime + 0; AddTasks shifts by -skip, landing
	// VisibilityTimestamp back at real close time.
	_, err = s.mutableState.AddCompletedWorkflowEvent(
		5,
		&commandpb.CompleteWorkflowExecutionCommandAttributes{},
		"",
	)
	s.NoError(err)
	realUpperBound := s.mockShard.GetTimeSource().Now()

	archival := s.mutableState.InsertTasks[tasks.CategoryArchival]
	s.Require().Len(archival, 1)
	archiveTask, ok := archival[0].(*tasks.ArchiveExecutionTask)
	s.Require().True(ok)

	// With delay=0 the task must fire within the wall-clock window of this
	// test's execution. Without the virtual→wall conversion anywhere in the
	// chain, it would fire ~1 year out — the [lowerBound, upperBound] interval
	// rejects that conclusively.
	s.False(archiveTask.VisibilityTimestamp.Before(realLowerBound),
		"archival task fires before workflow started: %v < %v",
		archiveTask.VisibilityTimestamp, realLowerBound)
	s.False(archiveTask.VisibilityTimestamp.After(realUpperBound),
		"archival task fires too far in the future (virtual time leaked into VisibilityTimestamp): %v > %v (skip=%v)",
		archiveTask.VisibilityTimestamp, realUpperBound, skipped)
}

func (s *mutableStateSuite) TestAddTasks_NoOpWithoutTimeSkipping() {
	virtualTime := s.mockShard.GetTimeSource().Now().Add(2 * time.Hour)
	s.mutableState.executionInfo.TimeSkippingInfo = nil

	timerTask := &tasks.UserTimerTask{
		WorkflowKey:         s.mutableState.GetWorkflowKey(),
		VisibilityTimestamp: virtualTime,
		EventID:             42,
	}
	s.mutableState.AddTasks(timerTask)

	s.Equal(virtualTime, timerTask.VisibilityTimestamp)
}

// installEngineCapturingSpeculativeTimeout wires a mock engine onto the test shard whose
// NotifyNewTasks records each WorkflowTaskTimeoutTask it receives via the speculative
// in-memory queue path. Returned slice is appended to on every call.
func (s *mutableStateSuite) installEngineCapturingSpeculativeTimeout() *[]*tasks.WorkflowTaskTimeoutTask {
	captured := &[]*tasks.WorkflowTaskTimeoutTask{}
	engine := historyi.NewMockEngine(s.controller)
	engine.EXPECT().NotifyNewTasks(gomock.Any()).Do(func(byCategory map[tasks.Category][]tasks.Task) {
		for _, t := range byCategory[tasks.CategoryMemoryTimer] {
			wttt, ok := t.(*tasks.WorkflowTaskTimeoutTask)
			s.Require().True(ok, "expected *WorkflowTaskTimeoutTask in CategoryMemoryTimer slot")
			*captured = append(*captured, wttt)
		}
	}).AnyTimes()
	// Shard teardown calls Stop on whichever engine it's holding.
	engine.EXPECT().Stop().AnyTimes()
	s.mockShard.SetEngineForTesting(engine)
	return captured
}

func (s *mutableStateSuite) TestSetSpeculativeWorkflowTaskTimeoutTask_SubtractsSkip() {
	skipped := 30 * time.Minute
	virtualTime := s.mockShard.GetTimeSource().Now().Add(2 * time.Hour)

	s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
		AccumulatedSkippedDuration: durationpb.New(skipped),
	}
	captured := s.installEngineCapturingSpeculativeTimeout()

	task := &tasks.WorkflowTaskTimeoutTask{
		WorkflowKey:         s.mutableState.GetWorkflowKey(),
		VisibilityTimestamp: virtualTime,
		TimeoutType:         enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
		EventID:             7,
		InMemory:            true,
	}
	s.NoError(s.mutableState.SetSpeculativeWorkflowTaskTimeoutTask(task))

	// Virtual visibility timestamp is converted to wall-clock before the in-memory queue sees
	// it — the queue dispatches against real time, so it would otherwise fire `skipped` late.
	s.Equal(virtualTime.Add(-skipped), task.VisibilityTimestamp)
	s.NotZero(task.TaskID)
	s.True(s.mutableState.CheckSpeculativeWorkflowTaskTimeoutTask(task))
	s.Require().Len(*captured, 1)
	s.Equal(virtualTime.Add(-skipped), (*captured)[0].GetVisibilityTime())
}

// expectChasmMemoryTimers captures the CHASM memory timer tasks sent to the shard.
func (s *mutableStateSuite) expectChasmMemoryTimers() *[]*tasks.ChasmMemoryTimerTask {
	var captured []*tasks.ChasmMemoryTimerTask
	engine := historyi.NewMockEngine(s.controller)
	engine.EXPECT().NotifyNewTasks(gomock.Any()).Do(func(byCategory map[tasks.Category][]tasks.Task) {
		for _, task := range byCategory[tasks.CategoryMemoryTimer] {
			captured = append(captured, task.(*tasks.ChasmMemoryTimerTask))
		}
	}).AnyTimes()
	engine.EXPECT().Stop().AnyTimes()
	s.mockShard.SetEngineForTesting(engine)
	return &captured
}

func (s *mutableStateSuite) TestScheduleChasmMemoryTimer_SubtractsSkip() {
	skipped := 30 * time.Minute
	virtualTime := s.mockShard.GetTimeSource().Now().Add(2 * time.Hour)

	s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
		AccumulatedSkippedDuration: durationpb.New(skipped),
	}
	captured := s.expectChasmMemoryTimers()

	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(virtualTime))

	s.Require().Len(*captured, 1)
	task := (*captured)[0]
	s.Equal(s.mutableState.GetWorkflowKey(), task.WorkflowKey)
	s.Equal(virtualTime.Add(-skipped), task.VisibilityTimestamp)
	s.NotZero(task.TaskID)
}

func (s *mutableStateSuite) TestScheduleChasmMemoryTimer_OnlyEarlier() {
	now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	s.mutableState.timeSource = clock.NewEventTimeSource().Update(now)
	captured := s.expectChasmMemoryTimers()

	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(now.Add(2 * time.Minute)))
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(now.Add(time.Minute)))
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(now.Add(3 * time.Minute)))
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(now.Add(time.Minute)))
	// A fire time in the past fires now.
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(now.Add(-time.Minute)))

	var fireTimes []time.Time
	for _, task := range *captured {
		fireTimes = append(fireTimes, task.VisibilityTimestamp)
	}
	s.Equal([]time.Time{now.Add(2 * time.Minute), now.Add(time.Minute), now}, fireTimes)
}

func (s *mutableStateSuite) TestScheduleChasmMemoryTimer_DropsLostTimer() {
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	timeSource := clock.NewEventTimeSource().Update(start)
	s.mutableState.timeSource = timeSource
	captured := s.expectChasmMemoryTimers()

	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(start.Add(5 * time.Minute)))
	// This timer is lost: it never runs.
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(start))
	s.Require().Len(*captured, 2)
	future, lost := (*captured)[0], (*captured)[1]

	// Within the grace period the lost timer may still be queued.
	timeSource.Update(start.Add(chasmMemoryTimerGracePeriod))
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(timeSource.Now()))
	s.Len(*captured, 2)

	timeSource.Update(start.Add(chasmMemoryTimerGracePeriod + time.Millisecond))
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(timeSource.Now()))
	s.Require().Len(*captured, 3)
	s.Equal([]*tasks.ChasmMemoryTimerTask{future, (*captured)[2]}, s.scheduledChasmMemoryTimers())
	// A lost timer is only forgotten; it may still be running.
	s.NotEqual(ctasks.TaskStateCancelled, lost.State())
}

func (s *mutableStateSuite) TestRemoveDueChasmMemoryTimers() {
	start := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	timeSource := clock.NewEventTimeSource().Update(start)
	s.mutableState.timeSource = timeSource
	captured := s.expectChasmMemoryTimers()

	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(start.Add(3 * time.Minute)))
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(start.Add(2 * time.Minute)))
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(start.Add(time.Minute)))
	s.Require().Len(*captured, 3)
	later, due, fired := (*captured)[0], (*captured)[1], (*captured)[2]

	// The timer scheduled for +1m runs late, after the +2m one is also due.
	timeSource.Update(start.Add(2 * time.Minute))
	s.mutableState.RemoveDueChasmMemoryTimers(fired)

	s.Equal([]*tasks.ChasmMemoryTimerTask{later}, s.scheduledChasmMemoryTimers())
	s.Equal(ctasks.TaskStateCancelled, due.State())
	s.NotEqual(ctasks.TaskStateCancelled, fired.State())
	s.NotEqual(ctasks.TaskStateCancelled, later.State())
}

func (s *mutableStateSuite) TestCancelChasmMemoryTimers() {
	captured := s.expectChasmMemoryTimers()
	s.NoError(s.mutableState.ScheduleChasmMemoryTimer(s.mutableState.Now().Add(time.Minute)))
	s.Require().Len(*captured, 1)

	s.mutableState.CancelChasmMemoryTimers()

	s.Empty(s.scheduledChasmMemoryTimers())
	s.Equal(ctasks.TaskStateCancelled, (*captured)[0].State())
}

func (s *mutableStateSuite) scheduledChasmMemoryTimers() []*tasks.ChasmMemoryTimerTask {
	var scheduled []*tasks.ChasmMemoryTimerTask
	for _, timer := range s.mutableState.chasmMemoryTimers {
		scheduled = append(scheduled, timer.task)
	}
	return scheduled
}

// TestAccumulatedSkippedDuration_NilSafety pins the contract that the unexported
// accumulatedSkippedDuration helper never panics regardless of how much of the proto chain is
// nil, and returns 0 whenever time-skipping is not configured. AddTasks,
// SetSpeculativeWorkflowTaskTimeoutTask, and ToPhysicalTimeWithCurrentTimeSkippingOffset all rely on this; if it panicked or
// returned non-zero on a nil chain, every non-time-skipping workflow would break.
func (s *mutableStateSuite) TestAccumulatedSkippedDuration_NilSafety() {
	s.Run("ExecutionInfoNil", func() {
		s.mutableState.executionInfo = nil
		var got time.Duration
		s.NotPanics(func() { got = s.mutableState.accumulatedSkippedDuration() })
		s.Equal(time.Duration(0), got)
	})

	s.Run("TimeSkippingInfoNil", func() {
		s.mutableState.executionInfo.TimeSkippingInfo = nil
		var got time.Duration
		s.NotPanics(func() { got = s.mutableState.accumulatedSkippedDuration() })
		s.Equal(time.Duration(0), got)
	})

	s.Run("AccumulatedSkippedDurationNil", func() {
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			// AccumulatedSkippedDuration intentionally nil.
		}
		var got time.Duration
		s.NotPanics(func() { got = s.mutableState.accumulatedSkippedDuration() })
		s.Equal(time.Duration(0), got)
	})

	s.Run("ZeroDuration", func() {
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			AccumulatedSkippedDuration: durationpb.New(0),
		}
		s.Equal(time.Duration(0), s.mutableState.accumulatedSkippedDuration())
	})

	s.Run("PositiveDurationRoundTrips", func() {
		skipped := 42 * time.Minute
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			AccumulatedSkippedDuration: durationpb.New(skipped),
		}
		s.Equal(skipped, s.mutableState.accumulatedSkippedDuration())
	})

	s.Run("ConfigDisabledPreservesAccumulated", func() {
		// Config flag does not gate accumulated skip — flipping Enabled to false
		// mid-run leaves the offset intact so the virtual frame stays consistent
		// with already-stamped events / tasks.
		skipped := 17 * time.Minute
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			Config:                     &commonpb.TimeSkippingConfig{Enabled: false},
			AccumulatedSkippedDuration: durationpb.New(skipped),
		}
		s.Equal(skipped, s.mutableState.accumulatedSkippedDuration())
	})

	s.Run("ConfigNilPreservesAccumulated", func() {
		// Defensive: even a malformed TSI with nil Config but set
		// AccumulatedSkippedDuration must surface the offset unchanged.
		skipped := 7 * time.Minute
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			AccumulatedSkippedDuration: durationpb.New(skipped),
		}
		s.Equal(skipped, s.mutableState.accumulatedSkippedDuration())
	})
}

// TestCloseTransactionTimeSkipping exercises the time-skipping logic that runs inside
// closeTransaction:
//
//   - closeTransactionHandleTimeSkipping: decides whether to fire time skipping and, if so,
//     calls AddWorkflowExecutionTimeSkippingTransitionedEvent to write the history event and
//     accumulate the skipped duration.
//   - closeTransactionRegenerateTimerTasksForTimeSkipping: regenerates UserTimerTask entries
//     with timestamps shifted back by AccumulatedSkippedDuration.
func (s *mutableStateSuite) TestCloseTransactionTimeSkipping() {
	s.mockConfig.WorkflowTimeSkippingEnabled = func(string) bool { return true }
	failoverVersion := s.namespaceEntry.FailoverVersion(tests.WorkflowID)

	// buildEligibleState returns a minimal running workflow state that satisfies
	// ShouldExecuteTimeSkipping(): time-skipping enabled, one pending timer, no pending
	// workflow task / activities / child executions.
	//
	// The timer's TaskStatus is pre-set to TimerTaskStatusCreated so that
	// closeTransactionHandleActivityUserTimerTasks does NOT add a second UserTimerTask for it.
	// That way the only timer task in the mutation is the regenerated (time-shifted) one.
	buildEligibleState := func(timerExpiry time.Time) *persistencespb.WorkflowMutableState {
		return &persistencespb.WorkflowMutableState{
			ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
				NamespaceId:                      s.namespaceEntry.ID().String(),
				WorkflowId:                       tests.WorkflowID,
				TaskQueue:                        "testTaskQueue",
				WorkflowTypeName:                 "testWorkflowType",
				WorkflowExecutionTimerTaskStatus: TimerTaskStatusCreated,
				TimeSkippingInfo: &persistencespb.TimeSkippingInfo{
					Config: &commonpb.TimeSkippingConfig{Enabled: true},
				},
				VersionHistories: &historyspb.VersionHistories{
					Histories: []*historyspb.VersionHistory{
						{
							BranchToken: []byte("token#1"),
							Items:       []*historyspb.VersionHistoryItem{{EventId: 2, Version: failoverVersion}},
						},
					},
				},
				TransitionHistory: []*persistencespb.VersionedTransition{
					{NamespaceFailoverVersion: failoverVersion, TransitionCount: 1},
				},
			},
			ExecutionState: &persistencespb.WorkflowExecutionState{
				RunId:  tests.RunID,
				State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			},
			NextEventId: 3,
			TimerInfos: map[string]*persistencespb.TimerInfo{
				"t1": {
					TimerId:        "t1",
					StartedEventId: 1,
					ExpiryTime:     timestamppb.New(timerExpiry),
					TaskStatus:     TimerTaskStatusCreated,
				},
			},
		}
	}

	// enableTimeSkipping models the real trigger for evaluating time skipping: an
	// options update changes persisted workflow state and leaves the workflow idle.
	// Loading an already-enabled workflow and closing an otherwise empty transaction
	// must not advance virtual time by itself.
	enableTimeSkipping := func(ms *MutableStateImpl) {
		s.Require().False(ms.GetExecutionInfo().GetTimeSkippingInfo().GetConfig().GetEnabled())
		_, err := ms.AddWorkflowExecutionOptionsUpdatedEvent(
			nil,
			false,
			"",
			nil,
			nil,
			"test-identity",
			nil,
			&commonpb.TimeSkippingConfig{Enabled: true},
			true,
			nil,
		)
		s.Require().NoError(err)
		s.Require().True(ms.isStateDirty())
	}

	for _, tc := range []struct {
		name          string
		sideEffect    bool
		existingTimer bool
		immediate     bool
		invalid       bool
		due           bool
		expectedSkip  time.Duration
	}{
		{name: "PendingChasmPureTimer", expectedSkip: time.Hour},
		{name: "PendingChasmSideEffectTimerAndOutboundTask", sideEffect: true, expectedSkip: time.Hour},
		{name: "ExistingAndPendingChasmTimers", sideEffect: true, existingTimer: true, expectedSkip: time.Hour},
		{name: "ImmediatePureTaskSchedulesTimer", immediate: true, expectedSkip: time.Hour},
		{name: "InvalidPendingChasmTimerIsIgnored", invalid: true, due: true, expectedSkip: 3 * time.Hour},
		{name: "DuePendingChasmTimerBlocksSkipping", due: true},
	} {
		s.Run(tc.name, func() {
			r := require.New(s.T())
			baseTime := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
			ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry,
				buildEligibleState(baseTime.Add(3*time.Hour)), 1)
			r.NoError(err)
			_, err = ms.StartTransaction(s.namespaceEntry)
			r.NoError(err)
			ms.timeSource = clock.NewEventTimeSource().Update(baseTime)
			ms.wrapTimeSourceWithTimeSkipping()
			controller := gomock.NewController(s.T())
			pureHandler := chasm.NewMockPureTaskHandler[*chasmworkflow.Workflow, *commonpb.Payload](controller)
			sideEffectHandler := chasm.NewMockSideEffectTaskHandler[*chasmworkflow.Workflow, *commonpb.Header](controller)
			registry := chasm.NewRegistry(s.logger)
			r.NoError(registry.Register(&chasm.CoreLibrary{}))
			r.NoError(registry.Register(&timeSkippingTestLibrary{
				Library:      chasmworkflow.NewLibrary(chasmworkflow.NewRegistry()),
				timerHandler: pureHandler, sideEffectHandler: sideEffectHandler,
			}))
			tree := chasm.NewEmptyTree(registry, ms, chasm.DefaultPathEncoder, s.logger, metrics.NoopMetricsHandler)
			ms.chasmTree = tree
			ctx := chasm.NewMutableContext(s.T().Context(), tree)
			wf := chasmworkflow.NewWorkflow(ctx, chasm.NewMSPointer(ms))
			r.NoError(tree.SetRootComponent(wf))
			if tc.existingTimer {
				ms.executionInfo.TimeSkippingInfo.Config.Enabled = false
				sideEffectHandler.EXPECT().Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
				ctx.AddTask(wf, chasm.TaskAttributes{ScheduledTime: baseTime.Add(3 * time.Hour)}, &commonpb.Header{})
				_, _, err := ms.CloseTransactionAsMutation(s.T().Context(), historyi.TransactionPolicyActive)
				r.NoError(err)
				ms.executionInfo.TimeSkippingInfo.Config.Enabled = true
				ms.timeSkippingInfoUpdated = true
				wf, ctx, err = ms.ChasmWorkflowComponent(s.T().Context())
				r.NoError(err)
			}
			timerTime := baseTime.Add(time.Hour)
			if tc.due {
				timerTime = baseTime
			}
			if tc.sideEffect {
				validations := 2
				if tc.existingTimer {
					validations++
				}
				sideEffectHandler.EXPECT().Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(validations)
				ctx.AddTask(wf, chasm.TaskAttributes{Destination: testvars.New(s).NexusEndpointName()}, &commonpb.Header{})
				ctx.AddTask(wf, chasm.TaskAttributes{ScheduledTime: timerTime}, &commonpb.Header{})
			} else if tc.immediate {
				pureHandler.EXPECT().Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)
				pureHandler.EXPECT().Execute(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx chasm.MutableContext, wf *chasmworkflow.Workflow, _ chasm.TaskAttributes, _ *commonpb.Payload) error {
						ctx.AddTask(wf, chasm.TaskAttributes{ScheduledTime: timerTime}, &commonpb.Payload{})
						return nil
					})
				ctx.AddTask(wf, chasm.TaskAttributes{}, &commonpb.Payload{})
			} else {
				pureHandler.EXPECT().Validate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(!tc.invalid, nil)
				ctx.AddTask(wf, chasm.TaskAttributes{ScheduledTime: timerTime}, &commonpb.Payload{})
			}

			mutation, workflowEvents, err := ms.CloseTransactionAsMutation(s.T().Context(), historyi.TransactionPolicyActive)
			r.NoError(err)
			r.Equal(tc.expectedSkip, mutation.ExecutionInfo.GetTimeSkippingInfo().GetAccumulatedSkippedDuration().AsDuration())
			var skipEvents int
			var chasmTimers []time.Time
			for _, batch := range workflowEvents {
				for _, event := range batch.Events {
					if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED {
						skipEvents++
						r.Equal(baseTime.Add(tc.expectedSkip), event.GetWorkflowExecutionTimeSkippingTransitionedEventAttributes().GetTargetTime().AsTime())
					}
				}
			}
			if tc.expectedSkip > 0 {
				r.Equal(1, skipEvents)
			} else {
				r.Zero(skipEvents)
			}
			for _, task := range mutation.Tasks[tasks.CategoryTimer] {
				switch task.(type) {
				case *tasks.ChasmTask, *tasks.ChasmTaskPure:
					chasmTimers = append(chasmTimers, task.GetVisibilityTime())
				default:
					continue
				}
			}
			if tc.invalid {
				r.Zero(chasmTimers)
			} else {
				expectedTimes := []time.Time{timerTime.Add(-tc.expectedSkip)}
				if tc.expectedSkip > 0 {
					// The pending timer is generated normally, then regenerated for time skipping.
					expectedTimes = append(expectedTimes, timerTime.Add(-tc.expectedSkip))
				}
				if tc.existingTimer {
					expectedTimes = append(expectedTimes, baseTime.Add(3*time.Hour-tc.expectedSkip))
				}
				r.ElementsMatch(expectedTimes, chasmTimers, "timers must use the updated offset")
			}
			if tc.sideEffect {
				r.Len(mutation.Tasks[tasks.CategoryOutbound], 1, "timer regeneration must not suppress pending outbound tasks")
			}
			r.False(tree.IsDirty())
		})
	}

	s.Run("Active_Eligible_WritesEventAndRegeneratesTimerTask", func() {
		// Happy path: active cluster, running workflow, time-skipping enabled, one pending
		// timer, no other in-flight work.  Expect:
		//   1. A WorkflowExecutionTimeSkippingTransitioned event in the event batch.
		//   2. AccumulatedSkippedDuration set on execution info.
		//   3. A regenerated UserTimerTask at (timerExpiry - accumulatedDuration).
		now := s.mockShard.GetTimeSource().Now()
		timerExpiry := now.Add(2 * time.Hour)

		dbState := buildEligibleState(timerExpiry)
		dbState.ExecutionInfo.TimeSkippingInfo.Config.Enabled = false
		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)
		enableTimeSkipping(ms)

		mutation, workflowEventsSeq, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		// AccumulatedSkippedDuration must be positive.
		accumulated := ms.GetExecutionInfo().TimeSkippingInfo.AccumulatedSkippedDuration
		s.Require().NotNil(accumulated)
		s.Greater(accumulated.AsDuration(), time.Duration(0))
		protorequire.ProtoEqual(
			s.T(),
			ms.CurrentVersionedTransition(),
			ms.GetExecutionInfo().TimeSkippingInfo.GetLastUpdateVersionedTransition(),
		)

		// A WorkflowExecutionTimeSkippingTransitioned event must appear in the written batches.
		var tsEvent *historypb.HistoryEvent
		for _, we := range workflowEventsSeq {
			for _, ev := range we.Events {
				if ev.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED {
					tsEvent = ev
				}
			}
		}
		s.Require().NotNil(tsEvent, "expected WorkflowExecutionTimeSkippingTransitioned event in workflowEventsSeq")
		s.Equal(timerExpiry, tsEvent.GetWorkflowExecutionTimeSkippingTransitionedEventAttributes().GetTargetTime().AsTime())

		// The mutation must contain a regenerated UserTimerTask shifted back by the accumulated duration.
		expectedTS := timerExpiry.Add(-accumulated.AsDuration())
		var regenerated *tasks.UserTimerTask
		for _, task := range mutation.Tasks[tasks.CategoryTimer] {
			if ut, ok := task.(*tasks.UserTimerTask); ok && ut.EventID == 1 {
				regenerated = ut
			}
		}
		s.Require().NotNil(regenerated, "expected regenerated UserTimerTask for EventID=1")
		s.Equal(expectedTS, regenerated.VisibilityTimestamp)
		s.Equal(int64(0), regenerated.TaskID, "TaskID must be zero — assigned by shard, not the generator")
	})

	s.Run("Active_Eligible_StateMachineTimerNotDoubleEmittedWhenStartedUnscheduled", func() {
		// If the group started Scheduled=false, GenerateDirtySubStateMachineTasks
		// (which runs earlier in the close transaction) already emits an SM timer
		// task with the current virtual→wall conversion. The time-skipping
		// regenerator must NOT add a second one — exactly one task in the mutation,
		// with the conversion applied to the SM deadline.
		now := s.mockShard.GetTimeSource().Now()
		userTimerExpiry := now.Add(2 * time.Hour)
		smDeadline := now.Add(3 * time.Hour)

		dbState := buildEligibleState(userTimerExpiry)
		dbState.ExecutionInfo.TimeSkippingInfo.Config.Enabled = false
		dbState.ExecutionInfo.StateMachineTimers = []*persistencespb.StateMachineTimerGroup{
			{
				Deadline:  timestamppb.New(smDeadline),
				Scheduled: false, // group starts without a persisted task
				Infos: []*persistencespb.StateMachineTaskInfo{
					{
						Ref:  &persistencespb.StateMachineRef{Path: []*persistencespb.StateMachineKey{{Type: "x", Id: "y"}}},
						Type: "t",
					},
				},
			},
		}

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)
		enableTimeSkipping(ms)

		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		accumulated := ms.GetExecutionInfo().TimeSkippingInfo.AccumulatedSkippedDuration
		s.Require().NotNil(accumulated)
		expectedTS := smDeadline.Add(-accumulated.AsDuration())

		smTaskCount := 0
		var smTask *tasks.StateMachineTimerTask
		for _, task := range mutation.Tasks[tasks.CategoryTimer] {
			if smt, ok := task.(*tasks.StateMachineTimerTask); ok {
				smTaskCount++
				smTask = smt
			}
		}
		s.Equal(1, smTaskCount, "exactly one StateMachineTimerTask expected; regenerator must not double-emit")
		s.Require().NotNil(smTask)
		s.Equal(expectedTS, smTask.VisibilityTimestamp, "the single emitted task carries the current virtual→wall conversion")
	})

	s.Run("Active_Eligible_CleanState_NoEventOrRegeneration", func() {
		// A workflow loaded from persistence is not a state change. Closing that
		// otherwise empty transaction must not advance virtual time merely because
		// the persisted workflow is eligible for time skipping.
		now := s.mockShard.GetTimeSource().Now()
		timerExpiry := now.Add(2 * time.Hour)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, buildEligibleState(timerExpiry), 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)
		s.Require().False(ms.isStateDirty())

		mutation, workflowEventsSeq, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		s.Nil(ms.GetExecutionInfo().GetTimeSkippingInfo().GetAccumulatedSkippedDuration())
		for _, we := range workflowEventsSeq {
			for _, ev := range we.Events {
				s.NotEqual(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED, ev.GetEventType())
			}
		}
		for _, task := range mutation.Tasks[tasks.CategoryTimer] {
			_, ok := task.(*tasks.UserTimerTask)
			s.False(ok, "clean transaction must not regenerate a UserTimerTask")
		}
	})

	s.Run("Active_TimeSkippingDisabled_NoEvent", func() {
		// When TimeSkippingInfo is nil, ShouldExecuteTimeSkipping returns false immediately.
		// No time-skipping event should be emitted and AccumulatedSkippedDuration stays nil.
		now := s.mockShard.GetTimeSource().Now()
		timerExpiry := now.Add(2 * time.Hour)

		dbState := buildEligibleState(timerExpiry)
		dbState.ExecutionInfo.TimeSkippingInfo = nil // time skipping not configured

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)

		_, workflowEventsSeq, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		for _, we := range workflowEventsSeq {
			for _, ev := range we.Events {
				s.NotEqual(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED, ev.GetEventType(),
					"unexpected WorkflowExecutionTimeSkippingTransitioned event when time skipping is disabled")
			}
		}
	})

	s.Run("Active_NoPendingTimers_NoEvent", func() {
		// ShouldExecuteTimeSkipping returns false when there are no pending timers and no
		// time fast-forward configured.  No event should be emitted.
		now := s.mockShard.GetTimeSource().Now()

		dbState := buildEligibleState(now.Add(time.Hour))
		dbState.TimerInfos = nil // no pending timers → nothing to skip to

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)

		_, workflowEventsSeq, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		for _, we := range workflowEventsSeq {
			for _, ev := range we.Events {
				s.NotEqual(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED, ev.GetEventType(),
					"unexpected WorkflowExecutionTimeSkippingTransitioned event when there are no pending timers")
			}
		}
		s.Nil(ms.GetExecutionInfo().TimeSkippingInfo.AccumulatedSkippedDuration)
	})

	s.Run("Passive_EligibleState_NoEvent", func() {
		// Passive policy always short-circuits time skipping.
		// Even with an otherwise eligible state, no event or regenerated timer task is produced.
		now := s.mockShard.GetTimeSource().Now()
		timerExpiry := now.Add(2 * time.Hour)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, buildEligibleState(timerExpiry), 1)
		s.Require().NoError(err)

		mutation, workflowEventsSeq, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyPassive)
		s.Require().NoError(err)

		for _, we := range workflowEventsSeq {
			for _, ev := range we.Events {
				s.NotEqual(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED, ev.GetEventType(),
					"passive cluster must not emit WorkflowExecutionTimeSkippingTransitioned event")
			}
		}
		s.Nil(ms.GetExecutionInfo().TimeSkippingInfo.AccumulatedSkippedDuration)

		// No regenerated UserTimerTask: the passive path skips both
		// closeTransactionHandleTimeSkipping and closeTransactionRegenerateTimerTasksForTimeSkipping.
		for _, task := range mutation.Tasks[tasks.CategoryTimer] {
			_, ok := task.(*tasks.UserTimerTask)
			s.False(ok, "passive cluster must not produce regenerated UserTimerTask")
		}
	})
}

// TestCloseTransactionPrepareTasks exercises closeTransactionPrepareTasks and
// closeTransactionHandleActivityUserTimerTasks together.
//
// closeTransactionHandleActivityUserTimerTasks is responsible for generating exactly one
// ActivityTimeoutTask and one UserTimerTask (the earliest-firing ones) per transaction.
// closeTransactionPrepareTasks orchestrates this call and then, when time-skipping is
// active, calls closeTransactionRegenerateTimerTasksForTimeSkipping afterward — testing
// that the ordering is correct.
func (s *mutableStateSuite) TestCloseTransactionPrepareTasks() {
	s.mockConfig.WorkflowTimeSkippingEnabled = func(string) bool { return true }
	failoverVersion := s.namespaceEntry.FailoverVersion(tests.WorkflowID)
	now := s.mockShard.GetTimeSource().Now()
	timerExpiry := now.Add(time.Hour)

	// buildRunningState returns a minimal running workflow with no pending workflow task,
	// activities, or timers.  Individual sub-tests layer what they need on top.
	buildRunningState := func() *persistencespb.WorkflowMutableState {
		return &persistencespb.WorkflowMutableState{
			ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
				NamespaceId:                      s.namespaceEntry.ID().String(),
				WorkflowId:                       tests.WorkflowID,
				TaskQueue:                        "testTaskQueue",
				WorkflowTypeName:                 "testWorkflowType",
				WorkflowExecutionTimerTaskStatus: TimerTaskStatusCreated,
				VersionHistories: &historyspb.VersionHistories{
					Histories: []*historyspb.VersionHistory{
						{
							BranchToken: []byte("token#1"),
							Items:       []*historyspb.VersionHistoryItem{{EventId: 2, Version: failoverVersion}},
						},
					},
				},
				TransitionHistory: []*persistencespb.VersionedTransition{
					{NamespaceFailoverVersion: failoverVersion, TransitionCount: 1},
				},
			},
			ExecutionState: &persistencespb.WorkflowExecutionState{
				RunId:  tests.RunID,
				State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			},
			NextEventId: 3,
		}
	}

	// pendingTimer returns a timer map with one timer whose TaskStatus is as given.
	pendingTimer := func(taskStatus int64) map[string]*persistencespb.TimerInfo {
		return map[string]*persistencespb.TimerInfo{
			"t1": {
				TimerId:        "t1",
				StartedEventId: 1,
				ExpiryTime:     timestamppb.New(timerExpiry),
				TaskStatus:     taskStatus,
			},
		}
	}

	// pendingScheduledActivity returns an activity map with one scheduled (not-started)
	// activity whose TimerTaskStatus is as given.
	// ScheduleToStart fires at now+1h, ScheduleToClose fires at now+2h — so
	// ScheduleToStart is always the earliest timer for this activity.
	pendingScheduledActivity := func(timerTaskStatus int32) map[int64]*persistencespb.ActivityInfo {
		return map[int64]*persistencespb.ActivityInfo{
			5: {
				Version:                failoverVersion,
				ScheduledEventId:       5,
				ScheduledTime:          timestamppb.New(now),
				StartedEventId:         common.EmptyEventID,
				ActivityId:             "act1",
				ScheduleToStartTimeout: durationpb.New(time.Hour),
				ScheduleToCloseTimeout: durationpb.New(2 * time.Hour),
				TimerTaskStatus:        timerTaskStatus,
				Stamp:                  1,
			},
		}
	}

	collectUserTimerTasks := func(timerTasks []tasks.Task) []*tasks.UserTimerTask {
		var result []*tasks.UserTimerTask
		for _, task := range timerTasks {
			if ut, ok := task.(*tasks.UserTimerTask); ok {
				result = append(result, ut)
			}
		}
		return result
	}

	collectActivityTimerTasks := func(timerTasks []tasks.Task) []*tasks.ActivityTimeoutTask {
		var result []*tasks.ActivityTimeoutTask
		for _, task := range timerTasks {
			if at, ok := task.(*tasks.ActivityTimeoutTask); ok {
				result = append(result, at)
			}
		}
		return result
	}

	enableTimeSkipping := func(ms *MutableStateImpl) {
		_, err := ms.AddWorkflowExecutionOptionsUpdatedEvent(
			nil,
			false,
			"",
			nil,
			nil,
			"test-identity",
			nil,
			&commonpb.TimeSkippingConfig{Enabled: true},
			true,
			nil,
		)
		s.Require().NoError(err)
		s.Require().True(ms.isStateDirty())
	}

	// ── closeTransactionHandleActivityUserTimerTasks scenarios ──────────────────

	s.Run("HandleActivityUserTimerTasks/Active_Running_UserTimer_NotCreated", func() {
		// TaskStatus=None: CreateNextUserTimer generates a UserTimerTask and marks the
		// timer as created so the next transaction skips it.
		dbState := buildRunningState()
		dbState.TimerInfos = pendingTimer(TimerTaskStatusNone)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)

		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		utTasks := collectUserTimerTasks(mutation.Tasks[tasks.CategoryTimer])
		s.Require().Len(utTasks, 1)
		s.Equal(int64(1), utTasks[0].EventID)
		s.Equal(timerExpiry, utTasks[0].VisibilityTimestamp)

		// The timer must be marked as created in mutable state.
		s.Equal(int64(TimerTaskStatusCreated), ms.pendingTimerInfoIDs["t1"].TaskStatus)
	})

	s.Run("HandleActivityUserTimerTasks/Active_Running_UserTimer_AlreadyCreated", func() {
		// TaskStatus=Created: CreateNextUserTimer skips generation — no duplicate task.
		dbState := buildRunningState()
		dbState.TimerInfos = pendingTimer(TimerTaskStatusCreated)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)

		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		s.Empty(collectUserTimerTasks(mutation.Tasks[tasks.CategoryTimer]))
	})

	s.Run("HandleActivityUserTimerTasks/Active_Running_Activity_NotCreated", func() {
		// No timer task status bits set: CreateNextActivityTimer generates an
		// ActivityTimeoutTask for the earliest-firing timeout (ScheduleToStart).
		dbState := buildRunningState()
		dbState.ActivityInfos = pendingScheduledActivity(0)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)

		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		atTasks := collectActivityTimerTasks(mutation.Tasks[tasks.CategoryTimer])
		s.Require().Len(atTasks, 1)
		s.Equal(int64(5), atTasks[0].EventID)
		s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START, atTasks[0].TimeoutType)
	})

	s.Run("HandleActivityUserTimerTasks/Active_Running_Activity_AlreadyCreated", func() {
		// ScheduleToStart bit set: that timer is already created, CreateNextActivityTimer
		// returns without generating a task.
		dbState := buildRunningState()
		dbState.ActivityInfos = pendingScheduledActivity(TimerTaskStatusCreatedScheduleToStart)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)

		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		s.Empty(collectActivityTimerTasks(mutation.Tasks[tasks.CategoryTimer]))
	})

	s.Run("HandleActivityUserTimerTasks/Active_NotRunning", func() {
		// Completed workflow: closeTransactionHandleActivityUserTimerTasks short-circuits
		// on !IsWorkflowExecutionRunning(), generating no timer tasks.
		dbState := buildRunningState()
		dbState.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
		dbState.ExecutionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		dbState.TimerInfos = pendingTimer(TimerTaskStatusNone)
		dbState.ActivityInfos = pendingScheduledActivity(0)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		// StartTransaction is needed to initialize currentVersion so closeTransactionWithPolicyCheck
		// can call ClusterNameForFailoverVersion with the right version.
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)

		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		s.Empty(collectUserTimerTasks(mutation.Tasks[tasks.CategoryTimer]))
		s.Empty(collectActivityTimerTasks(mutation.Tasks[tasks.CategoryTimer]))
	})

	s.Run("HandleActivityUserTimerTasks/Passive", func() {
		// Passive policy: closeTransactionHandleActivityUserTimerTasks returns immediately,
		// generating no timer tasks regardless of pending timers or activities.
		dbState := buildRunningState()
		dbState.TimerInfos = pendingTimer(TimerTaskStatusNone)
		dbState.ActivityInfos = pendingScheduledActivity(0)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)

		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyPassive)
		s.Require().NoError(err)

		s.Empty(collectUserTimerTasks(mutation.Tasks[tasks.CategoryTimer]))
		s.Empty(collectActivityTimerTasks(mutation.Tasks[tasks.CategoryTimer]))
	})

	// ── Ordering: closeTransactionHandleActivityUserTimerTasks runs before
	//             closeTransactionRegenerateTimerTasksForTimeSkipping ───────────

	s.Run("Ordering/UserTimer_NotCreated_WithTimeSkipping", func() {
		// Timer has TaskStatus=None AND the workflow becomes eligible for time-skipping.
		// closeTransactionHandleTimeSkipping runs first and writes the transitioned event,
		// incrementing AccumulatedSkippedDuration. Then closeTransactionHandleActivityUserTimerTasks
		// generates a UserTimerTask at virtualToRealTime(ExpiryTime) — i.e. the wall-clock
		// equivalent of the virtual expiry. closeTransactionRegenerateTimerTasksForTimeSkipping
		// then generates a second UserTimerTask at the same wall-clock value (since accumulated
		// skip is the same at both call sites). Both tasks have identical VisibilityTimestamp;
		// runtime dedup handles the duplicate.
		dbState := buildRunningState()
		dbState.ExecutionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: false},
		}
		dbState.TimerInfos = pendingTimer(TimerTaskStatusNone)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)
		enableTimeSkipping(ms)

		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		accumulated := ms.GetExecutionInfo().TimeSkippingInfo.AccumulatedSkippedDuration
		s.Require().NotNil(accumulated)
		s.Require().Greater(accumulated.AsDuration(), time.Duration(0))

		utTasks := collectUserTimerTasks(mutation.Tasks[tasks.CategoryTimer])
		s.Require().Len(utTasks, 2, "expected one task from normal path and one from regeneration path")

		expectedShifted := timerExpiry.Add(-accumulated.AsDuration())
		s.Equal(expectedShifted, utTasks[0].VisibilityTimestamp, "normal path uses wall-clock expiry")
		s.Equal(expectedShifted, utTasks[1].VisibilityTimestamp, "regeneration path uses the same wall-clock expiry")
		s.Equal(int64(1), utTasks[0].EventID)
		s.Equal(int64(1), utTasks[1].EventID)
	})

	s.Run("Ordering/UserTimer_AlreadyCreated_WithTimeSkipping", func() {
		// Timer has TaskStatus=Created: closeTransactionHandleActivityUserTimerTasks skips
		// it (already created).  closeTransactionRegenerateTimerTasksForTimeSkipping still
		// generates the time-shifted task.  Only the time-skipped task appears.
		dbState := buildRunningState()
		dbState.ExecutionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: false},
		}
		dbState.TimerInfos = pendingTimer(TimerTaskStatusCreated)

		ms, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 1)
		s.Require().NoError(err)
		_, err = ms.StartTransaction(s.namespaceEntry)
		s.Require().NoError(err)
		enableTimeSkipping(ms)

		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)

		accumulated := ms.GetExecutionInfo().TimeSkippingInfo.AccumulatedSkippedDuration
		s.Require().NotNil(accumulated)

		utTasks := collectUserTimerTasks(mutation.Tasks[tasks.CategoryTimer])
		s.Require().Len(utTasks, 1, "only the time-skipped task must be present")

		expectedShifted := timerExpiry.Add(-accumulated.AsDuration())
		s.Equal(expectedShifted, utTasks[0].VisibilityTimestamp)
		s.Equal(int64(1), utTasks[0].EventID)
	})
}

// TestApplyWorkflowExecutionStartedEvent_TimeSkippingConfig verifies that when a
// WorkflowExecutionStarted event carrying TimeSkippingConfig is replayed (e.g. during
// reset, conflict resolution, or replication), the config is persisted onto
// executionInfo.TimeSkippingInfo. This is the code path exercised by all mutable-state
// rebuild flows.
func (s *mutableStateSuite) TestApplyWorkflowExecutionStartedEvent_TimeSkippingConfig() {
	inputConfig := &commonpb.TimeSkippingConfig{
		Enabled:           true,
		FastForwardConfig: &commonpb.FastForwardConfig{Duration: durationpb.New(time.Hour)}}

	testCases := []struct {
		name                         string
		timeSkippingConfig           *commonpb.TimeSkippingConfig
		timeSkippingStatePropagation *commonpb.TimeSkippingStatePropagation
		wantTSInfoNil                bool
		wantConfig                   *commonpb.TimeSkippingConfig
		wantAccum                    time.Duration
	}{
		{
			name:               "with config",
			timeSkippingConfig: inputConfig,
			wantConfig:         inputConfig,
		},
		{
			name:          "without config and no inherited skip",
			wantTSInfoNil: true,
		},
		{
			// A child that opted out of config propagation arrives with a nil config but a
			// positive InitialSkippedDuration: virtual time must still be seeded.
			name: "nil config with inherited virtual time",
			timeSkippingStatePropagation: &commonpb.TimeSkippingStatePropagation{
				InitialSkippedDuration: durationpb.New(2 * time.Hour),
			},
			wantConfig: nil,
			wantAccum:  2 * time.Hour,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

			execution := &commonpb.WorkflowExecution{
				WorkflowId: tests.WorkflowID,
				RunId:      tests.RunID,
			}
			startEvent := &historypb.HistoryEvent{
				EventId:   common.FirstEventID,
				EventTime: timestamppb.New(time.Now().UTC()),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
					WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
						WorkflowType:                 &commonpb.WorkflowType{Name: "test-workflow-type"},
						TaskQueue:                    &taskqueuepb.TaskQueue{Name: "test-task-queue"},
						WorkflowRunTimeout:           durationpb.New(100 * time.Second),
						WorkflowTaskTimeout:          durationpb.New(10 * time.Second),
						FirstExecutionRunId:          tests.RunID,
						TimeSkippingConfig:           tc.timeSkippingConfig,
						TimeSkippingStatePropagation: tc.timeSkippingStatePropagation,
					},
				},
			}

			err := s.mutableState.ApplyWorkflowExecutionStartedEvent(
				nil,
				execution,
				uuid.NewString(),
				startEvent,
			)
			s.NoError(err)

			tsi := s.mutableState.executionInfo.GetTimeSkippingInfo()
			if tc.wantTSInfoNil {
				s.Nil(tsi)
				return
			}
			s.Require().NotNil(tsi)
			s.True(proto.Equal(tc.wantConfig, tsi.GetConfig()))
			s.Equal(tc.wantAccum, tsi.GetAccumulatedSkippedDuration().AsDuration())
		})
	}
}

func (s *mutableStateSuite) TestApplyWorkflowExecutionOptionsUpdatedEvent_TimeSkippingConfig() {
	initialConfig := &commonpb.TimeSkippingConfig{
		Enabled:           true,
		FastForwardConfig: &commonpb.FastForwardConfig{Duration: durationpb.New(time.Hour)}}
	updatedConfig := &commonpb.TimeSkippingConfig{
		Enabled:           true,
		FastForwardConfig: &commonpb.FastForwardConfig{Duration: durationpb.New(2 * time.Hour)}}

	testCases := []struct {
		name              string
		existing          *commonpb.TimeSkippingConfig
		eventConfig       *commonpb.TimeSkippingConfig
		wantConfig        *commonpb.TimeSkippingConfig
		updatedFlag       bool
		wantInfoIsNil     bool
		targetTimeRenewal bool
	}{
		{
			name:              "sets when none exists",
			existing:          nil,
			eventConfig:       initialConfig,
			wantConfig:        initialConfig,
			updatedFlag:       true,
			targetTimeRenewal: true,
		},
		{
			name:              "overwrites existing",
			existing:          initialConfig,
			eventConfig:       updatedConfig,
			wantConfig:        updatedConfig,
			updatedFlag:       true,
			targetTimeRenewal: true,
		},
		{
			name:              "nil with updated flag set to false",
			existing:          initialConfig,
			eventConfig:       nil,
			wantConfig:        initialConfig,
			wantInfoIsNil:     false,
			targetTimeRenewal: false,
			updatedFlag:       false,
		},
		{
			name:              "nil with updated flag set to true",
			existing:          initialConfig,
			eventConfig:       nil,
			wantConfig:        nil,
			wantInfoIsNil:     false,
			targetTimeRenewal: true, // nil config clears FastForwardInfo, so target time changes from timestamp → nil
			updatedFlag:       true,
		},
		{
			name:              "same config will trigger target time renewal",
			existing:          initialConfig,
			eventConfig:       initialConfig,
			wantInfoIsNil:     false,
			targetTimeRenewal: true,
			wantConfig:        initialConfig,
			updatedFlag:       true,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			// first init the existing TSC to get the TSI
			initialEvent := &historypb.HistoryEvent{
				EventId:   int64(2),
				EventTime: timestamppb.New(time.Now().UTC()),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
				Attributes: &historypb.HistoryEvent_WorkflowExecutionOptionsUpdatedEventAttributes{
					WorkflowExecutionOptionsUpdatedEventAttributes: &historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
						TimeSkippingConfig:        tc.existing,
						TimeSkippingConfigUpdated: true, // always set to true for initial event
					},
				},
			}
			err := s.mutableState.ApplyWorkflowExecutionOptionsUpdatedEvent(initialEvent)
			s.NoError(err)
			initialTSI := common.CloneProto(s.mutableState.executionInfo.GetTimeSkippingInfo())
			// apply the event config
			updatedEvent := &historypb.HistoryEvent{
				EventId:   int64(3),
				EventTime: timestamppb.New(time.Now().UTC()),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
				Attributes: &historypb.HistoryEvent_WorkflowExecutionOptionsUpdatedEventAttributes{
					WorkflowExecutionOptionsUpdatedEventAttributes: &historypb.WorkflowExecutionOptionsUpdatedEventAttributes{
						TimeSkippingConfig:        tc.eventConfig,
						TimeSkippingConfigUpdated: tc.updatedFlag,
					},
				},
			}
			err = s.mutableState.ApplyWorkflowExecutionOptionsUpdatedEvent(updatedEvent)
			s.NoError(err)
			updatedTSI := s.mutableState.executionInfo.GetTimeSkippingInfo()

			if tc.wantConfig != nil {
				s.True(proto.Equal(tc.wantConfig, updatedTSI.GetConfig()))
			}
			if tc.wantInfoIsNil {
				s.Nil(updatedTSI)
			} else {
				if tc.targetTimeRenewal {
					s.NotEqual(initialTSI.GetFastForwardInfo().GetTargetTime(), updatedTSI.GetFastForwardInfo().GetTargetTime())
				} else {
					s.Equal(initialTSI.GetFastForwardInfo().GetTargetTime(), updatedTSI.GetFastForwardInfo().GetTargetTime())
				}
			}
		})
	}
}

func TestGenerateActivityCancelCommandsForClose(t *testing.T) {
	t.Parallel()

	startedClock := &clockspb.VectorClock{ShardId: 1, Clock: 100}

	testCases := []struct {
		name            string
		featureEnabled  bool
		standby         bool // simulate running on a standby (non-active) cluster
		activities      map[int64]*persistencespb.ActivityInfo
		expectedQueues  map[string]int // controlQueue -> expected command count
		expectedNoTasks bool
	}{
		{
			name:           "activities with control queue and started clock",
			featureEnabled: true,
			activities: map[int64]*persistencespb.ActivityInfo{
				1: {
					ScheduledEventId:       1,
					ActivityId:             "act-1",
					ActivityType:           &commonpb.ActivityType{Name: "type1"},
					WorkerControlTaskQueue: "control-queue-1",
					StartedClock:           startedClock,
					Attempt:                1,
				},
			},
			expectedQueues: map[string]int{"control-queue-1": 1},
		},
		{
			name:           "skips activities without control queue",
			featureEnabled: true,
			activities: map[int64]*persistencespb.ActivityInfo{
				1: {
					ScheduledEventId: 1,
					ActivityId:       "act-1",
					ActivityType:     &commonpb.ActivityType{Name: "type1"},
					StartedClock:     startedClock,
					Attempt:          1,
				},
			},
			expectedNoTasks: true,
		},
		{
			name:           "skips activities without started clock",
			featureEnabled: true,
			activities: map[int64]*persistencespb.ActivityInfo{
				1: {
					ScheduledEventId:       1,
					ActivityId:             "act-1",
					ActivityType:           &commonpb.ActivityType{Name: "type1"},
					WorkerControlTaskQueue: "control-queue-1",
					Attempt:                1,
				},
			},
			expectedNoTasks: true,
		},
		{
			name:           "multiple activities batched by control queue",
			featureEnabled: true,
			activities: map[int64]*persistencespb.ActivityInfo{
				1: {
					ScheduledEventId:       1,
					ActivityId:             "act-1",
					ActivityType:           &commonpb.ActivityType{Name: "type1"},
					WorkerControlTaskQueue: "queue-A",
					StartedClock:           startedClock,
					Attempt:                1,
				},
				2: {
					ScheduledEventId:       2,
					ActivityId:             "act-2",
					ActivityType:           &commonpb.ActivityType{Name: "type2"},
					WorkerControlTaskQueue: "queue-A",
					StartedClock:           startedClock,
					Attempt:                1,
				},
				3: {
					ScheduledEventId:       3,
					ActivityId:             "act-3",
					ActivityType:           &commonpb.ActivityType{Name: "type3"},
					WorkerControlTaskQueue: "queue-B",
					StartedClock:           startedClock,
					Attempt:                1,
				},
			},
			expectedQueues: map[string]int{"queue-A": 2, "queue-B": 1},
		},
		{
			name:           "feature flag disabled - no tasks generated",
			featureEnabled: false,
			activities: map[int64]*persistencespb.ActivityInfo{
				1: {
					ScheduledEventId:       1,
					ActivityId:             "act-1",
					ActivityType:           &commonpb.ActivityType{Name: "type1"},
					WorkerControlTaskQueue: "control-queue-1",
					StartedClock:           startedClock,
					Attempt:                1,
				},
			},
			expectedNoTasks: true,
		},
		{
			name:           "standby cluster - no tasks generated",
			featureEnabled: true,
			standby:        true,
			activities: map[int64]*persistencespb.ActivityInfo{
				1: {
					ScheduledEventId:       1,
					ActivityId:             "act-1",
					ActivityType:           &commonpb.ActivityType{Name: "type1"},
					WorkerControlTaskQueue: "control-queue-1",
					StartedClock:           startedClock,
					Attempt:                1,
				},
			},
			expectedNoTasks: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockEventsCache := events.NewMockCache(ctrl)
			mockConfig := tests.NewDynamicConfig()
			mockConfig.EnableCancelActivityWorkerCommand = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.featureEnabled)

			mockShard := shard.NewTestContext(
				ctrl,
				&persistencespb.ShardInfo{ShardId: 0, RangeId: 1},
				mockConfig,
			)
			defer mockShard.StopForTest()
			reg := hsm.NewRegistry()
			require.NoError(t, RegisterStateMachine(reg))
			require.NoError(t, callbacks.RegisterStateMachine(reg))
			require.NoError(t, nexusoperations.RegisterStateMachines(reg))
			mockShard.SetStateMachineRegistry(reg)
			mockShard.SetEventsCacheForTesting(mockEventsCache)

			namespaceEntry := tests.GlobalNamespaceEntry
			mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceByID(tests.NamespaceID).Return(namespaceEntry, nil).AnyTimes()
			activeCluster := cluster.TestCurrentClusterName
			if tc.standby {
				activeCluster = cluster.TestAlternativeClusterName
			}
			mockShard.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(gomock.Any(), gomock.Any()).Return(activeCluster).AnyTimes()
			mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
			mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()

			ms := NewMutableState(mockShard, mockEventsCache, log.NewTestLogger(), namespaceEntry, tests.WorkflowID, tests.RunID, time.Now().UTC())
			ms.pendingActivityInfoIDs = tc.activities

			err := ms.GenerateActivityCancelCommandsForClose()
			require.NoError(t, err)

			if tc.expectedNoTasks {
				require.Empty(t, ms.InsertTasks[tasks.CategoryOutbound])
				return
			}

			// Verify tasks were generated by checking outbound task messages
			var workerCommandTasks []*tasks.WorkerCommandsTask
			for _, task := range ms.InsertTasks[tasks.CategoryOutbound] {
				if wct, ok := task.(*tasks.WorkerCommandsTask); ok {
					workerCommandTasks = append(workerCommandTasks, wct)
				}
			}

			// Verify each expected queue got the right number of commands
			tasksByQueue := make(map[string]int)
			for _, wct := range workerCommandTasks {
				tasksByQueue[wct.Destination] = len(wct.Commands)
			}
			require.Equal(t, tc.expectedQueues, tasksByQueue)
		})
	}
}

func (s *mutableStateSuite) TestToLogicalTimeWithCurrentTimeSkippingOffset() {
	physicalTime := time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		info     *persistencespb.TimeSkippingInfo
		input    time.Time
		expected time.Time
	}{
		{name: "no time skipping info", input: physicalTime, expected: physicalTime},
		{name: "no skipped duration", info: &persistencespb.TimeSkippingInfo{}, input: physicalTime, expected: physicalTime},
		{
			name: "disabled time skipping retains offset",
			info: &persistencespb.TimeSkippingInfo{
				Config:                     &commonpb.TimeSkippingConfig{Enabled: false},
				AccumulatedSkippedDuration: durationpb.New(time.Hour),
			},
			input:    physicalTime,
			expected: physicalTime.Add(time.Hour),
		},
		{
			name: "zero time remains unset",
			info: &persistencespb.TimeSkippingInfo{AccumulatedSkippedDuration: durationpb.New(time.Hour)},
		},
	} {
		s.Run(tc.name, func() {
			s.mutableState.executionInfo.TimeSkippingInfo = tc.info
			s.Equal(tc.expected, s.mutableState.ToLogicalTimeWithCurrentTimeSkippingOffset(tc.input))
			s.Equal(tc.input, s.mutableState.ToPhysicalTimeWithCurrentTimeSkippingOffset(s.mutableState.ToLogicalTimeWithCurrentTimeSkippingOffset(tc.input)))
		})
	}
	s.Run("uses updated offset", func() {
		info := &persistencespb.TimeSkippingInfo{AccumulatedSkippedDuration: durationpb.New(time.Hour)}
		s.mutableState.executionInfo.TimeSkippingInfo = info
		s.Equal(physicalTime.Add(time.Hour), s.mutableState.ToLogicalTimeWithCurrentTimeSkippingOffset(physicalTime))
		info.AccumulatedSkippedDuration = durationpb.New(2 * time.Hour)
		s.Equal(physicalTime.Add(2*time.Hour), s.mutableState.ToLogicalTimeWithCurrentTimeSkippingOffset(physicalTime))
	})
}

// TestToPhysicalTimeWithCurrentTimeSkippingOffset covers both skipped and unskipped executions.
func (s *mutableStateSuite) TestToPhysicalTimeWithCurrentTimeSkippingOffset() {
	logicalTime := time.Date(2026, 5, 4, 12, 0, 0, 0, time.UTC)
	s.Run("IdentityWhenTimeSkippingInfoNil", func() {
		s.mutableState.executionInfo.TimeSkippingInfo = nil
		s.Equal(logicalTime, s.mutableState.ToPhysicalTimeWithCurrentTimeSkippingOffset(logicalTime))
	})
	s.Run("IdentityWhenTimeSkippingInfoWithNilAccumulatedSkippedDuration", func() {
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			Config: &commonpb.TimeSkippingConfig{Enabled: true},
		}
		s.Equal(logicalTime, s.mutableState.ToPhysicalTimeWithCurrentTimeSkippingOffset(logicalTime))
	})
	s.Run("SubtractsAccumulatedSkip", func() {
		accum := time.Hour
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			Config:                     &commonpb.TimeSkippingConfig{Enabled: false},
			AccumulatedSkippedDuration: durationpb.New(accum),
		}
		s.Equal(logicalTime.Add(-accum), s.mutableState.ToPhysicalTimeWithCurrentTimeSkippingOffset(logicalTime))
	})
	s.Run("ZeroInputReturnedUnchangedEvenUnderSkip", func() {
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			Config:                     &commonpb.TimeSkippingConfig{Enabled: true},
			AccumulatedSkippedDuration: durationpb.New(time.Hour),
		}
		s.True(s.mutableState.ToPhysicalTimeWithCurrentTimeSkippingOffset(time.Time{}).IsZero())
	})
	s.Run("RoundTripsWithNowYieldsPhysicalTime", func() {
		// The defining contract of the logical-time frame: ToPhysicalTimeWithCurrentTimeSkippingOffset ∘ Now is
		// the identity to physical time. AddTasks relies on this to stamp timer
		// VisibilityTimestamps that fire at the right physical time after a skip.
		fixedBase := time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)
		ts := clock.NewEventTimeSource()
		ts.Update(fixedBase)
		s.mutableState.timeSource = ts
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			AccumulatedSkippedDuration: durationpb.New(2 * time.Hour),
		}
		s.mutableState.wrapTimeSourceWithTimeSkipping()

		s.Equal(fixedBase, s.mutableState.ToPhysicalTimeWithCurrentTimeSkippingOffset(s.mutableState.Now()))
	})
	s.Run("PastLogicalTimeStillSubtractsAccumulated", func() {
		// The conversion always uses the current offset, even for a past input.
		accum := 4 * time.Hour
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			AccumulatedSkippedDuration: durationpb.New(accum),
		}
		past := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
		s.Equal(past.Add(-accum), s.mutableState.ToPhysicalTimeWithCurrentTimeSkippingOffset(past))
	})
	s.Run("ToPhysicalTimeDoesNotMutateState", func() {
		ts := clock.NewEventTimeSource()
		ts.Update(time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC))
		s.mutableState.timeSource = ts
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			AccumulatedSkippedDuration: durationpb.New(time.Hour),
		}

		tsiBefore := proto.Clone(s.mutableState.executionInfo.TimeSkippingInfo).(*persistencespb.TimeSkippingInfo)
		nowBefore := s.mutableState.timeSource.Now()

		_ = s.mutableState.ToPhysicalTimeWithCurrentTimeSkippingOffset(logicalTime)

		s.Equal(nowBefore, s.mutableState.timeSource.Now())
		s.True(proto.Equal(tsiBefore, s.mutableState.executionInfo.TimeSkippingInfo))
	})
}

// TestMutableStateImpl_Now tests ms.Now() exhaustively as this function is also used by executions that don't
// use time skipping and need to be tested thoroughly.
func (s *mutableStateSuite) TestMutableStateImpl_Now() {
	fixedBase := time.Date(2026, 7, 1, 8, 0, 0, 0, time.UTC)
	fixedTimeSource := func() *clock.EventTimeSource {
		ts := clock.NewEventTimeSource()
		ts.Update(fixedBase)
		return ts
	}

	s.Run("UnwrappedReturnsWallClock", func() {
		s.mutableState.timeSource = fixedTimeSource()
		s.mutableState.executionInfo.TimeSkippingInfo = nil
		s.Equal(fixedBase, s.mutableState.Now())
	})

	s.Run("WrappedWithoutTSIReturnsWallClock", func() {
		// Wrapper installed but no TSI → zero offset, virtual == wall.
		s.mutableState.timeSource = fixedTimeSource()
		s.mutableState.executionInfo.TimeSkippingInfo = nil
		s.mutableState.wrapTimeSourceWithTimeSkipping()
		s.Equal(fixedBase, s.mutableState.Now())
	})

	s.Run("WrappedWithAccumulatedReturnsVirtual", func() {
		const skip = 3 * time.Hour
		s.mutableState.timeSource = fixedTimeSource()
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			AccumulatedSkippedDuration: durationpb.New(skip),
		}
		s.mutableState.wrapTimeSourceWithTimeSkipping()
		s.Equal(fixedBase.Add(skip), s.mutableState.Now())
	})

	s.Run("LiveClosureTracksAccumulatedMutation", func() {
		// Per spec: the wrapper reads the offset lazily on every call. Mutating
		// AccumulatedSkippedDuration in place (as the transition apply path does)
		// must be observed by subsequent Now() calls without re-wrapping.
		const (
			initial = time.Hour
			grown   = 4 * time.Hour
		)
		s.mutableState.timeSource = fixedTimeSource()
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			AccumulatedSkippedDuration: durationpb.New(initial),
		}
		s.mutableState.wrapTimeSourceWithTimeSkipping()
		s.Equal(fixedBase.Add(initial), s.mutableState.Now())

		s.mutableState.executionInfo.TimeSkippingInfo.AccumulatedSkippedDuration = durationpb.New(grown)
		s.Equal(fixedBase.Add(grown), s.mutableState.Now())
	})

	s.Run("DisabledConfigStillReturnsVirtualWhenAccumulated", func() {
		// AccumulatedSkippedDuration is preserved when Config.Enabled is flipped
		// off mid-run; Now() must continue returning virtual time so already-stamped
		// virtual timestamps remain coherent.
		const skip = time.Hour
		s.mutableState.timeSource = fixedTimeSource()
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			Config:                     &commonpb.TimeSkippingConfig{Enabled: false},
			AccumulatedSkippedDuration: durationpb.New(skip),
		}
		s.mutableState.wrapTimeSourceWithTimeSkipping()
		s.Equal(fixedBase.Add(skip), s.mutableState.Now())
	})
}

func (s *mutableStateSuite) TestUpdateActivityProgress_HeartbeatCountMetric() {
	ai := &persistencespb.ActivityInfo{ScheduledEventId: 1, Version: 1}
	s.mutableState.pendingActivityInfoIDs[1] = ai
	nsName := s.namespaceEntry.Name().String()

	counterKey := func(hasDetails string) string {
		return "test.activity_heartbeat_count+has_details=" + hasDetails + ",namespace=" + nsName + ",operation=RecordActivityTaskHeartbeat,service_name=history"
	}

	// Heartbeat with details.
	s.mutableState.UpdateActivityProgress(ai, &workflowservice.RecordActivityTaskHeartbeatRequest{
		Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("progress")}}},
	})
	s.Contains(s.testScope.Snapshot().Counters(), counterKey("true"))

	// Heartbeat without details.
	s.mutableState.UpdateActivityProgress(ai, &workflowservice.RecordActivityTaskHeartbeatRequest{})
	s.Contains(s.testScope.Snapshot().Counters(), counterKey("false"))
}

// scheduleCompletedWFTForBatchIDTest puts the suite's mutable state into a
// configuration where the next Add*Event call lands in its own size-rolled
// batch, then completes a WFT and returns the WFT-completed event
//
// MaximumEventBatchSizeInBytes=1 forces every event into its own batch, so
// the next event's correct batchID equals its own EventID — distinct from
// completedEvent.GetEventId(), making the buggy behavior observable.
func (s *mutableStateSuite) scheduleCompletedWFTForBatchIDTest() (
	*taskqueuepb.TaskQueue,
	*historypb.HistoryEvent,
) {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.mockConfig.MaximumEventBatchSizeInBytes = dynamicconfig.GetIntPropertyFn(1)

	tq := &taskqueuepb.TaskQueue{Name: "tq"}
	s.createVersionedMutableStateWithCompletedWFT(tq)

	wft, err := s.mutableState.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, wft, err = s.mutableState.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID, "", tq, "",
		worker_versioning.StampFromBuildId("b1"),
		nil, nil, false, nil, 0,
		"",
		nil,
	)
	s.NoError(err)
	completedEvent, err := s.mutableState.AddWorkflowTaskCompletedEvent(
		wft, &workflowservice.RespondWorkflowTaskCompletedRequest{}, workflowTaskCompletionLimits,
	)
	s.NoError(err)
	return tq, completedEvent
}

func (s *mutableStateSuite) TestAddActivityTaskScheduledEvent_ScheduledEventBatchID() {
	tq, completedEvent := s.scheduleCompletedWFTForBatchIDTest()

	event, activityInfo, err := s.mutableState.AddActivityTaskScheduledEvent(
		completedEvent.GetEventId(),
		&commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId:   "act-1",
			ActivityType: &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:    tq,
		},
		true,
	)
	s.NoError(err)
	s.Equal(event.GetEventId(), activityInfo.ScheduledEventBatchId)
}

func (s *mutableStateSuite) TestGenerateEventLoadToken_MultiBatch() {
	_, completedEvent := s.scheduleCompletedWFTForBatchIDTest()

	event := s.mutableState.AddHistoryEvent(enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, func(he *historypb.HistoryEvent) {
		he.Attributes = &historypb.HistoryEvent_NexusOperationScheduledEventAttributes{
			NexusOperationScheduledEventAttributes: &historypb.NexusOperationScheduledEventAttributes{
				Endpoint:                     "endpoint",
				Service:                      "service",
				Operation:                    "operation",
				Input:                        &commonpb.Payload{Data: []byte("input")},
				WorkflowTaskCompletedEventId: completedEvent.GetEventId(),
			},
		}
	})

	token, err := s.mutableState.GenerateEventLoadToken(event)
	s.NoError(err)

	ref := &tokenspb.HistoryEventRef{}
	s.NoError(proto.Unmarshal(token, ref))
	s.Equal(event.GetEventId(), ref.EventId)
	// The event rolled into its own batch, so the token must reference that batch,
	// not the batch of the WFT-completed event that added this command.
	s.Equal(event.GetEventId(), ref.EventBatchId)
	s.NotEqual(completedEvent.GetEventId(), ref.EventBatchId)
}

func (s *mutableStateSuite) TestAddCompletedWorkflowEvent_CompletionEventBatchID() {
	_, completedEvent := s.scheduleCompletedWFTForBatchIDTest()

	event, err := s.mutableState.AddCompletedWorkflowEvent(
		completedEvent.GetEventId(),
		&commandpb.CompleteWorkflowExecutionCommandAttributes{},
		"",
	)
	s.NoError(err)
	s.Equal(event.GetEventId(), s.mutableState.GetExecutionInfo().CompletionEventBatchId)
}

func (s *mutableStateSuite) TestAddWorkflowExecutionCanceledEvent_CompletionEventBatchID() {
	_, completedEvent := s.scheduleCompletedWFTForBatchIDTest()

	event, err := s.mutableState.AddWorkflowExecutionCanceledEvent(
		completedEvent.GetEventId(),
		&commandpb.CancelWorkflowExecutionCommandAttributes{},
	)
	s.NoError(err)
	s.Equal(event.GetEventId(), s.mutableState.GetExecutionInfo().CompletionEventBatchId)
}

func (s *mutableStateSuite) TestAddRequestCancelExternalWorkflowExecutionInitiatedEvent_InitiatedEventBatchID() {
	_, completedEvent := s.scheduleCompletedWFTForBatchIDTest()

	event, rci, err := s.mutableState.AddRequestCancelExternalWorkflowExecutionInitiatedEvent(
		completedEvent.GetEventId(),
		uuid.NewString(),
		&commandpb.RequestCancelExternalWorkflowExecutionCommandAttributes{},
		namespace.ID(uuid.NewString()),
	)
	s.NoError(err)
	s.Equal(event.GetEventId(), rci.InitiatedEventBatchId)
}

func (s *mutableStateSuite) TestAddSignalExternalWorkflowExecutionInitiatedEvent_InitiatedEventBatchID() {
	_, completedEvent := s.scheduleCompletedWFTForBatchIDTest()

	event, si, err := s.mutableState.AddSignalExternalWorkflowExecutionInitiatedEvent(
		completedEvent.GetEventId(),
		uuid.NewString(),
		&commandpb.SignalExternalWorkflowExecutionCommandAttributes{
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: tests.WorkflowID,
				RunId:      tests.RunID,
			},
		},
		namespace.ID(uuid.NewString()),
	)
	s.NoError(err)
	s.Equal(event.GetEventId(), si.InitiatedEventBatchId)
}

func (s *mutableStateSuite) TestAddStartChildWorkflowExecutionInitiatedEvent_InitiatedEventBatchID() {
	_, completedEvent := s.scheduleCompletedWFTForBatchIDTest()

	event, ci, err := s.mutableState.AddStartChildWorkflowExecutionInitiatedEvent(
		completedEvent.GetEventId(),
		&commandpb.StartChildWorkflowExecutionCommandAttributes{},
		namespace.ID(uuid.NewString()),
	)
	s.NoError(err)
	s.Equal(event.GetEventId(), ci.InitiatedEventBatchId)
}

func (s *mutableStateSuite) TestAddTimeoutWorkflowEvent_CompletionEventBatchID() {
	s.scheduleCompletedWFTForBatchIDTest()

	event, err := s.mutableState.AddTimeoutWorkflowEvent(
		enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET,
		"",
	)
	s.NoError(err)
	s.Equal(event.GetEventId(), s.mutableState.GetExecutionInfo().CompletionEventBatchId)
}

func (s *mutableStateSuite) TestAddWorkflowExecutionTerminatedEvent_CompletionEventBatchID() {
	s.scheduleCompletedWFTForBatchIDTest()

	event, err := s.mutableState.AddWorkflowExecutionTerminatedEvent(
		"some reason", nil, "identity", false, nil,
	)
	s.NoError(err)
	s.Equal(event.GetEventId(), s.mutableState.GetExecutionInfo().CompletionEventBatchId)
}

func (s *mutableStateSuite) TestAddContinueAsNewEvent_CompletionEventBatchID() {
	_, completedEvent := s.scheduleCompletedWFTForBatchIDTest()

	s.mockEventsCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&historypb.HistoryEvent{}, nil).AnyTimes()

	event, _, err := s.mutableState.AddContinueAsNewEvent(
		context.Background(),
		completedEvent.GetEventId(),
		"",
		&commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
			WorkflowRunTimeout: s.mutableState.GetExecutionInfo().WorkflowRunTimeout,
		},
		nil,
	)
	s.NoError(err)
	s.Equal(event.GetEventId(), s.mutableState.GetExecutionInfo().CompletionEventBatchId)
}

func (s *mutableStateSuite) TestFlagSkipDurationUpdateInPassive() {
	timeSkippingVT := func(count int64) *persistencespb.VersionedTransition {
		return &persistencespb.VersionedTransition{TransitionCount: count}
	}

	s.Run("NilSafeForExecutionsWithoutTimeSkipping", func() {
		mockChasmTree := historyi.NewMockChasmTree(s.controller)
		mockChasmTree.EXPECT().ArchetypeID().Return(chasm.ArchetypeID(1234)).Times(1)
		mockChasmTree.EXPECT().MarkTotalTimeSkippedUpdatedInPassive().Times(0)
		s.mutableState.chasmTree = mockChasmTree
		s.mutableState.executionInfo.TimeSkippingInfo = nil

		s.NotPanics(func() {
			// Mirrors the pre-sync capture done in ApplyMutation/ApplySnapshot.
			prevTimeSkippingVT := s.mutableState.executionInfo.GetTimeSkippingInfo().GetLastUpdateVersionedTransition()
			s.Nil(prevTimeSkippingVT)
			s.mutableState.flagSkipDurationUpdateInPassive(prevTimeSkippingVT, 0)
		})
	})

	s.Run("NilSafeForNewlyInitializedTimeSkippingWithNoSkip", func() {
		mockChasmTree := historyi.NewMockChasmTree(s.controller)
		mockChasmTree.EXPECT().ArchetypeID().Return(chasm.ArchetypeID(1234)).Times(1)
		mockChasmTree.EXPECT().MarkTotalTimeSkippedUpdatedInPassive().Times(0)
		s.mutableState.chasmTree = mockChasmTree

		// Pre-sync: no TimeSkippingInfo, so the captured VT is nil. Capture as ApplyMutation/ApplySnapshot do.
		s.mutableState.executionInfo.TimeSkippingInfo = nil
		prevTimeSkippingVT := s.mutableState.executionInfo.GetTimeSkippingInfo().GetLastUpdateVersionedTransition()
		preAccumulatedSkipDuration := s.mutableState.accumulatedSkippedDuration()

		// Post-sync: TimeSkippingInfo appears, but accumulated skip remains unchanged.
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			LastUpdateVersionedTransition: timeSkippingVT(1),
		}
		s.mutableState.flagSkipDurationUpdateInPassive(prevTimeSkippingVT, preAccumulatedSkipDuration)
	})

	s.Run("UnchangedVersionedTransitionDoesNotFlag", func() {
		mockChasmTree := historyi.NewMockChasmTree(s.controller)
		mockChasmTree.EXPECT().ArchetypeID().Return(chasm.ArchetypeID(1234)).Times(1)
		mockChasmTree.EXPECT().MarkTotalTimeSkippedUpdatedInPassive().Times(0)
		s.mutableState.chasmTree = mockChasmTree
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			LastUpdateVersionedTransition: timeSkippingVT(5),
		}
		s.mutableState.flagSkipDurationUpdateInPassive(timeSkippingVT(5), 0)
	})

	s.Run("AdvancedVersionedTransitionFlags", func() {
		mockChasmTree := historyi.NewMockChasmTree(s.controller)
		mockChasmTree.EXPECT().ArchetypeID().Return(chasm.ArchetypeID(1234)).AnyTimes()
		mockChasmTree.EXPECT().MarkTotalTimeSkippedUpdatedInPassive().Times(1)
		s.mutableState.chasmTree = mockChasmTree
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			LastUpdateVersionedTransition: timeSkippingVT(6),
			AccumulatedSkippedDuration:    durationpb.New(time.Hour),
		}
		// VT advanced and accumulated skip grew from 0 → 1h in this delta.
		s.mutableState.flagSkipDurationUpdateInPassive(timeSkippingVT(5), 0)
	})

	s.Run("NotEffectiveForWorkflowsWithNoNexus", func() {
		s.mutableState.chasmTree = NoopChasmTree
		s.True(s.mutableState.IsWorkflow())
		s.False(s.mutableState.ChasmEnabled())
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			LastUpdateVersionedTransition: timeSkippingVT(6),
			AccumulatedSkippedDuration:    durationpb.New(time.Hour),
		}

		s.mutableState.flagSkipDurationUpdateInPassive(timeSkippingVT(5), 0)
		s.Empty(s.mutableState.PopTasks())
	})

	s.Run("EffectiveForWorkflowsWithNexus", func() {
		mockChasmTree := historyi.NewMockChasmTree(s.controller)
		mockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID).AnyTimes()
		mockChasmTree.EXPECT().MarkTotalTimeSkippedUpdatedInPassive().Times(1)
		s.mutableState.chasmTree = mockChasmTree
		s.True(s.mutableState.ChasmEnabled())
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			LastUpdateVersionedTransition: timeSkippingVT(6),
			AccumulatedSkippedDuration:    durationpb.New(time.Hour),
			Config:                        &commonpb.TimeSkippingConfig{Enabled: true},
			FastForwardInfo:               &persistencespb.FastForwardInfo{},
			FastForwardInfoLastUpdateVersionedTransition: timeSkippingVT(6),
		}
		s.mutableState.executionInfo.TimeSkippingInfo.FastForwardInfo.TargetTime = timestamppb.New(s.mutableState.Now().Add(time.Hour))
		// VT advanced and accumulated skip grew from 0 → 1h in this delta.
		s.mutableState.flagSkipDurationUpdateInPassive(timeSkippingVT(5), 0)
		s.Empty(s.mutableState.PopTasks(), "TaskRefresher generates the Workflow fast-forward timer")
	})

	s.Run("NonWorkflowAddsPendingFastForwardTimer", func() {
		mockChasmTree := historyi.NewMockChasmTree(s.controller)
		mockChasmTree.EXPECT().ArchetypeID().Return(chasm.SchedulerArchetypeID).AnyTimes()
		mockChasmTree.EXPECT().MarkTotalTimeSkippedUpdatedInPassive().Times(1)
		s.mutableState.chasmTree = mockChasmTree
		s.mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
			LastUpdateVersionedTransition: timeSkippingVT(6),
			AccumulatedSkippedDuration:    durationpb.New(time.Hour),
			Config:                        &commonpb.TimeSkippingConfig{Enabled: true},
			FastForwardInfo:               &persistencespb.FastForwardInfo{},
			FastForwardInfoLastUpdateVersionedTransition: timeSkippingVT(6),
		}
		s.mutableState.executionInfo.TimeSkippingInfo.FastForwardInfo.TargetTime = timestamppb.New(s.mutableState.Now().Add(time.Hour))
		s.mutableState.flagSkipDurationUpdateInPassive(timeSkippingVT(5), 0)
		s.Len(s.mutableState.PopTasks()[tasks.CategoryTimer], 1)
	})
}

func (s *mutableStateSuite) TestCloseTransactionMarkChasmWorkflowDirtyOnClose() {
	// newChasmTree installs a real workflow CHASM tree whose initial state is already persisted, so any
	// dirtiness observed afterwards comes from the hook under test.
	newChasmTree := func(withOperation, withActivity bool) *chasm.Node {
		registry := chasm.NewRegistry(s.logger)
		s.NoError(registry.Register(&chasm.CoreLibrary{}))
		s.NoError(registry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry())))
		s.NoError(registry.Register(chasmnexus.NewNilLibrary()))
		s.NoError(registry.Register(chasmactivity.NewNilLibrary()))

		tree := chasm.NewEmptyTree(registry, s.mutableState, chasm.DefaultPathEncoder, s.logger, metrics.NoopMetricsHandler)
		s.mutableState.chasmTree = tree

		mutableCtx := chasm.NewMutableContext(context.Background(), tree)
		wf := chasmworkflow.NewWorkflow(mutableCtx, chasm.NewMSPointer(s.mutableState))
		if withOperation {
			op := chasmnexus.NewOperation(&nexusoperationpb.OperationState{})
			wf.Operations = chasm.Map[int64, *chasmnexus.Operation]{
				5: chasm.NewComponentField(mutableCtx, op),
			}
		}
		if withActivity {
			child := chasmactivity.NewEmbeddedActivity(mutableCtx, &commonpb.ActivityType{Name: "activity-type"}, timestamppb.New(time.Unix(100, 0)), &activitypb.ActivityOptions{HandoffOptions: &activitypb.HandoffOptions{}})
			wf.Activities = chasm.Map[int64, *chasmactivity.Activity]{5: chasm.NewComponentField(mutableCtx, child)}
		}
		s.NoError(tree.SetRootComponent(wf))
		_, err := tree.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.False(tree.IsStateDirty())
		return tree
	}

	setState := func(stateInDB, state enumsspb.WorkflowExecutionState) {
		s.mutableState.stateInDB = stateInDB
		s.mutableState.executionState.State = state
	}

	s.Run("ClosingWithOperationDirtiesTree", func() {
		tree := newChasmTree(true, false)
		setState(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED)

		s.NoError(s.mutableState.closeTransactionMarkChasmWorkflowDirtyOnClose(context.Background(), historyi.TransactionPolicyActive))
		s.True(tree.IsStateDirty())
	})

	s.Run("ClosingWithActivityDirtiesTree", func() {
		tree := newChasmTree(false, true)
		setState(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED)

		s.NoError(s.mutableState.closeTransactionMarkChasmWorkflowDirtyOnClose(context.Background(), historyi.TransactionPolicyActive))
		s.True(tree.IsStateDirty())
	})

	s.Run("ClosingWithoutOperationsSkipsWithoutSkipPersistence", func() {
		tree := newChasmTree(false, false)
		setState(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED)

		s.NoError(s.mutableState.closeTransactionMarkChasmWorkflowDirtyOnClose(context.Background(), historyi.TransactionPolicyActive))
		s.False(tree.IsStateDirty())
	})

	s.Run("ClosingWithoutOperationsDirtiesTreeWithSkipPersistence", func() {
		originalSkipPersistence := s.mockConfig.EnableCHASMSkipPersistence
		s.mockConfig.EnableCHASMSkipPersistence = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
		defer func() { s.mockConfig.EnableCHASMSkipPersistence = originalSkipPersistence }()

		tree := newChasmTree(false, false)
		setState(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED)

		s.NoError(s.mutableState.closeTransactionMarkChasmWorkflowDirtyOnClose(context.Background(), historyi.TransactionPolicyActive))
		s.True(tree.IsStateDirty())

		// The root's state is unchanged, so skip-persistence keeps it from being rewritten.
		mutation, err := tree.CloseTransaction(context.Background(), true)
		s.NoError(err)
		s.Empty(mutation.UpdatedNodes)
	})

	s.Run("StillRunning", func() {
		tree := newChasmTree(true, false)
		setState(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING)

		s.NoError(s.mutableState.closeTransactionMarkChasmWorkflowDirtyOnClose(context.Background(), historyi.TransactionPolicyActive))
		s.False(tree.IsStateDirty())
	})

	s.Run("AlreadyClosedInDB", func() {
		tree := newChasmTree(true, false)
		setState(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED)

		s.NoError(s.mutableState.closeTransactionMarkChasmWorkflowDirtyOnClose(context.Background(), historyi.TransactionPolicyActive))
		s.False(tree.IsStateDirty())
	})

	s.Run("PassivePolicy", func() {
		tree := newChasmTree(true, false)
		setState(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED)

		s.NoError(s.mutableState.closeTransactionMarkChasmWorkflowDirtyOnClose(context.Background(), historyi.TransactionPolicyPassive))
		s.False(tree.IsStateDirty())
	})

	s.Run("ChasmDisabled", func() {
		s.mutableState.chasmTree = &noopChasmTree{}
		setState(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED)

		s.NoError(s.mutableState.closeTransactionMarkChasmWorkflowDirtyOnClose(context.Background(), historyi.TransactionPolicyActive))
	})
}

/*
TestSingleSessionBindingReloadAndFailure tests binding across a task failure and mutable-state reload:
1. Bind the workflow to S, start its workflow task, and record a start-to-close timeout.
2. Reload mutable state and verify clearing stickiness leaves the exclusive destination intact.
3. Schedule the transient retry on S with the increased attempt and no schedule-to-start timer.
4. Start the retry on a replacement worker and verify its start-to-close timer is created.
*/
func (s *mutableStateSuite) TestSingleSessionBindingReloadAndFailure() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	ms := TestGlobalMutableState(s.mockShard, s.mockEventsCache, s.logger, tests.Version, tests.WorkflowID, tests.RunID)
	_, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowId: tests.WorkflowID, WorkflowType: &commonpb.WorkflowType{Name: "workflow"},
				TaskQueue:          &taskqueuepb.TaskQueue{Name: "foo"},
				WorkflowRunTimeout: durationpb.New(time.Hour), WorkflowTaskTimeout: durationpb.New(time.Second),
			},
		})
	s.Require().NoError(err)
	s.Require().NoError(ms.BindExclusiveWorker("S"))
	ms.executionInfo.DefaultWorkflowTaskTimeout = durationpb.New(time.Second)
	ms.executionInfo.WorkflowTaskAttempt = 1
	wt, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.Require().NoError(err)
	s.Equal("S", wt.TaskQueue.GetName())
	_, wt, err = ms.AddWorkflowTaskStartedEvent(wt.ScheduledEventID, "request", ms.CurrentTaskQueue(), "worker-1", nil, nil, nil, false, nil, 0, "", nil)
	s.Require().NoError(err)
	_, err = ms.AddWorkflowTaskTimedOutEvent(wt)
	s.Require().NoError(err)
	s.Equal(int32(2), ms.GetExecutionInfo().GetWorkflowTaskAttempt())
	s.Equal("S", ms.CurrentTaskQueue().GetName())
	_, _, err = ms.CloseTransactionAsSnapshot(context.Background(), historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	reloaded, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, tests.GlobalNamespaceEntry, ms.CloneToProto(), 123)
	s.Require().NoError(err)
	s.True(proto.Equal(ms.GetExecutionInfo().GetSessionState(), reloaded.GetExecutionInfo().GetSessionState()))
	s.Require().NoError(reloaded.UpdateCurrentVersion(tests.Version, false))
	reloaded.ClearStickyTaskQueue(historyi.StickyClearForStartedOffStickyQueue)
	s.Equal("S", reloaded.CurrentTaskQueue().GetName())
	s.Equal("S", reloaded.SessionWorkerQueue())
	wt, err = reloaded.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.Require().NoError(err)
	s.Equal("S", wt.TaskQueue.GetName())
	s.Equal("foo", reloaded.executionInfo.GetTaskQueue())
	s.True(reloaded.IsTransientWorkflowTask())
	failureCount := reloaded.GetExecutionInfo().GetWorkflowTaskAttemptsSinceLastSuccess()
	s.Equal(int32(1), failureCount)

	mutation, eventBatches, err := reloaded.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	s.Empty(eventBatches)
	s.Empty(mutation.Tasks[tasks.CategoryTimer])
	s.Require().Len(mutation.Tasks[tasks.CategoryTransfer], 1)
	transferTask, ok := mutation.Tasks[tasks.CategoryTransfer][0].(*tasks.WorkflowTask)
	s.Require().True(ok)
	s.Equal("S", transferTask.TaskQueue)
	s.Equal(wt.ScheduledEventID, transferTask.ScheduledEventID)
	s.Equal(int32(2), wt.Attempt)

	_, resumed, err := reloaded.AddWorkflowTaskStartedEvent(wt.ScheduledEventID, "replacement-request", reloaded.CurrentTaskQueue(), "worker-2", nil, nil, nil, false, nil, 0, "", nil)
	s.Require().NoError(err)
	s.True(reloaded.HasStartedWorkflowTask())
	s.Equal("S", resumed.TaskQueue.GetName())
	s.Equal(int32(2), resumed.Attempt)
	s.Equal(failureCount, reloaded.GetExecutionInfo().GetWorkflowTaskAttemptsSinceLastSuccess())
	mutation, _, err = reloaded.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	s.Require().Len(mutation.Tasks[tasks.CategoryTimer], 1)
	startedTimeout, ok := mutation.Tasks[tasks.CategoryTimer][0].(*tasks.WorkflowTaskTimeoutTask)
	s.Require().True(ok)
	s.Equal(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, startedTimeout.TimeoutType)
}

/*
TestSetStickyTaskQueuePreservesExclusiveBinding tests writes to a workflow bound to a single-session worker:
 1. Bind the workflow to the single-session worker S.
 2. The worker asks for its own queue S, or for another queue.
 3. Asking for S is a no-op; another queue fails with Internal. The binding, sticky queue S and the normal workflow
    task queue are kept every time.
*/
func TestSetStickyTaskQueuePreservesExclusiveBinding(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		queue   string
		wantErr bool
	}{
		{name: "same queue", queue: "S"},
		{name: "different queue", queue: "other", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ms := &MutableStateImpl{
				executionInfo:  &persistencespb.WorkflowExecutionInfo{TaskQueue: "foo"},
				namespaceEntry: tests.LocalNamespaceEntry, metricsHandler: metrics.NoopMetricsHandler,
				logger: log.NewNoopLogger(),
			}
			require.NoError(t, ms.BindExclusiveWorker("S"))

			err := ms.SetStickyTaskQueue(tc.queue, durationpb.New(time.Second))
			if tc.wantErr {
				var internal *serviceerror.Internal
				require.ErrorAs(t, err, &internal)
			} else {
				require.NoError(t, err)
			}

			require.True(t, ms.GetExecutionInfo().GetSessionState().GetExclusiveWorker())
			require.Equal(t, "S", ms.GetExecutionInfo().GetStickyTaskQueue())
			require.Nil(t, ms.GetExecutionInfo().GetStickyScheduleToStartTimeout())
			require.Equal(t, "foo", ms.GetExecutionInfo().GetTaskQueue())
		})
	}
}

/*
TestSetStickyTaskQueue tests the sticky writer for unbound workflows and workflows bound to a multi-session worker:
1. An unbound workflow takes any sticky queue and timeout, and a clear removes them, as for any sticky workflow.
2. A multi-session binding keeps its queue: the same queue is accepted without a timeout, a different one is ignored.
3. A clear for a binding move releases a multi-session binding.
*/
func TestSetStickyTaskQueue(t *testing.T) {
	t.Parallel()
	t.Run("unbound", func(t *testing.T) {
		t.Parallel()
		ms := &MutableStateImpl{executionInfo: &persistencespb.WorkflowExecutionInfo{TaskQueue: "foo"}}
		require.NoError(t, ms.SetStickyTaskQueue("W", durationpb.New(time.Second)))
		require.Equal(t, "W", ms.executionInfo.GetStickyTaskQueue())
		require.Equal(t, time.Second, ms.executionInfo.GetStickyScheduleToStartTimeout().AsDuration())
		require.Nil(t, ms.executionInfo.GetSessionState())
		require.Empty(t, ms.SessionWorkerQueue())
		ms.ClearStickyTaskQueue(historyi.StickyClearForStartedOffStickyQueue)
		require.Empty(t, ms.executionInfo.GetStickyTaskQueue())
		require.Nil(t, ms.executionInfo.GetStickyScheduleToStartTimeout())
		require.Nil(t, ms.executionInfo.GetSessionState())
	})
	t.Run("multi-session binding", func(t *testing.T) {
		t.Parallel()
		ms := &MutableStateImpl{executionInfo: &persistencespb.WorkflowExecutionInfo{TaskQueue: "foo"}}
		ms.setStickyTaskQueueAndBinding("X", durationpb.New(time.Second), &persistencespb.SessionState{})
		require.Nil(t, ms.executionInfo.GetStickyScheduleToStartTimeout())
		require.NoError(t, ms.SetStickyTaskQueue("X", durationpb.New(time.Second)))
		require.Equal(t, "X", ms.SessionWorkerQueue())
		require.Nil(t, ms.executionInfo.GetStickyScheduleToStartTimeout())
		require.NoError(t, ms.SetStickyTaskQueue("Y", durationpb.New(time.Second)))
		require.Equal(t, "X", ms.SessionWorkerQueue())
		ms.ClearStickyTaskQueue(historyi.StickyClearForStartedOffStickyQueue)
		require.Nil(t, ms.executionInfo.GetSessionState())
		require.Empty(t, ms.executionInfo.GetStickyTaskQueue())
		require.Empty(t, ms.SessionWorkerQueue())
	})
}

/*
TestClearStickyTaskQueue tests that the clear reason decides only what happens to a multi-session binding:
 1. A workflow that is not bound is cleared for every reason, as on main, and reports false when nothing was sticky.
 2. A multi-session binding is kept for a task failure, a disabled cache or a state rebuild, and released otherwise.
 3. A single-session binding is only cleared by an unbind (bound worker lost).
*/
func TestClearStickyTaskQueue(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		reason            historyi.StickyClearReason
		keepsMultiSession bool
	}{
		{name: "workflow task failure", reason: historyi.StickyClearForWorkflowTaskFailure, keepsMultiSession: true},
		{name: "cache disabled", reason: historyi.StickyClearForCacheDisabled, keepsMultiSession: true},
		{name: "state rebuild", reason: historyi.StickyClearForStateRebuild, keepsMultiSession: true},
		{name: "started off sticky queue", reason: historyi.StickyClearForStartedOffStickyQueue},
		{name: "bound worker lost", reason: historyi.StickyClearForBoundWorkerLost},
		{name: "versioning", reason: historyi.StickyClearForVersioning},
		{name: "reset sticky task queue", reason: historyi.StickyClearForResetStickyTaskQueue},
		{name: "workflow close", reason: historyi.StickyClearForWorkflowClose},
	} {
		reason, keepsMultiSession := tc.reason, tc.keepsMultiSession
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			nothingSticky := &MutableStateImpl{executionInfo: &persistencespb.WorkflowExecutionInfo{TaskQueue: "foo"}}
			require.False(t, nothingSticky.ClearStickyTaskQueue(reason))

			// Like main, a clear always writes for an unbound workflow, so a leftover timeout without a queue is dropped.
			danglingTimeout := &MutableStateImpl{executionInfo: &persistencespb.WorkflowExecutionInfo{
				TaskQueue: "foo", StickyScheduleToStartTimeout: durationpb.New(time.Second),
			}}
			require.False(t, danglingTimeout.ClearStickyTaskQueue(reason))
			require.Nil(t, danglingTimeout.executionInfo.GetStickyScheduleToStartTimeout())

			unbound := &MutableStateImpl{executionInfo: &persistencespb.WorkflowExecutionInfo{TaskQueue: "foo"}}
			require.NoError(t, unbound.SetStickyTaskQueue("W", durationpb.New(time.Second)))
			require.True(t, unbound.ClearStickyTaskQueue(reason))
			require.Empty(t, unbound.executionInfo.GetStickyTaskQueue())
			require.Nil(t, unbound.executionInfo.GetStickyScheduleToStartTimeout())

			multi := &MutableStateImpl{executionInfo: &persistencespb.WorkflowExecutionInfo{TaskQueue: "foo"}}
			multi.setStickyTaskQueueAndBinding("X", nil, &persistencespb.SessionState{})
			require.Equal(t, !keepsMultiSession, multi.ClearStickyTaskQueue(reason))
			if keepsMultiSession {
				require.Equal(t, "X", multi.SessionWorkerQueue())
			} else {
				require.Nil(t, multi.executionInfo.GetSessionState())
				require.Empty(t, multi.executionInfo.GetStickyTaskQueue())
			}

			single := &MutableStateImpl{
				executionInfo:  &persistencespb.WorkflowExecutionInfo{TaskQueue: "foo"},
				namespaceEntry: tests.LocalNamespaceEntry, metricsHandler: metrics.NoopMetricsHandler,
			}
			require.NoError(t, single.BindExclusiveWorker("S"))
			released := reason == historyi.StickyClearForBoundWorkerLost
			require.Equal(t, released, single.ClearStickyTaskQueue(reason))
			require.Equal(t, !released, single.HasExclusiveBinding())
		})
	}
}

// TestSyncExecutionInfoKeepsSessionBinding tests that a standby copy keeps a multi-session binding: stickiness is
// dropped for an unbound workflow, but a binding is part of the workflow's state.
func TestSyncExecutionInfoKeepsSessionBinding(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		session *persistencespb.SessionState
	}{
		{name: "not bound"},
		{name: "multi-session binding", session: &persistencespb.SessionState{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			current := &persistencespb.WorkflowExecutionInfo{TaskQueue: "foo"}
			ms := &MutableStateImpl{executionInfo: current}
			incoming := &persistencespb.WorkflowExecutionInfo{TaskQueue: "foo", StickyTaskQueue: "X", SessionState: tc.session}
			require.NoError(t, ms.syncExecutionInfo(current, incoming, true))
			if tc.session == nil {
				require.Empty(t, ms.executionInfo.GetStickyTaskQueue())
			} else {
				require.Equal(t, "X", ms.SessionWorkerQueue())
			}
		})
	}
}

// newStorageUsageTestMutableState loads a mutable state from DB with a controllable clock and closes
// one transaction so the in-memory storage usage baseline is set.
func (s *mutableStateSuite) newStorageUsageTestMutableState() (*MutableStateImpl, *clock.EventTimeSource) {
	ts := clock.NewEventTimeSource()
	ts.Update(time.Now().UTC().Truncate(time.Second))

	dbState := s.buildWorkflowMutableState()
	dbState.ExecutionInfo.ExecutionStats = &persistencespb.ExecutionStats{HistorySize: 4096}
	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)
	mutableState.timeSource = ts

	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	return mutableState, ts
}

func (s *mutableStateSuite) TestCloseTransactionAccruesStorageUsage() {
	// Active and passive each accrue their own storage into their own counter, and skipped time does not count.
	for _, tc := range []struct {
		name    string
		policy  historyi.TransactionPolicy
		skipped time.Duration
	}{
		{name: "Active", policy: historyi.TransactionPolicyActive},
		{name: "Passive", policy: historyi.TransactionPolicyPassive},
		{name: "ActiveTimeSkipping", policy: historyi.TransactionPolicyActive, skipped: time.Hour},
		{name: "PassiveTimeSkipping", policy: historyi.TransactionPolicyPassive, skipped: time.Hour},
	} {
		s.Run(tc.name, func() {
			mutableState, ts := s.newStorageUsageTestMutableState()
			before := common.CloneProto(mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage())
			msSize := mutableState.sizeAtLastTransaction
			s.Positive(msSize)

			mutableState.executionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
				AccumulatedSkippedDuration: durationpb.New(tc.skipped),
			}
			mutableState.wrapTimeSourceWithTimeSkipping()

			ts.Update(ts.Now().Add(10 * time.Second))
			_, _, err := mutableState.CloseTransactionAsMutation(context.Background(), tc.policy)
			s.NoError(err)

			seconds := int64(10)
			usage := mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage()
			s.Equal(before.GetMutableStateByteSeconds()+seconds*msSize, usage.GetMutableStateByteSeconds())
			s.Equal(before.GetHistoryByteSeconds()+seconds*4096, usage.GetHistoryByteSeconds())
		})
	}
}

/*
TestSingleSessionStickyPolicy tests sticky state for ordinary and exclusive workflows:
1. Set an exclusive session and verify its worker queue initializes sticky destination S.
2. Resolve either queue name to S with the workflow run timeout for an exclusive workflow.
3. Keep S when stickiness is cleared; ordinary workflows still allow sticky updates and clearing.
4. Preserve the normal workflow task queue foo throughout.
*/
func TestSingleSessionStickyPolicy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		bound       bool
		stickyQueue string
	}{
		{name: "ordinary", stickyQueue: "S"},
		{name: "exclusive session", bound: true, stickyQueue: "S"},
		{name: "session initializes sticky destination", bound: true, stickyQueue: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ms := &MutableStateImpl{
				executionInfo: &persistencespb.WorkflowExecutionInfo{
					TaskQueue: "foo", StickyTaskQueue: tc.stickyQueue,
					StickyScheduleToStartTimeout: durationpb.New(time.Second),
					WorkflowRunTimeout:           durationpb.New(time.Hour),
				},
				namespaceEntry: tests.LocalNamespaceEntry, metricsHandler: metrics.NoopMetricsHandler,
			}
			if tc.bound {
				require.NoError(t, ms.BindExclusiveWorker("S"))
				require.True(t, ms.executionInfo.GetSessionState().GetExclusiveWorker())
				require.Equal(t, "S", ms.executionInfo.GetStickyTaskQueue())
				require.Nil(t, ms.executionInfo.GetStickyScheduleToStartTimeout())
				require.NoError(t, ms.SetStickyTaskQueue("S", durationpb.New(3*time.Second)))
				require.Nil(t, ms.executionInfo.GetStickyScheduleToStartTimeout())
				for _, queueName := range []string{"foo", "S"} {
					queue, timeout := ms.TaskQueueScheduleToStartTimeout(queueName)
					require.Equal(t, "S", queue.GetName())
					require.Equal(t, "foo", queue.GetNormalName())
					require.Equal(t, enumspb.TASK_QUEUE_KIND_STICKY, queue.GetKind())
					require.Equal(t, time.Hour, timeout.AsDuration())
				}
			} else {
				require.NoError(t, ms.SetStickyTaskQueue("other", durationpb.New(2*time.Second)))
				require.Equal(t, "other", ms.executionInfo.GetStickyTaskQueue())
			}
			if tc.bound {
				require.Equal(t, "S", ms.SessionWorkerQueue())
			} else {
				require.Nil(t, ms.executionInfo.GetSessionState())
			}
			ms.ClearStickyTaskQueue(historyi.StickyClearForStartedOffStickyQueue)
			if tc.bound {
				require.Equal(t, "S", ms.executionInfo.GetStickyTaskQueue())
			} else {
				require.Empty(t, ms.executionInfo.GetStickyTaskQueue())
				require.Nil(t, ms.executionInfo.GetStickyScheduleToStartTimeout())
			}
			if tc.bound {
				require.Equal(t, "S", ms.SessionWorkerQueue())
			} else {
				require.Nil(t, ms.executionInfo.GetSessionState())
			}
			require.Equal(t, "foo", ms.executionInfo.GetTaskQueue())
		})
	}
}

func (s *mutableStateSuite) TestCloseTransactionStorageUsage_TimeSkippingOnLoad() {
	ts := clock.NewEventTimeSource()
	ts.Update(time.Now().UTC().Truncate(time.Second))
	dbState := s.buildWorkflowMutableState()
	dbState.ExecutionInfo.ExecutionStats = &persistencespb.ExecutionStats{HistorySize: 4096}
	dbState.ExecutionInfo.TimeSkippingInfo = &persistencespb.TimeSkippingInfo{
		AccumulatedSkippedDuration: durationpb.New(time.Hour),
	}
	// LastUpdateTime was written on the execution's virtual clock, an hour ahead of the wall clock.
	dbState.ExecutionInfo.LastUpdateTime = timestamppb.New(ts.Now().Add(time.Hour))
	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)
	mutableState.timeSource = ts
	mutableState.wrapTimeSourceWithTimeSkipping()
	msSize := mutableState.sizeAtLastTransaction

	// The baseline loaded from LastUpdateTime is converted back to the wall clock, so 10s accrue.
	ts.Update(ts.Now().Add(10 * time.Second))
	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	usage := mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage()
	s.Equal(10*msSize, usage.GetMutableStateByteSeconds())
	s.Equal(int64(10*4096), usage.GetHistoryByteSeconds())
}

func (s *mutableStateSuite) TestCloseTransactionStorageUsage_PassiveKeepsOwnCounterOnSync() {
	mutableState, ts := s.newStorageUsageTestMutableState()
	msSize := mutableState.sizeAtLastTransaction
	local := common.CloneProto(mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage())

	mockChasmTree := historyi.NewMockChasmTree(s.controller)
	mutableState.chasmTree = mockChasmTree
	mockChasmTree.EXPECT().IsStateDirty().Return(false).AnyTimes()
	mockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID).AnyTimes()
	mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Any(), gomock.Any()).Return(chasm.NodesMutation{}, nil).AnyTimes()
	mockChasmTree.EXPECT().ApplyMutation(gomock.Any()).Return(nil).AnyTimes()

	// The source cluster's clock is 4 minutes ahead and its counter has moved on.
	incoming := common.CloneProto(mutableState.GetExecutionInfo())
	incoming.LastUpdateTime = timestamppb.New(ts.Now().Add(4 * time.Minute))
	SetStorageUsage(incoming, &persistencespb.StorageUsage{MutableStateByteSeconds: 111, HistoryByteSeconds: 222})
	incoming.TransitionHistory[len(incoming.TransitionHistory)-1].TransitionCount += 1
	s.NoError(mutableState.ApplyMutation(&persistencespb.WorkflowMutableStateMutation{
		ExecutionInfo:  incoming,
		ExecutionState: common.CloneProto(mutableState.GetExecutionState()),
	}))

	ts.Update(ts.Now().Add(5 * time.Second))
	_, _, err := mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyPassive)
	s.NoError(err)

	// The source's counter is not copied; this cluster's counter only grows by its own 5s interval,
	// measured from the local baseline rather than the source's LastUpdateTime.
	s.Equal(local.GetMutableStateByteSeconds()+5*msSize, mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage().GetMutableStateByteSeconds())
	s.Equal(local.GetHistoryByteSeconds()+5*4096, mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage().GetHistoryByteSeconds())
}

func (s *mutableStateSuite) TestStorageUsage_PassiveThenActive() {
	mutableState, ts := s.newStorageUsageTestMutableState()
	local := common.CloneProto(mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage())

	mockChasmTree := historyi.NewMockChasmTree(s.controller)
	mutableState.pendingActivityInfoIDs = nil
	mutableState.chasmTree = mockChasmTree
	mockChasmTree.EXPECT().IsStateDirty().Return(false).AnyTimes()
	mockChasmTree.EXPECT().ArchetypeID().Return(chasm.WorkflowArchetypeID).AnyTimes()
	mockChasmTree.EXPECT().PrepareCloseTransaction(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockChasmTree.EXPECT().FinishCloseTransaction(gomock.Any(), gomock.Any()).Return(chasm.NodesMutation{}, nil).AnyTimes()
	mockChasmTree.EXPECT().ApplyMutation(gomock.Any()).Return(nil).AnyTimes()

	// Replicated from the old active cluster, whose clock is 4 minutes ahead.
	incoming := common.CloneProto(mutableState.GetExecutionInfo())
	incoming.LastUpdateTime = timestamppb.New(ts.Now().Add(4 * time.Minute))
	SetStorageUsage(incoming, &persistencespb.StorageUsage{MutableStateByteSeconds: 111, HistoryByteSeconds: 222})
	incoming.TransitionHistory[len(incoming.TransitionHistory)-1].TransitionCount += 1
	s.NoError(mutableState.ApplyMutation(&persistencespb.WorkflowMutableStateMutation{
		ExecutionInfo:  incoming,
		ExecutionState: common.CloneProto(mutableState.GetExecutionState()),
	}))
	_, _, err := mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyPassive)
	s.NoError(err)
	msSize := mutableState.sizeAtLastTransaction
	historySize := mutableState.GetExecutionInfo().GetExecutionStats().GetHistorySize()

	// Failover: this cluster becomes active and continues from its own value on its own clock.
	ts.Update(ts.Now().Add(5 * time.Second))
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)

	usage := mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage()
	s.Equal(local.GetMutableStateByteSeconds()+5*msSize, usage.GetMutableStateByteSeconds())
	s.Equal(local.GetHistoryByteSeconds()+5*historySize, usage.GetHistoryByteSeconds())
}

func (s *mutableStateSuite) TestCloseTransactionStorageUsage_StopsAtClose() {
	mutableState, ts := s.newStorageUsageTestMutableState()
	before := common.CloneProto(mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage())
	msSize := mutableState.sizeAtLastTransaction

	// The transaction that closes the execution still accrues the interval before it.
	ts.Update(ts.Now().Add(10 * time.Second))
	_, err := mutableState.UpdateWorkflowStateStatus(
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	)
	s.NoError(err)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	atClose := common.CloneProto(mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage())
	s.Equal(before.GetMutableStateByteSeconds()+10*msSize, atClose.GetMutableStateByteSeconds())

	// Later transactions on the closed execution (reset of a closed base run, callbacks, timers)
	// must not accrue: post-close retention is not part of the counter.
	ts.Update(ts.Now().Add(7 * 24 * time.Hour))
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	s.True(proto.Equal(atClose, mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage()))
}

func (s *mutableStateSuite) TestCloseTransactionStorageUsage_ClosedOnLoad() {
	ts := clock.NewEventTimeSource()
	ts.Update(time.Now().UTC().Truncate(time.Second))
	dbState := s.buildWorkflowMutableState()
	dbState.ExecutionState.State = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	dbState.ExecutionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	dbState.ExecutionInfo.LastUpdateTime = timestamppb.New(ts.Now())
	mutableState, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, dbState, 123)
	s.NoError(err)
	mutableState.timeSource = ts

	ts.Update(ts.Now().Add(time.Hour))
	_, err = mutableState.StartTransaction(s.namespaceEntry)
	s.NoError(err)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	s.Nil(mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage())
}

func (s *mutableStateSuite) TestCurrentStorageUsage_Running() {
	mutableState, ts := s.newStorageUsageTestMutableState()
	msSize := mutableState.sizeAtLastTransaction
	stored := common.CloneProto(mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage())

	// No transaction since the baseline: the current value includes the 10s held since then.
	ts.Update(ts.Now().Add(10 * time.Second))
	current := mutableState.CurrentStorageUsage()
	s.Equal(stored.GetMutableStateByteSeconds()+10*msSize, current.GetMutableStateByteSeconds())
	s.Equal(stored.GetHistoryByteSeconds()+10*4096, current.GetHistoryByteSeconds())
	// The stored counter is not changed.
	s.True(proto.Equal(stored, mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage()))
}

func (s *mutableStateSuite) TestCurrentStorageUsage_Closed() {
	mutableState, ts := s.newStorageUsageTestMutableState()
	_, err := mutableState.UpdateWorkflowStateStatus(
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	)
	s.NoError(err)
	_, _, err = mutableState.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.NoError(err)
	stored := common.CloneProto(mutableState.GetExecutionInfo().GetExecutionStats().GetStorageUsage())

	// Accrual stops at close, so the current value is the stored one.
	ts.Update(ts.Now().Add(time.Hour))
	s.True(proto.Equal(stored, mutableState.CurrentStorageUsage()))
}

/*
TestNonExclusiveBindingSurvivesWorkflowTaskFailures tests failures on a live worker with a non-exclusive binding:
 1. Bind the session and sticky queue to worker queue X and start a workflow task there.
 2. Time the task out by start-to-close.
 3. X stays the bound worker and sticky queue, and the retry goes back to X with an incremented attempt and no
    schedule-to-start timer: it waits on X until X starts it or X's queue is drained.
*/
func (s *mutableStateSuite) TestNonExclusiveBindingSurvivesWorkflowTaskFailures() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	ms := TestGlobalMutableState(s.mockShard, s.mockEventsCache, s.logger, tests.Version, tests.WorkflowID, tests.RunID)
	_, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowId: tests.WorkflowID, WorkflowType: &commonpb.WorkflowType{Name: "workflow"},
				TaskQueue:          &taskqueuepb.TaskQueue{Name: "foo"},
				WorkflowRunTimeout: durationpb.New(time.Hour), WorkflowTaskTimeout: durationpb.New(time.Second),
			},
		})
	s.Require().NoError(err)
	ms.setStickyTaskQueueAndBinding("X", nil, &persistencespb.SessionState{})
	requireSessionOnX := func() {
		s.Equal("X", ms.SessionWorkerQueue())
		s.Nil(ms.GetExecutionInfo().GetStickyScheduleToStartTimeout())
	}
	requireNoScheduleToStartTimer := func() {
		mutation, _, err := ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
		s.Require().NoError(err)
		for _, task := range mutation.Tasks[tasks.CategoryTimer] {
			if timer, ok := task.(*tasks.WorkflowTaskTimeoutTask); ok {
				s.NotEqual(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START, timer.TimeoutType, "a bound workflow task has no schedule-to-start timer")
			}
		}
	}

	wt, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.Require().NoError(err)
	s.Equal("X", wt.TaskQueue.GetName())
	_, wt, err = ms.AddWorkflowTaskStartedEvent(wt.ScheduledEventID, "request", ms.CurrentTaskQueue(), "worker-1", nil, nil, nil, false, nil, 0, "", nil)
	s.Require().NoError(err)
	_, err = ms.AddWorkflowTaskTimedOutEvent(wt)
	s.Require().NoError(err)
	requireSessionOnX()
	s.Equal(int32(2), ms.GetExecutionInfo().GetWorkflowTaskAttempt())
	_, _, err = ms.CloseTransactionAsMutation(context.Background(), historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	s.Require().NoError(ms.UpdateCurrentVersion(tests.Version, false))

	wt, err = ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.Require().NoError(err)
	s.Equal("X", wt.TaskQueue.GetName())
	requireNoScheduleToStartTimer()
}

func (s *mutableStateSuite) addSessionTestActivity(scheduledEventID int64, inSession bool) *persistencespb.ActivityInfo {
	var sessionOptions *sessionpb.ActivitySessionOptions
	if inSession {
		sessionOptions = &sessionpb.ActivitySessionOptions{Placement: &sessionpb.ActivitySessionOptions_WorkflowSession{WorkflowSession: &emptypb.Empty{}}}
	}
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	ai, err := s.mutableState.ApplyActivityTaskScheduledEvent(0, &historypb.HistoryEvent{
		EventId:   scheduledEventID,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId:             fmt.Sprintf("activity-%d", scheduledEventID),
				ActivityType:           &commonpb.ActivityType{Name: "activity-type"},
				TaskQueue:              &taskqueuepb.TaskQueue{Name: "task-queue"},
				ScheduleToCloseTimeout: durationpb.New(time.Minute),
				SessionOptions:         sessionOptions,
			}},
	})
	s.Require().NoError(err)
	return ai
}

func (s *mutableStateSuite) activityTransferTasks() []*tasks.ActivityTask {
	var activityTasks []*tasks.ActivityTask
	for _, task := range s.mutableState.InsertTasks[tasks.CategoryTransfer] {
		if activityTask, ok := task.(*tasks.ActivityTask); ok {
			activityTasks = append(activityTasks, activityTask)
		}
	}
	return activityTasks
}

/*
TestReschedulePendingActivitiesForSessionMove tests which pending activities follow a session move:
 1. Add one ready session activity and one activity for each case that must be left alone.
 2. Reschedule for a session move: only ready session activities get a new stamp and a transfer task carrying
    it, including a first attempt whose ScheduledTime a deployment transition moved forward.
 3. Everything else keeps its stamp, so its existing tasks and timers stay valid, and no schedule time moves.
*/
func (s *mutableStateSuite) TestReschedulePendingActivitiesForSessionMove() {
	now := s.mutableState.Now()
	s.mutableState.executionInfo.SessionState = &persistencespb.SessionState{}
	s.mutableState.executionInfo.StickyTaskQueue = "X"
	ready := s.addSessionTestActivity(10, true)
	notInSession := s.addSessionTestActivity(11, false)
	started := s.addSessionTestActivity(12, true)
	started.StartedEventId = 20
	paused := s.addSessionTestActivity(13, true)
	paused.Paused = true
	inRetryBackoff := s.addSessionTestActivity(14, true)
	inRetryBackoff.Attempt = 2
	inRetryBackoff.ScheduledTime = timestamppb.New(now.Add(time.Hour))
	shiftedFirstAttempt := s.addSessionTestActivity(15, true)
	shiftedFirstAttempt.ScheduledTime = timestamppb.New(now.Add(time.Hour))
	untouched := []*persistencespb.ActivityInfo{notInSession, started, paused, inRetryBackoff}
	untouchedStamps := make([]int32, len(untouched))
	for i, ai := range untouched {
		untouchedStamps[i] = ai.Stamp
	}
	readyStamp, readyScheduledTime := ready.Stamp, ready.ScheduledTime.AsTime()
	shiftedStamp := shiftedFirstAttempt.Stamp

	s.Require().NoError(s.mutableState.reschedulePendingActivities(activityRescheduleForSessionMove, 0))

	s.Equal(readyStamp+1, ready.Stamp)
	s.Equal(readyScheduledTime, ready.ScheduledTime.AsTime(), "a session move keeps the schedule time")
	s.Equal(shiftedStamp+1, shiftedFirstAttempt.Stamp, "a first attempt is never in retry backoff")
	for i, ai := range untouched {
		s.Equal(untouchedStamps[i], ai.Stamp, ai.ActivityId)
	}
	activityTasks := s.activityTransferTasks()
	s.Len(activityTasks, 2)
	for _, task := range activityTasks {
		switch task.ScheduledEventID {
		case ready.ScheduledEventId:
			s.Equal(ready.Stamp, task.Stamp)
		case shiftedFirstAttempt.ScheduledEventId:
			s.Equal(shiftedFirstAttempt.Stamp, task.Stamp)
		default:
			s.Failf("unexpected activity task", "scheduled event ID %d", task.ScheduledEventID)
		}
	}
}

// TestReschedulePendingActivitiesForSessionMove_Unbound tests that a session move to no worker only invalidates the
// queued copies of ready session activities: they get a new stamp but no task, and wait for the next binding.
func (s *mutableStateSuite) TestReschedulePendingActivitiesForSessionMove_Unbound() {
	ready := s.addSessionTestActivity(10, true)
	stampBefore := ready.Stamp

	s.Require().NoError(s.mutableState.reschedulePendingActivities(activityRescheduleForSessionMove, 0))

	s.Equal(stampBefore+1, ready.Stamp)
	s.Empty(s.activityTransferTasks())
}

func (s *mutableStateSuite) TestReschedulePendingActivitiesForSessionMove_NothingToReschedule() {
	for _, tc := range []struct {
		name  string
		setup func()
	}{
		{name: "no pending activities", setup: func() {}},
		{name: "only non-session activities", setup: func() { s.addSessionTestActivity(10, false) }},
		{name: "workflow paused", setup: func() {
			s.addSessionTestActivity(10, true)
			s.mutableState.executionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED
		}},
	} {
		s.Run(tc.name, func() {
			s.SetupTest()
			tc.setup()

			s.Require().NoError(s.mutableState.reschedulePendingActivities(activityRescheduleForSessionMove, 0))

			s.Empty(s.activityTransferTasks())
		})
	}
}

/*
TestUpdateWorkerBinding tests how a task start or an unbind changes the workflow's binding:
 1. Set the session state and sticky queue the workflow had.
 2. Apply the starting poller's session options and instance key (none for an unbind), with one ready session activity
    pending.
 3. A bind or unbind sets the binding and the sticky queue (the worker's instance key, or none) and invalidates the
    activity's queued copy; a bind also sends it to the new worker, while an unbind leaves it waiting for the next
    binding. An exclusive binding is unbound the same way, even after a completed workflow task, and counted with
    session_admission_mode single. A single-session poller or a bind over an exclusive binding fails with Internal.
    Everything else changes nothing.
*/
func (s *mutableStateSuite) TestUpdateWorkerBinding() {
	multiSession := &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_MultiSession{
		MultiSession: &sessionpb.MultiSessionOptions{},
	}}
	multi := &persistencespb.SessionState{}
	single := &persistencespb.SessionState{ExclusiveWorker: true}
	for _, tc := range []struct {
		name                  string
		options               *sessionpb.WorkerSessionOptions
		workerInstanceKey     string
		sessionState          *persistencespb.SessionState
		stickyTaskQueue       string
		wantUpdated           bool
		wantSessionState      *persistencespb.SessionState
		wantSticky            string
		wantReschedule        bool
		completedWorkflowTask bool
		wantAdopted           bool // recorded on WorkflowBoundToSessionWorkerCounter
		wantUnbound           bool // recorded on WorkflowUnboundFromSessionWorkerCounter
		wantErr               bool
	}{
		{name: "never a session"},
		{name: "first bind", options: multiSession, workerInstanceKey: "X",
			wantUpdated: true, wantSessionState: multi, wantSticky: "X", wantReschedule: true, wantAdopted: true},
		{name: "first bind replaces an ordinary sticky queue", options: multiSession, workerInstanceKey: "X", stickyTaskQueue: "W",
			wantUpdated: true, wantSessionState: multi, wantSticky: "X", wantReschedule: true, wantAdopted: true},
		{name: "rebind after an unbind", options: multiSession, workerInstanceKey: "X", completedWorkflowTask: true,
			wantUpdated: true, wantSessionState: multi, wantSticky: "X", wantReschedule: true, wantAdopted: true},
		{name: "same worker on its sticky queue", options: multiSession, workerInstanceKey: "X", sessionState: multi,
			stickyTaskQueue:  "X",
			wantSessionState: multi, wantSticky: "X"},
		{name: "dead bound worker is unbound", sessionState: multi, stickyTaskQueue: "X",
			wantUpdated: true, wantReschedule: true, wantUnbound: true},
		{name: "exclusive binding fails", options: multiSession, workerInstanceKey: "Y", sessionState: single,
			stickyTaskQueue:  "S",
			wantSessionState: single, wantSticky: "S", wantErr: true},
		{name: "exclusive binding is unbound", sessionState: single, stickyTaskQueue: "S", completedWorkflowTask: true,
			wantUpdated: true, wantReschedule: true, wantUnbound: true},
		{name: "single-session poller fails", wantErr: true, options: &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
			SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "S"},
		}}, workerInstanceKey: "k"},
	} {
		s.Run(tc.name, func() {
			s.SetupTest()
			s.mutableState.executionInfo.SessionState = common.CloneProto(tc.sessionState)
			s.mutableState.executionInfo.StickyTaskQueue = tc.stickyTaskQueue
			if tc.completedWorkflowTask {
				s.mutableState.executionInfo.LastCompletedWorkflowTaskStartedEventId = 3
			}
			activity := s.addSessionTestActivity(10, true)
			stampBefore := activity.Stamp
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			s.mutableState.metricsHandler = metricsHandler

			updated, err := s.mutableState.UpdateWorkerBinding(tc.options, tc.workerInstanceKey)

			if tc.wantErr {
				var internal *serviceerror.Internal
				s.Require().ErrorAs(err, &internal)
			} else {
				s.Require().NoError(err)
			}
			s.Equal(tc.wantUpdated, updated)
			protorequire.ProtoEqual(s.T(), tc.wantSessionState, s.mutableState.executionInfo.GetSessionState())
			s.Equal(tc.wantSticky, s.mutableState.executionInfo.GetStickyTaskQueue())
			s.Nil(s.mutableState.executionInfo.GetStickyScheduleToStartTimeout())
			if tc.wantReschedule {
				s.Equal(stampBefore+1, activity.Stamp)
				if tc.wantSticky != "" {
					s.Len(s.activityTransferTasks(), 1)
				} else {
					// Unbound: the activity waits for the next binding instead of going to the normal queue.
					s.Empty(s.activityTransferTasks())
				}
			} else {
				s.Equal(stampBefore, activity.Stamp)
				s.Empty(s.activityTransferTasks())
			}
			adoptions := capture.SnapshotMetric(metrics.WorkflowBoundToSessionWorkerCounter.Name())
			if tc.wantAdopted {
				s.Require().Len(adoptions, 1)
				s.Equal(int64(1), adoptions[0].Value)
				s.Equal("multi", adoptions[0].Tags["session_admission_mode"])
			} else {
				s.Empty(adoptions)
			}
			unbinds := capture.SnapshotMetric(metrics.WorkflowUnboundFromSessionWorkerCounter.Name())
			if tc.wantUnbound {
				s.Require().Len(unbinds, 1)
				s.Equal(int64(1), unbinds[0].Value)
				mode := "multi"
				if tc.sessionState.GetExclusiveWorker() {
					mode = "single"
				}
				s.Equal(mode, unbinds[0].Tags["session_admission_mode"])
			} else {
				s.Empty(unbinds)
			}
		})
	}
}

/*
TestBindExclusiveWorkerCountsBinding tests that a single-session acquisition is counted once:
 1. Bind an unbound workflow to single-session worker S: one recording with session_mode single.
 2. Bind it again, as a retried acquisition would: no further recording, since the workflow was already bound.
*/
func (s *mutableStateSuite) TestBindExclusiveWorkerCountsBinding() {
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	defer metricsHandler.StopCapture(capture)
	s.mutableState.metricsHandler = metricsHandler

	s.Require().NoError(s.mutableState.BindExclusiveWorker("S"))
	s.Require().NoError(s.mutableState.BindExclusiveWorker("S"))

	recordings := capture.SnapshotMetric(metrics.WorkflowBoundToSessionWorkerCounter.Name())
	s.Require().Len(recordings, 1)
	s.Equal(int64(1), recordings[0].Value)
	s.Equal("single", recordings[0].Tags["session_admission_mode"])
	s.True(s.mutableState.HasExclusiveBinding())
}

/*
TestSessionInfo tests the binding recorded on history events: nil when unbound, otherwise the bound worker's queue and
whether the binding is exclusive.
*/
func (s *mutableStateSuite) TestSessionInfo() {
	for _, tc := range []struct {
		name         string
		sessionState *persistencespb.SessionState
		want         *sessionpb.SessionInfo
	}{
		{name: "unbound"},
		{
			name:         "exclusive",
			sessionState: &persistencespb.SessionState{ExclusiveWorker: true},
			want:         &sessionpb.SessionInfo{ExclusiveWorker: true, WorkerQueue: "S"},
		},
		{
			name:         "non-exclusive",
			sessionState: &persistencespb.SessionState{},
			want:         &sessionpb.SessionInfo{WorkerQueue: "S"},
		},
	} {
		s.Run(tc.name, func() {
			s.SetupTest()
			s.mutableState.executionInfo.SessionState = tc.sessionState
			s.mutableState.executionInfo.StickyTaskQueue = "S"

			protorequire.ProtoEqual(s.T(), tc.want, s.mutableState.SessionInfo())
		})
	}
}

/*
TestApplySessionInfo tests replaying a history event's binding:
 1. The workflow starts with some binding, or none.
 2. Applying the event's binding replaces a multi-session binding; no binding unbinds a bound workflow and leaves an
    unbound one, including its ordinary sticky queue, alone. An exclusive binding is replaced the same way: history
    already records that the workflow was unbound from its single-session worker.
 3. The sticky queue is the bound worker's queue, with no sticky timeout.
*/
func (s *mutableStateSuite) TestApplySessionInfo() {
	multi := &persistencespb.SessionState{}
	single := &persistencespb.SessionState{ExclusiveWorker: true}
	for _, tc := range []struct {
		name             string
		sessionState     *persistencespb.SessionState
		stickyTaskQueue  string
		info             *sessionpb.SessionInfo
		wantSessionState *persistencespb.SessionState
		wantSticky       string
	}{
		{name: "no binding unbinds a bound workflow", sessionState: multi, stickyTaskQueue: "X"},
		{name: "no binding leaves an unbound workflow alone", stickyTaskQueue: "W", wantSticky: "W"},
		{name: "exclusive", info: &sessionpb.SessionInfo{ExclusiveWorker: true, WorkerQueue: "S"}, wantSessionState: single, wantSticky: "S"},
		{name: "non-exclusive", info: &sessionpb.SessionInfo{WorkerQueue: "X"}, wantSessionState: multi, wantSticky: "X"},
		{name: "same exclusive binding", sessionState: single, stickyTaskQueue: "S",
			info: &sessionpb.SessionInfo{ExclusiveWorker: true, WorkerQueue: "S"}, wantSessionState: single, wantSticky: "S"},
		{name: "history moves a non-exclusive binding", sessionState: multi, stickyTaskQueue: "X",
			info: &sessionpb.SessionInfo{WorkerQueue: "Y"}, wantSessionState: multi, wantSticky: "Y"},
		{name: "history moves an exclusive binding to another single-session worker", sessionState: single, stickyTaskQueue: "S",
			info: &sessionpb.SessionInfo{ExclusiveWorker: true, WorkerQueue: "S2"}, wantSessionState: single, wantSticky: "S2"},
		{name: "history replaces an exclusive binding", sessionState: single, stickyTaskQueue: "S",
			info: &sessionpb.SessionInfo{WorkerQueue: "Y"}, wantSessionState: multi, wantSticky: "Y"},
		{name: "no binding unbinds an exclusive binding", sessionState: single, stickyTaskQueue: "S"},
	} {
		s.Run(tc.name, func() {
			s.SetupTest()
			s.mutableState.executionInfo.SessionState = common.CloneProto(tc.sessionState)
			s.mutableState.executionInfo.StickyTaskQueue = tc.stickyTaskQueue

			s.Require().NoError(s.mutableState.ApplySessionInfo(tc.info))

			protorequire.ProtoEqual(s.T(), tc.wantSessionState, s.mutableState.executionInfo.GetSessionState())
			s.Require().Equal(tc.wantSticky, s.mutableState.executionInfo.GetStickyTaskQueue())
			s.Require().Nil(s.mutableState.executionInfo.GetStickyScheduleToStartTimeout())
		})
	}
}

/*
TestApplyWorkflowExecutionStartedEventInheritsSessionInfo tests the binding a new run (continue-as-new, retry) takes
from its started event:
 1. An inherited binding binds the new run to the same worker's sticky queue.
 2. Without an inherited binding, the workflow's ordinary stickiness is left alone.
*/
func (s *mutableStateSuite) TestApplyWorkflowExecutionStartedEventInheritsSessionInfo() {
	for _, tc := range []struct {
		name              string
		inherited         *sessionpb.SessionInfo
		stickyTaskQueue   string
		wantSessionState  *persistencespb.SessionState
		wantSticky        string
		wantStickyTimeout time.Duration
	}{
		{
			name:             "exclusive",
			inherited:        &sessionpb.SessionInfo{ExclusiveWorker: true, WorkerQueue: "S"},
			wantSessionState: &persistencespb.SessionState{ExclusiveWorker: true},
			wantSticky:       "S",
		},
		{
			name:             "non-exclusive",
			inherited:        &sessionpb.SessionInfo{WorkerQueue: "X"},
			wantSessionState: &persistencespb.SessionState{},
			wantSticky:       "X",
		},
		{
			name:            "nothing inherited keeps ordinary stickiness",
			stickyTaskQueue: "ordinary-sticky",
			wantSticky:      "ordinary-sticky",
		},
	} {
		s.Run(tc.name, func() {
			s.SetupTest()
			s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
			s.mutableState.executionInfo.StickyTaskQueue = tc.stickyTaskQueue

			_, err := s.mutableState.AddWorkflowExecutionStartedEvent(
				&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
				&historyservice.StartWorkflowExecutionRequest{
					NamespaceId: tests.NamespaceID.String(),
					StartRequest: &workflowservice.StartWorkflowExecutionRequest{
						WorkflowType:       &commonpb.WorkflowType{Name: "workflow"},
						TaskQueue:          &taskqueuepb.TaskQueue{Name: "task-queue"},
						WorkflowRunTimeout: durationpb.New(time.Hour),
					},
					InheritedSessionInfo: tc.inherited,
				},
			)

			s.Require().NoError(err)
			protorequire.ProtoEqual(s.T(), tc.wantSessionState, s.mutableState.executionInfo.GetSessionState())
			s.Require().Equal(tc.wantSticky, s.mutableState.executionInfo.GetStickyTaskQueue())
			s.Require().Equal(tc.wantStickyTimeout, s.mutableState.executionInfo.GetStickyScheduleToStartTimeout().AsDuration())
		})
	}
}

/*
TestStickyScheduleToStartTimeoutForBoundWorkflow tests the sticky timeout used for a workflow task's timer:
 1. A workflow bound to a worker gets the run timeout whatever the worker reported, since its task waits on that
    worker's queue until the worker starts it or the queue is drained.
 2. An unbound sticky workflow keeps the stored value.
*/
func (s *mutableStateSuite) TestStickyScheduleToStartTimeoutForBoundWorkflow() {
	for _, tc := range []struct {
		name        string
		bound       bool
		timeout     *durationpb.Duration
		wantTimeout time.Duration
	}{
		{name: "bound with missing timeout", bound: true, wantTimeout: time.Hour},
		{name: "bound with timeout", bound: true, timeout: durationpb.New(3 * time.Second), wantTimeout: time.Hour},
		{name: "unbound sticky with timeout", timeout: durationpb.New(3 * time.Second), wantTimeout: 3 * time.Second},
		{name: "unbound sticky with missing timeout"},
	} {
		s.Run(tc.name, func() {
			s.SetupTest()
			if tc.bound {
				s.mutableState.executionInfo.SessionState = &persistencespb.SessionState{}
			}
			s.mutableState.executionInfo.StickyTaskQueue = "X"
			s.mutableState.executionInfo.StickyScheduleToStartTimeout = tc.timeout
			s.mutableState.executionInfo.WorkflowRunTimeout = durationpb.New(time.Hour)

			_, timeout := s.mutableState.TaskQueueScheduleToStartTimeout("X")

			s.Equal(tc.wantTimeout, timeout.AsDuration())
		})
	}
}

func (s *mutableStateSuite) TestWorkflowActivityHandoff() {
	originalAssertions := s.Assertions
	defer func() {
		s.Assertions = originalAssertions
	}()

	s.Run("PauseRuleUsesCurrentAttemptAndTaskQueue", func() {
		r := require.New(s.T())
		s.Assertions = r

		originalNamespace := s.mutableState.namespaceEntry
		defer func() {
			s.mutableState.namespaceEntry = originalNamespace
		}()

		s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
		ai := s.scheduleAndStartActivity("embedded")
		originalQueue := ai.GetTaskQueue()
		s.mutableState.namespaceEntry = namespace.NewLocalNamespaceForTest(
			&persistencespb.NamespaceInfo{
				Id:   s.namespaceEntry.ID().String(),
				Name: s.namespaceEntry.Name().String(),
			},
			&persistencespb.NamespaceConfig{WorkflowRules: map[string]*rulespb.WorkflowRule{
				"attempt-limit": {Spec: &rulespb.WorkflowRuleSpec{
					Id: "attempt-limit",
					Trigger: &rulespb.WorkflowRuleSpec_ActivityStart{
						ActivityStart: &rulespb.WorkflowRuleSpec_ActivityStartingTrigger{
							Predicate: "Attempts = 3 AND TaskQueue = 'updated-queue' AND ActivityState = 'Started'",
						},
					},
					Actions: []*rulespb.WorkflowRuleAction{
						{
							Variant: &rulespb.WorkflowRuleAction_ActivityPause{
								ActivityPause: &rulespb.WorkflowRuleAction_ActionActivityPause{},
							},
						},
					},
				}},
			}}, cluster.TestCurrentClusterName,
		)

		// The workflow still stores the original queue after the CHASM activity moves.
		ai.RetryLastFailure = nil
		attempt := chasm.WorkflowActivityAttempt{
			TaskActive:    true,
			Attempt:       3,
			TaskQueue:     "updated-queue",
			StartedTime:   ai.GetStartedTime(),
			ScheduledTime: ai.GetScheduledTime(),
			LastFailure:   &failurepb.Failure{Message: "external system overload"},
		}

		allowed, err := s.mutableState.PrepareWorkflowActivity(context.Background(), ai.ScheduledEventId, attempt)
		r.NoError(err)
		r.False(allowed)
		r.True(ai.Paused)
		r.Equal(originalQueue, ai.GetTaskQueue())
		r.Nil(ai.RetryLastFailure)
	})

	// CHASM-backed and ordinary activities share the workflow-wide limit on stored retry failures.
	s.Run("SharedFailureBudget", func() {
		r := require.New(s.T())
		s.Assertions = r

		originalLimit := s.mockConfig.MutableStateActivityFailureTotalSizeLimitError
		defer func() {
			s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = originalLimit
		}()

		s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
		retained := stackHeavyActivityFailure(1500)
		s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 2 * retained.Size() }

		ordinary := s.scheduleAndStartActivity("ordinary")
		_, err := s.mutableState.RetryActivity(s.T().Context(), ordinary, retained)
		r.NoError(err)

		embedded := s.scheduleAndStartActivity("embedded")
		stored, err := s.mutableState.RetainWorkflowActivityFailure(embedded.ScheduledEventId, nil, retained)
		r.NoError(err)
		r.Equal(retained.Size(), stored.Size())
		r.Nil(embedded.RetryLastFailure, "the child owns the failure; the parent must not duplicate it")
		r.Equal(2*retained.Size(), s.mutableState.activityFailureSize)

		next := s.scheduleAndStartActivity("another-ordinary")
		_, err = s.mutableState.RetryActivity(s.T().Context(), next, retained)
		r.NoError(err)
		r.LessOrEqual(next.RetryLastFailure.Size(), minRetainedActivityFailureSize)

		replacement := stackHeavyActivityFailure(200)
		updated, err := s.mutableState.RetainWorkflowActivityFailure(embedded.ScheduledEventId, stored, replacement)
		r.NoError(err)
		r.Equal(replacement.Size(), updated.Size())
		r.Equal(
			ordinary.RetryLastFailure.Size()+next.RetryLastFailure.Size()+updated.Size(),
			s.mutableState.activityFailureSize,
		)
	})

	// Reload must count failures stored in both parent activity records and CHASM children.
	s.Run("FailureBudgetAfterReload", func() {
		r := require.New(s.T())
		s.Assertions = r

		originalLimit := s.mockConfig.MutableStateActivityFailureTotalSizeLimitError
		originalEnableChasm := s.mockConfig.EnableChasm
		originalRegistry := s.mockShard.ChasmRegistry()
		defer func() {
			s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = originalLimit
			s.mockConfig.EnableChasm = originalEnableChasm
			s.mockShard.SetChasmRegistry(originalRegistry)
		}()

		s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
		retained := stackHeavyActivityFailure(1500)
		s.mockConfig.MutableStateActivityFailureTotalSizeLimitError = func(string) int { return 2 * retained.Size() }

		ordinary := s.scheduleAndStartActivity("ordinary")
		_, err := s.mutableState.RetryActivity(s.T().Context(), ordinary, retained)
		r.NoError(err)

		chasmActivity := s.scheduleAndStartActivity("chasm")
		stored, err := s.mutableState.RetainWorkflowActivityFailure(chasmActivity.ScheduledEventId, nil, retained)
		r.NoError(err)
		r.Nil(chasmActivity.RetryLastFailure)
		expectedSize := ordinary.RetryLastFailure.Size() + stored.Size()
		r.Equal(expectedSize, s.mutableState.activityFailureSize)

		registry := chasm.NewRegistry(s.logger)
		r.NoError(registry.Register(&chasm.CoreLibrary{}))
		r.NoError(registry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry())))
		r.NoError(registry.Register(chasmactivity.NewNilLibrary()))
		s.mockShard.SetChasmRegistry(registry)
		s.mockConfig.EnableChasm = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

		tree := chasm.NewEmptyTree(
			registry,
			s.mutableState,
			chasm.DefaultPathEncoder,
			s.logger,
			metrics.NoopMetricsHandler,
		)
		s.mutableState.chasmTree = tree
		ctx := chasm.NewMutableContext(context.Background(), tree)
		workflow := chasmworkflow.NewWorkflow(ctx, chasm.NewMSPointer(s.mutableState))
		child := chasmactivity.NewEmbeddedActivity(
			ctx,
			chasmActivity.GetActivityType(),
			chasmActivity.GetScheduledTime(),
			&activitypb.ActivityOptions{HandoffOptions: &activitypb.HandoffOptions{}},
		)
		child.LastAttempt.Get(ctx).LastFailureDetails = &chasmactivitypb.ActivityAttemptState_LastFailureDetails{
			Failure: stored,
		}
		workflow.Activities = chasm.Map[int64, *chasmactivity.Activity]{
			chasmActivity.ScheduledEventId: chasm.NewComponentField(ctx, child),
		}
		r.NoError(tree.SetRootComponent(workflow))
		_, err = tree.CloseTransaction(context.Background(), true)
		r.NoError(err)

		reloaded, err := NewMutableStateFromDB(
			s.mockShard,
			s.mockEventsCache,
			s.logger,
			s.namespaceEntry,
			s.mutableState.CloneToProto(),
			123,
		)
		r.NoError(err)
		r.Equal(expectedSize, reloaded.activityFailureSize)

		// Replication replaces the child failure and must adjust the shared total.
		replicatedFailure := stackHeavyActivityFailure(1200)
		child.LastAttempt.Get(ctx).LastFailureDetails.Failure = replicatedFailure
		_, err = tree.CloseTransaction(context.Background(), true)
		r.NoError(err)
		incoming := s.mutableState.CloneToProto()
		mutationReplica, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, reloaded.CloneToProto(), 123)
		r.NoError(err)
		previousNodes := reloaded.CloneToProto().GetChasmNodes()
		for path, node := range incoming.GetChasmNodes() {
			if !proto.Equal(node, previousNodes[path]) {
				node.Metadata.LastUpdateVersionedTransition = &persistencespb.VersionedTransition{
					NamespaceFailoverVersion: 1, TransitionCount: 99,
				}
			}
		}
		fromSnapshot, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, incoming, 123)
		r.NoError(err)
		r.Equal(ordinary.RetryLastFailure.Size()+replicatedFailure.Size(), fromSnapshot.activityFailureSize)
		r.NoError(reloaded.ApplySnapshot(incoming))
		r.Equal(ordinary.RetryLastFailure.Size()+replicatedFailure.Size(), reloaded.activityFailureSize)
		r.NoError(mutationReplica.ApplyMutation(&persistencespb.WorkflowMutableStateMutation{
			ExecutionInfo: incoming.GetExecutionInfo(), ExecutionState: incoming.GetExecutionState(),
			UpdatedChasmNodes: incoming.GetChasmNodes(),
		}))
		r.Equal(ordinary.RetryLastFailure.Size()+replicatedFailure.Size(), mutationReplica.activityFailureSize)

		// Replacing the CHASM failure must enforce the combined limit after reload.
		updated, err := reloaded.RetainWorkflowActivityFailure(
			chasmActivity.ScheduledEventId,
			replicatedFailure,
			stackHeavyActivityFailure(1800),
		)
		r.NoError(err)
		r.LessOrEqual(updated.Size(), minRetainedActivityFailureSize)
		r.Equal(ordinary.RetryLastFailure.Size()+updated.Size(), reloaded.activityFailureSize)
	})
}

// setupChasmActivityForRecovery tests the interaction between workflow mutable state and a CHASM activity.
func (s *mutableStateSuite) setupChasmActivityForRecovery() (*persistencespb.ActivityInfo, *chasmworkflow.Workflow, *chasmactivity.Activity, chasm.MutableContext) {
	originalEnableChasm := s.mockConfig.EnableChasm
	originalRegistry := s.mockShard.ChasmRegistry()
	s.T().Cleanup(func() {
		s.mockConfig.EnableChasm = originalEnableChasm
		s.mockShard.SetChasmRegistry(originalRegistry)
	})

	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	ai := s.scheduleAndStartActivity("chasm-recovery")
	ai.Paused = true

	registry := chasm.NewRegistry(s.logger)
	s.Require().NoError(registry.Register(&chasm.CoreLibrary{}))
	s.Require().NoError(registry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry())))
	app := fx.New(fx.NopLogger, fx.Supply(registry, dynamicconfig.NewNoopCollection()), chasmactivity.FrontendModule)
	s.Require().NoError(app.Err())
	s.mockShard.SetChasmRegistry(registry)
	s.mockConfig.EnableChasm = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

	tree := chasm.NewEmptyTree(registry, s.mutableState, chasm.DefaultPathEncoder, s.logger, metrics.NoopMetricsHandler)
	s.mutableState.chasmTree = tree
	ctx := chasm.NewMutableContext(context.Background(), tree)
	wf := chasmworkflow.NewWorkflow(ctx, chasm.NewMSPointer(s.mutableState))
	child := chasmactivity.NewEmbeddedActivity(ctx, ai.GetActivityType(), ai.GetScheduledTime(), &activitypb.ActivityOptions{
		HandoffOptions:      &activitypb.HandoffOptions{},
		StartToCloseTimeout: durationpb.New(time.Minute),
	})
	child.Status = chasmactivitypb.ACTIVITY_EXECUTION_STATUS_PAUSED
	wf.Activities = chasm.Map[int64, *chasmactivity.Activity]{ai.GetScheduledEventId(): chasm.NewComponentField(ctx, child)}
	s.Require().NoError(tree.SetRootComponent(wf))
	return ai, wf, child, ctx
}

func (s *mutableStateSuite) TestWorkflowCloseSkipsChasmActivityWithoutActiveAttempt() {
	ai, wf, _, ctx := s.setupChasmActivityForRecovery()
	workerToken, err := wf.ActivityTaskToken(ctx, ai.GetScheduledEventId())
	s.Require().NoError(err)
	s.Empty(workerToken, "an activity without an active worker task must not generate a cancel token")

	s.mockConfig.EnableCancelActivityWorkerCommand = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	ai.WorkerControlTaskQueue = "old-worker-queue"
	ai.StartedClock = &clockspb.VectorClock{ShardId: 1, Clock: 1}
	outboundBefore := len(s.mutableState.InsertTasks[tasks.CategoryOutbound])
	s.Require().NoError(s.mutableState.GenerateActivityCancelCommandsForClose())
	s.Len(s.mutableState.InsertTasks[tasks.CategoryOutbound], outboundBefore, "a child without an active task must not produce a worker cancel command")
}

func (s *mutableStateSuite) TestWorkflowCloseSkipsChasmActivityWithoutControlQueue() {
	ai, _, child, _ := s.setupChasmActivityForRecovery()
	s.mockConfig.EnableCancelActivityWorkerCommand = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	ai.StartedClock = &clockspb.VectorClock{ShardId: 1, Clock: 1}
	ai.WorkerControlTaskQueue = ""
	child.Status = chasmactivitypb.ACTIVITY_EXECUTION_STATUS_STARTED
	outboundBefore := len(s.mutableState.InsertTasks[tasks.CategoryOutbound])
	s.Require().NoError(s.mutableState.GenerateActivityCancelCommandsForClose())
	s.Len(s.mutableState.InsertTasks[tasks.CategoryOutbound], outboundBefore, "a heartbeat-only worker must not receive a worker control command")
}

func (s *mutableStateSuite) TestWorkflowPauseAndUnpauseRegeneratesChasmDispatch() {
	ai, _, child, ctx := s.setupChasmActivityForRecovery()
	child.Status = chasmactivitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED
	ai.Paused = false
	ai.StartedEventId = common.EmptyEventID
	previousStamp := child.LastAttempt.Get(ctx).GetStamp()
	_, err := s.mutableState.UpdateWorkflowStateStatus(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
	s.Require().NoError(err)
	_, err = s.mutableState.AddWorkflowExecutionPausedEvent("operator", "test", "pause-request")
	s.Require().NoError(err)
	s.Greater(child.LastAttempt.Get(ctx).GetStamp(), previousStamp, "workflow pause must invalidate queued CHASM pickups")
	valid, err := child.IsDispatchTaskValid(ctx, previousStamp)
	s.Require().NoError(err)
	s.False(valid)
	_, err = s.mutableState.AddWorkflowExecutionUnpausedEvent("operator", "test", "unpause-request")
	s.Require().NoError(err)
	valid, err = child.IsDispatchTaskValid(ctx, previousStamp)
	s.Require().NoError(err)
	s.False(valid, "pre-pause pickup must remain stale after workflow unpause")
	valid, err = child.IsDispatchTaskValid(ctx, child.LastAttempt.Get(ctx).GetStamp())
	s.Require().NoError(err)
	s.True(valid, "the reissued pickup must be eligible after workflow unpause")
}
