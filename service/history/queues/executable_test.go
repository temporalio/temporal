package queues_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	persistenceclient "go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/persistence/serialization"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/util"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/queues/queuestest"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

type (
	executableSuite struct {
		suite.Suite
		*require.Assertions

		controller            *gomock.Controller
		mockExecutor          *queues.MockExecutor
		mockScheduler         *queues.MockScheduler
		mockRescheduler       *queues.MockRescheduler
		mockNamespaceRegistry *namespace.MockRegistry
		mockClusterMetadata   *cluster.MockMetadata
		chasmRegistry         *chasm.Registry
		metricsHandler        *metricstest.CaptureHandler

		timeSource *clock.EventTimeSource
	}
	params struct {
		dlqWriter                  *queues.DLQWriter
		dlqEnabled                 dynamicconfig.BoolPropertyFn
		priorityAssigner           queues.PriorityAssigner
		maxUnexpectedErrorAttempts dynamicconfig.IntPropertyFn
		dlqInternalErrors          dynamicconfig.BoolPropertyFn
		dlqErrorRules              []dynamicconfig.TaskDLQErrorRule
		task                       tasks.Task
		logger                     log.Logger
		throttleState              *queues.ThrottleState
	}
	option func(*params)
)

func TestExecutableSuite(t *testing.T) {
	s := new(executableSuite)
	suite.Run(t, s)
}

func (s *executableSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockExecutor = queues.NewMockExecutor(s.controller)
	s.mockScheduler = queues.NewMockScheduler(s.controller)
	s.mockRescheduler = queues.NewMockRescheduler(s.controller)
	s.mockNamespaceRegistry = namespace.NewMockRegistry(s.controller)
	s.mockClusterMetadata = cluster.NewMockMetadata(s.controller)
	s.metricsHandler = metricstest.NewCaptureHandler()

	s.mockNamespaceRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(tests.Namespace, nil).AnyTimes()
	s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{
		cluster.TestCurrentClusterName: {
			ShardCount: 1,
		},
	}).AnyTimes()

	s.timeSource = clock.NewEventTimeSource()
	s.chasmRegistry = chasm.NewRegistry(log.NewTestLogger())
}

func (s *executableSuite) TearDownSuite() {
	s.controller.Finish()
}

func (s *executableSuite) TestExecute_TaskExecuted() {
	executable := s.newTestExecutable()

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    true,
		ExecutionErr:        errors.New("some random error"),
	})
	s.Error(executable.Execute())

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    true,
		ExecutionErr:        nil,
	})
	s.NoError(executable.Execute())
}

func (s *executableSuite) TestExecute_InMemoryNoUserLatency_SingleAttempt() {
	scheduleLatency := 100 * time.Millisecond
	userLatency := 500 * time.Millisecond
	attemptLatency := time.Second
	attemptNoUserLatency := scheduleLatency + attemptLatency - userLatency

	testCases := []struct {
		name                         string
		taskErr                      error
		expectError                  bool
		expectedAttemptNoUserLatency time.Duration
		expectBackoff                bool
		expectResubmit               bool
	}{
		{
			name:                         "NoError",
			taskErr:                      nil,
			expectError:                  false,
			expectedAttemptNoUserLatency: attemptNoUserLatency,
			expectBackoff:                false,
		},
		{
			name:                         "UnavailableError",
			taskErr:                      serviceerror.NewUnavailable("some random error"),
			expectError:                  true,
			expectedAttemptNoUserLatency: attemptNoUserLatency,
			expectBackoff:                true,
			expectResubmit:               true,
		},
		{
			name:                         "NotFoundError",
			taskErr:                      serviceerror.NewNotFound("not found error"),
			expectError:                  false,
			expectedAttemptNoUserLatency: 0,
			expectBackoff:                false,
		},
		{
			name:                         "NotFoundErrorWrapped",
			taskErr:                      fmt.Errorf("%w: some reason", consts.ErrWorkflowCompleted),
			expectError:                  false,
			expectedAttemptNoUserLatency: 0,
			expectBackoff:                false,
		},
		{
			name:                         "BusyWorkflowError",
			taskErr:                      consts.ErrResourceExhaustedBusyWorkflow,
			expectError:                  true,
			expectedAttemptNoUserLatency: 0,
			expectBackoff:                false,
			expectResubmit:               true,
		},
		{
			name:                         "APSLimitError",
			taskErr:                      consts.ErrResourceExhaustedBusyWorkflow,
			expectError:                  true,
			expectedAttemptNoUserLatency: 0,
			expectBackoff:                false,
			expectResubmit:               true,
		},
		{
			name: "OPSLimitError",
			taskErr: &serviceerror.ResourceExhausted{
				Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_OPS_LIMIT,
				Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
				Message: "Namespace Max OPS Limit Reached.",
			},
			expectError:                  true,
			expectedAttemptNoUserLatency: 0,
			expectBackoff:                false,
			expectResubmit:               true,
		},
		{
			name:                         "PersistenceNamespaceLimitExceeded",
			taskErr:                      persistence.ErrPersistenceNamespaceLimitExceeded,
			expectError:                  true,
			expectedAttemptNoUserLatency: 0,
			expectBackoff:                false,
			expectResubmit:               true,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {

			executable := s.newTestExecutable()

			now := time.Now()
			s.timeSource.Update(now)
			executable.SetScheduledTime(now)

			now = now.Add(scheduleLatency)
			s.timeSource.Update(now)

			s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Do(func(ctx context.Context, taskInfo any) {
				metrics.ContextCounterAdd(
					ctx,
					metrics.HistoryWorkflowExecutionCacheLatency.Name(),
					int64(userLatency),
				)

				now = now.Add(attemptLatency)
				s.timeSource.Update(now)
			}).Return(queues.ExecuteResponse{
				ExecutionMetricTags: nil,
				ExecutedAsActive:    true,
				ExecutionErr:        tc.taskErr,
			})

			err := executable.Execute()
			if err != nil {
				err = executable.HandleErr(err)
			}

			if tc.expectError {
				s.Error(err)
				if tc.expectResubmit {
					s.mockScheduler.EXPECT().TrySubmit(executable).Return(false)
				}
				s.mockRescheduler.EXPECT().Add(executable, gomock.Any(), gomock.Any())
				executable.Nack(err)
				return
			}

			s.NoError(err)
			capture := s.metricsHandler.StartCapture()
			executable.Ack()
			snapshot := capture.Snapshot()
			recordings := snapshot[metrics.TaskLatency.Name()]
			if tc.expectedAttemptNoUserLatency == 0 {
				// invalid task, no noUserLatency will be recorded.
				s.Empty(recordings)
				return
			}

			s.Len(recordings, 1)
			actualAttemptNoUserLatency, ok := recordings[0].Value.(time.Duration)
			s.True(ok)
			if tc.expectBackoff {
				// the backoff duration is random, so we can't compare the exact value
				s.Less(tc.expectedAttemptNoUserLatency, actualAttemptNoUserLatency)
			} else {
				s.Equal(tc.expectedAttemptNoUserLatency, actualAttemptNoUserLatency)
			}
		})
	}
}

func (s *executableSuite) TestExecute_InMemoryNoUserLatency_MultipleAttempts() {
	numAttempts := 3
	scheduleLatencies := []time.Duration{100 * time.Millisecond, 150 * time.Millisecond, 200 * time.Millisecond}
	userLatencies := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond}
	attemptLatencies := []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}
	taskErrors := []error{
		serviceerror.NewUnavailable("test unavailable error"),
		consts.ErrResourceExhaustedBusyWorkflow,
		nil,
	}
	expectedInMemoryNoUserLatency := scheduleLatencies[0] + attemptLatencies[0] - userLatencies[0] +
		scheduleLatencies[2] + attemptLatencies[2] - userLatencies[2]
	_ = expectedInMemoryNoUserLatency

	executable := s.newTestExecutable()

	now := time.Now()
	s.timeSource.Update(now)
	executable.SetScheduledTime(now)

	for i := 0; i != numAttempts; i++ {
		now = now.Add(scheduleLatencies[i])
		s.timeSource.Update(now)

		s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Do(func(ctx context.Context, taskInfo any) {
			metrics.ContextCounterAdd(
				ctx,
				metrics.HistoryWorkflowExecutionCacheLatency.Name(),
				int64(userLatencies[i]),
			)

			now = now.Add(attemptLatencies[i])
			s.timeSource.Update(now)
		}).Return(queues.ExecuteResponse{
			ExecutionMetricTags: nil,
			ExecutedAsActive:    true,
			ExecutionErr:        taskErrors[i],
		})

		err := executable.Execute()
		if err != nil {
			err = executable.HandleErr(err)
		}

		if taskErrors[i] != nil {
			s.Error(err)
			s.mockScheduler.EXPECT().TrySubmit(executable).Return(true)
			executable.Nack(err)
		} else {
			s.NoError(err)
			capture := s.metricsHandler.StartCapture()
			executable.Ack()
			snapshot := capture.Snapshot()
			recordings := snapshot[metrics.TaskLatency.Name()]
			s.Len(recordings, 1)
			actualInMemoryNoUserLatency, ok := recordings[0].Value.(time.Duration)
			s.True(ok)
			s.Equal(expectedInMemoryNoUserLatency, actualInMemoryNoUserLatency)
		}
	}
}

func (s *executableSuite) TestExecute_InMemoryNoUserLatency_ResetOnStandbyToActiveFlip() {
	// A task accrues in-memory latency while executing as standby, then the namespace fails
	// over and the same task completes as active. The standby-accrued latency must be reset on
	// the standby->active flip so the TaskLatency recorded at Ack reflects only the active
	// attempt, not the (large) standby wait carried over from before the failover.
	const standbyScheduleLatency = 500 * time.Millisecond
	const standbyAttemptLatency = 4 * time.Second
	const activeScheduleLatency = 10 * time.Millisecond
	const activeAttemptLatency = 20 * time.Millisecond

	executable := s.newTestExecutable()

	now := time.Now()
	s.timeSource.Update(now)
	executable.SetScheduledTime(now)

	// Standby attempt: not ready (retryable error), accrues ~4.5s.
	now = now.Add(standbyScheduleLatency)
	s.timeSource.Update(now)
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Do(func(_ context.Context, _ any) {
		now = now.Add(standbyAttemptLatency)
		s.timeSource.Update(now)
	}).Return(queues.ExecuteResponse{
		ExecutedAsActive: false,
		ExecutionErr:     serviceerror.NewUnavailable("standby task not ready"),
	})
	err := executable.Execute()
	s.Error(err)
	err = executable.HandleErr(err)
	s.Error(err)
	s.mockScheduler.EXPECT().TrySubmit(executable).Return(true)
	executable.Nack(err) // resets scheduledTime to now; inMemoryNoUserLatency now holds the standby wait

	// Failover: the same task now executes as active and succeeds.
	now = now.Add(activeScheduleLatency)
	s.timeSource.Update(now)
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Do(func(_ context.Context, _ any) {
		now = now.Add(activeAttemptLatency)
		s.timeSource.Update(now)
	}).Return(queues.ExecuteResponse{
		ExecutedAsActive: true,
		ExecutionErr:     nil,
	})
	s.NoError(executable.Execute())

	capture := s.metricsHandler.StartCapture()
	executable.Ack()
	snapshot := capture.Snapshot()

	recordings := snapshot[metrics.TaskLatency.Name()]
	s.Len(recordings, 1)
	got, ok := recordings[0].Value.(time.Duration)
	s.True(ok)
	// Only the active attempt should be counted; the ~4.5s standby accrual must have been reset.
	s.Equal(activeScheduleLatency+activeAttemptLatency, got)
}

func (s *executableSuite) TestExecute_CapturePanic() {
	executable := s.newTestExecutable()

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).DoAndReturn(
		func(_ context.Context, _ queues.Executable) queues.ExecuteResponse {
			panic("test panic during execution")
		},
	)
	s.Error(executable.Execute())
}

func (s *executableSuite) TestExecute_CallerInfo() {
	executable := s.newTestExecutable()

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).DoAndReturn(
		func(ctx context.Context, _ queues.Executable) queues.ExecuteResponse {
			s.Equal(headers.CallerTypeBackgroundHigh, headers.GetCallerInfo(ctx).CallerType)
			return queues.ExecuteResponse{
				ExecutionMetricTags: nil,
				ExecutedAsActive:    true,
				ExecutionErr:        nil,
			}
		},
	)
	s.NoError(executable.Execute())

	executable = s.newTestExecutable(func(p *params) {
		p.priorityAssigner = queues.NewStaticPriorityAssigner(ctasks.PriorityLow)
	})
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).DoAndReturn(
		func(ctx context.Context, _ queues.Executable) queues.ExecuteResponse {
			s.Equal(headers.CallerTypeBackgroundLow, headers.GetCallerInfo(ctx).CallerType)
			return queues.ExecuteResponse{
				ExecutionMetricTags: nil,
				ExecutedAsActive:    true,
				ExecutionErr:        nil,
			}
		},
	)
	s.NoError(executable.Execute())

	executable = s.newTestExecutable(func(p *params) {
		p.priorityAssigner = queues.NewStaticPriorityAssigner(ctasks.PriorityPreemptable)
	})
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).DoAndReturn(
		func(ctx context.Context, _ queues.Executable) queues.ExecuteResponse {
			s.Equal(headers.CallerTypePreemptable, headers.GetCallerInfo(ctx).CallerType)
			return queues.ExecuteResponse{
				ExecutionMetricTags: nil,
				ExecutedAsActive:    true,
				ExecutionErr:        nil,
			}
		},
	)
	s.NoError(executable.Execute())
}

func (s *executableSuite) TestExecute_TaskProcessingNoPersistenceLatency_RecordedWhenPersistenceInContext() {
	scheduleLatency := 100 * time.Millisecond
	persistenceDuration := 50 * time.Millisecond
	attemptLatency := 200 * time.Millisecond
	expectedNoPersistence := attemptLatency - persistenceDuration

	executable := s.newTestExecutable()

	now := time.Now()
	s.timeSource.Update(now)
	executable.SetScheduledTime(now)

	now = now.Add(scheduleLatency)
	s.timeSource.Update(now)

	capture := s.metricsHandler.StartCapture()

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Do(func(ctx context.Context, _ any) {
		metrics.ContextCounterAdd(ctx, metrics.TaskPersistenceLatency.Name(), int64(persistenceDuration))
		now = now.Add(attemptLatency)
		s.timeSource.Update(now)
	}).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    true,
		ExecutionErr:        nil,
	})

	s.NoError(executable.Execute())

	snapshot := capture.Snapshot()
	recordings := snapshot[metrics.TaskProcessingNoPersistenceLatency.Name()]
	s.Require().Len(recordings, 1)
	actualNoPersistence, ok := recordings[0].Value.(time.Duration)
	s.Require().True(ok)
	s.Equal(expectedNoPersistence, actualNoPersistence)
}

func (s *executableSuite) TestExecute_TaskProcessingNoPersistenceLatency_NotRecordedWhenNoPersistence() {
	scheduleLatency := 100 * time.Millisecond
	attemptLatency := 200 * time.Millisecond

	executable := s.newTestExecutable()

	now := time.Now()
	s.timeSource.Update(now)
	executable.SetScheduledTime(now)

	now = now.Add(scheduleLatency)
	s.timeSource.Update(now)

	capture := s.metricsHandler.StartCapture()

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Do(func(ctx context.Context, _ any) {
		// Do not add TaskPersistenceLatency to context (simulates transfer/timer task that never calls visibility).
		now = now.Add(attemptLatency)
		s.timeSource.Update(now)
	}).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    true,
		ExecutionErr:        nil,
	})

	s.NoError(executable.Execute())

	snapshot := capture.Snapshot()
	recordings := snapshot[metrics.TaskProcessingNoPersistenceLatency.Name()]
	s.Empty(recordings)
}

func (s *executableSuite) TestExecuteHandleErr_ResetAttempt() {
	testCases := []struct {
		name            string
		executionResp   queues.ExecuteResponse
		expectedAttempt int64
	}{
		{
			name: "no failover",
			executionResp: queues.ExecuteResponse{
				ExecutionMetricTags: nil,
				ExecutedAsActive:    true,
				ExecutionErr:        errors.New("some random error"),
			},
			expectedAttempt: 2,
		},
		{
			name: "with failover",
			executionResp: queues.ExecuteResponse{
				ExecutionMetricTags: nil,
				ExecutedAsActive:    false,
				ExecutionErr:        nil,
			},
			expectedAttempt: 1,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			executable := s.newTestExecutable()
			s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(tc.executionResp)
			err := executable.Execute()
			if tc.executionResp.ExecutionErr != nil {
				s.Error(err)
				s.Error(executable.HandleErr(err))
			} else {
				s.NoError(err)
			}

			capture := s.metricsHandler.StartCapture()
			executable.Ack()
			snapshot := capture.Snapshot()
			s.Equal(tc.expectedAttempt, snapshot[metrics.TaskAttempt.Name()][0].Value)
			s.metricsHandler.StopCapture(capture)
		})
	}
}

// Expected-retryable errors skip the DLQ threshold entirely, but should still behave like any
// other attempt otherwise.
func (s *executableSuite) TestHandleErr_ExpectedRetryableError_AttemptAndMetricsUnaffected() {
	testCases := []struct {
		name    string
		taskErr error
	}{
		{
			name: "SystemScopedResourceExhausted",
			taskErr: &serviceerror.ResourceExhausted{
				Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
				Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
				Message: "test",
			},
		},
		{
			name:    "BusyWorkflow",
			taskErr: consts.ErrResourceExhaustedBusyWorkflow,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			// attempt starts at 1, so 30 HandleErr calls land it at exactly 31 - one past
			// taskCriticalLogMetricAttempts (30).
			const numAttempts = 30
			const finalAttempt = numAttempts + 1

			queueWriter := &queuestest.FakeQueueWriter{}
			executable := s.newTestExecutable(func(p *params) {
				p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
				p.dlqEnabled = func() bool { return true }
				p.maxUnexpectedErrorAttempts = func() int { return 1 }
			})
			s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
				ExecutionMetricTags: nil,
				ExecutedAsActive:    true,
				ExecutionErr:        tc.taskErr,
			}).Times(numAttempts)

			capture := s.metricsHandler.StartCapture()
			for range numAttempts {
				err := executable.Execute()
				s.Error(err)
				handledErr := executable.HandleErr(err)
				s.Error(handledErr)
				s.NotErrorIs(handledErr, queues.ErrTerminalTaskFailure)
			}

			// unexpectedErrorAttempts never climbed: no DLQ write despite maxUnexpectedErrorAttempts == 1.
			s.Empty(queueWriter.EnqueueTaskRequests)

			// attempt still climbs, and TaskAttempt still records once it crosses the floor.
			inFlight := capture.Snapshot()[metrics.TaskAttempt.Name()]
			s.Len(inFlight, 1)
			s.EqualValues(finalAttempt, inFlight[0].Value)

			executable.Ack()
			snapshot := capture.Snapshot()
			s.metricsHandler.StopCapture(capture)
			terminal := snapshot[metrics.TaskAttempt.Name()]
			s.Len(terminal, 2)
			s.EqualValues(finalAttempt, terminal[1].Value)
		})
	}
}

func (s *executableSuite) TestHandleErr_IsAlertableError() {
	testCases := []struct {
		name                  string
		taskErr               error
		expectedAlertable     bool
		expectedCauseTagValue string
	}{
		{
			name:              "ResourceExhausted_NamespaceScoped_NotBusyWorkflow",
			taskErr:           consts.ErrResourceExhaustedAPSLimit,
			expectedAlertable: false,
		},
		{
			name:                  "ResourceExhausted_BusyWorkflow",
			taskErr:               consts.ErrResourceExhaustedBusyWorkflow,
			expectedAlertable:     true,
			expectedCauseTagValue: enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW.String(),
		},
		{
			name: "ResourceExhausted_SystemScoped",
			taskErr: &serviceerror.ResourceExhausted{
				Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
				Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
				Message: "test",
			},
			expectedAlertable:     true,
			expectedCauseTagValue: enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED.String(),
		},
		{
			name: "ResourceExhausted_ScopeUnspecified",
			taskErr: &serviceerror.ResourceExhausted{
				Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_CIRCUIT_BREAKER_OPEN,
				Message: "test",
			},
			expectedAlertable:     true,
			expectedCauseTagValue: enumspb.RESOURCE_EXHAUSTED_CAUSE_CIRCUIT_BREAKER_OPEN.String(),
		},
		{
			name:                  "UnclassifiedCatchall",
			taskErr:               errors.New("some random error"),
			expectedAlertable:     true,
			expectedCauseTagValue: util.ErrorType(errors.New("some random error")),
		},
		{
			name:              "NamespaceNotActive",
			taskErr:           serviceerror.NewNamespaceNotActive("", "", ""),
			expectedAlertable: false,
		},
		{
			name:              "ErrDependencyTaskNotCompleted",
			taskErr:           consts.ErrDependencyTaskNotCompleted,
			expectedAlertable: false,
		},
		{
			name:              "ErrTaskRetry",
			taskErr:           consts.ErrTaskRetry,
			expectedAlertable: false,
		},
		{
			name:              "ErrNamespaceHandover",
			taskErr:           consts.ErrNamespaceHandover,
			expectedAlertable: false,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			executable := s.newTestExecutable()
			s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
				ExecutionMetricTags: nil,
				ExecutedAsActive:    true,
				ExecutionErr:        tc.taskErr,
			})

			err := executable.Execute()
			s.Error(err)
			s.Error(executable.HandleErr(err))

			capture := s.metricsHandler.StartCapture()
			executable.Ack()
			snapshot := capture.Snapshot()
			s.metricsHandler.StopCapture(capture)
			recording := snapshot[metrics.TaskAlertableAttempt.Name()][0]
			isAlertable := recording.Value == int64(1)
			s.Equal(tc.expectedAlertable, isAlertable, "isAlertableError(%v)", tc.taskErr)
			if tc.expectedAlertable {
				s.Equal(tc.expectedCauseTagValue, recording.Tags[metrics.LastAttemptCauseTagName], "cause tag for %v", tc.taskErr)
			}
		})
	}
}

func (s *executableSuite) TestAck_AlertableAttemptStageTag_Terminal() {
	executable := s.newTestExecutable()
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    true,
		ExecutionErr:        consts.ErrResourceExhaustedBusyWorkflow,
	})

	err := executable.Execute()
	s.Error(err)
	s.Error(executable.HandleErr(err))

	capture := s.metricsHandler.StartCapture()
	executable.Ack()
	snapshot := capture.Snapshot()
	s.metricsHandler.StopCapture(capture)

	recording := snapshot[metrics.TaskAlertableAttempt.Name()][0]
	s.Equal(metrics.AttemptStageTerminal, recording.Tags[metrics.AttemptStageTagName])
}

// Guards against a zero-value (empty) cause tag when no alertable error ever occurred.
func (s *executableSuite) TestAck_AlertableAttemptCauseTag_NoAlertableError() {
	executable := s.newTestExecutable()

	capture := s.metricsHandler.StartCapture()
	executable.Ack()
	snapshot := capture.Snapshot()
	s.metricsHandler.StopCapture(capture)

	recording := snapshot[metrics.TaskAlertableAttempt.Name()][0]
	s.Contains(recording.Tags, metrics.LastAttemptCauseTagName)
	s.NotEmpty(recording.Tags[metrics.LastAttemptCauseTagName])
}

func (s *executableSuite) TestHandleErr_AlertableAttemptStageTag_InFlight() {
	executable := s.newTestExecutable()
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    true,
		ExecutionErr:        consts.ErrResourceExhaustedBusyWorkflow,
	}).Times(30) // attempt starts at 1; 30 HandleErr calls land it at 31, crossing the floor (30) once.

	capture := s.metricsHandler.StartCapture()
	for range 30 {
		err := executable.Execute()
		s.Error(err)
		s.Error(executable.HandleErr(err))
	}
	snapshot := capture.Snapshot()
	s.metricsHandler.StopCapture(capture)

	recordings := snapshot[metrics.TaskAlertableAttempt.Name()]
	s.Len(recordings, 1)
	s.Equal(metrics.AttemptStageInFlight, recordings[0].Tags[metrics.AttemptStageTagName])
	s.Equal(enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW.String(), recordings[0].Tags[metrics.LastAttemptCauseTagName])
}

func (s *executableSuite) TestExecuteHandleErr_Corrupted() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return false
		}
	})

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).DoAndReturn(
		func(_ context.Context, _ queues.Executable) queues.ExecuteResponse {
			panic(serialization.NewUnknownEncodingTypeError("unknownEncoding", enumspb.ENCODING_TYPE_PROTO3))
		},
	).Times(2)
	err := executable.Execute()
	s.Error(err)
	s.NoError(executable.HandleErr(err))
	s.Error(executable.Execute())
}

func (s *executableSuite) TestExecute_SendToDLQAfterMaxAttempts() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
		p.maxUnexpectedErrorAttempts = func() int {
			return 2
		}
	})
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        errors.New("some random error"),
	}).Times(2)

	// Attempt 1
	err := executable.Execute()
	s.Error(executable.HandleErr(err))

	// Attempt 2
	err = executable.Execute()
	err2 := executable.HandleErr(err)
	s.ErrorIs(err2, queues.ErrTerminalTaskFailure)
	s.NoError(executable.Execute())
	s.Len(queueWriter.EnqueueTaskRequests, 1)
}

func (s *executableSuite) TestExecute_DontSendToDLQAfterMaxAttemptsDLQDisabled() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return false
		}
		p.maxUnexpectedErrorAttempts = func() int {
			return 1
		}
	})

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        errors.New("some random error"),
	}).Times(2)

	// Attempt 1
	err := executable.Execute()
	s.Error(executable.HandleErr(err))

	// Attempt 2
	s.Error(executable.Execute())
	s.Error(executable.HandleErr(err))
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestExecute_DontSendToDLQAfterMaxAttemptsExpectedError() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
		p.maxUnexpectedErrorAttempts = func() int {
			return 1
		}
	})

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr: &serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: "test",
		},
	}).Times(2)

	// Attempt 1
	err := executable.Execute()
	s.Error(executable.HandleErr(err))

	// Attempt 2
	s.Error(executable.Execute())
	s.Error(executable.HandleErr(err))
	s.Empty(queueWriter.EnqueueTaskRequests)
}

// TestExecuteRetriedWriteTerminalFailure verifies how the queue classifies the error of a task whose shard write was
// retried. A task that was throttled last must not count as an unexpected failure, even if an earlier attempt of the
// write may have committed.
func (s *executableSuite) TestExecuteRetriedWriteTerminalFailure() {
	unavailableErr := serviceerror.NewUnavailable("connection lost during commit")
	testCases := []struct {
		name     string
		attempts []error
		terminal bool
	}{
		{"RateLimited", []error{persistence.ErrPersistenceSystemLimitExceeded}, false},
		{"UnavailableThenRateLimited", []error{unavailableErr, persistence.ErrPersistenceSystemLimitExceeded}, false},
		{"DataLossThenRateLimited", []error{serviceerror.NewDataLoss("corrupted"), persistence.ErrPersistenceSystemLimitExceeded}, false},
		{"UnavailableEveryTime", []error{unavailableErr, unavailableErr}, true},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			executionManager := persistence.NewMockExecutionManager(s.controller)
			for _, err := range tc.attempts {
				executionManager.EXPECT().AddHistoryTasks(gomock.Any(), gomock.Any()).Return(err)
			}
			shardContext := shard.NewStubContext(
				s.controller,
				shard.ContextConfigOverrides{
					ShardInfo:       &persistencespb.ShardInfo{ShardId: 1, RangeId: 1},
					Config:          tests.NewDynamicConfig(),
					Registry:        s.mockNamespaceRegistry,
					ClusterMetadata: s.mockClusterMetadata,
					ExecutionManager: persistence.NewExecutionPersistenceRetryableClient(
						executionManager,
						backoff.NewConstantDelayRetryPolicy(time.Millisecond).WithMaximumAttempts(2),
						persistenceclient.IsPersistenceTransientError,
					),
				},
				nil,
			)
			defer shardContext.StopForTest()
			engine := historyi.NewMockEngine(s.controller)
			engine.EXPECT().NotifyNewTasks(gomock.Any()).AnyTimes()
			engine.EXPECT().Stop().AnyTimes()
			shardContext.SetEngineForTesting(engine)
			shardContext.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

			queueWriter := &queuestest.FakeQueueWriter{}
			executable := s.newTestExecutable(func(p *params) {
				p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
				p.dlqEnabled = func() bool { return true }
				p.maxUnexpectedErrorAttempts = func() int { return 1 }
			})
			s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).DoAndReturn(
				func(ctx context.Context, _ queues.Executable) queues.ExecuteResponse {
					return queues.ExecuteResponse{
						ExecutedAsActive: true,
						ExecutionErr: shardContext.AddTasks(ctx, &persistence.AddHistoryTasksRequest{
							ShardID:     shardContext.GetShardID(),
							NamespaceID: tests.NamespaceID.String(),
							WorkflowID:  tests.WorkflowID,
							Tasks: map[tasks.Category][]tasks.Task{
								tasks.CategoryTransfer: {tasks.NewFakeTask(tests.WorkflowKey, tasks.CategoryTransfer, time.Time{})},
							},
						}),
					}
				})

			err := executable.HandleErr(executable.Execute())
			s.Require().Error(err)
			s.Require().Equal(tc.terminal, errors.Is(err, queues.ErrTerminalTaskFailure), "HandleErr returned %v", err)
			s.Require().Empty(queueWriter.EnqueueTaskRequests)
			if tc.terminal {
				// The next execution writes the task to the DLQ.
				s.Require().NoError(executable.Execute())
				s.Require().Len(queueWriter.EnqueueTaskRequests, 1)
			}
		})
	}
}

func (s *executableSuite) TestExecute_SendToDLQAfterMaxAttemptsThenDisableDropCorruption() {
	queueWriter := &queuestest.FakeQueueWriter{}
	dlqEnabled := true
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return dlqEnabled
		}
		p.maxUnexpectedErrorAttempts = func() int {
			return 1
		}
	})
	execError := serialization.NewDeserializationError(enumspb.ENCODING_TYPE_PROTO3, errors.New("random error"))
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        execError,
	}).Times(1)

	err := executable.Execute()
	err2 := executable.HandleErr(err)

	s.ErrorIs(err2, queues.ErrTerminalTaskFailure)
	s.Contains(err2.Error(), execError.Error())

	dlqEnabled = false
	s.NoError(executable.Execute())
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestExecute_SendToDLQAfterMaxAttemptsThenDisable() {
	queueWriter := &queuestest.FakeQueueWriter{}
	dlqEnabled := true
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return dlqEnabled
		}
		p.maxUnexpectedErrorAttempts = func() int {
			return 1
		}
	})
	execError := errors.New("some random error")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        execError,
	}).Times(1)

	err := executable.Execute()
	err2 := executable.HandleErr(err)

	s.ErrorIs(err2, queues.ErrTerminalTaskFailure)

	dlqEnabled = false

	// Make sure task is retried this time
	execError2 := errors.New("some other random error")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        execError2,
	}).Times(1)
	s.ErrorIs(executable.Execute(), execError2)
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestExecute_SendsInternalErrorsToDLQ_WhenEnabled() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
		p.dlqInternalErrors = func() bool {
			return true
		}
	})

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        serviceerror.NewInternal("injected error"),
	}).Times(1)

	err := executable.HandleErr(executable.Execute())
	s.ErrorIs(err, queues.ErrTerminalTaskFailure)
	s.NoError(executable.Execute())
	s.Len(queueWriter.EnqueueTaskRequests, 1)
}

func (s *executableSuite) TestExecute_DoesntSendInternalErrorsToDLQ_WhenDisabled() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
		p.dlqInternalErrors = func() bool {
			return false
		}
	})

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        serviceerror.NewInternal("injected error"),
	}).Times(2)

	// Attempt 1
	err := executable.Execute()
	s.Error(executable.HandleErr(err))

	// Attempt 2
	err = executable.Execute()
	s.Error(err)
	s.Error(executable.HandleErr(err))
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestExecute_SendInternalErrorsToDLQ_ThenDisable() {
	queueWriter := &queuestest.FakeQueueWriter{}
	dlqEnabled := true
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return dlqEnabled
		}
		p.dlqInternalErrors = func() bool {
			return true
		}
	})

	injectedErr := serviceerror.NewInternal("injected error")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        injectedErr,
	}).Times(2)

	s.ErrorIs(executable.HandleErr(executable.Execute()), queues.ErrTerminalTaskFailure)

	// The task should be dropped but not sent to DLQ
	dlqEnabled = false
	s.ErrorIs(executable.Execute(), injectedErr)
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestExecute_DLQ() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
	})

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).DoAndReturn(
		func(_ context.Context, _ queues.Executable) queues.ExecuteResponse {
			panic(serialization.NewUnknownEncodingTypeError("unknownEncoding", enumspb.ENCODING_TYPE_PROTO3))
		},
	)
	err := executable.Execute()
	s.Error(err)
	s.Error(executable.HandleErr(err))
	s.NoError(executable.Execute())
	s.Len(queueWriter.EnqueueTaskRequests, 1)
}

func (s *executableSuite) TestExecute_DLQThenDisable() {
	queueWriter := &queuestest.FakeQueueWriter{}
	dlqEnabled := true
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return dlqEnabled
		}
	})

	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).DoAndReturn(
		func(_ context.Context, _ queues.Executable) queues.ExecuteResponse {
			panic(serialization.NewUnknownEncodingTypeError("unknownEncoding", enumspb.ENCODING_TYPE_PROTO3))
		},
	)
	err := executable.Execute()
	s.Error(err)
	s.Error(executable.HandleErr(err))
	dlqEnabled = false
	s.NoError(executable.Execute())
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestExecute_DLQFailThenRetry() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
	})

	capture := s.metricsHandler.StartCapture()
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).DoAndReturn(
		func(_ context.Context, _ queues.Executable) queues.ExecuteResponse {
			panic(serialization.NewUnknownEncodingTypeError("unknownEncoding", enumspb.ENCODING_TYPE_PROTO3))
		},
	)
	err := executable.Execute()
	s.Error(err)
	s.Error(executable.HandleErr(err))
	queueWriter.EnqueueTaskErr = errors.New("some random error")
	err = executable.Execute()
	s.Error(err)
	s.Error(executable.HandleErr(err))
	queueWriter.EnqueueTaskErr = nil
	err = executable.Execute()
	s.NoError(err)
	snapshot := capture.Snapshot()
	s.Len(snapshot[metrics.TaskTerminalFailures.Name()], 1)
	s.Len(snapshot[metrics.TaskDLQFailures.Name()], 1)
	s.Len(snapshot[metrics.TaskDLQSendLatency.Name()], 2)
}

func (s *executableSuite) TestHandleErr_EntityNotExists() {
	executable := s.newTestExecutable()

	s.NoError(executable.HandleErr(serviceerror.NewNotFound("")))
}

func (s *executableSuite) TestHandleErr_ErrTaskRetry() {
	executable := s.newTestExecutable()

	s.Equal(consts.ErrTaskRetry, executable.HandleErr(consts.ErrTaskRetry))
}

func (s *executableSuite) TestHandleErr_ErrDeleteOpenExecution() {
	executable := s.newTestExecutable()

	s.Equal(consts.ErrDependencyTaskNotCompleted, executable.HandleErr(consts.ErrDependencyTaskNotCompleted))
}

func (s *executableSuite) TestHandleErr_ErrTaskDiscarded() {
	executable := s.newTestExecutable()

	s.NoError(executable.HandleErr(consts.ErrTaskDiscarded))
}

func (s *executableSuite) TestHandleErr_ErrTaskVersionMismatch() {
	executable := s.newTestExecutable()

	s.NoError(executable.HandleErr(consts.ErrTaskVersionMismatch))
}

func (s *executableSuite) TestHandleErr_NamespaceNotActiveError() {
	err := serviceerror.NewNamespaceNotActive("", "", "")

	s.Equal(err, s.newTestExecutable().HandleErr(err))
}

func (s *executableSuite) TestHandleErr_RandomErr() {
	executable := s.newTestExecutable()

	s.Error(executable.HandleErr(errors.New("random error")))
}

// The failure log reports the attempt that failed, not the one that will run next.
func (s *executableSuite) TestHandleErr_UnexpectedError_LogsFailedAttempt() {
	const numAttempts = 3

	var loggedAttempts []int32
	logger := log.NewMockLogger(s.controller)
	logger.EXPECT().Warn("Fail to process task", gomock.Any()).Do(func(_ string, tags ...tag.Tag) {
		for _, t := range tags {
			if t.Key() == "attempt" {
				loggedAttempts = append(loggedAttempts, t.Value().(int32))
			}
		}
	}).Times(numAttempts)

	executable := s.newTestExecutable(func(p *params) {
		p.logger = logger
	})
	for range numAttempts {
		s.Error(executable.HandleErr(errors.New("random error")))
	}

	s.Equal([]int32{1, 2, 3}, loggedAttempts)
}

func (s *executableSuite) TestTaskAck_ValidTask_NoRetry() {
	executable := s.newTestExecutable()

	s.Equal(ctasks.TaskStatePending, executable.State())

	capture := s.metricsHandler.StartCapture()

	executable.Ack()
	s.Equal(ctasks.TaskStateAcked, executable.State())

	snapshot := capture.Snapshot()
	s.Len(snapshot[metrics.TaskAttempt.Name()], 1)
	s.Len(snapshot[metrics.TaskLatency.Name()], 1)
	s.Len(snapshot[metrics.TaskQueueLatency.Name()], 1)
}

func (s *executableSuite) TestTaskAck_ValidTask_WithRetry() {
	executable := s.newTestExecutable()

	s.Equal(ctasks.TaskStatePending, executable.State())

	// For retried tasks, they are not considered invalid even
	// if their last attempt completed with a invalid task error.
	_ = executable.HandleErr(context.DeadlineExceeded)
	_ = executable.HandleErr(consts.ErrActivityNotFound)

	capture := s.metricsHandler.StartCapture()

	executable.Ack()
	s.Equal(ctasks.TaskStateAcked, executable.State())

	snapshot := capture.Snapshot()
	s.Len(snapshot[metrics.TaskAttempt.Name()], 1)
	s.Len(snapshot[metrics.TaskLatency.Name()], 1)
	s.Len(snapshot[metrics.TaskQueueLatency.Name()], 1)
}

func (s *executableSuite) TestTaskAck_InvalidTask() {
	executable := s.newTestExecutable()

	s.Equal(ctasks.TaskStatePending, executable.State())

	// This will mark the task as invalid
	_ = executable.HandleErr(consts.ErrActivityNotFound)

	capture := s.metricsHandler.StartCapture()

	executable.Ack()
	s.Equal(ctasks.TaskStateAcked, executable.State())

	snapshot := capture.Snapshot()
	s.Empty(snapshot[metrics.TaskAttempt.Name()])
	s.Empty(snapshot[metrics.TaskLatency.Name()])
	s.Empty(snapshot[metrics.TaskQueueLatency.Name()])
}

func (s *executableSuite) TestTaskNack_Resubmit_Success() {
	executable := s.newTestExecutable()

	s.mockScheduler.EXPECT().TrySubmit(executable).DoAndReturn(func(_ queues.Executable) bool {
		s.Equal(ctasks.TaskStatePending, executable.State())

		go func() {
			// access internal state in a separate goroutine to check if there's any race condition
			// between reschdule and nack.
			s.accessInternalState(executable)
		}()
		return true
	})

	executable.Nack(errors.New("some random error"))
}

func (s *executableSuite) TestTaskNack_Resubmit_Fail() {
	executable := s.newTestExecutable()

	s.mockScheduler.EXPECT().TrySubmit(executable).Return(false)
	s.mockRescheduler.EXPECT().Add(executable, gomock.AssignableToTypeOf(time.Now()), gomock.Any()).Do(func(_ queues.Executable, _ time.Time, _ queues.ThrottleKey) {
		s.Equal(ctasks.TaskStatePending, executable.State())

		go func() {
			// access internal state in a separate goroutine to check if there's any race condition
			// between reschdule and nack.
			s.accessInternalState(executable)
		}()
	}).Times(1)

	executable.Nack(errors.New("some random error"))
}

func (s *executableSuite) TestTaskNack_Reschedule() {

	testCases := []struct {
		name    string
		taskErr error
	}{
		{
			name:    "ErrTaskRetry",
			taskErr: consts.ErrTaskRetry, // this error won't trigger re-submit
		},
		{
			name:    "ErrDeleteOpenExecErr",
			taskErr: consts.ErrDependencyTaskNotCompleted, // this error won't trigger re-submit
		},
		{
			name:    "ErrNamespaceHandover",
			taskErr: consts.ErrNamespaceHandover, // this error won't trigger re-submit
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			executable := s.newTestExecutable()

			s.mockRescheduler.EXPECT().Add(executable, gomock.AssignableToTypeOf(time.Now()), gomock.Any()).Do(func(_ queues.Executable, _ time.Time, _ queues.ThrottleKey) {
				s.Equal(ctasks.TaskStatePending, executable.State())

				go func() {
					// access internal state in a separate goroutine to check if there's any race condition
					// between reschdule and nack.
					s.accessInternalState(executable)
				}()
			}).Times(1)

			executable.Nack(tc.taskErr)
		})
	}
}

func (s *executableSuite) TestTaskAbort() {
	executable := s.newTestExecutable()

	executable.Abort()

	s.NoError(executable.Execute()) // should be no-op and won't invoke executor

	executable.Ack() // should be no-op
	s.Equal(ctasks.TaskStateAborted, executable.State())

	executable.Nack(errors.New("some random error")) // should be no-op and won't invoke scheduler or rescheduler

	executable.Reschedule() // should be no-op and won't invoke rescheduler

	// all error should be treated as non-retryable to break retry loop
	s.False(executable.IsRetryableError(errors.New("some random error")))
}

func (s *executableSuite) TestTaskCancellation() {
	executable := s.newTestExecutable()

	executable.Cancel()

	s.NoError(executable.Execute()) // should be no-op and won't invoke executor

	executable.Ack() // should be no-op
	s.Equal(ctasks.TaskStateCancelled, executable.State())

	executable.Nack(errors.New("some random error")) // should be no-op and won't invoke scheduler or rescheduler

	executable.Reschedule() // should be no-op and won't invoke rescheduler

	// all error should be treated as non-retryable to break retry loop
	s.False(executable.IsRetryableError(errors.New("some random error")))
}

func (s *executableSuite) TestExecute_DLQRuleDoesNotMatch() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
		p.dlqErrorRules = []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "testpattern"}}
	})
	executionError := errors.New("some random error")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        executionError,
	}).Times(2)

	// Attempt 1
	err := executable.Execute()
	err2 := executable.HandleErr(err)
	s.Error(err2)
	s.NotErrorIs(err2, queues.ErrTerminalTaskFailure)
	s.Contains(err2.Error(), executionError.Error())

	// Attempt 2
	s.Error(executable.Execute())
	s.Error(executable.HandleErr(err))
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestExecute_NoDLQRules() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
	})
	executionError := errors.New("some random error")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        executionError,
	}).Times(2)

	// Attempt 1
	err := executable.Execute()
	err2 := executable.HandleErr(err)
	s.Error(err2)
	s.NotErrorIs(err2, queues.ErrTerminalTaskFailure)
	s.Contains(err2.Error(), executionError.Error())

	// Attempt 2
	s.Error(executable.Execute())
	s.Error(executable.HandleErr(err))
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestExecute_DLQRuleMatchesMultipleTasks() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable1 := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
		p.dlqErrorRules = []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "test substring 1|test substring 2"}}
	})
	executionError1 := errors.New("some random error with test substring 1")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable1).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        executionError1,
	}).Times(1)

	executable2 := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return true
		}
		p.dlqErrorRules = []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "test substring 1|test substring 2"}}
	})
	executionError2 := errors.New("some random error with test substring 2")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable2).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        executionError2,
	}).Times(1)

	// Attempt 1
	err := executable1.Execute()
	err2 := executable1.HandleErr(err)
	s.Error(err2)
	s.ErrorIs(err2, queues.ErrTerminalTaskFailure)
	s.Contains(err2.Error(), executionError1.Error())

	err = executable2.Execute()
	err2 = executable2.HandleErr(err)
	s.Error(err2)
	s.ErrorIs(err2, queues.ErrTerminalTaskFailure)
	s.Contains(err2.Error(), executionError2.Error())

	// Attempt 2
	s.NoError(executable1.Execute())
	s.NoError(executable2.Execute())
	s.Len(queueWriter.EnqueueTaskRequests, 2)
}

func (s *executableSuite) TestExecute_DLQRuleIfDLQDisabled() {
	queueWriter := &queuestest.FakeQueueWriter{}
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return false
		}
		p.dlqErrorRules = []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "test substring"}}
	})
	executionError := errors.New("some random error with test substring")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        executionError,
	}).Times(2)

	// Attempt 1
	err := executable.Execute()
	err2 := executable.HandleErr(err)
	s.Error(err2)
	s.ErrorIs(err2, queues.ErrTerminalTaskFailure)
	s.Contains(err2.Error(), executionError.Error())

	// Attempt 2
	s.Error(executable.Execute())
	s.Error(executable.HandleErr(err))
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestExecute_DLQRuleThenDisableDLQ() {
	queueWriter := &queuestest.FakeQueueWriter{}
	dlqEnabled := true
	executable := s.newTestExecutable(func(p *params) {
		p.dlqWriter = queues.NewDLQWriter(queueWriter, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
		p.dlqEnabled = func() bool {
			return dlqEnabled
		}
		p.dlqErrorRules = []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "test substring"}}
	})
	execError := errors.New("some random error with test substring")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        execError,
	}).Times(1)

	err := executable.Execute()
	err2 := executable.HandleErr(err)

	s.ErrorIs(err2, queues.ErrTerminalTaskFailure)

	dlqEnabled = false

	// Make sure task is retried this time
	execError2 := errors.New("some other random error")
	s.mockExecutor.EXPECT().Execute(gomock.Any(), executable).Return(queues.ExecuteResponse{
		ExecutionMetricTags: nil,
		ExecutedAsActive:    false,
		ExecutionErr:        execError2,
	}).Times(1)
	s.ErrorIs(executable.Execute(), execError2)
	s.Empty(queueWriter.EnqueueTaskRequests)
}

func (s *executableSuite) TestHandleErr_DLQErrorRules() {
	const busyErrMsg = "Workflow is busy."
	s.timeSource.Update(time.Unix(1_800_000_000, 0))

	testCases := []struct {
		name            string
		dlqDisabled     bool
		rules           []dynamicconfig.TaskDLQErrorRule
		visibilityDelay time.Duration
		// terminalAttempt is the first attempt whose error becomes ErrTerminalTaskFailure; 0 means none of the 3 attempts.
		terminalAttempt int
	}{
		{
			name: "nil rules do not match",
		},
		{
			name: "empty rule disables all rules",
			rules: []dynamicconfig.TaskDLQErrorRule{
				{},
				{ErrorPattern: "busy"},
			},
		},
		{
			name: "expiry-only rule disables even an earlier matching rule",
			rules: []dynamicconfig.TaskDLQErrorRule{
				{ErrorPattern: "busy"},
				{ExpiryTime: s.timeSource.Now().Add(time.Hour)},
			},
		},
		{
			name:            "rule without ExpiryTime matches on first attempt",
			rules:           []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "^Workflow is busy"}},
			terminalAttempt: 1,
		},
		{
			name: "rule ending in 72 hours matches immediately",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				ExpiryTime:   s.timeSource.Now().Add(72 * time.Hour),
			}},
			terminalAttempt: 1,
		},
		{
			name: "wildcard rule matches when namespace and task type match",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: ".*",
				Namespaces:   []string{tests.Namespace.String()},
				TaskTypes:    []enumsspb.TaskType{enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK},
			}},
			terminalAttempt: 1,
		},
		{
			name: "wildcard rule skips tasks with a different namespace",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: ".*",
				Namespaces:   []string{"other-ns"},
				TaskTypes:    []enumsspb.TaskType{enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK},
			}},
		},
		{
			name: "wildcard rule skips tasks with a different task type",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: ".*",
				Namespaces:   []string{tests.Namespace.String()},
				TaskTypes:    []enumsspb.TaskType{enumsspb.TASK_TYPE_TRANSFER_WORKFLOW_TASK},
			}},
		},
		{
			name: "filter with no ErrorPattern disables all rules",
			rules: []dynamicconfig.TaskDLQErrorRule{
				{ErrorPattern: "busy"},
				{Namespaces: []string{tests.Namespace.String()}},
			},
		},
		{
			name: "rule with invalid ErrorPattern disables all rules",
			rules: []dynamicconfig.TaskDLQErrorRule{
				{ErrorPattern: "busy"},
				{ErrorPattern: "busy("},
			},
		},
		{
			name: "invalid field in one rule disables matching rules before and after it",
			rules: []dynamicconfig.TaskDLQErrorRule{
				{ErrorPattern: "busy"},
				{ErrorPattern: "timeout", MinAttempts: -1},
				{ErrorPattern: ".*"},
			},
		},
		{
			name: "unknown internal task type disables an earlier matching rule",
			rules: []dynamicconfig.TaskDLQErrorRule{
				{ErrorPattern: "busy"},
				{ErrorPattern: "timeout", TaskTypes: []enumsspb.TaskType{999}},
			},
		},
		{
			name: "expired rule does not match",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				ExpiryTime:   s.timeSource.Now().Add(-time.Second),
			}},
		},
		{
			name: "rule does not match at ExpiryTime",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				ExpiryTime:   s.timeSource.Now(),
			}},
		},
		{
			name:  "error message does not match",
			rules: []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "some other error"}},
		},
		{
			name:            "rule still matches when DLQ is disabled",
			dlqDisabled:     true,
			rules:           []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "busy"}},
			terminalAttempt: 1,
		},
		{
			name: "namespace matches",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				Namespaces:   []string{"other-ns", tests.Namespace.String()},
			}},
			terminalAttempt: 1,
		},
		{
			name: "namespace does not match",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				Namespaces:   []string{"other-ns"},
			}},
		},
		{
			name: "task type matches",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				TaskTypes:    []enumsspb.TaskType{enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK},
			}},
			terminalAttempt: 1,
		},
		{
			name: "task type does not match",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				TaskTypes:    []enumsspb.TaskType{enumsspb.TASK_TYPE_ACTIVITY_TIMEOUT},
			}},
		},
		{
			name: "MinAttempts reached on third attempt",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				MinAttempts:  3,
			}},
			terminalAttempt: 3,
		},
		{
			name: "MinAttempts not reached",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				MinAttempts:  4,
			}},
		},
		{
			name:            "unset MinDelay matches a task with visibility time in the future",
			rules:           []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "busy"}},
			visibilityDelay: -time.Hour,
			terminalAttempt: 1,
		},
		{
			name: "MinDelay reached",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				MinDelay:     time.Hour,
			}},
			visibilityDelay: 2 * time.Hour,
			terminalAttempt: 1,
		},
		{
			name: "MinDelay not reached",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				MinDelay:     time.Hour,
			}},
			visibilityDelay: 30 * time.Minute,
		},
		{
			name: "all conditions satisfied",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				Namespaces:   []string{tests.Namespace.String()},
				TaskTypes:    []enumsspb.TaskType{enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK},
				MinAttempts:  2,
				MinDelay:     time.Hour,
			}},
			visibilityDelay: 2 * time.Hour,
			terminalAttempt: 2,
		},
		{
			name: "all conditions but namespace satisfied",
			rules: []dynamicconfig.TaskDLQErrorRule{{
				ErrorPattern: "busy",
				Namespaces:   []string{"other-ns"},
				TaskTypes:    []enumsspb.TaskType{enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK},
				MinAttempts:  2,
				MinDelay:     time.Hour,
			}},
			visibilityDelay: 2 * time.Hour,
		},
		{
			name: "second rule matches when first does not",
			rules: []dynamicconfig.TaskDLQErrorRule{
				{ErrorPattern: "busy", Namespaces: []string{"other-ns"}},
				{ErrorPattern: "busy", MinAttempts: 2},
			},
			terminalAttempt: 2,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			parentAssertions := s.Assertions
			s.Assertions = require.New(s.T())
			defer func() { s.Assertions = parentAssertions }()

			task := &tasks.ActivityTask{
				WorkflowKey:         definition.NewWorkflowKey(tests.NamespaceID.String(), tests.WorkflowID, tests.RunID),
				VisibilityTimestamp: s.timeSource.Now().Add(-tc.visibilityDelay),
			}
			executable := s.newTestExecutable(func(p *params) {
				p.task = task
				p.dlqEnabled = func() bool { return !tc.dlqDisabled }
				p.dlqErrorRules = tc.rules
			})
			capture := s.metricsHandler.StartCapture()
			defer s.metricsHandler.StopCapture(capture)

			for attempt := 1; attempt <= 3; attempt++ {
				err := executable.HandleErr(errors.New(busyErrMsg))
				if attempt == tc.terminalAttempt {
					s.ErrorIs(err, queues.ErrTerminalTaskFailure, "attempt %d", attempt)
					break
				}
				s.EqualError(err, busyErrMsg, "attempt %d", attempt)
			}

			recordings := capture.Snapshot()[metrics.TaskDLQErrorRuleMatches.Name()]
			if tc.terminalAttempt == 0 {
				s.Empty(recordings)
				return
			}
			s.Len(recordings, 1)
			s.Equal(tests.Namespace.String(), recordings[0].Tags[metrics.NamespaceTag("").Key])
			s.Equal(queues.GetTaskTypeTagValue(task, true, s.chasmRegistry), recordings[0].Tags[metrics.TaskTypeTagName])
		})
	}
}

func (s *executableSuite) newTestExecutable(opts ...option) queues.Executable {
	p := params{
		dlqWriter: nil,
		dlqEnabled: func() bool {
			return false
		},
		dlqInternalErrors: func() bool {
			return false
		},
		priorityAssigner: queues.NewNoopPriorityAssigner(),
		maxUnexpectedErrorAttempts: func() int {
			return math.MaxInt
		},
		task: tasks.NewFakeTask(
			definition.NewWorkflowKey(
				tests.NamespaceID.String(),
				tests.WorkflowID,
				tests.RunID,
			),
			tasks.CategoryTransfer,
			s.timeSource.Now(),
		),
		logger: log.NewTestLogger(),
	}
	for _, opt := range opts {
		opt(&p)
	}
	var matcher *queues.DLQErrorRuleMatcher
	if len(p.dlqErrorRules) > 0 {
		dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
			dynamicconfig.HistoryTaskDLQErrorRules.Key(): p.dlqErrorRules,
		}, p.logger)
		matcher = &queues.DLQErrorRuleMatcher{}
		s.T().Cleanup(matcher.Subscribe(dc, p.logger, testhooks.NewTestHooks()))
	}
	return queues.NewExecutable(
		queues.DefaultReaderId,
		p.task,
		s.mockExecutor,
		s.mockScheduler,
		s.mockRescheduler,
		p.priorityAssigner,
		s.timeSource,
		s.mockNamespaceRegistry,
		s.mockClusterMetadata,
		s.chasmRegistry,
		queues.GetTaskTypeTagValue,
		p.logger,
		s.metricsHandler,
		telemetry.NoopTracer,
		func(params *queues.ExecutableParams) {
			params.DLQEnabled = p.dlqEnabled
			params.DLQWriter = p.dlqWriter
			params.MaxUnexpectedErrorAttempts = p.maxUnexpectedErrorAttempts
			params.DLQInternalErrors = p.dlqInternalErrors
			params.DLQErrorRuleMatcher = matcher
			params.ThrottleState = p.throttleState
		},
	)
}

// mockSchedulerWithBusyHandler is a mock scheduler that also implements BusyWorkflowHandler
type mockSchedulerWithBusyHandler struct {
	*queues.MockScheduler
	handleBusyWorkflowCalled bool
	handleBusyWorkflowReturn bool
}

func (m *mockSchedulerWithBusyHandler) HandleBusyWorkflow(executable queues.Executable) bool {
	m.handleBusyWorkflowCalled = true
	return m.handleBusyWorkflowReturn
}

func (s *executableSuite) TestTaskNack_BusyWorkflow_HandledByBusyWorkflowHandler() {
	// Create a mock scheduler that implements BusyWorkflowHandler
	mockScheduler := &mockSchedulerWithBusyHandler{
		MockScheduler:            queues.NewMockScheduler(s.controller),
		handleBusyWorkflowReturn: true, // Handler successfully handles the task
	}

	executable := queues.NewExecutable(
		queues.DefaultReaderId,
		tasks.NewFakeTask(
			definition.NewWorkflowKey(
				tests.NamespaceID.String(),
				tests.WorkflowID,
				tests.RunID,
			),
			tasks.CategoryTransfer,
			s.timeSource.Now(),
		),
		s.mockExecutor,
		mockScheduler,
		s.mockRescheduler,
		queues.NewNoopPriorityAssigner(),
		s.timeSource,
		s.mockNamespaceRegistry,
		s.mockClusterMetadata,
		s.chasmRegistry,
		queues.GetTaskTypeTagValue,
		log.NewTestLogger(),
		s.metricsHandler,
		telemetry.NoopTracer,
		func(params *queues.ExecutableParams) {
			params.DLQEnabled = func() bool { return false }
		},
	)

	// Nack with ErrResourceExhaustedBusyWorkflow should trigger HandleBusyWorkflow
	executable.Nack(consts.ErrResourceExhaustedBusyWorkflow)

	// Verify HandleBusyWorkflow was called
	s.True(mockScheduler.handleBusyWorkflowCalled, "HandleBusyWorkflow should be called for busy workflow errors")
}

func (s *executableSuite) TestTaskNack_BusyWorkflow_FallbackToReschedule() {
	// Create a mock scheduler that implements BusyWorkflowHandler but returns false
	mockScheduler := &mockSchedulerWithBusyHandler{
		MockScheduler:            queues.NewMockScheduler(s.controller),
		handleBusyWorkflowReturn: false, // Handler does not handle the task
	}

	executable := queues.NewExecutable(
		queues.DefaultReaderId,
		tasks.NewFakeTask(
			definition.NewWorkflowKey(
				tests.NamespaceID.String(),
				tests.WorkflowID,
				tests.RunID,
			),
			tasks.CategoryTransfer,
			s.timeSource.Now(),
		),
		s.mockExecutor,
		mockScheduler,
		s.mockRescheduler,
		queues.NewNoopPriorityAssigner(),
		s.timeSource,
		s.mockNamespaceRegistry,
		s.mockClusterMetadata,
		s.chasmRegistry,
		queues.GetTaskTypeTagValue,
		log.NewTestLogger(),
		s.metricsHandler,
		telemetry.NoopTracer,
		func(params *queues.ExecutableParams) {
			params.DLQEnabled = func() bool { return false }
		},
	)

	// When HandleBusyWorkflow returns false, normal Nack logic kicks in.
	// For busy workflow errors, shouldResubmitOnNack returns true, so TrySubmit is called first.
	// If TrySubmit fails (returns false), then rescheduler.Add is called.
	mockScheduler.EXPECT().TrySubmit(executable).Return(false).Times(1)
	s.mockRescheduler.EXPECT().Add(executable, gomock.AssignableToTypeOf(time.Now()), gomock.Any()).Times(1)

	executable.Nack(consts.ErrResourceExhaustedBusyWorkflow)

	// Verify HandleBusyWorkflow was called first
	s.True(mockScheduler.handleBusyWorkflowCalled, "HandleBusyWorkflow should be called for busy workflow errors")
}

func (s *executableSuite) TestTaskNack_BusyWorkflow_NoHandlerFallsBackToReschedule() {
	// Test that when scheduler does not implement BusyWorkflowHandler,
	// busy workflow errors fall back to normal Nack path (TrySubmit then reschedule)
	executable := s.newTestExecutable()

	// When scheduler doesn't implement BusyWorkflowHandler, normal Nack flow is used.
	// For busy workflow errors, shouldResubmitOnNack returns true, so TrySubmit is called first.
	// If TrySubmit fails (returns false), then rescheduler.Add is called.
	s.mockScheduler.EXPECT().TrySubmit(executable).Return(false).Times(1)
	s.mockRescheduler.EXPECT().Add(executable, gomock.AssignableToTypeOf(time.Now()), gomock.Any()).Times(1)

	executable.Nack(consts.ErrResourceExhaustedBusyWorkflow)
}

func (s *executableSuite) accessInternalState(executable queues.Executable) {
	_ = fmt.Sprintf("%v", executable)
}

func (s *executableSuite) newTestThrottleState() *queues.ThrottleState {
	settings := dynamicconfig.DefaultTaskThrottleControllerSettings
	settings.Enabled = true
	return queues.NewThrottleState(
		func() dynamicconfig.TaskThrottleControllerSettings { return settings },
		s.timeSource,
		metrics.NoopMetricsHandler,
	)
}

func (s *executableSuite) TestHandleErr_NonThrottleErrorsAreNotControllerInputs() {
	testCases := []struct {
		name    string
		taskErr error
	}{
		{name: "StandbyTaskRetry", taskErr: consts.ErrTaskRetry},
		{name: "DependencyTaskNotCompleted", taskErr: consts.ErrDependencyTaskNotCompleted},
		{name: "NamespaceHandover", taskErr: consts.ErrNamespaceHandover},
		{name: "NamespaceNotActive", taskErr: serviceerror.NewNamespaceNotActive("ns", "active", "standby")},
		{name: "BusyWorkflow", taskErr: consts.ErrResourceExhaustedBusyWorkflow},
		{
			name: "CircuitBreakerOpen",
			taskErr: &serviceerror.ResourceExhausted{
				Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_CIRCUIT_BREAKER_OPEN,
				Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
				Message: "circuit breaker open",
			},
		},
		{name: "Unavailable", taskErr: serviceerror.NewUnavailable("unavailable")},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			throttleState := s.newTestThrottleState()
			executable := s.newTestExecutable(func(p *params) {
				p.throttleState = throttleState
			})

			_ = executable.HandleErr(tc.taskErr)
			s.Equal(queues.ThrottleKey{}, queues.ThrottleKeyOf(executable))
		})
	}
}

func (s *executableSuite) TestNack_ThrottleScopedKeepsFastPathWhenControllerOff() {
	settings := dynamicconfig.DefaultTaskThrottleControllerSettings
	settings.Enabled = false
	throttleState := queues.NewThrottleState(
		func() dynamicconfig.TaskThrottleControllerSettings { return settings },
		s.timeSource,
		metrics.NoopMetricsHandler,
	)
	executable := s.newTestExecutable(func(p *params) {
		p.throttleState = throttleState
	})
	throttleErr := &serviceerror.ResourceExhausted{
		Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT,
		Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
	}

	retryErr := executable.HandleErr(throttleErr)
	s.Require().Error(retryErr)
	s.Require().Equal(queues.ThrottleKey{}, queues.ThrottleKeyOf(executable))

	s.mockScheduler.EXPECT().TrySubmit(executable).Return(true)
	s.mockRescheduler.EXPECT().Add(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	executable.Nack(retryErr)
}

func (s *executableSuite) TestHandleErr_DLQRuleClearsAStaleThrottleKey() {
	throttleState := s.newTestThrottleState()
	executable := s.newTestExecutable(func(p *params) {
		p.throttleState = throttleState
		p.dlqErrorRules = []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "does-not-matter"}}
	})

	throttleErr := &serviceerror.ResourceExhausted{
		Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT,
		Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
	}
	s.Error(executable.HandleErr(throttleErr))

	held := queues.ThrottleKeyOf(executable) != queues.ThrottleKey{}
	s.True(held, "the throttled attempt should have attached a key")

	s.Error(executable.HandleErr(serviceerror.NewUnavailable("does-not-matter")))

	held = queues.ThrottleKeyOf(executable) != queues.ThrottleKey{}
	s.False(held, "a task headed for the DLQ must not still be parked on a budget")
}

func (s *executableSuite) TestHandleErr_ThrottleErrorsDriveController() {
	throttleState := s.newTestThrottleState()
	executable := s.newTestExecutable(func(p *params) {
		p.throttleState = throttleState
	})

	throttleErr := &serviceerror.ResourceExhausted{
		Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT,
		Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
		Message: "namespace APS limit reached",
	}

	s.Error(executable.HandleErr(throttleErr))
	key := queues.ThrottleKeyOf(executable)
	s.NotEqual(queues.ThrottleKey{}, key)
	s.Equal(queues.NewThrottleKey(throttleErr.Cause, tests.Namespace), key)

	s.Error(executable.HandleErr(serviceerror.NewUnavailable("unrelated")))
	s.Equal(queues.ThrottleKey{}, queues.ThrottleKeyOf(executable))
}

func (s *executableSuite) TestHandleErr_BusyWorkflowClearsThrottleClass() {
	throttleState := s.newTestThrottleState()
	executable := s.newTestExecutable(func(p *params) {
		p.throttleState = throttleState
	})

	s.Error(executable.HandleErr(&serviceerror.ResourceExhausted{
		Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT,
		Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
		Message: "namespace APS limit reached",
	}))
	s.NotEqual(queues.ThrottleKey{}, queues.ThrottleKeyOf(executable))

	s.Error(executable.HandleErr(consts.ErrResourceExhaustedBusyWorkflow))
	s.Equal(queues.ThrottleKey{}, queues.ThrottleKeyOf(executable))

	s.mockScheduler.EXPECT().TrySubmit(executable).Return(true)
	executable.Nack(consts.ErrResourceExhaustedBusyWorkflow)
}

func (s *executableSuite) TestNack_ParksInTheClassItFailedUnder() {
	throttleState := s.newTestThrottleState()
	executable := s.newTestExecutable(func(p *params) {
		p.throttleState = throttleState
	})

	throttleErr := &serviceerror.ResourceExhausted{
		Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT,
		Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
		Message: "namespace APS limit reached",
	}
	s.Error(executable.HandleErr(throttleErr))

	var parked queues.ThrottleKey
	s.mockRescheduler.EXPECT().Add(executable, gomock.Any(), gomock.Any()).
		Do(func(_ queues.Executable, _ time.Time, key queues.ThrottleKey) {
			parked = key
		}).Times(1)
	executable.Nack(throttleErr)

	s.Equal(
		queues.NewThrottleKey(throttleErr.Cause, tests.Namespace),
		parked,
		"the task must be parked on the budget that refused it, not ungoverned",
	)
}
