package scheduler_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/migration"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/mockapi/workflowservicemock/v1"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testlogger"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type nexusCompletionTestCase struct {
	name              string
	setupInvoker      func(*scheduler.Invoker)
	setupScheduler    func(*scheduler.Scheduler, chasm.MutableContext)
	completion        *persistencespb.ChasmNexusCompletion
	expectPaused      bool
	expectStatus      enumspb.WorkflowExecutionStatus
	expectNoOp        bool
	validateInvoker   func(*testing.T, *scheduler.Invoker)
	validateScheduler func(*testing.T, *scheduler.Scheduler, chasm.Context)
}

func executeNexusCompletion(t *testing.T, tc nexusCompletionTestCase) {
	sched, ctx, node := setupSchedulerForTest(t)

	invoker := sched.Invoker.Get(ctx)

	if tc.setupInvoker != nil {
		tc.setupInvoker(invoker)
	}
	if tc.setupScheduler != nil {
		tc.setupScheduler(sched, ctx)
	}

	initialLastCompletion := sched.LastCompletionResult.Get(ctx)

	err := sched.HandleNexusCompletion(ctx, tc.completion)
	require.NoError(t, err)

	_, err = node.CloseTransaction(context.Background(), true)
	require.NoError(t, err)

	readCtx := chasm.NewContext(context.Background(), node)

	if tc.expectNoOp {
		currentLastCompletion := sched.LastCompletionResult.Get(readCtx)
		require.Equal(t, initialLastCompletion, currentLastCompletion)
		return
	}

	lastCompletion := sched.LastCompletionResult.Get(readCtx)
	require.NotNil(t, lastCompletion)

	if tc.completion.GetSuccess() != nil {
		protorequire.ProtoEqual(t, tc.completion.GetSuccess(), lastCompletion.GetSuccess())
	} else if tc.completion.GetFailure() != nil {
		require.NotNil(t, lastCompletion.GetFailure())
	}

	require.Equal(t, tc.expectPaused, sched.Schedule.State.Paused)
	if tc.expectPaused {
		require.NotEmpty(t, sched.Schedule.State.Notes)
		require.Contains(t, sched.Schedule.State.Notes, "wf-1")
	}

	// Check that workflow ID lookup now returns empty (request completed)
	require.Empty(t, invoker.RunningWorkflowID(tc.completion.RequestId))

	// If we expect a specific status, verify the BufferedStart has Completed set
	if tc.expectStatus != enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED {
		found := false
		for _, start := range invoker.BufferedStarts {
			if start.GetWorkflowId() == "wf-1" && start.GetCompleted() != nil {
				require.Equal(t, tc.expectStatus, start.GetCompleted().GetStatus())
				found = true
				break
			}
		}
		require.True(t, found, "expected to find completed BufferedStart with workflow ID wf-1")
	}

	if tc.validateInvoker != nil {
		tc.validateInvoker(t, invoker)
	}
	if tc.validateScheduler != nil {
		tc.validateScheduler(t, sched, readCtx)
	}
}

// TestHandleNexusCompletion_Success verifies that a successful workflow completion
// is properly recorded with the success payload and workflow status is updated.
func TestHandleNexusCompletion_Success(t *testing.T) {
	tc := nexusCompletionTestCase{
		name: "successful completion",
		setupInvoker: func(invoker *scheduler.Invoker) {
			invoker.BufferedStarts = []*schedulespb.BufferedStart{
				{
					RequestId:  "req-1",
					WorkflowId: "wf-1",
					RunId:      "run-1",
					Attempt:    1,
					ActualTime: timestamppb.New(time.Now().Add(-1 * time.Minute)),
					StartTime:  timestamppb.New(time.Now().Add(-30 * time.Second)),
				},
			}
		},
		setupScheduler: func(sched *scheduler.Scheduler, ctx chasm.MutableContext) {
			sched.LastCompletionResult = chasm.NewDataField(ctx, &schedulerpb.LastCompletionResult{
				Failure: &failurepb.Failure{Message: "previous failure"},
			})
		},
		completion: &persistencespb.ChasmNexusCompletion{
			RequestId: "req-1",
			Outcome: &persistencespb.ChasmNexusCompletion_Success{
				Success: &commonpb.Payload{Data: []byte("success-data")},
			},
			CloseTime: timestamppb.New(time.Now()),
		},
		expectPaused: false,
		expectStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		validateScheduler: func(t *testing.T, sched *scheduler.Scheduler, ctx chasm.Context) {
			require.Nil(t, sched.LastCompletionResult.Get(ctx).Failure)
		},
	}

	executeNexusCompletion(t, tc)
}

func TestHandleNexusCompletion_InvalidOutcome(t *testing.T) {
	sched, ctx, _ := setupSchedulerForTest(t)
	start := &schedulespb.BufferedStart{
		RequestId:  "req-1",
		WorkflowId: "wf-1",
		RunId:      "run-1",
		Attempt:    1,
		ActualTime: timestamppb.New(time.Now().Add(-time.Minute)),
		StartTime:  timestamppb.New(time.Now().Add(-30 * time.Second)),
	}
	sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{start}

	err := sched.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{RequestId: "req-1"})
	var invalidArgument *serviceerror.InvalidArgument
	require.ErrorAs(t, err, &invalidArgument)
	require.Nil(t, start.GetCompleted())
}

func TestHandleNexusCompletion_FailureRetainsSuccessfulPayload(t *testing.T) {
	sched, ctx, node := setupSchedulerForTest(t)
	sched.LastCompletionResult = chasm.NewDataField(ctx, &schedulerpb.LastCompletionResult{
		Success: &commonpb.Payload{Data: []byte("success")},
	})
	sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{{
		RequestId: "req-1", WorkflowId: "wf-1", RunId: "run-1", Attempt: 1,
		ActualTime: timestamppb.New(time.Now().Add(-time.Minute)),
		StartTime:  timestamppb.New(time.Now().Add(-30 * time.Second)),
	}}

	err := sched.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
		RequestId: "req-1",
		Outcome:   &persistencespb.ChasmNexusCompletion_Failure{Failure: &failurepb.Failure{Message: "failed"}},
		CloseTime: timestamppb.Now(),
	})
	require.NoError(t, err)
	_, err = node.CloseTransaction(context.Background(), true)
	require.NoError(t, err)

	lastCompletion := sched.LastCompletionResult.Get(chasm.NewContext(context.Background(), node))
	require.Equal(t, []byte("success"), lastCompletion.Success.Data)
	require.Equal(t, "failed", lastCompletion.Failure.Message)
}

func TestHandleNexusCompletion_ExistingAllowAllDoesNotUpdateCompletionState(t *testing.T) {
	for _, tc := range []struct {
		name   string
		manual bool
	}{
		{name: "generator", manual: false},
		{name: "backfiller", manual: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sched, ctx, node := setupSchedulerForTest(t)
			initial := &schedulerpb.LastCompletionResult{Success: &commonpb.Payload{Data: []byte("previous-result")}}
			sched.LastCompletionResult = chasm.NewDataField(ctx, initial)
			sched.Schedule.Policies.PauseOnFailure = true
			sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{{
				RequestId: "req-1", WorkflowId: "wf-1", RunId: "run-1", Attempt: 1,
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
				ActualTime:    timestamppb.New(time.Now().Add(-time.Minute)),
				StartTime:     timestamppb.New(time.Now().Add(-30 * time.Second)),
				Manual:        tc.manual,
			}}

			err := sched.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				RequestId: "req-1",
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{
					Failure: &failurepb.Failure{Message: "allow-all failure"},
				},
				CloseTime: timestamppb.Now(),
			})
			require.NoError(t, err)
			_, err = node.CloseTransaction(context.Background(), true)
			require.NoError(t, err)

			readCtx := chasm.NewContext(context.Background(), node)
			require.Equal(t, initial, sched.LastCompletionResult.Get(readCtx))
			require.False(t, sched.Schedule.State.Paused)
			invoker := sched.Invoker.Get(readCtx)
			require.Empty(t, invoker.GetBufferedStarts())
			require.Len(t, sched.Info.GetRecentActions(), 1)
			require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, sched.Info.GetRecentActions()[0].GetStartWorkflowStatus())
		})
	}
}

func TestHandleNexusCompletion_IgnoredReasonMetric(t *testing.T) {
	for _, tc := range []struct {
		name   string
		setup  func(*scheduler.Invoker)
		reason string
	}{
		{
			name:   "unrecognized request",
			reason: "unrecognized_request_id",
		},
		{
			name: "already completed",
			setup: func(invoker *scheduler.Invoker) {
				invoker.BufferedStarts = []*schedulespb.BufferedStart{{
					RequestId: "request-id",
					Completed: &schedulespb.CompletedResult{
						Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
					},
				}}
			},
			reason: "already_completed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := metricstest.NewCaptureHandler()
			capture := recorder.StartCapture()
			defer recorder.StopCapture(capture)

			logger := testlogger.NewTestLogger(t, testlogger.FailOnExpectedErrorOnly)
			_, engineCtx := newTestEngineContext(t, logger, withEngineMetricsHandler(recorder))
			_, err := chasm.StartExecution(
				engineCtx,
				chasm.ExecutionKey{NamespaceID: namespaceID, BusinessID: scheduleID},
				scheduler.CreateScheduler,
				&schedulerpb.CreateScheduleRequest{
					NamespaceId: namespaceID,
					FrontendRequest: &workflowservice.CreateScheduleRequest{
						Namespace: namespace, ScheduleId: scheduleID, Schedule: defaultSchedule(), RequestId: "create-request",
					},
				},
			)
			require.NoError(t, err)
			rootRef := chasm.NewComponentRef[*scheduler.Scheduler](chasm.ExecutionKey{NamespaceID: namespaceID, BusinessID: scheduleID})

			_, _, err = chasm.UpdateComponent(engineCtx, rootRef,
				func(s *scheduler.Scheduler, ctx chasm.MutableContext, _ struct{}) (struct{}, error) {
					if tc.setup != nil {
						tc.setup(s.Invoker.Get(ctx))
					}
					return struct{}{}, s.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{RequestId: "request-id"})
				}, struct{}{})
			require.NoError(t, err)

			recordings := capture.Snapshot()[metrics.ScheduleCallbackIgnored.Name()]
			require.Len(t, recordings, 1)
			require.Equal(t, tc.reason, recordings[0].Tags["reason"])
		})
	}
}

func TestHandleNexusCompletion_MigratedRunningWorkflowKeepsCompletionState(t *testing.T) {
	now := time.Now().UTC()
	v1Schedule := defaultSchedule()
	v1Schedule.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
	v1Schedule.Policies.PauseOnFailure = true
	v1Info := &schedulepb.ScheduleInfo{
		RunningWorkflows: []*commonpb.WorkflowExecution{{WorkflowId: "wf-tracked", RunId: "run-tracked"}},
	}
	v1State := &schedulespb.InternalState{
		Namespace:         namespace,
		NamespaceId:       namespaceID,
		ScheduleId:        scheduleID,
		ConflictToken:     42,
		LastProcessedTime: timestamppb.New(now),
	}
	req := migration.LegacyToCreateFromMigrationStateRequest(v1Schedule, v1Info, v1State, nil, nil, now)

	var migrated *schedulespb.BufferedStart
	for _, start := range req.GetState().GetInvokerState().GetBufferedStarts() {
		if start.GetWorkflowId() == "wf-tracked" {
			migrated = start
			break
		}
	}
	require.NotNil(t, migrated)
	require.Equal(t, enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED, migrated.GetOverlapPolicy())

	logger := testlogger.NewTestLogger(t, testlogger.FailOnExpectedErrorOnly)
	_, engineCtx := newTestEngineContext(t, logger, withEngineNamespaceName(namespace))
	handler := scheduler.NewTestHandler(logger)
	_, err := handler.TestCreateFromMigrationState(engineCtx, req)
	require.NoError(t, err)

	rootRef := chasm.NewComponentRef[*scheduler.Scheduler](chasm.ExecutionKey{
		NamespaceID: namespaceID,
		BusinessID:  scheduleID,
	})
	_, _, err = chasm.UpdateComponent(engineCtx, rootRef,
		func(s *scheduler.Scheduler, ctx chasm.MutableContext, _ struct{}) (struct{}, error) {
			return struct{}{}, s.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				RequestId: migrated.GetRequestId(),
				Outcome: &persistencespb.ChasmNexusCompletion_Failure{
					Failure: &failurepb.Failure{Message: "tracked workflow failed"},
				},
				CloseTime: timestamppb.New(now),
			})
		}, struct{}{})
	require.NoError(t, err)

	_, err = chasm.ReadComponent(engineCtx, rootRef,
		func(s *scheduler.Scheduler, ctx chasm.Context, _ struct{}) (struct{}, error) {
			require.Equal(t, namespace, s.Namespace)
			require.Equal(t, "tracked workflow failed", s.LastCompletionResult.Get(ctx).GetFailure().GetMessage())
			require.True(t, s.Schedule.State.Paused)
			return struct{}{}, nil
		}, struct{}{})
	require.NoError(t, err)
}

// TestHandleNexusCompletion_Failure verifies that a failed workflow completion
// is properly recorded with the failure payload and workflow status is updated.
func TestHandleNexusCompletion_Failure(t *testing.T) {
	tc := nexusCompletionTestCase{
		name: "failed completion",
		setupInvoker: func(invoker *scheduler.Invoker) {
			invoker.BufferedStarts = []*schedulespb.BufferedStart{
				{
					RequestId:  "req-1",
					WorkflowId: "wf-1",
					RunId:      "run-1",
					Attempt:    1,
					ActualTime: timestamppb.New(time.Now().Add(-1 * time.Minute)),
					StartTime:  timestamppb.New(time.Now().Add(-30 * time.Second)),
				},
			}
		},
		completion: &persistencespb.ChasmNexusCompletion{
			RequestId: "req-1",
			Outcome: &persistencespb.ChasmNexusCompletion_Failure{
				Failure: &failurepb.Failure{
					Message: "workflow failed",
				},
			},
			CloseTime: timestamppb.New(time.Now()),
		},
		expectPaused: false,
		expectStatus: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
	}

	executeNexusCompletion(t, tc)
}

// TestHandleNexusCompletion_PauseOnFailure verifies that when PauseOnFailure is enabled,
// a workflow failure causes the schedule to be paused and notes to be set.
func TestHandleNexusCompletion_PauseOnFailure(t *testing.T) {
	tc := nexusCompletionTestCase{
		name: "pause on failure",
		setupInvoker: func(invoker *scheduler.Invoker) {
			invoker.BufferedStarts = []*schedulespb.BufferedStart{
				{
					RequestId:  "req-1",
					WorkflowId: "wf-1",
					RunId:      "run-1",
					Attempt:    1,
					ActualTime: timestamppb.New(time.Now().Add(-1 * time.Minute)),
					StartTime:  timestamppb.New(time.Now().Add(-30 * time.Second)),
				},
			}
		},
		setupScheduler: func(sched *scheduler.Scheduler, _ chasm.MutableContext) {
			sched.Schedule.Policies.PauseOnFailure = true
		},
		completion: &persistencespb.ChasmNexusCompletion{
			RequestId: "req-1",
			Outcome: &persistencespb.ChasmNexusCompletion_Failure{
				Failure: &failurepb.Failure{
					Message: "workflow failed",
				},
			},
			CloseTime: timestamppb.New(time.Now()),
		},
		expectPaused: true,
		expectStatus: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
	}

	executeNexusCompletion(t, tc)
}

func TestPauseOnFailureInvalidatesConflictToken(t *testing.T) {
	sched, ctx, node := setupSchedulerForTest(t)
	sched.Schedule.Policies.PauseOnFailure = true
	sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{
		{
			RequestId:  "req-1",
			WorkflowId: "wf-1",
			RunId:      "run-1",
			Attempt:    1,
		},
	}
	_, err := node.CloseTransaction(context.Background(), true)
	require.NoError(t, err)

	describeResponse, err := sched.Describe(
		chasm.NewContext(context.Background(), node),
		&schedulerpb.DescribeScheduleRequest{
			NamespaceId: namespaceID,
			FrontendRequest: &workflowservice.DescribeScheduleRequest{
				Namespace:  namespace,
				ScheduleId: scheduleID,
			},
		},
		newLegacySpecBuilder(0, 0),
	)
	require.NoError(t, err)
	staleDescription := describeResponse.GetFrontendResponse()
	require.False(t, staleDescription.GetSchedule().GetState().GetPaused())

	ctx = chasm.NewMutableContext(context.Background(), node)
	err = sched.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
		RequestId: "req-1",
		Outcome: &persistencespb.ChasmNexusCompletion_Failure{
			Failure: &failurepb.Failure{Message: "workflow failed"},
		},
		CloseTime: timestamppb.Now(),
	})
	require.NoError(t, err)
	_, err = node.CloseTransaction(context.Background(), true)
	require.NoError(t, err)
	require.True(t, sched.Schedule.GetState().GetPaused())
	require.NotEmpty(t, sched.Schedule.GetState().GetNotes())

	ctx = chasm.NewMutableContext(context.Background(), node)
	_, err = sched.Update(ctx, &schedulerpb.UpdateScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.UpdateScheduleRequest{
			Namespace:     namespace,
			ScheduleId:    scheduleID,
			Schedule:      staleDescription.GetSchedule(),
			ConflictToken: staleDescription.GetConflictToken(),
		},
	})
	require.ErrorIs(t, err, scheduler.ErrConflictTokenMismatch)
	require.True(t, sched.Schedule.GetState().GetPaused())
	require.NotEmpty(t, sched.Schedule.GetState().GetNotes())
}

// TestHandleNexusCompletion_Idempotent verifies that handling a completion for an
// already-processed request ID (not in BufferedStarts) is a no-op.
func TestHandleNexusCompletion_Idempotent(t *testing.T) {
	tc := nexusCompletionTestCase{
		name: "idempotent completion",
		setupInvoker: func(invoker *scheduler.Invoker) {
			// Empty BufferedStarts - request was already processed
			invoker.BufferedStarts = []*schedulespb.BufferedStart{}
		},
		completion: &persistencespb.ChasmNexusCompletion{
			RequestId: "req-1",
			Outcome: &persistencespb.ChasmNexusCompletion_Success{
				Success: &commonpb.Payload{Data: []byte("success-data")},
			},
			CloseTime: timestamppb.New(time.Now()),
		},
		expectNoOp: true,
	}

	executeNexusCompletion(t, tc)
}

// TestHandleNexusCompletion_Canceled verifies that a canceled workflow completion
// is properly recorded with CANCELED status.
func TestHandleNexusCompletion_Canceled(t *testing.T) {
	tc := nexusCompletionTestCase{
		name: "canceled completion",
		setupInvoker: func(invoker *scheduler.Invoker) {
			invoker.BufferedStarts = []*schedulespb.BufferedStart{
				{
					RequestId:  "req-1",
					WorkflowId: "wf-1",
					RunId:      "run-1",
					Attempt:    1,
					ActualTime: timestamppb.New(time.Now().Add(-1 * time.Minute)),
					StartTime:  timestamppb.New(time.Now().Add(-30 * time.Second)),
				},
			}
		},
		completion: &persistencespb.ChasmNexusCompletion{
			RequestId: "req-1",
			Outcome: &persistencespb.ChasmNexusCompletion_Failure{
				Failure: &failurepb.Failure{
					Message: "workflow canceled",
					FailureInfo: &failurepb.Failure_CanceledFailureInfo{
						CanceledFailureInfo: &failurepb.CanceledFailureInfo{},
					},
				},
			},
			CloseTime: timestamppb.New(time.Now()),
		},
		expectPaused: false,
		expectStatus: enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
	}

	executeNexusCompletion(t, tc)
}

// Deferred starts (Attempt==-1, set by ProcessBuffer when overlap policy
// holds them back) must be re-enabled when a running workflow completes.
// recordCompletedAction flips -1 to 0; the immediate ProcessBufferTask
// addTasks emits fires inline during CloseTransaction and promotes 0 to 1.
// End state Attempt=1 demonstrates the full defer -> re-enable -> promote
// cascade.
func TestHandleNexusCompletion_ReenablesDeferredStarts(t *testing.T) {
	tc := nexusCompletionTestCase{
		name: "completion re-enables deferred starts",
		setupInvoker: func(invoker *scheduler.Invoker) {
			invoker.BufferedStarts = []*schedulespb.BufferedStart{
				{
					RequestId:  "req-1",
					WorkflowId: "wf-1",
					RunId:      "run-1",
					Attempt:    1,
					ActualTime: timestamppb.New(time.Now().Add(-1 * time.Minute)),
					StartTime:  timestamppb.New(time.Now().Add(-30 * time.Second)),
				},
				{
					RequestId:  "req-2",
					WorkflowId: "wf-2",
					Attempt:    -1,
					ActualTime: timestamppb.New(time.Now()),
				},
			}
		},
		completion: &persistencespb.ChasmNexusCompletion{
			RequestId: "req-1",
			Outcome: &persistencespb.ChasmNexusCompletion_Success{
				Success: &commonpb.Payload{Data: []byte("ok")},
			},
			CloseTime: timestamppb.New(time.Now()),
		},
		expectPaused: false,
		expectStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		validateInvoker: func(t *testing.T, invoker *scheduler.Invoker) {
			var deferred *schedulespb.BufferedStart
			for _, start := range invoker.BufferedStarts {
				if start.RequestId == "req-2" {
					deferred = start
					break
				}
			}
			require.NotNil(t, deferred, "previously-deferred start must remain in the buffer")
			require.Equal(t, int64(1), deferred.Attempt,
				"deferred start must be re-enabled past 0 (recordCompletedAction) and promoted to exactly 1 (inline ProcessBufferTask)")
		},
	}

	executeNexusCompletion(t, tc)
}

// TestHandleNexusCompletion_CompletionBeforeStart verifies that a workflow can
// complete before its start is recorded (workflow has a BufferedStart but no RunId yet).
func TestHandleNexusCompletion_CompletionBeforeStart(t *testing.T) {
	desiredTime := time.Now()
	tc := nexusCompletionTestCase{
		name: "completion before start",
		setupInvoker: func(invoker *scheduler.Invoker) {
			invoker.BufferedStarts = []*schedulespb.BufferedStart{
				{
					RequestId:   "req-1",
					WorkflowId:  "wf-1",
					Attempt:     1,
					ActualTime:  timestamppb.New(desiredTime),
					DesiredTime: timestamppb.New(desiredTime),
					// No RunId - workflow hasn't been started yet in our records
				},
			}
		},
		completion: &persistencespb.ChasmNexusCompletion{
			RequestId: "req-1",
			Outcome: &persistencespb.ChasmNexusCompletion_Success{
				Success: &commonpb.Payload{Data: []byte("success-data")},
			},
			CloseTime: timestamppb.New(time.Now()),
		},
		expectPaused: false,
		expectStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		validateInvoker: func(t *testing.T, invoker *scheduler.Invoker) {
			require.Len(t, invoker.BufferedStarts, 1)
			require.NotNil(t, invoker.BufferedStarts[0].Completed)
		},
	}

	executeNexusCompletion(t, tc)
}

// TestHandleNexusCompletion_SuccessPayload: any success clears the failure. A value,
// including an explicit binary/null, replaces the result; a no-result workflow (empty
// or nil payload) clears it, so the next run gets no last completion result.
func TestHandleNexusCompletion_SuccessPayload(t *testing.T) {
	empty := &schedulerpb.LastCompletionResult{}
	previous := &schedulerpb.LastCompletionResult{
		Success: &commonpb.Payload{Data: []byte("previous-result")},
		Failure: &failurepb.Failure{Message: "previous failure"},
	}
	// Shaped like a codec-encrypted result: custom encoding plus extra metadata keys.
	value := &commonpb.Payload{
		Metadata: map[string][]byte{
			"encoding":            []byte("binary/encrypted-payload-v2"),
			"codec-key-id":        []byte("key-1"),
			"codec-proxy-version": []byte("9b81b8d"),
		},
		Data: []byte("ciphertext"),
	}
	null := &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("binary/null")}}
	for _, tc := range []struct {
		name    string
		initial *schedulerpb.LastCompletionResult
		success *commonpb.Payload
		want    *schedulerpb.LastCompletionResult
	}{
		{name: "empty payload, empty state", initial: empty, success: &commonpb.Payload{}, want: empty},
		{name: "nil payload, empty state", initial: empty, success: nil, want: empty},
		{name: "binary/null, empty state", initial: empty, success: null, want: &schedulerpb.LastCompletionResult{Success: null}},
		{name: "empty payload, previous state", initial: previous, success: &commonpb.Payload{}, want: empty},
		{name: "nil payload, previous state", initial: previous, success: nil, want: empty},
		{name: "binary/null, previous state", initial: previous, success: null, want: &schedulerpb.LastCompletionResult{Success: null}},
		{name: "value, empty state", initial: empty, success: value, want: &schedulerpb.LastCompletionResult{Success: value}},
		{name: "value, previous state", initial: previous, success: value, want: &schedulerpb.LastCompletionResult{Success: value}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sched, ctx, node := setupSchedulerForTest(t)
			sched.LastCompletionResult = chasm.NewDataField(ctx, common.CloneProto(tc.initial))
			start := &schedulespb.BufferedStart{
				RequestId: "req-1", WorkflowId: "wf-1", RunId: "run-1", Attempt: 1,
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
				ActualTime:    timestamppb.New(time.Now().Add(-time.Minute)),
				StartTime:     timestamppb.New(time.Now().Add(-30 * time.Second)),
			}
			sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{start}

			err := sched.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				RequestId: "req-1",
				Outcome:   &persistencespb.ChasmNexusCompletion_Success{Success: tc.success},
				CloseTime: timestamppb.Now(),
			})
			require.NoError(t, err)
			_, err = node.CloseTransaction(context.Background(), true)
			require.NoError(t, err)

			readCtx := chasm.NewContext(context.Background(), node)
			require.True(t, proto.Equal(tc.want, sched.LastCompletionResult.Get(readCtx)))
			require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, start.GetCompleted().GetStatus())
		})
	}
}

func TestHandleNexusCompletion_FinalStartOrdering(t *testing.T) {
	for _, policy := range []enumspb.ScheduleOverlapPolicy{
		enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
		enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
	} {
		for _, order := range []string{"update_callback_before_record", "callback_update_before_record", "update_before_record_callback_after", "record_callback_update"} {
			t.Run(policy.String()+"/"+order, func(t *testing.T) {
				base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				scheduled := base.Add(2 * scheduler.DefaultTweakables.IdleTime)
				updateTime := scheduled.Add(time.Minute)
				ts := clock.NewEventTimeSource()
				ts.Update(base)
				schedule := defaultSchedule()
				schedule.Spec = &schedulepb.ScheduleSpec{}
				schedule.Policies.OverlapPolicy = policy
				e := newSchedulerTestEngine(t, schedule, withEngineTimeSource(ts))
				ts.Update(scheduled)
				require.NoError(t, e.updateScheduler(func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
					invoker := s.Invoker.Get(ctx)
					invoker.LastProcessedTime = timestamppb.New(scheduled)
					invoker.BufferedStarts = []*schedulespb.BufferedStart{{
						RequestId: "ordering-request", WorkflowId: "ordering-workflow", Attempt: 1, OverlapPolicy: policy,
						NominalTime: timestamppb.New(scheduled), ActualTime: timestamppb.New(scheduled), DesiredTime: timestamppb.New(scheduled),
					}}
					s.Generator.Get(ctx).Generate(ctx)
					return nil
				}))
				require.NoError(t, e.readScheduler(func(s *scheduler.Scheduler, _ chasm.Context) error {
					require.False(t, s.Closed)
					require.Equal(t, scheduled.Add(scheduler.DefaultTweakables.IdleTime), s.IdleCloseTime.AsTime(), "pending final action must establish its own retention interval")
					return nil
				}))
				update := func() {
					t.Helper()
					ts.Update(updateTime)
					replacement := defaultSchedule()
					replacement.Spec = &schedulepb.ScheduleSpec{}
					replacement.State.Notes = "updated while final start is in flight"
					// The buffered action keeps its original policy even if the schedule changes.
					replacement.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
					_, err := scheduler.NewTestHandler(e.logger).UpdateSchedule(e.engineCtx, &schedulerpb.UpdateScheduleRequest{
						NamespaceId: namespaceID, FrontendRequest: &workflowservice.UpdateScheduleRequest{Namespace: namespace, ScheduleId: scheduleID, Schedule: replacement},
					})
					require.NoError(t, err)
				}
				complete := func() {
					t.Helper()
					completion := &persistencespb.ChasmNexusCompletion{
						RequestId: "ordering-request", CloseTime: timestamppb.New(scheduled.Add(30 * time.Second)),
						Outcome: &persistencespb.ChasmNexusCompletion_Success{Success: &commonpb.Payload{Data: []byte("ordering-result")}},
					}
					for range 2 {
						require.NoError(t, e.updateScheduler(func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
							return s.HandleNexusCompletion(ctx, completion)
						}))
					}
				}
				frontend := workflowservicemock.NewMockWorkflowServiceClient(gomock.NewController(t))
				frontend.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).Times(1).
					DoAndReturn(func(_ context.Context, request *workflowservice.StartWorkflowExecutionRequest, _ ...grpc.CallOption) (*workflowservice.StartWorkflowExecutionResponse, error) {
						require.Equal(t, "ordering-request", request.GetRequestId())
						require.Equal(t, "ordering-workflow", request.GetWorkflowId())
						if policy == enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL {
							require.Empty(t, request.GetCompletionCallbacks())
							// Model a deduplicated retry of a start accepted with a callback before rollout.
						} else {
							require.Len(t, request.GetCompletionCallbacks(), 1)
						}
						switch order {
						case "update_callback_before_record":
							update()
							complete()
						case "callback_update_before_record":
							complete()
							update()
						case "update_before_record_callback_after":
							update()
						case "record_callback_update":
						default:
							t.Fatalf("unknown ordering %q", order)
						}
						return &workflowservice.StartWorkflowExecutionResponse{RunId: "ordering-run"}, nil
					})
				handler := scheduler.NewInvokerExecuteTaskHandler(scheduler.InvokerTaskHandlerOptions{
					Config: defaultConfig(), MetricsHandler: metrics.NoopMetricsHandler, BaseLogger: e.logger, FrontendClient: frontend,
				})
				require.NoError(t, handler.Execute(e.engineCtx, callbackOrderingInvokerRef(t, e), chasm.TaskAttributes{}, &schedulerpb.InvokerExecuteTask{}))
				if order == "update_before_record_callback_after" {
					complete()
				}
				if order == "record_callback_update" {
					complete()
					update()
				}
				var deadline time.Time
				require.NoError(t, e.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
					require.False(t, s.Closed)
					require.Equal(t, int64(1), s.Info.ActionCount, "accepted external start must be counted exactly once despite early/duplicate callbacks")
					require.Equal(t, updateTime, s.Info.UpdateTime.AsTime())
					var recorded time.Time
					if policy == enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL {
						require.Empty(t, s.Invoker.Get(ctx).BufferedStarts)
						require.Len(t, s.Info.RecentActions, 1)
						action := s.Info.RecentActions[0]
						require.Equal(t, "ordering-run", action.GetStartWorkflowResult().GetRunId())
						recorded = action.GetActualTime().AsTime()
					} else {
						starts := s.Invoker.Get(ctx).BufferedStarts
						require.Len(t, starts, 1)
						require.Equal(t, "ordering-request", starts[0].RequestId)
						require.Equal(t, "ordering-run", starts[0].RunId)
						require.Equal(t, policy, starts[0].OverlapPolicy)
						require.NotNil(t, starts[0].Completed)
						require.Equal(t, []byte("ordering-result"), s.LastCompletionResult.Get(ctx).Success.GetData())
						recorded = starts[0].StartTime.AsTime()
					}
					require.False(t, recorded.IsZero())
					// StartWorkflow stamps wall time; the ordering driver observes that input.
					latest := updateTime
					if recorded.After(latest) {
						latest = recorded
					}
					deadline = latest.Add(scheduler.DefaultTweakables.IdleTime)
					require.Equal(t, deadline, s.IdleCloseTime.AsTime())
					return nil
				}))
				ts.Update(deadline.Truncate(common.ScheduledTaskMinPrecision).Add(-time.Nanosecond))
				_, err := e.engine.FirePureTasks(e.rootRef, ts.Now())
				require.NoError(t, err)
				require.NoError(t, e.readScheduler(func(s *scheduler.Scheduler, _ chasm.Context) error { require.False(t, s.Closed); return nil }))
				ts.Update(deadline)
				_, err = e.engine.FirePureTasks(e.rootRef, deadline)
				require.NoError(t, err)
				require.NoError(t, e.readScheduler(func(s *scheduler.Scheduler, _ chasm.Context) error {
					require.True(t, s.Closed)
					require.Equal(t, int64(1), s.Info.ActionCount)
					return nil
				}))
			})
		}
	}
}

func callbackOrderingInvokerRef(t *testing.T, e *schedulerTestEngine) chasm.ComponentRef {
	t.Helper()
	var encoded []byte
	require.NoError(t, e.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
		var err error
		encoded, err = ctx.Ref(s.Invoker.Get(ctx))
		return err
	}))
	ref, err := chasm.DeserializeComponentRef(encoded)
	require.NoError(t, err)
	return ref
}
