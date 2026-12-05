package tests

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	chasmcallback "go.temporal.io/server/chasm/lib/callback"
	chasmnexus "go.temporal.io/server/chasm/lib/nexusoperation"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/nexus/nexustest"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/rpc/httpfaults"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/historyrequire"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/common/tokensign"
	"go.temporal.io/server/common/tokensign/tokensigntest"
	"go.temporal.io/server/service/frontend/configs"
	"go.temporal.io/server/service/history/hsm/nexusoperations"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	dataBlobMessageType = "temporal.api.common.v1.DataBlob"
	payloadsMessageType = "temporal.api.common.v1.Payloads"
	protobufEncoding    = "binary/protobuf"
)

type NexusWorkflowTestSuite struct {
	parallelsuite.Suite[*NexusWorkflowTestSuite]
}

func TestNexusWorkflowTestSuiteHSM(t *testing.T) {
	parallelsuite.Run(t, &NexusWorkflowTestSuite{}, false)
}

func TestNexusWorkflowTestSuiteCHASM(t *testing.T) {
	parallelsuite.Run(t, &NexusWorkflowTestSuite{}, true)
}

func (s *NexusWorkflowTestSuite) newTestEnv(chasmEnabled bool, opts ...testcore.TestOption) *NexusTestEnv {
	// CHASM tests need 100% rollout because the setting defaults to 0.
	rolloutPercent := 0
	if chasmEnabled {
		rolloutPercent = 100
	}
	return newNexusTestEnv(s.T(), true, append(
		opts,
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, chasmEnabled),
		testcore.WithDynamicConfig(dynamicconfig.EnableCHASMCallbacks, chasmEnabled),
		testcore.WithDynamicConfig(chasmnexus.Enabled, chasmEnabled),
		testcore.WithDynamicConfig(chasmnexus.EnableChasmWorkflowOperations, chasmEnabled),
		testcore.WithDynamicConfig(chasmnexus.ChasmWorkflowOperationsRolloutPercent, rolloutPercent),
		testcore.WithDynamicConfig(dynamicconfig.EnableCHASMSignalBacklinks, chasmEnabled),
	)...)
}

func (s *NexusWorkflowTestSuite) TestNexusOperationCancelation(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	firstCancelSeen := false
	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			if service != "service" {
				return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, `expected service to equal "service"`)
			}
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
		},
		OnCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
			if options.Header.Get(nexusrpc.HeaderTemporalNexusFailureSupport) != "true" {
				return errors.New("expected Temporal failure response capability header")
			}
			if !firstCancelSeen {
				// Fail cancel request once to test NexusOperationCancelRequestFailed event is recorded and request is retried.
				firstCancelSeen = true
				return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "intentional non-retyrable cancel error for test")
			}
			return nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue:           taskQueue,
		WorkflowTaskTimeout: time.Second,
	}, "workflow")
	s.NoError(err)

	s.EventuallyWithT(func(t *assert.CollectT) {
		pollResp, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace().String(),
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: taskQueue,
				Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
			},
			Identity: "test",
		})
		require.NoError(t, err)
		_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Identity:  "test",
			TaskToken: pollResp.TaskToken,
			Commands: []*commandpb.Command{
				{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
					Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
						ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
							Endpoint:  endpointName,
							Service:   "service",
							Operation: "operation",
							Input:     testcore.MustToPayload(s.T(), "input"),
						},
					},
				},
			},
		})
		require.NoError(t, err)
	}, time.Second*20, time.Millisecond*200)

	// Poll and wait for the "started" event to be recorded.
	pollResp, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)

	s.RequireHistoryEvent(pollResp.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)

	// Get the scheduleEventId to issue the cancel command.
	scheduledEvent := s.RequireHistoryEvent(pollResp.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)

	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION,
				Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
					RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
						ScheduledEventId: scheduledEvent.EventId,
					},
				},
			},
		},
	})
	s.NoError(err)

	// Poll and verify first cancel request failed and allowed workflow to make progress.
	pollResp, err = env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)
	cancelFailedEvent := s.RequireHistoryEvent(pollResp.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED)

	// Start new operation to successfully cancel.
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  endpointName,
						Service:   "service",
						Operation: "operation",
						Input:     testcore.MustToPayload(s.T(), "input"),
					},
				},
			},
		},
	})
	s.NoError(err)
	// Poll and wait for the "started" event to be recorded.
	pollResp, err = env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)
	// Get the second scheduleEventId to issue the cancel command.
	var secondScheduledEventID int64
	for _, event := range pollResp.History.Events {
		if event.GetNexusOperationScheduledEventAttributes() != nil && event.EventId > cancelFailedEvent.EventId {
			secondScheduledEventID = event.EventId
			break
		}
	}
	s.Positive(secondScheduledEventID)
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION,
				Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
					RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
						ScheduledEventId: secondScheduledEventID,
					},
				},
			},
		},
	})
	s.NoError(err)

	// Poll and wait for the cancelation request to go through.
	s.EventuallyWithT(func(t *assert.CollectT) {
		desc, err := env.SdkClient().DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		require.NoError(t, err)
		require.Len(t, desc.PendingNexusOperations, 2)
		op1 := desc.PendingNexusOperations[0]
		require.Equal(t, scheduledEvent.EventId, op1.ScheduledEventId)
		require.Equal(t, endpointName, op1.Endpoint)
		require.Equal(t, "service", op1.Service)
		require.Equal(t, "operation", op1.Operation)
		require.Equal(t, enumspb.PENDING_NEXUS_OPERATION_STATE_STARTED, op1.State)
		require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_FAILED, op1.CancellationInfo.State)
		op2 := desc.PendingNexusOperations[1]
		require.Equal(t, secondScheduledEventID, op2.ScheduledEventId)
		require.Equal(t, endpointName, op2.Endpoint)
		require.Equal(t, "service", op2.Service)
		require.Equal(t, "operation", op2.Operation)
		require.Equal(t, enumspb.PENDING_NEXUS_OPERATION_STATE_STARTED, op2.State)
		require.Equal(t, enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED, op2.CancellationInfo.State)
	}, time.Second*5, time.Millisecond*30)

	err = env.SdkClient().TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "test")
	s.NoError(err)

	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{
		WorkflowId: run.GetID(),
		RunId:      run.GetRunID(),
	})
	s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED)
	s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED)
}

// TestNexusOperationCancellationCrossTree verifies that a RequestCancelNexusOperation command is routed to the tree
// that actually holds the operation, not to the tree implied by the current enableChasmWorkflowOperations flag.
// An operation's tree is fixed when it is scheduled, so flipping the flag (a downgrade or an upgrade) must not cause
// the cancellation to fail the workflow task.
func (s *NexusWorkflowTestSuite) TestNexusOperationCancellationCrossTree(chasmEnabled bool) {
	// This test drives the creation-policy flag itself, so run it once (not per-suite-mode).
	if chasmEnabled {
		s.T().Skip("cross-tree cancel test controls the flag explicitly; run once via the HSM suite")
	}

	testCases := []struct {
		name string
		// enableChasmWorkflowOperations value at schedule time, which selects the tree the op is created in
		// (true -> CHASM, false -> HSM). The flag is flipped to the opposite value to simulate a cancellation after a
		// downgrade or an upgrade.
		enableChasmAtSchedule bool
	}{
		{name: "ChasmOpCanceledAfterDowngrade", enableChasmAtSchedule: true},
		{name: "HsmOpCanceledAfterUpgrade", enableChasmAtSchedule: false},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func(s *NexusWorkflowTestSuite) {
			env := s.newTestEnv(true)
			ctx := s.Context()
			taskQueue := testcore.RandomizeStr(s.T().Name())

			env.OverrideDynamicConfig(chasmnexus.EnableChasmWorkflowOperations, tc.enableChasmAtSchedule)

			h := nexustest.Handler{
				OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
					return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
				},
				OnCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
					return nil
				},
			}
			endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

			// The caller schedules an async operation and waits for it to start. Once started flag is flipped and then
			// the workflow is signaled to proceed with operation cancellation which runs against the opposite tree.
			const awaitStartedUpdate = "await-started"
			callerWF := func(ctx workflow.Context) error {
				started := false
				if err := workflow.SetUpdateHandler(ctx, awaitStartedUpdate, func(ctx workflow.Context) error {
					return workflow.Await(ctx, func() bool { return started })
				}); err != nil {
					return err
				}

				c := workflow.NewNexusClient(endpointName, "service")
				opCtx, cancelOperation := workflow.WithCancel(ctx)
				fut := c.ExecuteOperation(opCtx, "operation", "input", workflow.NexusOperationOptions{})
				var exec workflow.NexusOperationExecution
				if err := fut.GetNexusOperationExecution().Get(ctx, &exec); err != nil {
					return err
				}
				started = true

				workflow.GetSignalChannel(ctx, "cancel").Receive(ctx, nil)
				// cancels the operation's context, which is how the SDK emits a RequestCancelNexusOperation command.
				cancelOperation()
				return nil
			}

			w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
			w.RegisterWorkflow(callerWF)
			s.NoError(w.Start())
			defer w.Stop()

			run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				TaskQueue: taskQueue,
			}, callerWF)
			s.NoError(err)

			// Block until the nexus operation has started.
			startedHandle, err := env.SdkClient().UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				WorkflowID:   run.GetID(),
				RunID:        run.GetRunID(),
				UpdateName:   awaitStartedUpdate,
				WaitForStage: client.WorkflowUpdateStageCompleted,
			})
			s.NoError(err)
			s.NoError(startedHandle.Get(ctx, nil))

			// Verify the operation was actually created in the tree implied by the schedule-time flag.
			s.assertNexusOperationTree(ctx, env, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}, !tc.enableChasmAtSchedule)

			env.OverrideDynamicConfig(chasmnexus.EnableChasmWorkflowOperations, !tc.enableChasmAtSchedule)
			s.NoError(env.SdkClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "cancel", nil))
			s.NoError(run.Get(ctx, nil))
			hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
			s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED)
			s.RequireNoHistoryEvent(hist, enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED)
		})
	}
}

// TestNexusOperationCancellationBufferedCrossTree verifies that when an operation living in the HSM tree reaches a
// terminal state whose completion event is buffered while a workflow task requesting cancellation is in flight, the
// CHASM cancel handler records a no-op CancelRequested rather than failing the workflow task.
func (s *NexusWorkflowTestSuite) TestNexusOperationCancellationBufferedCrossTree(chasmEnabled bool) {
	// This test drives the creation-policy flag itself, so run it once (not per-suite-mode).
	if chasmEnabled {
		s.T().Skip("cross-tree cancel test controls the flag explicitly; run once via the HSM suite")
	}

	env := s.newTestEnv(true)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())
	// Schedule the operation in the HSM tree.
	env.OverrideDynamicConfig(chasmnexus.EnableChasmWorkflowOperations, false)

	var callbackToken, publicCallbackURL string
	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			callbackToken = options.CallbackHeader.Get(commonnexus.CallbackTokenHeader)
			publicCallbackURL = options.CallbackURL
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	// deliverCompletion is a local activity that delivers the async completion. Running it inside the cancellation
	// workflow task keeps that task in flight while the completion is delivered, so the terminal event is buffered and
	// not yet applied when the cancel command is processed.
	deliverCompletion := func(ctx context.Context) error {
		return s.sendNexusCompletionRequest(ctx, publicCallbackURL, nexusrpc.CompleteOperationOptions{
			Result: testcore.MustToPayload(s.T(), "result"),
			Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
		})
	}

	// The caller starts an async operation and waits for it to start. When signaled, it buffers the operation's
	//	completion and requests cancellation within the same workflow task.
	const awaitStartedUpdate = "await-started"
	callerWF := func(ctx workflow.Context) error {
		started := false
		if err := workflow.SetUpdateHandler(ctx, awaitStartedUpdate, func(ctx workflow.Context) error {
			return workflow.Await(ctx, func() bool { return started })
		}); err != nil {
			return err
		}

		c := workflow.NewNexusClient(endpointName, "service")
		opCtx, cancelOperation := workflow.WithCancel(ctx)
		fut := c.ExecuteOperation(opCtx, "operation", "input", workflow.NexusOperationOptions{})
		var exec workflow.NexusOperationExecution
		if err := fut.GetNexusOperationExecution().Get(ctx, &exec); err != nil {
			return err
		}
		started = true

		workflow.GetSignalChannel(ctx, "cancel").Receive(ctx, nil)

		laCtx := workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{ScheduleToCloseTimeout: 10 * time.Second})
		if err := workflow.ExecuteLocalActivity(laCtx, deliverCompletion).Get(ctx, nil); err != nil {
			return err
		}
		cancelOperation()

		_ = fut.Get(ctx, nil)
		return nil
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	w.RegisterActivity(deliverCompletion)
	s.NoError(w.Start())
	defer w.Stop()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)

	// Block until the nexus operation has started.
	startedHandle, err := env.SdkClient().UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   run.GetID(),
		RunID:        run.GetRunID(),
		UpdateName:   awaitStartedUpdate,
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	s.NoError(err)
	s.NoError(startedHandle.Get(ctx, nil))

	// The operation was scheduled with the flag off, so it must live in the HSM tree.
	s.assertNexusOperationTree(ctx, env, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}, true)

	s.NoError(env.SdkClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "cancel", nil))

	s.NoError(run.Get(ctx, nil))
	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
	s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED)
	s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
	// The no-op cross-tree cancellation did not fail the workflow task.
	s.RequireNoHistoryEvent(hist, enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED)
}

// assertNexusOperationTree asserts which tree the Nexus operation lives in for the given execution, keyed by
// the operation's scheduled event ID. Leave the execution's RunId empty to target the current run.
func (s *NexusWorkflowTestSuite) assertNexusOperationTree(ctx context.Context, env *NexusTestEnv, execution *commonpb.WorkflowExecution, expectHSM bool) {
	s.T().Helper()
	hist := env.RequireHistory(parallelsuite.WithContext(ctx, s), execution)
	scheduledEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)
	opID := strconv.FormatInt(scheduledEvent.EventId, 10)

	desc, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: env.Namespace().String(),
		Execution: execution,
		Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	_, inHSM := desc.DatabaseMutableState.GetExecutionInfo().
		GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById()[opID]
	_, inCHASM := desc.DatabaseMutableState.GetChasmNodes()["Operations#"+opID]

	if expectHSM {
		s.True(inHSM, "operation %s scheduled with the flag off should be an HSM sub-state-machine", opID)
		s.False(inCHASM, "operation %s scheduled with the flag off should not be a CHASM node", opID)
	} else {
		s.True(inCHASM, "operation %s scheduled with the flag on should be a CHASM node", opID)
		s.False(inHSM, "operation %s scheduled with the flag on should not be an HSM sub-state-machine", opID)
	}
}

func (s *NexusWorkflowTestSuite) TestNexusOperationSyncCompletion(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	handlerLink := &commonpb.Link_WorkflowEvent{
		Namespace:  "handler-ns",
		WorkflowId: "handler-wf-id",
		RunId:      "handler-run-id",
		Reference: &commonpb.Link_WorkflowEvent_EventRef{
			EventRef: &commonpb.Link_WorkflowEvent_EventReference{
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			},
		},
	}
	handlerNexusLink := commonnexus.ConvertLinkWorkflowEventToNexusLink(handlerLink)

	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			nexus.AddHandlerLinks(ctx, handlerNexusLink)
			return &nexus.HandlerStartOperationResultSync[any]{Value: "result"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	callerWF := func(ctx workflow.Context) (string, error) {
		c := workflow.NewNexusClient(endpointName, "service")
		fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
		var result string
		err := fut.Get(ctx, &result)
		return result, err
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	defer w.Stop()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)

	var result string
	s.NoError(run.Get(ctx, &result))
	s.Equal("result", result)

	// Verify the completed event has the expected link.
	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
	completedEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
	s.Len(completedEvent.GetLinks(), 1)
	protorequire.ProtoEqual(s.T(), handlerLink, completedEvent.GetLinks()[0].GetWorkflowEvent())

	// Use this test case to verify that the state machine is actually deleted, the workflowservice
	// DescribeWorkflowExecution API filters out operations in terminal state in case they complete in a server version
	// without state machine deletion enabled, hence the use of the adminservice API here.
	desc, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: env.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: run.GetID(),
		},
		Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	s.Empty(desc.DatabaseMutableState.GetExecutionInfo().SubStateMachinesByType)
}

func (s *NexusWorkflowTestSuite) TestNexusOperationSyncCompletionAfterWorkflowTermination(chasmEnabled bool) {
	if !chasmEnabled {
		s.T().Skip("this test verifies task invalidation of a workflow-owned CHASM operation on close")
	}

	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())
	workflowID := testcore.RandomizeStr(s.T().Name())

	var handlerCalls atomic.Int32
	terminationErrCh := make(chan error, 1)
	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			if handlerCalls.Add(1) > 1 {
				return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "operation must not be retried after workflow close")
			}
			// Terminate the caller while the start request is in flight so the sync result arrives after close.
			err := env.SdkClient().TerminateWorkflow(ctx, workflowID, "", "test")
			terminationErrCh <- err
			if err != nil {
				return nil, err
			}
			return &nexus.HandlerStartOperationResultSync[any]{Value: "result"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	callerWF := func(ctx workflow.Context) (string, error) {
		c := workflow.NewNexusClient(endpointName, "service")
		var result string
		err := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{}).Get(ctx, &result)
		return result, err
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	s.T().Cleanup(w.Stop)

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)
	s.NoError(s.Rcv(terminationErrCh))

	var terminatedErr *temporal.TerminatedError
	s.ErrorAs(run.Get(ctx, nil), &terminatedErr)

	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{
		WorkflowId: run.GetID(),
		RunId:      run.GetRunID(),
	})
	scheduledEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)
	s.RequireNoHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)

	opAttrs := s.describeChasmOperationAttributes(env, run.GetID(), run.GetRunID(), scheduledEvent.GetEventId())
	s.Empty(opAttrs.GetSideEffectTasks())
	s.Empty(opAttrs.GetPureTasks())
	s.EqualValues(1, handlerCalls.Load())
}

func (s *NexusWorkflowTestSuite) TestNexusOperationTasksInvalidatedOnContinueAsNew(chasmEnabled bool) {
	if !chasmEnabled {
		s.T().Skip("this test verifies task invalidation of a workflow-owned CHASM operation on close")
	}

	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	var callerWF func(ctx workflow.Context, continued bool) error
	callerWF = func(ctx workflow.Context, continued bool) error {
		if continued {
			return nil
		}
		c := workflow.NewNexusClient(endpointName, "service")
		// The schedule-to-close timeout leaves a pending pure task on the started operation.
		fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{
			ScheduleToCloseTimeout: time.Hour,
		})
		if err := fut.GetNexusOperationExecution().Get(ctx, nil); err != nil {
			return err
		}
		return workflow.NewContinueAsNewError(ctx, callerWF, true)
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	s.T().Cleanup(w.Stop)

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF, false)
	s.NoError(err)
	// GetRunID() follows the continue-as-new chain after Get(), so capture the first run ID up front.
	firstRunID := run.GetRunID()
	s.NoError(run.Get(ctx, nil))

	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{
		WorkflowId: run.GetID(),
		RunId:      firstRunID,
	})
	scheduledEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)
	s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
	s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW)

	opAttrs := s.describeChasmOperationAttributes(env, run.GetID(), firstRunID, scheduledEvent.GetEventId())
	s.Empty(opAttrs.GetSideEffectTasks())
	s.Empty(opAttrs.GetPureTasks())

	// Continue-as-new starts a new run, and Nexus operations are not carried over to it.
	newRunID := run.GetRunID()
	s.NotEqual(firstRunID, newRunID)
	newRunHist := env.RequireHistory(s, &commonpb.WorkflowExecution{
		WorkflowId: run.GetID(),
		RunId:      newRunID,
	})
	s.RequireNoHistoryEvent(newRunHist, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)
	for nodePath := range s.describeChasmNodes(env, run.GetID(), newRunID) {
		s.False(strings.HasPrefix(nodePath, "Operations#"), "unexpected operation node %q in new run", nodePath)
	}
}

func (s *NexusWorkflowTestSuite) describeChasmNodes(
	env *NexusTestEnv,
	workflowID string,
	runID string,
) map[string]*persistencespb.ChasmNode {
	desc, err := env.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{
		Namespace: env.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: workflowID,
			RunId:      runID,
		},
		Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	return desc.DatabaseMutableState.GetChasmNodes()
}

func (s *NexusWorkflowTestSuite) describeChasmOperationAttributes(
	env *NexusTestEnv,
	workflowID string,
	runID string,
	scheduledEventID int64,
) *persistencespb.ChasmComponentAttributes {
	opNode := s.describeChasmNodes(env, workflowID, runID)["Operations#"+strconv.FormatInt(scheduledEventID, 10)]
	s.NotNil(opNode)
	return opNode.GetMetadata().GetComponentAttributes()
}

func (s *NexusWorkflowTestSuite) TestCHASMNexusRetryBackoffWithoutTimeSkipping(chasmEnabled bool) {
	if !chasmEnabled {
		s.T().Skip("requires CHASM Nexus operations")
	}

	const retryInterval = 2 * time.Second
	env := s.newTestEnv(chasmEnabled,
		testcore.WithDynamicConfig(dynamicconfig.WorkflowTimeSkippingEnabled, true),
		testcore.WithDynamicConfig(chasmnexus.RetryPolicy, chasmnexus.RetryPolicyConfig{
			InitialInterval: retryInterval,
			MaxInterval:     retryInterval,
		}),
	)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	var attempts atomic.Int32
	firstFailure := make(chan time.Time, 1)
	retryStarted := make(chan time.Time, 1)
	endpoint := env.createRandomExternalNexusServer(ctx, s.T(), nexustest.Handler{
		OnStartOperation: func(context.Context, string, string, *nexus.LazyValue, nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			attempt := attempts.Add(1)
			if attempt == 1 {
				firstFailure <- time.Now()
				return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeInternal, "intentional retryable error")
			}
			if attempt == 2 {
				retryStarted <- time.Now()
			}
			return &nexus.HandlerStartOperationResultSync[any]{Value: "ok"}, nil
		},
	})
	caller := func(ctx workflow.Context) error {
		return workflow.NewNexusClient(endpoint, "service").
			ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{}).Get(ctx, nil)
	}
	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(caller)
	s.NoError(w.Start())
	defer w.Stop()

	// The feature is available in the namespace, but this workflow does not opt in.
	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: taskQueue}, caller)
	s.NoError(err)
	s.NoError(run.Get(ctx, nil))
	s.Equal(int32(2), attempts.Load())
	// The retry policy can reduce the configured interval by up to 20% for jitter.
	first := s.Rcv(firstFailure)
	second := s.Rcv(retryStarted)
	s.GreaterOrEqual(second.Sub(first), retryInterval*4/5-10*time.Millisecond)
	history := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()})
	s.RequireNoHistoryEvent(history, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED)
}

func (s *NexusWorkflowTestSuite) TestNexusOperationRetriesAfterHTTPFault(chasmEnabled bool) {
	const retryInterval = 50 * time.Millisecond
	env := s.newTestEnv(
		chasmEnabled,
		testcore.WithDynamicConfig(nexusoperations.RetryPolicyInitialInterval, retryInterval),
		testcore.WithDynamicConfig(chasmnexus.RetryPolicy, chasmnexus.RetryPolicyConfig{
			InitialInterval: retryInterval,
			MaxInterval:     retryInterval,
		}),
	)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	var handlerCalls atomic.Int32
	h := nexustest.Handler{
		OnStartOperation: func(context.Context, string, string, *nexus.LazyValue, nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			handlerCalls.Add(1)
			return &nexus.HandlerStartOperationResultSync[any]{Value: "result"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	// The first request fails before it reaches the handler. The retry succeeds.
	var attempts atomic.Int32
	env.InjectHTTPRequestFault(func(_ context.Context, req *http.Request) *httpfaults.Outcome {
		if !strings.HasSuffix(req.URL.Path, "/operation") {
			return nil
		}
		if attempts.Add(1) == 1 {
			return &httpfaults.Outcome{Error: errors.New("simulated transport failure")}
		}
		return nil
	})

	callerWF := func(ctx workflow.Context) (string, error) {
		c := workflow.NewNexusClient(endpointName, "service")
		var result string
		err := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{}).Get(ctx, &result)
		return result, err
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	defer w.Stop()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: taskQueue}, callerWF)
	s.NoError(err)
	var result string
	s.NoError(run.Get(ctx, &result))
	s.Equal("result", result)
	s.EqualValues(2, attempts.Load())
	s.EqualValues(1, handlerCalls.Load())
}

// TestNexusOperationCallerMetrics verifies that an in-workflow Nexus operation emits the
// caller-side operation metrics (counter + latencies) tagged with the caller's namespace,
// endpoint, and real workflow type. It runs for both the HSM and CHASM engines.
func (s *NexusWorkflowTestSuite) TestNexusOperationCallerMetrics(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			return &nexus.HandlerStartOperationResultSync[any]{Value: "result"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	const callerWorkflowType = "NexusCallerMetricsWorkflow"
	callerWF := func(ctx workflow.Context) (string, error) {
		c := workflow.NewNexusClient(endpointName, "service")
		fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
		var result string
		return result, fut.Get(ctx, &result)
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(callerWF, workflow.RegisterOptions{Name: callerWorkflowType})
	s.NoError(w.Start())
	defer w.Stop()

	capture := env.StartNamespaceMetricCapture()
	// Execute by the registered workflow type name so the recorded workflow type is deterministic
	// (passing the function value would record the anonymous closure's name instead).
	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWorkflowType)
	s.NoError(err)
	var result string
	s.NoError(run.Get(ctx, &result))
	s.Equal("result", result)

	successCount := capture.Metric(chasmnexus.NexusOperationSuccessCount.Name())
	s.Len(successCount, 1)
	if len(successCount) != 1 {
		return
	}
	s.Equal(int64(1), successCount[0].Value)
	s.Subset(successCount[0].Tags, map[string]string{
		"namespace":      env.Namespace().String(),
		"nexus_endpoint": endpointName,
		"workflowType":   callerWorkflowType,
	})

	// A latency metric is also recorded for the terminal state.
	s.NotEmpty(capture.Metric(chasmnexus.NexusOperationScheduleToCloseLatency.Name()))
}

// TestNexusOperationStartsStandaloneActivityBidirectionalLinks verifies the end-to-end
// SAA-via-Nexus path: a workflow invokes a Nexus operation whose handler creates a
// standalone activity, attaches the Nexus operation back-link to that activity, and
// returns the activity's link as the handler response link. After completion we assert
// (1) the Nexus operation completed event carries the Activity link and (2) the SAA's
// stored links carry the NexusOperation link back to the caller workflow.
func (s *NexusWorkflowTestSuite) TestNexusOperationStartsStandaloneActivityBidirectionalLinks(chasmEnabled bool) {
	if !chasmEnabled {
		s.T().Skip("standalone activity is only available with chasm enabled")
	}

	env := s.newTestEnv(chasmEnabled)
	cluster := env.GetTestCluster()
	nsValues := []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: true},
	}
	cluster.OverrideDynamicConfig(s.T(), activity.Enabled, nsValues)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	activityID := testcore.RandomizeStr("saa-via-nexus")
	var run client.WorkflowRun

	h := nexustest.Handler{
		OnStartOperation: func(
			handlerCtx context.Context,
			service, operation string,
			input *nexus.LazyValue,
			options nexus.StartOperationOptions,
		) (nexus.HandlerStartOperationResult[any], error) {
			// Build the NexusOperation back-link the SAA should record as its caller,
			// derived from the closed-over caller workflow run.
			nexusOpBackLink := &commonpb.Link{
				Variant: &commonpb.Link_NexusOperation_{
					NexusOperation: &commonpb.Link_NexusOperation{
						Namespace:   env.Namespace().String(),
						OperationId: run.GetID(),
						RunId:       run.GetRunID(),
					},
				},
			}

			startResp, err := env.FrontendClient().StartActivityExecution(handlerCtx, &workflowservice.StartActivityExecutionRequest{
				Namespace:    env.Namespace().String(),
				ActivityId:   activityID,
				ActivityType: &commonpb.ActivityType{Name: "test-activity-type"},
				Identity:     "test",
				Input:        payloads.EncodeString("saa-input"),
				TaskQueue: &taskqueuepb.TaskQueue{
					Name: taskQueue,
				},
				StartToCloseTimeout: durationpb.New(time.Minute),
				RequestId:           uuid.NewString(),
				Links:               []*commonpb.Link{nexusOpBackLink},
			})
			if err != nil {
				return nil, err
			}

			activityLink := startResp.GetLink().GetActivity()
			if activityLink == nil {
				return nil, fmt.Errorf("expected StartActivityExecution response to carry an Activity link, got %T", startResp.GetLink().GetVariant())
			}

			// Surface the SAA's Activity link back to the Nexus caller as a handler link.
			nexus.AddHandlerLinks(handlerCtx, commonnexus.ConvertLinkActivityToNexusLink(activityLink))
			return &nexus.HandlerStartOperationResultSync[any]{Value: "ok"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	callerWF := func(ctx workflow.Context) (string, error) {
		c := workflow.NewNexusClient(endpointName, "service")
		fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
		var result string
		err := fut.Get(ctx, &result)
		return result, err
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	defer w.Stop()

	var err error
	run, err = env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)

	var result string
	s.NoError(run.Get(ctx, &result))
	s.Equal("ok", result)

	// (1) The Nexus operation completed event carries the SAA's Activity link.
	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
	completedEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
	s.Len(completedEvent.GetLinks(), 1)
	activityLink := completedEvent.GetLinks()[0].GetActivity()
	s.NotNil(activityLink, "completed event link must be an Activity link")
	s.Equal(env.Namespace().String(), activityLink.GetNamespace())
	s.Equal(activityID, activityLink.GetActivityId())
	s.NotEmpty(activityLink.GetRunId())

	// (2) The SAA stores the NexusOperation back-link to the caller workflow.
	descResp, err := env.FrontendClient().DescribeActivityExecution(ctx, &workflowservice.DescribeActivityExecutionRequest{
		Namespace:  env.Namespace().String(),
		ActivityId: activityID,
		RunId:      activityLink.GetRunId(),
	})
	s.NoError(err)
	saLinks := descResp.GetInfo().GetLinks()
	s.Len(saLinks, 1, "SAA should store exactly the NexusOperation back-link supplied by the handler")
	nexusOpLink := saLinks[0].GetNexusOperation()
	s.NotNil(nexusOpLink, "SAA stored link must be a NexusOperation link")
	s.Equal(env.Namespace().String(), nexusOpLink.GetNamespace())
	s.Equal(run.GetID(), nexusOpLink.GetOperationId())
	s.Equal(run.GetRunID(), nexusOpLink.GetRunId())
}

// requireNexusCompletionSource waits for a callback_outbound_requests recording tagged with the
// given completion source.
func requireNexusCompletionSource(t *testing.T, capture *testcore.NamespaceMetricCapture, want string) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		recordings := capture.Metric(chasmcallback.RequestCounter.Name())
		require.NotEmpty(c, recordings, "no callback_outbound_requests recorded")
		for _, rec := range recordings {
			if rec.Tags["nexus_completion_source"] == want {
				return
			}
		}
		require.Fail(c, "callback_outbound_requests missing expected completion source",
			"want %q, recorded tags: %v", want, recordings[0].Tags)
	}, 10*time.Second, 100*time.Millisecond)
}

// TestNexusOperationAsyncStandaloneActivityCompletionBeforeStart verifies that when a standalone
// activity completes and delivers its Nexus callback before the Nexus start request has been
// responded to, Activity.GetNexusCompletion synthesizes a Link_Activity back-link. That link must
// land on the caller workflow's fabricated EVENT_TYPE_NEXUS_OPERATION_STARTED event with the
// activity's namespace/activityId/runId.
func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncStandaloneActivityCompletionBeforeStart(chasmEnabled bool) {
	if !chasmEnabled {
		s.T().Skip("standalone activity is only available with chasm enabled")
	}

	env := s.newTestEnv(chasmEnabled)
	cluster := env.GetTestCluster()
	nsValues := []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: true},
	}
	cluster.OverrideDynamicConfig(s.T(), activity.Enabled, nsValues)
	cluster.OverrideDynamicConfig(s.T(), activity.EnableCallbacks, nsValues)
	ctx := s.Context()

	capture := env.StartNamespaceMetricCapture()

	callerTQ := testcore.RandomizeStr(s.T().Name() + "-caller")
	activityTQ := testcore.RandomizeStr(s.T().Name() + "-activity")
	activityID := testcore.RandomizeStr("saa-via-nexus")

	// Worker-target endpoint so the caller's Nexus start request lands on the nexus task queue
	// we poll below.
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())
	_, err := env.OperatorClient().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpointName,
			Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{
						Namespace: env.Namespace().String(),
						TaskQueue: callerTQ,
					},
				},
			},
		},
	})
	s.NoError(err)

	callerRun, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: callerTQ,
	}, "workflow")
	s.NoError(err)

	// Caller schedules the Nexus operation.
	wfPollResp, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: callerTQ, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Identity:  "test",
	})
	s.NoError(err)
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: wfPollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  endpointName,
						Service:   "test-service",
						Operation: "my-operation",
						Input:     testcore.MustToPayload(s.T(), "input"),
					},
				},
			},
		},
	})
	s.NoError(err)

	// Poll the Nexus task to grab the callback URL/header, but do NOT respond yet —
	// the activity completion must arrive first.
	nexusTask, err := env.FrontendClient().PollNexusTaskQueue(ctx, &workflowservice.PollNexusTaskQueueRequest{
		Namespace: env.Namespace().String(),
		Identity:  uuid.NewString(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: callerTQ, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
	})
	s.NoError(err)
	start := nexusTask.Request.Variant.(*nexuspb.Request_StartOperation).StartOperation
	if start.CallbackHeader == nil {
		start.CallbackHeader = map[string]string{}
	}
	// Operation token routes the completion back to the caller's pending operation;
	// use the activity id so it's recognizable in the fabricated started event.
	start.CallbackHeader[nexus.HeaderOperationToken] = activityID

	// Start the SAA with its completion callback wired to the Nexus callback URL.
	startActResp, err := env.FrontendClient().StartActivityExecution(ctx, &workflowservice.StartActivityExecutionRequest{
		Namespace:           env.Namespace().String(),
		ActivityId:          activityID,
		ActivityType:        &commonpb.ActivityType{Name: "test-activity-type"},
		Identity:            "test",
		Input:               payloads.EncodeString("saa-input"),
		TaskQueue:           &taskqueuepb.TaskQueue{Name: activityTQ},
		StartToCloseTimeout: durationpb.New(time.Minute),
		RequestId:           uuid.NewString(),
		CompletionCallbacks: []*commonpb.Callback{
			{
				Variant: &commonpb.Callback_Nexus_{
					Nexus: &commonpb.Callback_Nexus{
						Url:    start.Callback,
						Header: start.CallbackHeader,
					},
				},
			},
		},
	})
	s.NoError(err)
	activityRunID := startActResp.RunId

	// Poll the activity task to transition it to STARTED, then complete by ID.
	_, err = env.FrontendClient().PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: activityTQ, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Identity:  "test",
	})
	s.NoError(err)
	_, err = env.FrontendClient().RespondActivityTaskCompletedById(ctx, &workflowservice.RespondActivityTaskCompletedByIdRequest{
		Namespace:  env.Namespace().String(),
		RunId:      activityRunID,
		ActivityId: activityID,
		Result:     payloads.EncodeString("saa-result"),
		Identity:   "test",
	})
	s.NoError(err)

	// The callback delivers BEFORE we respond to the Nexus start request — the caller's
	// history must fabricate a NEXUS_OPERATION_STARTED event carrying the synthesized link.
	var startedEvent *historypb.HistoryEvent
	s.EventuallyWithT(func(t *assert.CollectT) {
		hist := env.RequireHistory(s, &commonpb.WorkflowExecution{
			WorkflowId: callerRun.GetID(),
			RunId:      callerRun.GetRunID(),
		})
		for _, e := range hist {
			if e.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED {
				startedEvent = e
				return
			}
		}
		require.Fail(t, "missing NEXUS_OPERATION_STARTED event on caller workflow")
	}, 10*time.Second, 100*time.Millisecond)

	expectedLink := &commonpb.Link_Activity{
		Namespace:  env.Namespace().String(),
		ActivityId: activityID,
		RunId:      activityRunID,
	}
	s.Len(startedEvent.GetLinks(), 1, "fabricated started event must carry exactly the SAA back-link")
	s.ProtoEqual(expectedLink, startedEvent.GetLinks()[0].GetActivity())
	s.Equal(activityID, startedEvent.GetNexusOperationStartedEventAttributes().GetOperationToken())

	requireNexusCompletionSource(s.T(), capture, "activity.activity")
}

func (s *NexusWorkflowTestSuite) TestNexusOperationSyncCompletion_LargePayload(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			// Use -10 to avoid hitting MaxNexusAPIRequestBodyBytes. Actual payload will still exceed limit because of
			// additional Content headers. See common/rpc/grpc.go:66
			return &nexus.HandlerStartOperationResultSync[any]{Value: strings.Repeat("a", (2*1024*1024)-10)}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	callerWF := func(ctx workflow.Context) error {
		c := workflow.NewNexusClient(endpointName, "service")
		fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
		return fut.Get(ctx, nil)
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	defer w.Stop()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)

	err = run.Get(ctx, nil)
	s.Error(err)

	// Verify the failure details by scanning history.
	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
	failedEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED)
	s.Equal("http: response body too large", failedEvent.GetNexusOperationFailedEventAttributes().GetFailure().GetCause().GetMessage())
}

func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncCompletion(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	testClusterInfo, err := env.FrontendClient().GetClusterInfo(ctx, &workflowservice.GetClusterInfoRequest{})
	s.NoError(err)

	var callbackToken, publicCallbackURL string
	var run client.WorkflowRun

	handlerLink := &commonpb.Link_WorkflowEvent{
		Namespace:  "handler-ns",
		WorkflowId: "handler-wf-id",
		RunId:      "handler-run-id",
		Reference: &commonpb.Link_WorkflowEvent_EventRef{
			EventRef: &commonpb.Link_WorkflowEvent_EventReference{
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			},
		},
	}
	handlerNexusLink := commonnexus.ConvertLinkWorkflowEventToNexusLink(handlerLink)

	h := nexustest.Handler{
		OnStartOperation: func(
			ctx context.Context,
			service, operation string,
			input *nexus.LazyValue,
			options nexus.StartOperationOptions,
		) (nexus.HandlerStartOperationResult[any], error) {
			if options.CallbackURL == commonnexus.PathCompletionCallbackNoIdentifier {
				s.Equal(testClusterInfo.GetClusterId(), options.CallbackHeader.Get("source"))
			}

			s.Len(options.Links, 1)

			// Verify workflow event link is present
			workflowEventLink, err := commonnexus.ConvertNexusLinkToLinkWorkflowEvent(options.Links[0])
			s.NoError(err)
			protorequire.ProtoEqual(s.T(), &commonpb.Link_WorkflowEvent{
				Namespace:  env.Namespace().String(),
				WorkflowId: run.GetID(),
				RunId:      run.GetRunID(),
				Reference: &commonpb.Link_WorkflowEvent_EventRef{
					EventRef: &commonpb.Link_WorkflowEvent_EventReference{
						// Event history:
						// 1 WORKFLOW_EXECUTION_STARTED
						// 2 WORKFLOW_TASK_SCHEDULED
						// 3 WORKFLOW_TASK_STARTED
						// 4 WORKFLOW_TASK_COMPLETED
						// 5 NEXUS_OPERATION_SCHEDULED
						EventId:   5,
						EventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
					},
				},
			}, workflowEventLink)

			callbackToken = options.CallbackHeader.Get(commonnexus.CallbackTokenHeader)
			publicCallbackURL = options.CallbackURL
			nexus.AddHandlerLinks(ctx, handlerNexusLink)
			return &nexus.HandlerStartOperationResultAsync{
				OperationToken: "test",
			}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	callerWF := func(ctx workflow.Context) (string, error) {
		c := workflow.NewNexusClient(endpointName, "service")
		fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
		var result string
		err := fut.Get(ctx, &result)
		return result, err
	}

	// Start the workflow before the worker so that `run` is assigned before the handler closure can read it
	run, err = env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	// Make it possible to stop early as well as on return.
	stopWorker := sync.OnceFunc(w.Stop)
	defer stopWorker()

	// Wait for the handler to be called by checking for the NexusOperationStarted event.
	s.EventuallyWithT(func(t *assert.CollectT) {
		hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
		historyrequire.New(t).RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
	}, time.Second*10, time.Millisecond*200)

	// Completion request fails if the result payload is too large.
	largeCompletion := nexusrpc.CompleteOperationOptions{
		// Use -10 to avoid hitting MaxNexusAPIRequestBodyBytes. Actual payload will still exceed limit because of
		// additional Content headers. See common/rpc/grpc.go:66
		Result: testcore.MustToPayload(s.T(), strings.Repeat("a", (2*1024*1024)-10)),
		Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
	}
	s.NoError(err)
	capture := env.StartNamespaceMetricCapture()
	err = s.sendNexusCompletionRequest(ctx, publicCallbackURL, largeCompletion)
	completionRequests := capture.Metric("nexus_completion_requests")
	var handlerErr *nexus.HandlerError
	s.ErrorAs(err, &handlerErr)
	s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
	s.Len(completionRequests, 1)
	s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "error_bad_request"})

	invalidNamespace := testcore.RandomizeStr("ns")
	_, err = env.FrontendClient().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace:                        invalidNamespace,
		WorkflowExecutionRetentionPeriod: durationpb.New(time.Hour * 24),
	})
	s.NoError(err)

	// Send an invalid completion request and verify that we get an error that the namespace in the URL doesn't match the namespace in the token.
	invalidCallbackURL := "http://" + env.HttpAPIAddress() + "/" + commonnexus.RouteCompletionCallback.Path(invalidNamespace)

	completion := nexusrpc.CompleteOperationOptions{
		Result: testcore.MustToPayload(s.T(), "result"),
		Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
		// Repeat the handler link on completion to verify callback links do not leak onto the completed event.
		Links: []nexus.Link{handlerNexusLink},
	}
	err = s.sendNexusCompletionRequest(ctx, invalidCallbackURL, completion)
	// Verify we get the correct error response
	s.ErrorAs(err, &handlerErr)
	s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
	s.Contains(handlerErr.Error(), "invalid callback token", "Response should indicate namespace mismatch")

	// Manipulate the token to verify we get the expected errors in the API.
	gen := commonnexus.NewCallbackTokenGenerator(tokensigntest.NewSigner(s.T(), nil, nil, nil))
	decodedToken, err := commonnexus.DecodeCallbackToken(callbackToken)
	s.NoError(err)
	completionToken, err := gen.DecodeCompletion(s.T().Context(), decodedToken)
	s.NoError(err)

	assertInvalidCompletionTokenRejected := func(
		caseName string,
		mutate func(*tokenspb.NexusOperationCompletion) *tokenspb.NexusOperationCompletion,
		expectedErrorType nexus.HandlerErrorType,
	) {
		s.T().Helper()
		capture = env.StartNamespaceMetricCapture()

		// Encode the mutated completion directly: Tokenize refuses some of these invalid
		// completions, and these cases test the frontend's checks, not the minting server's.
		mutatedCallbackToken := s.unsignedCallbackToken(mutate(common.CloneProto(completionToken)))
		completion.Header = nexus.Header{commonnexus.CallbackTokenHeader: mutatedCallbackToken}

		err = s.sendNexusCompletionRequest(ctx, publicCallbackURL, completion)
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr, caseName)
		s.Equal(expectedErrorType, handlerErr.Type, caseName)

		completionRequests = capture.Metric("nexus_completion_requests")
		if expectedErrorType == nexus.HandlerErrorTypeNotFound {
			s.Len(completionRequests, 1, caseName)
			s.Subset(completionRequests[0].Tags, map[string]string{"outcome": "error_not_found"}, caseName)
		} else {
			s.Empty(completionRequests, caseName)
		}
	}

	if chasmEnabled {
		assertInvalidCompletionTokenRejected(
			"missing execution",
			func(token *tokenspb.NexusOperationCompletion) *tokenspb.NexusOperationCompletion {
				s.mutateCompletionComponentRef(token, func(ref *persistencespb.ChasmComponentRef) {
					ref.BusinessId = "not-found"
				})
				return token
			},
			nexus.HandlerErrorTypeNotFound,
		)
		assertInvalidCompletionTokenRejected(
			"wrong archetype",
			func(token *tokenspb.NexusOperationCompletion) *tokenspb.NexusOperationCompletion {
				s.mutateCompletionComponentRef(token, func(ref *persistencespb.ChasmComponentRef) {
					ref.ArchetypeId = chasm.SchedulerArchetypeID
				})
				return token
			},
			nexus.HandlerErrorTypeNotFound,
		)
		assertInvalidCompletionTokenRejected(
			"empty component ref",
			func(token *tokenspb.NexusOperationCompletion) *tokenspb.NexusOperationCompletion {
				token.ComponentRef = nil
				return token
			},
			nexus.HandlerErrorTypeBadRequest,
		)
		assertInvalidCompletionTokenRejected(
			"malformed component ref",
			func(token *tokenspb.NexusOperationCompletion) *tokenspb.NexusOperationCompletion {
				token.ComponentRef = []byte("not-a-proto")
				return token
			},
			nexus.HandlerErrorTypeBadRequest,
		)
	} else {
		assertInvalidCompletionTokenRejected(
			"workflow not found",
			func(token *tokenspb.NexusOperationCompletion) *tokenspb.NexusOperationCompletion {
				token.WorkflowId = "not-found"
				return token
			},
			nexus.HandlerErrorTypeNotFound,
		)
		assertInvalidCompletionTokenRejected(
			"stale state machine ref",
			func(token *tokenspb.NexusOperationCompletion) *tokenspb.NexusOperationCompletion {
				token.Ref.MachineInitialVersionedTransition.NamespaceFailoverVersion++
				return token
			},
			nexus.HandlerErrorTypeNotFound,
		)
	}

	callbackToken, err = gen.Tokenize(s.T().Context(), completionToken)
	s.NoError(err)
	completion.Header = nexus.Header{commonnexus.CallbackTokenHeader: callbackToken}

	capture = env.StartNamespaceMetricCapture()
	err = s.sendNexusCompletionRequest(ctx, publicCallbackURL, completion)
	s.NoError(err)
	completionRequests = capture.Metric("nexus_completion_requests")
	serviceRequests := capture.Metric("service_requests")
	s.Len(completionRequests, 1)
	s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "success"})
	// Ensure that CompleteOperation request is tracked as part of normal service telemetry metrics
	idx := slices.IndexFunc(serviceRequests, func(m *metricstest.CapturedRecording) bool {
		opTag, ok := m.Tags["operation"]
		return ok && opTag == "CompleteNexusOperation"
	})
	s.Greater(idx, -1)

	// Resend the request and verify we get a not found error since the operation has already completed.
	capture = env.StartNamespaceMetricCapture()
	err = s.sendNexusCompletionRequest(ctx, publicCallbackURL, completion)
	s.ErrorAs(err, &handlerErr)
	s.Equal(nexus.HandlerErrorTypeNotFound, handlerErr.Type)
	completionRequests = capture.Metric("nexus_completion_requests")
	s.Len(completionRequests, 1)
	s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "error_not_found"})

	// Wait for the workflow to complete after the valid completion was sent.
	var result string
	s.NoError(run.Get(ctx, &result))
	s.Equal("result", result)

	wfExec := &commonpb.WorkflowExecution{
		WorkflowId: run.GetID(),
		RunId:      run.GetRunID(),
	}

	// Verify the started event has the expected link and find the wftCompletedEventID for reset tests.
	hist := env.RequireHistory(s, wfExec)
	opStartedEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
	s.Len(opStartedEvent.Links, 1)
	protorequire.ProtoEqual(s.T(), handlerLink, opStartedEvent.Links[0].GetWorkflowEvent())

	// Find the first WFT completed after the started event for reset tests.
	wftCompletedIdx := slices.IndexFunc(hist, func(e *historypb.HistoryEvent) bool {
		return e.EventType == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED && e.EventId > opStartedEvent.EventId
	})
	s.Positive(wftCompletedIdx, "expected WorkflowTaskCompleted after NexusOperationStarted")
	s.Empty(hist[wftCompletedIdx].Links)
	wftCompletedEventID := hist[wftCompletedIdx].EventId

	// Reset the workflow and check that the completion event has been reapplied.
	resp, err := env.FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace:                 env.Namespace().String(),
		WorkflowExecution:         wfExec,
		Reason:                    "test",
		RequestId:                 uuid.NewString(),
		WorkflowTaskFinishEventId: wftCompletedEventID,
	})
	s.NoError(err)

	resetHist1 := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: resp.RunId})
	s.RequireHistoryEvent(resetHist1, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)

	// Reset the workflow again to the same point with enumspb.RESET_REAPPLY_EXCLUDE_TYPE_NEXUS option
	// and verify that the completion event has been excluded.
	resp, err = env.FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace:                 env.Namespace().String(),
		WorkflowExecution:         wfExec,
		Reason:                    "test",
		RequestId:                 uuid.NewString(),
		WorkflowTaskFinishEventId: wftCompletedEventID,
		ResetReapplyExcludeTypes:  []enumspb.ResetReapplyExcludeType{enumspb.RESET_REAPPLY_EXCLUDE_TYPE_NEXUS},
	})
	s.NoError(err)

	resetHist2 := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: resp.RunId})
	s.RequireNoHistoryEvent(resetHist2, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)

	// Reset once more, this time to an event before the operation was scheduled. NexusOperationScheduled is a command
	// event and is never cherry-picked, so the rebuilt tree has no such operation, while the reapply batch still
	// carries the operation's Started and Completed events. Those belong to an operation in neither tree.
	//
	// With CHASM enabled they are skipped and the reset still succeeds. Without it there is no hydrated tree
	// so reapply cannot rule out that the operation is merely unreachable and fails rather than dropping
	// the events.
	//
	// Stop the worker first. Unlike the two resets above, this reset point precedes the
	// ScheduleNexusOperation command, so a running worker would replay callerWF on the reset run and schedule the
	// operation again which would cause races with the history assertions below.
	stopWorker()

	nexusScheduledEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)
	preScheduleIdx := slices.IndexFunc(hist, func(e *historypb.HistoryEvent) bool {
		return e.EventType == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED && e.EventId < nexusScheduledEvent.EventId
	})
	s.NotEqual(-1, preScheduleIdx, "expected a WorkflowTaskCompleted before NexusOperationScheduled")

	resp, err = env.FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace:                 env.Namespace().String(),
		WorkflowExecution:         wfExec,
		Reason:                    "test",
		RequestId:                 uuid.NewString(),
		WorkflowTaskFinishEventId: hist[preScheduleIdx].EventId,
	})
	if !chasmEnabled {
		s.ErrorContains(err, "CHASM is disabled for this workflow",
			"without a hydrated tree the orphaned Nexus events cannot be ruled out, so the reset must fail")
		return
	}
	s.NoError(err,
		"resetting to before the operation was scheduled must skip the orphaned Nexus events, not fail on them")

	resetHist3 := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: resp.RunId})
	s.RequireNoHistoryEvent(resetHist3, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
	s.RequireNoHistoryEvent(resetHist3, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
}

// TestNexusOperationAsyncCompletionSigningEnforced runs an async completion with callback token
// signing enforced: the server mints a signed token, the frontend accepts it, and rejects an
// unsigned or tampered token for the same operation.
func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncCompletionSigningEnforced(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled, testcore.WithDynamicConfig(
		tokensign.ModeSetting,
		map[string]any{string(commonnexus.CallbackTokenKind): string(tokensign.ModeEnforce)},
	))
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	tokenCh := make(chan string, 1)
	var callbackURL string
	h := nexustest.Handler{
		OnStartOperation: func(
			ctx context.Context,
			service, operation string,
			input *nexus.LazyValue,
			options nexus.StartOperationOptions,
		) (nexus.HandlerStartOperationResult[any], error) {
			callbackURL = options.CallbackURL
			tokenCh <- options.CallbackHeader.Get(commonnexus.CallbackTokenHeader)
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	callerWF := func(ctx workflow.Context) (string, error) {
		c := workflow.NewNexusClient(endpointName, "service")
		fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
		var result string
		err := fut.Get(ctx, &result)
		return result, err
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	defer w.Stop()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: taskQueue}, callerWF)
	s.NoError(err)

	var callbackToken string
	select {
	case callbackToken = <-tokenCh:
	case <-ctx.Done():
		s.FailNow("nexus handler was not called")
	}
	s.EventuallyWithT(func(t *assert.CollectT) {
		hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
		historyrequire.New(t).RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
	}, 10*time.Second, 200*time.Millisecond)

	// The server minted a signed token. Unwrap it, without verifying, to forge the alternatives.
	decoded, err := commonnexus.DecodeCallbackToken(callbackToken)
	s.NoError(err)
	s.Equal(commonnexus.TokenVersionSigned, decoded.Version)
	signed, err := base64.URLEncoding.DecodeString(decoded.Data)
	s.NoError(err)
	s.True(tokensign.IsSigned(signed))
	var envelope tokenspb.SignedToken
	s.NoError(proto.Unmarshal(signed[1:], &envelope))
	var body tokenspb.SignedToken_Body
	s.NoError(proto.Unmarshal(envelope.GetBody(), &body))
	var completionToken tokenspb.NexusOperationCompletion
	s.NoError(proto.Unmarshal(body.GetPayload(), &completionToken))

	completion := nexusrpc.CompleteOperationOptions{Result: testcore.MustToPayload(s.T(), "result")}
	requireRejected := func(name, token string) {
		completion.Header = nexus.Header{commonnexus.CallbackTokenHeader: token}
		err := s.sendNexusCompletionRequest(ctx, callbackURL, completion)
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr, name)
		s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type, name)
		s.Contains(handlerErr.Error(), "invalid callback token", name)
	}

	// An unsigned token carrying the same completion. The test signer is in ModeOff, so it mints
	// the unsigned format.
	unsigned, err := commonnexus.NewCallbackTokenGenerator(tokensigntest.NewSigner(s.T(), nil, nil, nil)).
		Tokenize(ctx, &completionToken)
	s.NoError(err)
	requireRejected("unsigned token", unsigned)

	// The real token with one signature bit flipped.
	envelope.Signature[0] ^= 1
	tamperedEnvelope, err := proto.MarshalOptions{Deterministic: true}.Marshal(&envelope)
	s.NoError(err)
	tampered, err := json.Marshal(commonnexus.CallbackToken{
		Version: commonnexus.TokenVersionSigned,
		Data:    base64.URLEncoding.EncodeToString(append([]byte{signed[0]}, tamperedEnvelope...)),
	})
	s.NoError(err)
	requireRejected("tampered token", string(tampered))

	// The token the server minted completes the operation.
	completion.Header = nexus.Header{commonnexus.CallbackTokenHeader: callbackToken}
	s.NoError(s.sendNexusCompletionRequest(ctx, callbackURL, completion))

	var result string
	s.NoError(run.Get(ctx, &result))
	s.Equal("result", result)
}

func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncCompletionBeforeStart(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueues := []string{testcore.RandomizeStr(s.T().Name()), testcore.RandomizeStr(s.T().Name())}
	wfRuns := []client.WorkflowRun{}
	nexusTasks := []*workflowservice.PollNexusTaskQueueResponse{}

	completionWFType := "completion_wf"
	completionWFID := testcore.RandomizeStr(s.T().Name())
	completionWFTaskQueue := testcore.RandomizeStr(s.T().Name())
	completionWFStartReq := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:                env.Namespace().String(),
		WorkflowId:               completionWFID,
		WorkflowType:             &commonpb.WorkflowType{Name: completionWFType},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: completionWFTaskQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Input:                    nil,
		WorkflowRunTimeout:       durationpb.New(100 * time.Second),
		Identity:                 "test",
		WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		OnConflictOptions: &workflowpb.OnConflictOptions{
			AttachRequestId:           true,
			AttachCompletionCallbacks: true,
		},
	}
	completionWFStartRequestIDs := []string{}
	completionWfRunIDs := []string{}

	// Start two workflows starting the same Nexus operation.
	// The first workflow will start a new workflow on the handler side.
	// The second workflow will have its callback attached to the running workflow.
	for _, tq := range taskQueues {
		endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())
		_, err := env.OperatorClient().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpointName,
				Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_Worker_{
						Worker: &nexuspb.EndpointTarget_Worker{
							Namespace: env.Namespace().String(),
							TaskQueue: tq,
						},
					},
				},
			},
		})
		s.NoError(err)

		run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			TaskQueue: tq,
		}, "workflow")
		s.NoError(err)
		wfRuns = append(wfRuns, run)

		// Poll workflow task, and schedule Nexus operation.
		pollResp, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace().String(),
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tq,
				Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
			},
			Identity: "test",
		})
		s.NoError(err)
		_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Identity:  "test",
			TaskToken: pollResp.TaskToken,
			Commands: []*commandpb.Command{
				{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
					Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
						ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
							Endpoint:  endpointName,
							Service:   "test-service",
							Operation: "my-operation",
							Input:     testcore.MustToPayload(s.T(), "input"),
						},
					},
				},
			},
		})
		s.NoError(err)

		// Poll Nexus task
		nexusTask, err := env.FrontendClient().PollNexusTaskQueue(ctx, &workflowservice.PollNexusTaskQueueRequest{
			Namespace: env.Namespace().String(),
			Identity:  uuid.NewString(),
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tq,
				Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
			},
		})
		s.NoError(err)
		nexusTasks = append(nexusTasks, nexusTask)

		// Get the Nexus request, and populate the start workflow request with the callback
		start := nexusTask.Request.Variant.(*nexuspb.Request_StartOperation).StartOperation
		s.Equal(op.Name(), start.Operation)
		start.CallbackHeader[nexus.HeaderOperationToken] = completionWFID
		completionWFStartReq.CompletionCallbacks = []*commonpb.Callback{
			{
				Variant: &commonpb.Callback_Nexus_{
					Nexus: &commonpb.Callback_Nexus{
						Url:    start.Callback,
						Header: start.CallbackHeader,
					},
				},
			},
		}
		// Make sure each request has a different request ID so they won't be deduped
		completionWFStartReq.RequestId = uuid.NewString()
		completionWFStartRequestIDs = append(completionWFStartRequestIDs, completionWFStartReq.RequestId)

		// Start workflow (first request) or attach callback (second request)
		completionRun, err := env.FrontendClient().StartWorkflowExecution(ctx, completionWFStartReq)
		s.NoError(err)
		completionWfRunIDs = append(completionWfRunIDs, completionRun.RunId)
	}

	s.Len(wfRuns, 2)
	s.Len(nexusTasks, 2)
	s.Len(completionWFStartRequestIDs, 2)
	s.NotEqual(completionWFStartRequestIDs[0], completionWFStartRequestIDs[1])
	s.Len(completionWfRunIDs, 2)
	// Check the handler wf run IDs are the same, ie., the second request didn't start a new workflow
	s.Equal(completionWfRunIDs[0], completionWfRunIDs[1])

	// Complete workflow containing callback
	pollResp, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: completionWFTaskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)
	completionWorkflowHistory := env.RequireHistory(s, &commonpb.WorkflowExecution{
		WorkflowId: completionWFID,
		RunId:      completionWfRunIDs[0],
	})
	completionWorkflowStartedEventIdx := slices.IndexFunc(completionWorkflowHistory, func(e *historypb.HistoryEvent) bool {
		return e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
	})
	s.NotEqual(-1, completionWorkflowStartedEventIdx)
	completionWorkflowStartTime := completionWorkflowHistory[completionWorkflowStartedEventIdx].GetEventTime().AsTime()
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
						Result: &commonpb.Payloads{
							Payloads: []*commonpb.Payload{
								testcore.MustToPayload(s.T(), "result"),
							},
						},
					},
				},
			},
		},
	})
	s.NoError(err)

	expectedLinks := []*commonpb.Link_WorkflowEvent{
		{
			Namespace:  env.Namespace().String(),
			WorkflowId: completionWFID,
			RunId:      completionWfRunIDs[0],
			Reference: &commonpb.Link_WorkflowEvent_EventRef{
				EventRef: &commonpb.Link_WorkflowEvent_EventReference{
					EventId:   common.FirstEventID,
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				},
			},
		},
		{
			Namespace:  env.Namespace().String(),
			WorkflowId: completionWFID,
			RunId:      completionWfRunIDs[1],
			Reference: &commonpb.Link_WorkflowEvent_RequestIdRef{
				RequestIdRef: &commonpb.Link_WorkflowEvent_RequestIdReference{
					RequestId: completionWFStartRequestIDs[1],
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
				},
			},
		},
	}

	for i, tq := range taskQueues {
		// Poll and verify the fabricated start event and completion event are recorded and triggers workflow progress.
		pollResp, err = env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace().String(),
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: tq,
				Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
			},
			Identity: "test",
		})
		s.NoError(err)
		nexusOpStartedEvent := s.RequireHistoryEvent(pollResp.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
		s.Equal(completionWFID, nexusOpStartedEvent.GetNexusOperationStartedEventAttributes().OperationToken)
		s.Equal(
			completionWorkflowStartTime.Truncate(time.Second),
			nexusOpStartedEvent.GetEventTime().AsTime().Truncate(time.Second),
		)
		s.Len(nexusOpStartedEvent.Links, 1)
		s.ProtoEqual(expectedLinks[i], nexusOpStartedEvent.Links[0].GetWorkflowEvent())
		completedEvent := s.RequireHistoryEvent(pollResp.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
		s.Less(nexusOpStartedEvent.EventId, completedEvent.EventId)
		s.Empty(completedEvent.Links)

		// Complete start request to verify response is ignored.
		_, err = env.FrontendClient().RespondNexusTaskCompleted(ctx, &workflowservice.RespondNexusTaskCompletedRequest{
			Namespace: env.Namespace().String(),
			Identity:  uuid.NewString(),
			TaskToken: nexusTasks[i].TaskToken,
			Response: &nexuspb.Response{
				Variant: &nexuspb.Response_StartOperation{
					StartOperation: &nexuspb.StartOperationResponse{
						Variant: &nexuspb.StartOperationResponse_AsyncSuccess{
							AsyncSuccess: &nexuspb.StartOperationResponse_Async{
								OperationToken: completionWFID,
							},
						},
					},
				},
			},
		})
		s.NoErrorf(err, "Duplicate start response should be ignored.")

		// Complete caller workflow
		_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Identity:  "test",
			TaskToken: pollResp.TaskToken,
			Commands: []*commandpb.Command{
				{
					CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
						CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
							Result: &commonpb.Payloads{
								Payloads: []*commonpb.Payload{
									completedEvent.GetNexusOperationCompletedEventAttributes().Result,
								},
							},
						},
					},
				},
			},
		})
		s.NoError(err)

		var result string
		s.NoError(wfRuns[i].Get(ctx, &result))
		s.Equal("result", result)
	}
}

func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncFailure(chasmEnabled bool) {
	testCases := []struct {
		name            string
		completionError *nexus.OperationError
		expectedEvent   enumspb.EventType
		// Asserted in the workflow: the Go SDK strips the NexusOperationError wrapper when the
		// returned error wraps a CanceledError.
		checkWorkflowError func(err error) error
	}{
		{
			name:            "Failed",
			completionError: nexus.NewOperationFailedErrorf("test operation failed"),
			expectedEvent:   enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED,
			checkWorkflowError: func(err error) error {
				var opErr *temporal.NexusOperationError
				if !errors.As(err, &opErr) {
					return fmt.Errorf("expected NexusOperationError, got %w", err)
				}
				if _, ok := errors.AsType[*temporal.ApplicationError](opErr); !ok {
					return fmt.Errorf("expected ApplicationError, got %w", err)
				}
				if !strings.Contains(opErr.Error(), "test operation failed") {
					return fmt.Errorf("expected error to contain %q, got %w", "test operation failed", err)
				}
				return nil
			},
		},
		{
			// A bare failure body carries no CanceledFailureInfo, but must still be recorded as canceled.
			name: "CanceledBareFailure",
			completionError: &nexus.OperationError{
				State: nexus.OperationStateCanceled,
				Cause: &nexus.FailureError{Failure: nexus.Failure{Message: "operation canceled"}},
			},
			expectedEvent: enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
			checkWorkflowError: func(err error) error {
				var opErr *temporal.NexusOperationError
				if !errors.As(err, &opErr) {
					return fmt.Errorf("expected NexusOperationError, got %w", err)
				}
				if _, ok := errors.AsType[*temporal.CanceledError](opErr); !ok {
					return fmt.Errorf("expected CanceledError, got %w", err)
				}
				return nil
			},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func(s *NexusWorkflowTestSuite) {
			env := s.newTestEnv(chasmEnabled)
			ctx := s.Context()
			taskQueue := testcore.RandomizeStr(s.T().Name())

			var callbackToken, publicCallbackURL string

			h := nexustest.Handler{
				OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
					callbackToken = options.CallbackHeader.Get(commonnexus.CallbackTokenHeader)
					publicCallbackURL = options.CallbackURL
					return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
				},
			}
			endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

			checkWorkflowError := tc.checkWorkflowError
			callerWF := func(ctx workflow.Context) error {
				c := workflow.NewNexusClient(endpointName, "service")
				fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
				return checkWorkflowError(fut.Get(ctx, nil))
			}

			w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
			w.RegisterWorkflow(callerWF)
			s.NoError(w.Start())
			defer w.Stop()

			run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				TaskQueue: taskQueue,
			}, callerWF)
			s.NoError(err)

			// Wait for the handler to be called by checking for the NexusOperationStarted event.
			s.EventuallyWithT(func(t *assert.CollectT) {
				hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
				historyrequire.New(t).RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
			}, time.Second*10, time.Millisecond*200)

			completion := nexusrpc.CompleteOperationOptions{
				Error:  tc.completionError,
				Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
			}
			capture := env.StartNamespaceMetricCapture()
			err = s.sendNexusCompletionRequest(ctx, publicCallbackURL, completion)
			completionRequests := capture.Metric("nexus_completion_requests")
			s.NoError(err)
			s.Len(completionRequests, 1)
			s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "success"})

			s.NoError(run.Get(ctx, nil))

			hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
			s.RequireHistoryEvent(hist, tc.expectedEvent)
		})
	}
}

func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncCompletionErrors(chasmEnabled bool) {
	s.Run("NamespaceNotFound", func(s *NexusWorkflowTestSuite) {
		env := s.newTestEnv(chasmEnabled, testcore.WithDedicatedCluster())
		ctx := s.Context()
		// Generate a token with a non-existent namespace ID
		tokenWithBadNamespace, err := s.generateValidCallbackToken("namespace-doesnt-exist-id", testcore.RandomizeStr("workflow"), uuid.NewString())
		s.NoError(err)

		publicCallbackURL := "http://" + env.HttpAPIAddress() + "/" + commonnexus.RouteCompletionCallback.Path("namespace-doesnt-exist")
		completion := nexusrpc.CompleteOperationOptions{
			Result: testcore.MustToPayload(s.T(), "result"),
			Header: nexus.Header{commonnexus.CallbackTokenHeader: tokenWithBadNamespace},
		}
		capture := env.StartGlobalMetricCapture()
		err = s.sendNexusCompletionRequest(ctx, publicCallbackURL, completion)
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr)
		s.Equal(nexus.HandlerErrorTypeNotFound, handlerErr.Type)
		s.Len(capture.Metric("nexus_completion_request_preprocess_errors"), 1)
	})

	s.Run("NamespaceNotFoundNoIdentifier", func(s *NexusWorkflowTestSuite) {
		env := s.newTestEnv(chasmEnabled, testcore.WithDedicatedCluster())
		ctx := s.Context()
		// Generate a token with a non-existent namespace ID
		tokenWithBadNamespace, err := s.generateValidCallbackToken("namespace-doesnt-exist-id", testcore.RandomizeStr("workflow"), uuid.NewString())
		s.NoError(err)

		publicCallbackURL := "http://" + env.HttpAPIAddress() + commonnexus.PathCompletionCallbackNoIdentifier
		completion := nexusrpc.CompleteOperationOptions{
			Result: testcore.MustToPayload(s.T(), "result"),
			Header: nexus.Header{commonnexus.CallbackTokenHeader: tokenWithBadNamespace},
		}
		capture := env.StartGlobalMetricCapture()
		err = s.sendNexusCompletionRequest(ctx, publicCallbackURL, completion)
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr)
		s.Equal(nexus.HandlerErrorTypeNotFound, handlerErr.Type)
		s.Len(capture.Metric("nexus_completion_request_preprocess_errors"), 1)
	})

	s.Run("OperationTokenTooLong", func(s *NexusWorkflowTestSuite) {
		env := s.newTestEnv(chasmEnabled, testcore.WithDedicatedCluster(), testcore.WithDynamicConfig(dynamicconfig.LogAllReqErrors, true))
		logCapture := env.StartNamespaceLogCapture()
		ctx := s.Context()
		publicCallbackURL := "http://" + env.HttpAPIAddress() + "/" + commonnexus.RouteCompletionCallback.Path(env.Namespace().String())

		// Generate a valid callback token to get past initial validation
		namespaceID := env.NamespaceID().String()
		validToken, err := s.generateValidCallbackToken(namespaceID, testcore.RandomizeStr("workflow"), uuid.NewString())
		s.NoError(err)
		completion := nexusrpc.CompleteOperationOptions{
			Result:         testcore.MustToPayload(s.T(), "result"),
			OperationToken: strings.Repeat("long", 2000),
			Header:         nexus.Header{commonnexus.CallbackTokenHeader: validToken},
		}

		capture := env.StartGlobalMetricCapture()
		namespaceCapture := env.StartNamespaceMetricCapture()
		err = s.sendNexusCompletionRequest(ctx, publicCallbackURL, completion)
		completionRequests := namespaceCapture.Metric("nexus_completion_requests")
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr)
		s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		s.Empty(capture.Metric("nexus_completion_request_preprocess_errors"))
		s.Len(completionRequests, 1)
		s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "error_bad_request"})
		logCapture.RequireContains(s.T(), testlogger.CapturedLogPattern{
			Level:   testlogger.Error,
			Message: "service failures",
			Tags:    map[string]any{"nexus-stage": "caller-inbound"},
		})
	})

	s.Run("OperationTokenTooLongNoIdentifier", func(s *NexusWorkflowTestSuite) {
		env := s.newTestEnv(chasmEnabled, testcore.WithDedicatedCluster(), testcore.WithDynamicConfig(dynamicconfig.LogAllReqErrors, true))
		logCapture := env.StartNamespaceLogCapture()
		ctx := s.Context()
		publicCallbackURL := "http://" + env.HttpAPIAddress() + commonnexus.PathCompletionCallbackNoIdentifier
		// Generate a valid callback token to get past initial validation
		namespaceID := env.NamespaceID().String()
		validToken, err := s.generateValidCallbackToken(namespaceID, testcore.RandomizeStr("workflow"), uuid.NewString())
		s.NoError(err)

		completion := nexusrpc.CompleteOperationOptions{
			Result:         testcore.MustToPayload(s.T(), "result"),
			OperationToken: strings.Repeat("long", 2000),
			Header:         nexus.Header{commonnexus.CallbackTokenHeader: validToken},
		}

		capture := env.StartGlobalMetricCapture()
		namespaceCapture := env.StartNamespaceMetricCapture()
		err = s.sendNexusCompletionRequest(ctx, publicCallbackURL, completion)
		completionRequests := namespaceCapture.Metric("nexus_completion_requests")
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr)
		s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		s.Empty(capture.Metric("nexus_completion_request_preprocess_errors"))
		s.Len(completionRequests, 1)
		s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "error_bad_request"})
		logCapture.RequireContains(s.T(), testlogger.CapturedLogPattern{
			Level:   testlogger.Error,
			Message: "service failures",
			Tags:    map[string]any{"nexus-stage": "caller-inbound"},
		})
	})

	s.Run("InvalidCallbackToken", func(s *NexusWorkflowTestSuite) {
		env := s.newTestEnv(chasmEnabled)
		completion := nexusrpc.CompleteOperationOptions{
			Result: testcore.MustToPayload(s.T(), "result"),
		}
		publicCallbackURL := "http://" + env.HttpAPIAddress() + "/" + commonnexus.RouteCompletionCallback.Path(env.Namespace().String())
		// metrics collection is not initialized before callback validation
		// Send request without callback token, helper does not add token if blank
		err := s.sendNexusCompletionRequest(s.Context(), publicCallbackURL, completion)
		// Verify we get the correct error response
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr)
		s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		s.Contains(handlerErr.Error(), "invalid callback token", "Response should indicate invalid callback token")
	})

	s.Run("CallbackTokenWithoutRequestID", func(s *NexusWorkflowTestSuite) {
		env := s.newTestEnv(chasmEnabled)
		gen := commonnexus.NewCallbackTokenGenerator(tokensigntest.NewSigner(s.T(), nil, nil, nil))
		validToken, err := s.generateValidCallbackToken(env.NamespaceID().String(), testcore.RandomizeStr("workflow"), uuid.NewString())
		s.NoError(err)
		decodedToken, err := commonnexus.DecodeCallbackToken(validToken)
		s.NoError(err)
		completionToken, err := gen.DecodeCompletion(s.T().Context(), decodedToken)
		s.NoError(err)
		completionToken.RequestId = ""
		invalidToken, err := gen.Tokenize(s.T().Context(), completionToken)
		s.NoError(err)

		completion := nexusrpc.CompleteOperationOptions{
			Result: testcore.MustToPayload(s.T(), "result"),
			Header: nexus.Header{commonnexus.CallbackTokenHeader: invalidToken},
		}
		publicCallbackURL := "http://" + env.HttpAPIAddress() + "/" + commonnexus.RouteCompletionCallback.Path(env.Namespace().String())
		err = s.sendNexusCompletionRequest(s.Context(), publicCallbackURL, completion)
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr)
		s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		s.Contains(handlerErr.Error(), "invalid callback token")
	})

	s.Run("InvalidCallbackTokenNoIdentifier", func(s *NexusWorkflowTestSuite) {
		env := s.newTestEnv(chasmEnabled)
		completion := nexusrpc.CompleteOperationOptions{
			Result: testcore.MustToPayload(s.T(), "result"),
		}
		publicCallbackURL := "http://" + env.HttpAPIAddress() + commonnexus.PathCompletionCallbackNoIdentifier
		// metrics collection is not initialized before callback validation
		// Send request without callback token, helper does not add token if blank
		err := s.sendNexusCompletionRequest(s.Context(), publicCallbackURL, completion)
		// Verify we get the correct error response
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr)
		s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		s.Contains(handlerErr.Error(), "invalid callback token", "Response should indicate invalid callback token")
	})

	s.Run("InvalidClientVersion", func(s *NexusWorkflowTestSuite) {
		env := s.newTestEnv(chasmEnabled)
		publicCallbackURL := "http://" + env.HttpAPIAddress() + "/" + commonnexus.RouteCompletionCallback.Path(env.Namespace().String())
		capture := env.StartNamespaceMetricCapture()

		// Generate a valid callback token to get past initial validation
		namespaceID := env.NamespaceID().String()
		validToken, err := s.generateValidCallbackToken(namespaceID, testcore.RandomizeStr("workflow"), uuid.NewString())
		s.NoError(err)

		completion := nexusrpc.CompleteOperationOptions{
			Result: testcore.MustToPayload(s.T(), "result"),
			Header: nexus.Header{
				commonnexus.CallbackTokenHeader: validToken,
				"user-agent":                    "Nexus-go-sdk/v99.0.0",
			},
		}
		client := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
			Serializer: commonnexus.PayloadSerializer,
		})
		err = client.CompleteOperation(s.Context(), publicCallbackURL, completion)
		completionRequests := capture.Metric("nexus_completion_requests")
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr)
		s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		s.Len(completionRequests, 1)
		s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "unsupported_client"})
	})

	s.Run("InvalidClientVersionNoIdentifier", func(s *NexusWorkflowTestSuite) {
		env := s.newTestEnv(chasmEnabled)
		publicCallbackURL := "http://" + env.HttpAPIAddress() + commonnexus.PathCompletionCallbackNoIdentifier
		capture := env.StartNamespaceMetricCapture()

		// Generate a valid callback token to get past initial validation
		namespaceID := env.NamespaceID().String()
		validToken, err := s.generateValidCallbackToken(namespaceID, testcore.RandomizeStr("workflow"), uuid.NewString())
		s.NoError(err)

		completion := nexusrpc.CompleteOperationOptions{
			Result: testcore.MustToPayload(s.T(), "result"),
			Header: nexus.Header{
				commonnexus.CallbackTokenHeader: validToken,
				"user-agent":                    "Nexus-go-sdk/v99.0.0",
			},
		}

		client := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
			Serializer: commonnexus.PayloadSerializer,
		})
		err = client.CompleteOperation(s.Context(), publicCallbackURL, completion)
		completionRequests := capture.Metric("nexus_completion_requests")
		var handlerErr *nexus.HandlerError
		s.ErrorAs(err, &handlerErr)
		s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
		s.Len(completionRequests, 1)
		s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "unsupported_client"})
	})
}

func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncCompletionAuthErrors(chasmEnabled bool) {
	onAuthorize := func(ctx context.Context, c *authorization.Claims, ct *authorization.CallTarget) (authorization.Result, error) {
		if ct.APIName == configs.CompleteNexusOperation {
			return authorization.Result{Decision: authorization.DecisionDeny, Reason: "unauthorized in test"}, nil
		}
		return authorization.Result{Decision: authorization.DecisionAllow}, nil
	}
	env := s.newTestEnv(chasmEnabled, testcore.WithDedicatedCluster())
	env.SetOnAuthorize(onAuthorize)

	// Generate a valid callback token for testing
	namespaceID := env.NamespaceID().String()
	callbackToken, err := s.generateValidCallbackToken(namespaceID, testcore.RandomizeStr("workflow"), uuid.NewString())
	s.NoError(err)

	completion := nexusrpc.CompleteOperationOptions{
		Result: testcore.MustToPayload(s.T(), "result"),
		Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
	}

	publicCallbackURL := "http://" + env.HttpAPIAddress() + "/" + commonnexus.RouteCompletionCallback.Path(env.Namespace().String())
	capture := env.StartNamespaceMetricCapture()
	err = s.sendNexusCompletionRequest(s.Context(), publicCallbackURL, completion)
	completionRequests := capture.Metric("nexus_completion_requests")
	var handlerErr *nexus.HandlerError
	s.ErrorAs(err, &handlerErr)
	s.Equal(nexus.HandlerErrorTypeUnauthorized, handlerErr.Type)
	s.Len(completionRequests, 1)
	s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "unauthorized"})
}

func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncCompletionAuthErrorsNoIdentifier(chasmEnabled bool) {
	onAuthorize := func(ctx context.Context, c *authorization.Claims, ct *authorization.CallTarget) (authorization.Result, error) {
		if ct.APIName == configs.CompleteNexusOperation {
			return authorization.Result{Decision: authorization.DecisionDeny, Reason: "unauthorized in test"}, nil
		}
		return authorization.Result{Decision: authorization.DecisionAllow}, nil
	}
	env := s.newTestEnv(chasmEnabled, testcore.WithDedicatedCluster())
	env.SetOnAuthorize(onAuthorize)

	// Generate a valid callback token for testing
	namespaceID := env.NamespaceID().String()
	callbackToken, err := s.generateValidCallbackToken(namespaceID, testcore.RandomizeStr("workflow"), uuid.NewString())
	s.NoError(err)

	completion := nexusrpc.CompleteOperationOptions{
		Result: testcore.MustToPayload(s.T(), "result"),
		Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
	}
	publicCallbackURL := "http://" + env.HttpAPIAddress() + commonnexus.PathCompletionCallbackNoIdentifier
	capture := env.StartNamespaceMetricCapture()
	err = s.sendNexusCompletionRequest(s.Context(), publicCallbackURL, completion)
	completionRequests := capture.Metric("nexus_completion_requests")
	var handlerErr *nexus.HandlerError
	s.ErrorAs(err, &handlerErr)
	s.Equal(nexus.HandlerErrorTypeUnauthorized, handlerErr.Type)
	s.Len(completionRequests, 1)
	s.Subset(completionRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "outcome": "unauthorized"})
}

func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncCompletionInternalAuth(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled, testcore.WithDedicatedCluster())
	// Set URL template with invalid host
	env.OverrideDynamicConfig(
		nexusoperations.CallbackURLTemplate,
		"http://INTERNAL/namespaces/{{.NamespaceName}}/nexus/callback")

	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())

	_, err := env.OperatorClient().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpointName,
			Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{
						Namespace: env.Namespace().String(),
						TaskQueue: taskQueue,
					},
				},
			},
		},
	})
	s.NoError(err)

	handlerWorkflowID := testcore.RandomizeStr(s.T().Name())
	handlerWFTaskQueue := testcore.RandomizeStr(s.T().Name())

	handlerWF := func(ctx workflow.Context, _ string) (string, error) {
		return "result", nil
	}

	svc := nexus.NewService("test-service")
	nexusOp := temporalnexus.NewWorkflowRunOperation("my-operation", handlerWF, func(ctx context.Context, input string, soo nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		return client.StartWorkflowOptions{
			ID:        handlerWorkflowID,
			TaskQueue: handlerWFTaskQueue,
		}, nil
	})
	svc.MustRegister(nexusOp)

	callerWF := func(ctx workflow.Context) (string, error) {
		c := workflow.NewNexusClient(endpointName, svc.Name)
		fut := c.ExecuteOperation(ctx, nexusOp, "input", workflow.NexusOperationOptions{})
		var result string
		err := fut.Get(ctx, &result)
		return result, err
	}

	callerWorker := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	callerWorker.RegisterWorkflow(callerWF)
	callerWorker.RegisterNexusService(svc)
	s.NoError(callerWorker.Start())
	defer callerWorker.Stop()

	handlerWorker := worker.New(env.SdkClient(), handlerWFTaskQueue, worker.Options{})
	handlerWorker.RegisterWorkflow(handlerWF)
	s.NoError(handlerWorker.Start())
	defer handlerWorker.Stop()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)

	var result string
	s.NoError(run.Get(ctx, &result))
	s.Equal("result", result)

	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()})
	s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
	s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
}

func (s *NexusWorkflowTestSuite) TestNexusOperationCancelBeforeStarted_CancelationEventuallyDelivered(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	canStartCh := make(chan struct{})
	cancelSentCh := make(chan struct{})

	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			select {
			case <-canStartCh:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
		},
		OnCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
			cancelSentCh <- struct{}{}
			return nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	callerWF := func(ctx workflow.Context) error {
		opCtx, cancel := workflow.WithCancel(ctx)
		c := workflow.NewNexusClient(endpointName, "service")
		fut := c.ExecuteOperation(opCtx, "operation", "input", workflow.NexusOperationOptions{
			StartToCloseTimeout: 2 * time.Second,
		})
		// Sleep to force a new workflow task, ensuring the operation is scheduled before cancel.
		_ = workflow.Sleep(ctx, time.Millisecond)
		cancel()
		return fut.Get(ctx, nil)
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	defer w.Stop()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)

	// Wait for the cancel to be requested before unblocking the start.
	s.EventuallyWithT(func(t *assert.CollectT) {
		desc, err := env.SdkClient().DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		require.NoError(t, err)
		require.Len(t, desc.PendingNexusOperations, 1)
		require.NotNil(t, desc.PendingNexusOperations[0].CancellationInfo)
	}, time.Second*10, time.Millisecond*100)

	s.Snd(canStartCh, struct{}{})
	s.Rcv(cancelSentCh)

	// Acknowledging cancellation does not complete the operation; its start-to-close timeout must still fire.
	var timeoutErr *temporal.TimeoutError
	s.ErrorAs(run.Get(ctx, nil), &timeoutErr)
	s.Equal(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, timeoutErr.TimeoutType())

	// Assert that cancel was requested before the operation started.
	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{
		WorkflowId: run.GetID(),
		RunId:      run.GetRunID(),
	})
	s.ContainsHistoryEvents(`
NexusOperationCancelRequested
NexusOperationStarted`, hist)
	s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT)
}

func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncCompletionAfterReset(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	var callbackToken, publicCallbackUrl string

	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			callbackToken = options.CallbackHeader.Get(commonnexus.CallbackTokenHeader)
			publicCallbackUrl = options.CallbackURL
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	callerWF := func(ctx workflow.Context) (string, error) {
		c := workflow.NewNexusClient(endpointName, "service")
		fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
		var result string
		err := fut.Get(ctx, &result)
		return result, err
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	defer w.Stop()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)

	wfExec := &commonpb.WorkflowExecution{
		WorkflowId: run.GetID(),
		RunId:      run.GetRunID(),
	}

	// Wait for the NexusOperationStarted event and find the WFT completed after it for reset.
	var wftCompletedEventID int64
	s.EventuallyWithT(func(t *assert.CollectT) {
		hr := historyrequire.New(t)
		hist := env.RequireHistory(s, wfExec)
		opStartedEvent := hr.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
		if opStartedEvent == nil {
			return
		}
		wftCompletedIdx := slices.IndexFunc(hist, func(e *historypb.HistoryEvent) bool {
			return e.EventType == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED && e.EventId > opStartedEvent.EventId
		})
		require.Positive(t, wftCompletedIdx, "expected WorkflowTaskCompleted after NexusOperationStarted")
		wftCompletedEventID = hist[wftCompletedIdx].EventId
	}, time.Second*10, time.Millisecond*200)

	// Reset the workflow and check that the started event has been reapplied.
	resetResp, err := env.FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace:                 env.Namespace().String(),
		WorkflowExecution:         wfExec,
		Reason:                    "test",
		RequestId:                 uuid.NewString(),
		WorkflowTaskFinishEventId: wftCompletedEventID,
	})
	s.NoError(err)

	resetHist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: resetResp.RunId})
	s.RequireHistoryEvent(resetHist, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)

	completion := nexusrpc.CompleteOperationOptions{
		Result: testcore.MustToPayload(s.T(), "result"),
		Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
	}
	err = s.sendNexusCompletionRequest(ctx, publicCallbackUrl, completion)
	s.NoError(err)

	// Wait for the reset run to complete.
	var result string
	resetRun := env.SdkClient().GetWorkflow(ctx, run.GetID(), resetResp.RunId)
	s.NoError(resetRun.Get(ctx, &result))
	s.Equal("result", result)

	resetHist = env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: resetResp.RunId})
	s.RequireHistoryEvent(resetHist, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
}

// TestNexusOperationAsyncCompletionAfterFrameworkFlip verifies that a stale
// callback token still completes after reset rebuilds the operation in the
// other framework.
func (s *NexusWorkflowTestSuite) TestNexusOperationAsyncCompletionAfterFrameworkFlip(chasmEnabled bool) {
	if chasmEnabled {
		s.T().Skip("framework-flip test controls the flag explicitly; run once via the HSM suite")
	}

	testCases := []struct {
		name string
		// enableChasmAtSchedule selects the framework used when the callback token is minted.
		enableChasmAtSchedule bool
	}{
		{name: "ChasmTokenCompletesHsmOpAfterDowngrade", enableChasmAtSchedule: true},
		{name: "HsmTokenCompletesChasmOpAfterUpgrade", enableChasmAtSchedule: false},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func(s *NexusWorkflowTestSuite) {
			env := s.newTestEnv(true)
			ctx := s.Context()
			taskQueue := testcore.RandomizeStr(s.T().Name())
			env.OverrideDynamicConfig(chasmnexus.EnableChasmWorkflowOperations, tc.enableChasmAtSchedule)

			var callbackToken, publicCallbackURL string
			h := nexustest.Handler{
				OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
					callbackToken = options.CallbackHeader.Get(commonnexus.CallbackTokenHeader)
					publicCallbackURL = options.CallbackURL
					return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
				},
			}
			endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

			callerWF := func(ctx workflow.Context) (string, error) {
				c := workflow.NewNexusClient(endpointName, "service")
				fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
				var result string
				return result, fut.Get(ctx, &result)
			}

			w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
			w.RegisterWorkflow(callerWF)
			s.NoError(w.Start())
			defer w.Stop()

			run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: taskQueue}, callerWF)
			s.NoError(err)
			wfExec := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}

			// Use the WFT after NexusOperationStarted as the reset point.
			var wftCompletedEventID int64
			s.EventuallyWithT(func(t *assert.CollectT) {
				hr := historyrequire.New(t)
				hist := env.RequireHistory(s, wfExec)
				opStartedEvent := hr.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
				if opStartedEvent == nil {
					return
				}
				wftCompletedIdx := slices.IndexFunc(hist, func(e *historypb.HistoryEvent) bool {
					return e.EventType == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED && e.EventId > opStartedEvent.EventId
				})
				require.Positive(t, wftCompletedIdx, "expected WorkflowTaskCompleted after NexusOperationStarted")
				wftCompletedEventID = hist[wftCompletedIdx].EventId
			}, time.Second*10, time.Millisecond*200)

			// Flip the framework before reset so rebuild moves the operation.
			env.OverrideDynamicConfig(chasmnexus.EnableChasmWorkflowOperations, !tc.enableChasmAtSchedule)

			resetResp, err := env.FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
				Namespace:                 env.Namespace().String(),
				WorkflowExecution:         wfExec,
				Reason:                    "test",
				RequestId:                 uuid.NewString(),
				WorkflowTaskFinishEventId: wftCompletedEventID,
			})
			s.NoError(err)

			resetExec := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: resetResp.RunId}
			s.RequireHistoryEvent(env.RequireHistory(s, resetExec), enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)

			// Deliver the stale completion and expect the dispatcher to convert it.
			completion := nexusrpc.CompleteOperationOptions{
				Result: testcore.MustToPayload(s.T(), "result"),
				Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
			}
			s.NoError(s.sendNexusCompletionRequest(ctx, publicCallbackURL, completion))

			var result string
			resetRun := env.SdkClient().GetWorkflow(ctx, run.GetID(), resetResp.RunId)
			s.NoError(resetRun.Get(ctx, &result))
			s.Equal("result", result)
			s.RequireHistoryEvent(env.RequireHistory(s, resetExec), enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
		})
	}
}

func (s *NexusWorkflowTestSuite) TestNexusAsyncOperationWithNilIO(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*20)
	defer cancel()
	callerTaskQueue := testcore.RandomizeStr("caller_" + s.T().Name())
	handlerWorkflowTaskQueue := testcore.RandomizeStr("handler_" + s.T().Name())
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())
	handlerWorkflowID := testcore.RandomizeStr(s.T().Name())

	_, err := env.SdkClient().OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpointName,
			Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{
						Namespace: env.Namespace().String(),
						TaskQueue: callerTaskQueue,
					},
				},
			},
		},
	})
	s.NoError(err)

	svc := nexus.NewService("test")
	handlerWF := func(ctx workflow.Context, input nexus.NoValue) (nexus.NoValue, error) {
		return nil, nil
	}
	op := temporalnexus.NewWorkflowRunOperation("op", handlerWF, func(ctx context.Context, nv nexus.NoValue, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		return client.StartWorkflowOptions{
			ID:        handlerWorkflowID,
			TaskQueue: handlerWorkflowTaskQueue,
		}, nil
	})
	svc.Register(op)

	callerWF := func(ctx workflow.Context, input nexus.NoValue) (nexus.NoValue, error) {
		c := workflow.NewNexusClient(endpointName, svc.Name)
		fut := c.ExecuteOperation(ctx, op, nil, workflow.NexusOperationOptions{})
		var opExec workflow.NexusOperationExecution
		err := fut.GetNexusOperationExecution().Get(ctx, &opExec)
		s.NoError(err)
		s.NotEmpty(opExec.OperationToken)
		return nil, fut.Get(ctx, nil)
	}

	callerWorker := worker.New(env.SdkClient(), callerTaskQueue, worker.Options{})
	callerWorker.RegisterNexusService(svc)
	callerWorker.RegisterWorkflow(callerWF)
	s.NoError(callerWorker.Start())
	defer callerWorker.Stop()

	// Register the handler workflow on a separate worker listening on the handler task queue.
	handlerWorker := worker.New(env.SdkClient(), handlerWorkflowTaskQueue, worker.Options{})
	handlerWorker.RegisterWorkflow(handlerWF)
	s.NoError(handlerWorker.Start())
	defer handlerWorker.Stop()

	capture := env.StartNamespaceMetricCapture()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: callerTaskQueue,
	}, callerWF, nil)
	s.NoError(err)

	s.NoError(run.Get(ctx, nil))
	hist := env.RequireHistory(parallelsuite.WithContext(ctx, s), &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
	completedEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
	protorequire.ProtoEqual(s.T(), testcore.MustToPayload(s.T(), nil), completedEvent.GetNexusOperationCompletedEventAttributes().GetResult())

	requireNexusCompletionSource(s.T(), capture, "workflow.workflow")
}

func (s *NexusWorkflowTestSuite) TestNexusSyncOperationErrorRehydration(chasmEnabled bool) {
	type testcase struct {
		outcome            string
		metricsOutcome     string
		checkPendingError  func(s *NexusWorkflowTestSuite, pendingErr error)
		checkWorkflowError func(s *NexusWorkflowTestSuite, wfErr error)
	}
	cases := []testcase{
		{
			outcome:        "fail-handler-internal",
			metricsOutcome: "handler-error:INTERNAL",
			checkPendingError: func(s *NexusWorkflowTestSuite, pendingErr error) {
				var handlerErr *nexus.HandlerError
				s.ErrorAs(pendingErr, &handlerErr)
				s.Equal(nexus.HandlerErrorTypeInternal, handlerErr.Type)
				s.Equal("intentional internal error", handlerErr.Message)
			},
		},
		{
			outcome:        "fail-handler-app-error",
			metricsOutcome: "handler-error:INTERNAL",
			checkPendingError: func(s *NexusWorkflowTestSuite, pendingErr error) {
				var handlerErr *nexus.HandlerError
				s.ErrorAs(pendingErr, &handlerErr)
				s.Equal(nexus.HandlerErrorTypeInternal, handlerErr.Type)
				var appErr *temporal.ApplicationError
				s.ErrorAs(handlerErr.Cause, &appErr)
				s.Equal("app error", appErr.Message())
				s.Equal("TestError", appErr.Type())
				var details string
				s.NoError(appErr.Details(&details))
				s.Equal("details", details)
			},
		},
		{
			outcome:        "fail-handler-bad-request",
			metricsOutcome: "handler-error:BAD_REQUEST",
			checkWorkflowError: func(s *NexusWorkflowTestSuite, wfErr error) {
				var opErr *temporal.NexusOperationError
				s.ErrorAs(wfErr, &opErr)
				var handlerErr *nexus.HandlerError
				s.ErrorAs(opErr, &handlerErr)
				s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
				s.Equal("bad request", handlerErr.Message)
			},
		},
		{
			outcome:        "fail-operation",
			metricsOutcome: "operation-unsuccessful:failed",
			checkWorkflowError: func(s *NexusWorkflowTestSuite, wfErr error) {
				var opErr *temporal.NexusOperationError
				s.ErrorAs(wfErr, &opErr)
				s.Equal("nexus operation completed unsuccessfully", opErr.Message)
				var appErr *temporal.ApplicationError
				s.ErrorAs(opErr.Cause, &appErr)
				s.Equal("some error", appErr.Message())
			},
		},
		{
			outcome:        "fail-operation-app-error",
			metricsOutcome: "handler-error:INTERNAL",
			checkWorkflowError: func(s *NexusWorkflowTestSuite, wfErr error) {
				var opErr *temporal.NexusOperationError
				s.ErrorAs(wfErr, &opErr)
				var appErr *temporal.ApplicationError
				s.ErrorAs(opErr, &appErr)
				s.Equal("app error", appErr.Message())
				s.Equal("TestError", appErr.Type())
				var details string
				s.NoError(appErr.Details(&details))
				s.Equal("details", details)
			},
		},
	}

	testFn := func(s *NexusWorkflowTestSuite, tc testcase) {
		env := s.newTestEnv(chasmEnabled)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*20)
		defer cancel()
		taskQueue := testcore.RandomizeStr("caller_" + s.T().Name())
		endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())
		converter := temporal.NewDefaultFailureConverter(temporal.DefaultFailureConverterOptions{})

		_, err := env.SdkClient().OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpointName,
				Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_Worker_{
						Worker: &nexuspb.EndpointTarget_Worker{
							Namespace: env.Namespace().String(),
							TaskQueue: taskQueue,
						},
					},
				},
			},
		})
		s.NoError(err)

		w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
		svc := nexus.NewService("test")
		op := nexus.NewSyncOperation("op", func(ctx context.Context, outcome string, soo nexus.StartOperationOptions) (nexus.NoValue, error) {
			switch outcome {
			case "fail-handler-internal":
				return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeInternal, "intentional internal error")
			case "fail-handler-app-error":
				return nil, temporal.NewApplicationError("app error", "TestError", "details")
			case "fail-handler-bad-request":
				return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "bad request")
			case "fail-operation":
				return nil, nexus.NewOperationFailedErrorf("some error")
			case "fail-operation-app-error":
				return nil, temporal.NewNonRetryableApplicationError("app error", "TestError", nil, "details")
			default:
			}
			return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "unexpected outcome: %s", outcome)
		})
		s.NoError(svc.Register(op))

		callerWF := func(ctx workflow.Context, outcome string) (nexus.NoValue, error) {
			c := workflow.NewNexusClient(endpointName, svc.Name)
			fut := c.ExecuteOperation(ctx, op, outcome, workflow.NexusOperationOptions{})
			return nil, fut.Get(ctx, nil)
		}

		w.RegisterNexusService(svc)
		w.RegisterWorkflow(callerWF)
		s.NoError(w.Start())
		defer w.Stop()

		capture := env.StartNamespaceMetricCapture()
		run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			TaskQueue: taskQueue,
		}, callerWF, tc.outcome)
		s.NoError(err)

		if tc.checkPendingError != nil {
			var f *failurepb.Failure
			s.EventuallyWithT(func(t *assert.CollectT) {
				desc, err := env.SdkClient().DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				require.NoError(t, err)
				require.Len(t, desc.PendingNexusOperations, 1)
				if len(desc.PendingNexusOperations) > 0 {
					f = desc.PendingNexusOperations[0].LastAttemptFailure
					require.NotNil(t, f)
				}
			}, 10*time.Second, 100*time.Millisecond)
			tc.checkPendingError(s, converter.FailureToError(f))
			s.NoError(env.SdkClient().TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "test cleanup"))
		} else {
			wfErr := run.Get(ctx, nil)
			tc.checkWorkflowError(s, wfErr)
		}

		if !chasmEnabled {
			// TODO: Assert this for CHASM once sync error rehydration emits nexus_outbound_requests metrics there.
			outboundRequests := capture.Metric("nexus_outbound_requests")
			s.Len(outboundRequests, 1)
			s.Subset(
				outboundRequests[0].Tags,
				map[string]string{
					"namespace":      env.Namespace().String(),
					"method":         "StartOperation",
					"failure_source": "worker",
					"outcome":        tc.metricsOutcome,
				},
			)
		}
	}

	for _, tc := range cases {
		s.Run(tc.outcome, func(s *NexusWorkflowTestSuite) {
			testFn(s, tc)
		})
	}
}

func (s *NexusWorkflowTestSuite) TestNexusAsyncOperationErrorRehydration(chasmEnabled bool) {
	type testcase struct {
		outcome, action    string
		checkWorkflowError func(s *NexusWorkflowTestSuite, wfErr error)
	}
	cases := []testcase{
		{
			outcome: "fail",
			checkWorkflowError: func(s *NexusWorkflowTestSuite, wfErr error) {
				var opErr *temporal.NexusOperationError
				s.ErrorAs(wfErr, &opErr)
				var appErr *temporal.ApplicationError
				s.ErrorAs(opErr, &appErr)
				s.Equal("app error", appErr.Message())
				s.Equal("TestError", appErr.Type())
				var details string
				s.NoError(appErr.Details(&details))
				s.Equal("details", details)
			},
		},
		{
			outcome: "wait",
			action:  "terminate",
			checkWorkflowError: func(s *NexusWorkflowTestSuite, wfErr error) {
				var opErr *temporal.NexusOperationError
				s.ErrorAs(wfErr, &opErr)
				var termErr *temporal.TerminatedError
				s.ErrorAs(opErr, &termErr)
			},
		},
		{
			outcome: "wait",
			action:  "cancel",
			checkWorkflowError: func(s *NexusWorkflowTestSuite, wfErr error) {
				// The Go SDK loses the NexusOperationError (as well as any other error if it wraps a CanceledError),
				// assertions done in workflow.
				var canceledErr *temporal.CanceledError
				s.ErrorAs(wfErr, &canceledErr)
			},
		},
		{
			outcome: "timeout",
			checkWorkflowError: func(s *NexusWorkflowTestSuite, wfErr error) {
				var opErr *temporal.NexusOperationError
				s.ErrorAs(wfErr, &opErr)
				var timeoutErr *temporal.TimeoutError
				s.ErrorAs(opErr, &timeoutErr)
			},
		},
	}

	testFn := func(s *NexusWorkflowTestSuite, tc testcase) {
		env := s.newTestEnv(chasmEnabled)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*20)
		defer cancel()
		testCtx := ctx
		taskQueue := testcore.RandomizeStr("caller_" + s.T().Name())
		endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())
		handlerWorkflowID := testcore.RandomizeStr(s.T().Name())

		_, err := env.SdkClient().OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpointName,
				Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_Worker_{
						Worker: &nexuspb.EndpointTarget_Worker{
							Namespace: env.Namespace().String(),
							TaskQueue: taskQueue,
						},
					},
				},
			},
		})
		s.NoError(err)

		w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
		svc := nexus.NewService("test")

		handlerWF := func(ctx workflow.Context, outcome string) (nexus.NoValue, error) {
			switch outcome {
			case "wait", "timeout":
				// Wait for the workflow to be canceled.
				return nil, workflow.Await(ctx, func() bool { return false })
			case "fail":
				return nil, temporal.NewApplicationError("app error", "TestError", "details")
			default:
			}
			return nil, fmt.Errorf("unexpected outcome: %s", outcome)
		}

		op := temporalnexus.NewWorkflowRunOperation("op", handlerWF, func(ctx context.Context, outcome string, soo nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			var workflowExecutionTimeout time.Duration
			if outcome == "timeout" {
				workflowExecutionTimeout = time.Second
			}
			return client.StartWorkflowOptions{ID: handlerWorkflowID, WorkflowExecutionTimeout: workflowExecutionTimeout}, nil
		})
		s.NoError(svc.Register(op))

		callerWF := func(ctx workflow.Context, outcome, action string) (nexus.NoValue, error) {
			opCtx, cancel := workflow.WithCancel(ctx)
			defer cancel()
			c := workflow.NewNexusClient(endpointName, svc.Name)
			fut := c.ExecuteOperation(opCtx, op, outcome, workflow.NexusOperationOptions{})
			var exec workflow.NexusOperationExecution
			if err := fut.GetNexusOperationExecution().Get(ctx, &exec); err != nil {
				return nil, err
			}
			switch action {
			case "terminate":
				// Lazy man's version of a local activity, don't try this at home.
				workflow.SideEffect(ctx, func(ctx workflow.Context) any {
					err := env.SdkClient().TerminateWorkflow(testCtx, handlerWorkflowID, "", "")
					if err != nil {
						panic(err)
					}
					return nil
				})
			case "cancel":
				cancel()
				err := fut.Get(ctx, nil)
				// The Go SDK unwraps CanceledErrors when an error is returned from the workflow, assert in-workflow.
				var opErr *temporal.NexusOperationError
				if !errors.As(err, &opErr) {
					return nil, fmt.Errorf("expected NexusOperationError, got %w", err)
				}
				if _, ok := errors.AsType[*temporal.CanceledError](opErr); !ok {
					return nil, fmt.Errorf("expected CanceledError, got %w", err)
				}
			default:
			}
			return nil, fut.Get(ctx, nil)
		}

		w.RegisterNexusService(svc)
		w.RegisterWorkflow(callerWF)
		w.RegisterWorkflow(handlerWF)
		s.NoError(w.Start())
		defer w.Stop()

		capture := env.StartNamespaceMetricCapture()
		run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			TaskQueue: taskQueue,
		}, callerWF, tc.outcome, tc.action)
		s.NoError(err)

		wfErr := run.Get(ctx, nil)
		tc.checkWorkflowError(s, wfErr)

		outboundRequests := capture.Metric("nexus_outbound_requests")
		s.GreaterOrEqual(len(outboundRequests), 1)
		s.Subset(outboundRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "method": "StartOperation", "failure_source": "_unknown_", "outcome": "pending"})
	}

	for _, tc := range cases {
		s.Run(tc.outcome+"-"+tc.action, func(s *NexusWorkflowTestSuite) {
			testFn(s, tc)
		})
	}
}

func (s *NexusWorkflowTestSuite) TestNexusCallbackAfterCallerComplete(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*20)
	defer cancel()
	taskQueue := testcore.RandomizeStr("caller_" + s.T().Name())
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())
	handlerWorkflowID := testcore.RandomizeStr(s.T().Name())

	_, err := env.SdkClient().OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpointName,
			Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{
						Namespace: env.Namespace().String(),
						TaskQueue: taskQueue,
					},
				},
			},
		},
	})
	s.NoError(err)

	w := worker.New(
		env.SdkClient(),
		taskQueue,
		worker.Options{},
	)

	svc := nexus.NewService("test")

	handlerWF := func(ctx workflow.Context, _ nexus.NoValue) (nexus.NoValue, error) {
		signalChan := workflow.GetSignalChannel(ctx, "test-signal")
		if ok, _ := signalChan.ReceiveWithTimeout(ctx, 10*time.Second, nil); !ok {
			return nil, errors.New("receive signal timed out")
		}

		return nil, nil
	}

	op := temporalnexus.NewWorkflowRunOperation("op", handlerWF, func(ctx context.Context, _ nexus.NoValue, soo nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		return client.StartWorkflowOptions{ID: handlerWorkflowID}, nil
	})
	s.NoError(svc.Register(op))

	callerWF := func(ctx workflow.Context) error {
		c := workflow.NewNexusClient(endpointName, svc.Name)
		fut := c.ExecuteOperation(ctx, op, nil, workflow.NexusOperationOptions{})
		return fut.GetNexusOperationExecution().Get(ctx, nil)
	}

	w.RegisterNexusService(svc)
	w.RegisterWorkflow(callerWF)
	w.RegisterWorkflow(handlerWF)
	s.NoError(w.Start())
	s.T().Cleanup(w.Stop)

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)
	s.NoError(run.Get(ctx, nil))

	err = env.SdkClient().SignalWorkflow(ctx, handlerWorkflowID, "", "test-signal", nil)
	s.NoError(err)

	s.EventuallyWithT(func(ct *assert.CollectT) {
		resp, err := env.FrontendClient().DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: env.Namespace().String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: handlerWorkflowID,
			},
		})
		require.NoError(ct, err)
		require.Len(ct, resp.Callbacks, 1)
		require.Equal(ct, enumspb.CALLBACK_STATE_FAILED, resp.Callbacks[0].State)
		require.NotNil(ct, resp.Callbacks[0].LastAttemptFailure)
		require.Contains(ct, resp.Callbacks[0].LastAttemptFailure.Message, "(NOT_FOUND)")
	}, 3*time.Second, 200*time.Millisecond)
}

func (s *NexusWorkflowTestSuite) TestNexusOperationSyncNexusFailure(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	taskQueue := testcore.RandomizeStr(s.T().Name())
	handlerRequestIDs := make(chan string, 1)

	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			handlerRequestIDs <- options.RequestID
			return nil, &nexus.HandlerError{
				Type: nexus.HandlerErrorTypeBadRequest,
				Cause: &nexus.FailureError{
					Failure: nexus.Failure{
						Message:  "fail me",
						Metadata: map[string]string{"key": "val"},
						Details:  []byte(`"details"`),
					},
				},
			}
		},
	}
	endpointName := env.createRandomExternalNexusServer(s.Context(), s.T(), h)

	w := worker.New(
		env.SdkClient(),
		taskQueue,
		worker.Options{},
	)

	callerWF := func(ctx workflow.Context) (nexus.NoValue, error) {
		c := workflow.NewNexusClient(endpointName, "dont-care")
		fut := c.ExecuteOperation(ctx, "operation", nil, workflow.NexusOperationOptions{})
		return nil, fut.Get(ctx, nil)
	}

	w.RegisterWorkflow(callerWF)
	s.NoError(w.Start())
	s.T().Cleanup(w.Stop)

	logCapture := env.StartNamespaceLogCapture()
	metricCapture := env.StartNamespaceMetricCapture()
	run, err := env.SdkClient().ExecuteWorkflow(s.Context(), client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)
	wfErr := run.Get(s.Context(), nil)

	var handlerErr *nexus.HandlerError
	s.ErrorAs(wfErr, &handlerErr)
	s.Equal(nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
	// Old SDK path
	var appErr *temporal.ApplicationError
	s.ErrorAs(handlerErr.Cause, &appErr)
	s.Equal("fail me", appErr.Message())
	var failure nexus.Failure
	s.NoError(appErr.Details(&failure))
	s.Equal(map[string]string{"key": "val"}, failure.Metadata)
	var details string
	s.NoError(json.Unmarshal(failure.Details, &details))
	s.Equal("details", details)

	handlerRequestID := s.Rcv(handlerRequestIDs)
	s.NotEmpty(handlerRequestID)

	// The attempt tag is off by one between implementations: HSM's task carries the count of
	// *completed* attempts, CHASM's is 1-based.
	attempt := int32(0)
	if chasmEnabled {
		attempt = 1
	}
	logCapture.RequireContains(s.T(), testlogger.CapturedLogPattern{
		Level:   testlogger.Error,
		Message: "Nexus request failed",
		Tags: map[string]any{
			"operation":                          "StartOperation",
			"wf-namespace":                       env.Namespace().String(),
			"nexus-endpoint-target-namespace-id": "",
			"request-id":                         handlerRequestID,
			"nexus-operation":                    "operation",
			"endpoint":                           endpointName,
			"wf-id":                              run.GetID(),
			"wf-run-id":                          run.GetRunID(),
			"attempt-start":                      testlogger.AnyTagValue,
			"attempt":                            attempt,
			"error":                              "handler error (BAD_REQUEST)",
		},
	})

	outboundRequests := metricCapture.Metric("nexus_outbound_requests")
	s.Len(outboundRequests, 1)
	// Confirming that requests which do not go through our frontend are not tagged with `failure_source`
	s.Subset(outboundRequests[0].Tags, map[string]string{"namespace": env.Namespace().String(), "method": "StartOperation", "failure_source": "_unknown_", "outcome": "handler-error:BAD_REQUEST"})
}

func (s *NexusWorkflowTestSuite) TestNexusAsyncOperationWithMultipleCallers(chasmEnabled bool) {
	// number of concurrent Nexus operation calls
	numCalls := 5
	handlerWf := func(ctx workflow.Context, input string) (string, error) {
		workflow.GetSignalChannel(ctx, "terminate").Receive(ctx, nil)
		return "hello " + input, nil
	}
	handlerWorkflowID := testcore.RandomizeStr(s.T().Name())
	callerTaskQueue := testcore.RandomizeStr("caller_" + s.T().Name())

	type CallerWfOutput struct {
		CntOk  int
		CntErr int
	}
	type CallerWfFn = func(ctx workflow.Context, input string) (CallerWfOutput, error)

	buildNexusEnvFn := func(ctx context.Context, s *NexusWorkflowTestSuite) (*NexusTestEnv, CallerWfFn) {
		env := s.newTestEnv(chasmEnabled)
		endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())

		_, err := env.SdkClient().OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpointName,
				Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_Worker_{
						Worker: &nexuspb.EndpointTarget_Worker{
							Namespace: env.Namespace().String(),
							TaskQueue: callerTaskQueue,
						},
					},
				},
			},
		})
		s.NoError(err)

		w := worker.New(env.SdkClient(), callerTaskQueue, worker.Options{})
		svc := nexus.NewService("test")
		op := temporalnexus.NewWorkflowRunOperation(
			"op",
			handlerWf,
			func(ctx context.Context, input string, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
				var conflictPolicy enumspb.WorkflowIdConflictPolicy
				if input == "conflict-policy-use-existing" {
					conflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
				}
				return client.StartWorkflowOptions{
					ID:                       handlerWorkflowID,
					WorkflowIDConflictPolicy: conflictPolicy,
				}, nil
			},
		)
		svc.MustRegister(op)

		callerWf := func(ctx workflow.Context, input string) (CallerWfOutput, error) {
			output := CallerWfOutput{}
			var retError error

			c := workflow.NewNexusClient(endpointName, svc.Name)

			nexusFutures := []workflow.NexusOperationFuture{}
			for range numCalls {
				fut := c.ExecuteOperation(ctx, op, input, workflow.NexusOperationOptions{})
				nexusFutures = append(nexusFutures, fut)
			}

			nexusOpStartedFutures := []workflow.NexusOperationFuture{}
			for _, fut := range nexusFutures {
				var exec workflow.NexusOperationExecution
				err := fut.GetNexusOperationExecution().Get(ctx, &exec)
				if err == nil {
					output.CntOk++
					nexusOpStartedFutures = append(nexusOpStartedFutures, fut)
					continue
				}
				output.CntErr++
				var handlerErr *nexus.HandlerError
				var appErr *temporal.ApplicationError
				if !errors.As(err, &handlerErr) || !errors.As(handlerErr, &appErr) || appErr.Type() != "WorkflowExecutionAlreadyStarted" {
					retError = err
				}
			}

			if output.CntOk > 0 {
				// signal handler workflow so it will complete
				err = workflow.SignalExternalWorkflow(ctx, handlerWorkflowID, "", "terminate", nil).Get(ctx, nil)
				if err != nil {
					return output, err
				}
			}

			for _, fut := range nexusOpStartedFutures {
				var res string
				err := fut.Get(ctx, &res)
				if err != nil {
					retError = err
				} else if res != "hello "+input {
					retError = fmt.Errorf("unexpected result from handler workflow: %q", res)
				}
			}

			return output, retError
		}

		w.RegisterNexusService(svc)
		w.RegisterWorkflow(handlerWf)
		w.RegisterWorkflowWithOptions(callerWf, workflow.RegisterOptions{Name: "caller-wf"})
		s.NoError(w.Start())

		// s.T().Cleanup(...) runs after the s.T()'s test finishes, not after this function returns
		s.T().Cleanup(func() { w.Stop() })
		return env, callerWf
	}

	testCases := []struct {
		input       string
		checkOutput func(s *NexusWorkflowTestSuite, env *NexusTestEnv, res CallerWfOutput, err error)
	}{
		{
			input: "conflict-policy-fail",
			checkOutput: func(s *NexusWorkflowTestSuite, env *NexusTestEnv, res CallerWfOutput, err error) {
				s.NoError(err)
				s.Equal(1, res.CntOk)
				s.Equal(numCalls-1, res.CntErr)

				// check the handler workflow has the request ID infos map correct
				descResp, err := env.SdkClient().DescribeWorkflowExecution(context.Background(), handlerWorkflowID, "")
				s.NoError(err)
				requestIDInfos := descResp.GetWorkflowExtendedInfo().GetRequestIdInfos()
				s.NotNil(requestIDInfos)
				cntStarted := 0
				cntSignaled := 0
				for _, info := range requestIDInfos {
					s.False(info.Buffered)
					s.GreaterOrEqual(info.EventId, common.FirstEventID)
					switch info.EventType {
					case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
						cntStarted++
					case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
						// The Signal event's request ID is attached to the requestIDInfos map for backlinking,
						// so it should be present here.
						cntSignaled++
					default:
						s.Fail("Unexpected event type in request ID info")
					}
				}
				s.Equal(1, cntStarted)

				// DescribeWorkflowExecution only incorporates signal events if CHASM is enabled since these signal requests
				// are stored under the Workflow's CHASM component.
				if chasmEnabled {
					s.Equal(1, cntSignaled)
				} else {
					s.Equal(0, cntSignaled)
				}
			},
		},
		{
			input: "conflict-policy-use-existing",
			checkOutput: func(s *NexusWorkflowTestSuite, env *NexusTestEnv, res CallerWfOutput, err error) {
				s.NoError(err)
				s.Equal(numCalls, res.CntOk)
				s.Equal(0, res.CntErr)

				// check the handler workflow has the request ID infos map correct
				descResp, err := env.SdkClient().DescribeWorkflowExecution(context.Background(), handlerWorkflowID, "")
				s.NoError(err)
				requestIDInfos := descResp.GetWorkflowExtendedInfo().GetRequestIdInfos()
				s.NotNil(requestIDInfos)
				cntStarted := 0
				cntAttached := 0
				cntSignaled := 0
				for _, info := range requestIDInfos {
					s.False(info.Buffered)
					s.GreaterOrEqual(info.EventId, common.FirstEventID)
					switch info.EventType {
					case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
						cntStarted++
					case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED:
						cntAttached++
					case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
						// The Signal event's request ID is attached to the requestIDInfos map for backlinking,
						// so it should be present here.
						cntSignaled++
					default:
						s.Fail("Unexpected event type in request ID info")
					}
				}
				s.Equal(1, cntStarted)

				// DescribeWorkflowExecution only incorporates signal events if CHASM is enabled since these signal requests
				// are stored under the Workflow's CHASM component.
				if chasmEnabled {
					s.Equal(1, cntSignaled)
				} else {
					s.Equal(0, cntSignaled)
				}
				s.Equal(numCalls-1, cntAttached)
			},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.input, func(s *NexusWorkflowTestSuite) {
			ctx := s.Context()
			env, callerWf := buildNexusEnvFn(ctx, s)
			run, err := env.SdkClient().ExecuteWorkflow(
				ctx,
				client.StartWorkflowOptions{
					TaskQueue: callerTaskQueue,
				},
				callerWf,
				tc.input,
			)
			s.NoError(err)
			var res CallerWfOutput
			err = run.Get(ctx, &res)
			tc.checkOutput(s, env, res, err)
		})
	}
}

func (s *NexusWorkflowTestSuite) TestTimeoutCleanupWithBufferedCancellation(chasmEnabled bool) {
	if chasmEnabled {
		s.T().Skip("legacy HSM cleanup")
	}
	env := s.newTestEnv(false, testcore.WithDynamicConfig(nexusoperations.MaxConcurrentOperations, 1))
	ctx := s.Context()
	tq := testcore.RandomizeStr(s.T().Name())
	endpoint := env.createRandomNexusEndpoint(ctx, s.T()).GetSpec().GetName()
	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: tq, WorkflowTaskTimeout: 20 * time.Second}, "workflow")
	s.NoError(err)
	exec := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	poll := func() *workflowservice.PollWorkflowTaskQueueResponse {
		r, e := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: tq}, Identity: "test"})
		s.NoError(e)
		return r
	}
	schedule := func(timeout time.Duration) *commandpb.Command {
		return &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{Endpoint: endpoint, Service: "service", Operation: "operation", ScheduleToStartTimeout: durationpb.New(timeout)}}}
	}
	first := poll()
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: first.TaskToken, Identity: "test", Commands: []*commandpb.Command{schedule(3 * time.Second)}})
	s.NoError(err)
	s.NoError(env.SdkClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "hold", nil))
	held := poll()
	var id int64
	for _, event := range held.History.Events {
		if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED {
			id = event.GetEventId()
		}
	}
	s.Positive(id)
	s.Await(func(s *NexusWorkflowTestSuite) {
		desc, e := env.AdminClient().DescribeMutableState(s.Context(), &adminservice.DescribeMutableStateRequest{Namespace: env.Namespace().String(), Execution: exec, Archetype: chasm.WorkflowArchetype})
		s.NoError(e)
		found := false
		for _, event := range desc.GetDatabaseMutableState().GetBufferedEvents() {
			if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT {
				found = true
			}
		}
		s.True(found)
	})
	cancel := &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION, Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{ScheduledEventId: id}}}
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: held.TaskToken, Identity: "test", Commands: []*commandpb.Command{schedule(time.Minute), cancel}})
	s.NoError(err)
	events := env.RequireHistory(s, exec)
	s.ContainsHistoryEvents(`
NexusOperationScheduled
NexusOperationCancelRequested
NexusOperationTimedOut
`, events)
	s.RequireNoHistoryEvent(events, enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED)
}

func (s *NexusWorkflowTestSuite) TestTimeoutCleanupWithLateCallbackAndCancellation(chasmEnabled bool) {
	if chasmEnabled {
		s.T().Skip("legacy HSM cleanup")
	}
	env := s.newTestEnv(false, testcore.WithDynamicConfig(nexusoperations.MaxConcurrentOperations, 1))
	ctx := s.Context()
	tq := testcore.RandomizeStr(s.T().Name())
	type callback struct{ url, token string }
	callbacks := make(chan callback, 2)
	responseHeld := make(chan int, 1)
	releaseCancel := make(chan struct{})
	responseReleased := make(chan struct{}, 1)
	defer func() {
		select {
		case <-releaseCancel:
		default:
			close(releaseCancel)
		}
	}()
	handler := nexustest.Handler{
		OnStartOperation: func(_ context.Context, _, _ string, _ *nexus.LazyValue, opts nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			callbacks <- callback{opts.CallbackURL, opts.CallbackHeader.Get(commonnexus.CallbackTokenHeader)}
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "token"}, nil
		},
		OnCancelOperation: func(_ context.Context, _, _, _ string, _ nexus.CancelOperationOptions) error {
			return nil
		},
	}
	env.InjectHTTPResponseFault(func(_ context.Context, req *http.Request, resp *http.Response, callErr error) *httpfaults.Outcome {
		if !strings.HasSuffix(req.URL.Path, "/cancel") || resp == nil || callErr != nil {
			return nil
		}
		responseHeld <- resp.StatusCode
		<-releaseCancel
		responseReleased <- struct{}{}
		return &httpfaults.Outcome{Response: resp}
	})
	endpoint := env.createRandomExternalNexusServer(ctx, s.T(), handler)
	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: tq}, "workflow")
	s.NoError(err)
	exec := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	poll := func() *workflowservice.PollWorkflowTaskQueueResponse {
		r, e := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: tq}, Identity: "test"})
		s.NoError(e)
		return r
	}
	schedule := func(timeout time.Duration) *commandpb.Command {
		return &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{Endpoint: endpoint, Service: "service", Operation: "operation", StartToCloseTimeout: durationpb.New(timeout)}}}
	}
	first := poll()
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: first.TaskToken, Identity: "test", Commands: []*commandpb.Command{schedule(4 * time.Second)}})
	s.NoError(err)
	cb := s.Rcv(callbacks)
	started := poll()
	var id int64
	for _, event := range started.History.Events {
		if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED {
			id = event.GetEventId()
		}
	}
	s.Positive(id)
	cancel := &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION, Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{ScheduledEventId: id}}}
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: started.TaskToken, Identity: "test", Commands: []*commandpb.Command{cancel}})
	s.NoError(err)
	s.Equal(http.StatusAccepted, s.Rcv(responseHeld))
	timedout := poll()
	s.RequireHistoryEvent(timedout.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT)
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: timedout.TaskToken, Identity: "test", Commands: []*commandpb.Command{schedule(time.Minute)}})
	s.NoError(err)
	capture := env.StartNamespaceMetricCapture()
	close(releaseCancel)
	s.Rcv(responseReleased)
	s.Await(func(s *NexusWorkflowTestSuite) {
		found := false
		for _, recording := range capture.Metric(metrics.TaskSkipped.Name()) {
			if recording.Tags[metrics.TaskTypeTagName] == "OutboundActive."+nexusoperations.TaskTypeCancelation {
				found = true
			}
		}
		s.True(found, "the cancellation task must be discarded after its operation is deleted")
	})
	err = s.sendNexusCompletionRequest(ctx, cb.url, nexusrpc.CompleteOperationOptions{Result: testcore.MustToPayload(s.T(), "late"), Header: nexus.Header{commonnexus.CallbackTokenHeader: cb.token}})
	var handlerErr *nexus.HandlerError
	s.ErrorAs(err, &handlerErr)
	s.Equal(nexus.HandlerErrorTypeNotFound, handlerErr.Type)
	events := env.RequireHistory(s, exec)
	s.RequireHistoryEvent(events, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED)
	s.RequireHistoryEvent(events, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT)
	s.RequireNoHistoryEvent(events, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED)
	s.RequireNoHistoryEvent(events, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED)
	s.RequireNoHistoryEvent(events, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
	s.RequireNoHistoryEvent(events, enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED)
}

// TestTimeoutCleanupResetReappliesTimeout verifies recovery when reset reapplies the timeout.
func (s *NexusWorkflowTestSuite) TestTimeoutCleanupResetReappliesTimeout(chasmEnabled bool) {
	if chasmEnabled {
		s.T().Skip("legacy HSM cleanup")
	}
	env := s.newTestEnv(false, testcore.WithDynamicConfig(nexusoperations.MaxConcurrentOperations, 1))
	restoreTimeoutCleanup := env.GetTestCluster().InjectHook(s.T(), testhooks.NewHook(testhooks.NexusRetainTimedOutOperation, true), env.Namespace())
	ctx := s.Context()
	tq := testcore.RandomizeStr(s.T().Name())
	endpoint := env.createRandomNexusEndpoint(ctx, s.T()).GetSpec().GetName()
	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: tq}, "workflow")
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	poll := func() *workflowservice.PollWorkflowTaskQueueResponse {
		r, e := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: tq}, Identity: "test"})
		s.NoError(e)
		return r
	}
	command := func(timeout time.Duration) *commandpb.Command {
		return &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{Endpoint: endpoint, Service: "service", Operation: "operation", ScheduleToStartTimeout: durationpb.New(timeout)}}}
	}
	first := poll()
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: first.TaskToken, Commands: []*commandpb.Command{command(4 * time.Second)}})
	s.NoError(err)
	s.NoError(env.SdkClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "reset-point", nil))
	resetTask := poll()
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: resetTask.TaskToken})
	s.NoError(err)
	history := env.RequireHistory(s, execution)
	var resetID int64
	for _, event := range history {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			resetID = event.GetEventId()
		}
	}
	s.Positive(resetID)
	timeoutTask := poll()
	timedout := s.RequireHistoryEvent(timeoutTask.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT)
	oldID := timedout.GetNexusOperationTimedOutEventAttributes().GetScheduledEventId()
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: timeoutTask.TaskToken, Commands: []*commandpb.Command{command(time.Minute)}})
	s.ErrorContains(err, "PendingNexusOperationsLimitExceeded")
	desc, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: env.Namespace().String(), Execution: execution, Archetype: chasm.WorkflowArchetype})
	s.NoError(err)
	s.Contains(desc.GetDatabaseMutableState().GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById(), strconv.FormatInt(oldID, 10))
	restoreTimeoutCleanup()
	reset, err := env.FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{Namespace: env.Namespace().String(), WorkflowExecution: execution, Reason: "timeout cleanup reset regression", RequestId: uuid.NewString(), WorkflowTaskFinishEventId: resetID})
	s.NoError(err)
	resetExecution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: reset.GetRunId()}
	resetHistory := env.RequireHistory(s, resetExecution)
	reapplied := s.RequireHistoryEvent(resetHistory, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT)
	s.Equal(oldID, reapplied.GetNexusOperationTimedOutEventAttributes().GetScheduledEventId())
	desc, err = env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: env.Namespace().String(), Execution: resetExecution, Archetype: chasm.WorkflowArchetype})
	s.NoError(err)
	s.Empty(desc.GetDatabaseMutableState().GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById())
	retry := poll()
	s.Equal(reset.GetRunId(), retry.GetWorkflowExecution().GetRunId())
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: retry.TaskToken, Commands: []*commandpb.Command{command(time.Minute)}})
	s.NoError(err)
}

func (s *NexusWorkflowTestSuite) TestTimeoutRemovesOperationBeforeNextSchedule(chasmEnabled bool) {
	if chasmEnabled {
		s.T().Skip("legacy HSM timeout cleanup")
	}
	env := s.newTestEnv(false, testcore.WithDynamicConfig(nexusoperations.MaxConcurrentOperations, 1))
	ctx := s.Context()
	tq := testcore.RandomizeStr(s.T().Name())
	endpoint := env.createRandomNexusEndpoint(ctx, s.T()).GetSpec().GetName()
	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: tq}, "workflow")
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	poll := func() *workflowservice.PollWorkflowTaskQueueResponse {
		r, e := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: tq}, Identity: "test"})
		s.NoError(e)
		return r
	}
	schedule := func() *commandpb.Command {
		return &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{Endpoint: endpoint, Service: "service", Operation: "operation", ScheduleToStartTimeout: durationpb.New(time.Second)}}}
	}
	task := poll()
	for i := range 3 {
		_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: task.TaskToken, Commands: []*commandpb.Command{schedule()}})
		s.NoError(err)
		task = poll()
		timeouts := 0
		for _, event := range task.History.Events {
			if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT {
				timeouts++
			}
		}
		s.Equal(i+1, timeouts)
		desc, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: env.Namespace().String(), Execution: execution, Archetype: chasm.WorkflowArchetype})
		s.NoError(err)
		s.Empty(desc.GetDatabaseMutableState().GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById())
	}
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: task.TaskToken, Commands: []*commandpb.Command{schedule()}})
	s.NoError(err)
	history := env.RequireHistory(s, execution)
	count := 0
	for _, event := range history {
		if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED {
			count++
		}
	}
	s.Equal(4, count)
	s.RequireNoHistoryEvent(history, enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED)
}

func (s *NexusWorkflowTestSuite) TestResetRemovesRetainedTimedOutOperations(chasmEnabled bool) {
	if chasmEnabled {
		s.T().Skip("This test exercises legacy HSM timeout state")
	}
	env := s.newTestEnv(false)
	restoreTimeoutCleanup := env.GetTestCluster().InjectHook(s.T(), testhooks.NewHook(testhooks.NexusRetainTimedOutOperation, true), env.Namespace())
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())
	_, err := env.OperatorClient().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{Name: endpointName, Target: &nexuspb.EndpointTarget{
			Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{
				Namespace: env.Namespace().String(), TaskQueue: "unreachable-for-test",
			}},
		}},
	})
	s.NoError(err)
	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: taskQueue}, "workflow")
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	poll := func() *workflowservice.PollWorkflowTaskQueueResponse {
		response, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue}, Identity: "test",
		})
		s.NoError(err)
		return response
	}
	command := func() *commandpb.Command {
		return &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint: endpointName, Service: "service", Operation: "operation",
					ScheduleToStartTimeout: durationpb.New(2 * time.Second),
				},
			},
		}
	}
	firstTask := poll()
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: firstTask.TaskToken, Identity: "test", Commands: []*commandpb.Command{command(), command(), command()},
	})
	s.NoError(err)
	s.Await(func(s *NexusWorkflowTestSuite) {
		events := env.RequireHistory(s, execution)
		count := 0
		for _, event := range events {
			if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT {
				count++
			}
		}
		s.Equal(3, count)
	}, await.Timeout(15*time.Second))
	desc, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: env.Namespace().String(), Execution: execution, Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	s.Len(desc.DatabaseMutableState.GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById(), 3)
	// Model an existing execution whose timed-out HSM entries exceed the current limit.
	env.OverrideDynamicConfig(nexusoperations.MaxConcurrentOperations, 2)
	// Complete a task after the timeouts to obtain a reset point after the retained nodes.
	timeoutTask := poll()
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: timeoutTask.TaskToken, Identity: "test",
	})
	s.NoError(err)
	events := env.RequireHistory(s, execution)
	var resetID int64
	for _, event := range events {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			resetID = event.GetEventId()
		}
	}
	s.Positive(resetID)
	s.NoError(env.SdkClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "try-schedule", nil))
	nextTask := poll()
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: nextTask.TaskToken, Identity: "test", Commands: []*commandpb.Command{command()},
	})
	s.ErrorContains(err, "PendingNexusOperationsLimitExceeded")
	restoreTimeoutCleanup()
	reset, err := env.FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowExecution: execution, Reason: "recover retained timed out operations",
		RequestId: uuid.NewString(), WorkflowTaskFinishEventId: resetID,
	})
	s.NoError(err)
	resetExecution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: reset.GetRunId()}
	resetHistory := env.RequireHistory(s, resetExecution)
	timeoutCount := 0
	for _, event := range resetHistory {
		if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT {
			timeoutCount++
		}
	}
	s.Equal(3, timeoutCount)
	desc, err = env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: env.Namespace().String(), Execution: resetExecution, Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	s.Empty(desc.GetDatabaseMutableState().GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById())
	retry := poll()
	s.Equal(reset.GetRunId(), retry.GetWorkflowExecution().GetRunId())
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: retry.TaskToken, Identity: "test", Commands: []*commandpb.Command{command()},
	})
	s.NoError(err)
	desc, err = env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: env.Namespace().String(), Execution: resetExecution, Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	s.Len(desc.GetDatabaseMutableState().GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById(), 1)
}

func (s *NexusWorkflowTestSuite) TestNexusOperationScheduleToCloseTimeout(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())

	_, err := env.OperatorClient().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpointName,
			Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{
						Namespace: env.Namespace().String(),
						TaskQueue: taskQueue,
					},
				},
			},
		},
	})
	s.NoError(err)

	// Handler workflow runs on a task queue with no worker, so it stays pending.
	handlerWF := func(ctx workflow.Context, input string) (string, error) {
		return "", workflow.Sleep(ctx, time.Hour)
	}

	svc := nexus.NewService("service")
	op := temporalnexus.NewWorkflowRunOperation("operation", handlerWF, func(ctx context.Context, input string, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
		return client.StartWorkflowOptions{
			TaskQueue: "unreachable-for-test",
		}, nil
	})
	s.NoError(svc.Register(op))

	callerWF := func(ctx workflow.Context) error {
		c := workflow.NewNexusClient(endpointName, svc.Name)
		fut := c.ExecuteOperation(ctx, op, "input", workflow.NexusOperationOptions{
			ScheduleToCloseTimeout: 10 * time.Second,
		})
		return fut.Get(ctx, nil)
	}

	w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWF)
	w.RegisterWorkflow(handlerWF)
	w.RegisterNexusService(svc)
	s.NoError(w.Start())
	defer w.Stop()

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, callerWF)
	s.NoError(err)

	// Verify the pending operation has the expected timeout.
	s.EventuallyWithT(func(t *assert.CollectT) {
		descResp, err := env.SdkClient().DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		require.NoError(t, err)
		require.Len(t, descResp.PendingNexusOperations, 1)
		require.Equal(t, 10*time.Second, descResp.PendingNexusOperations[0].ScheduleToCloseTimeout.AsDuration())
	}, time.Second*10, time.Millisecond*200)

	// Wait for the workflow to fail due to the timeout.
	err = run.Get(ctx, nil)
	s.Error(err)

	// Verify the timeout event in history.
	hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID()})
	timedOutEvent := s.RequireHistoryEvent(hist, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT)
	s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
		timedOutEvent.GetNexusOperationTimedOutEventAttributes().GetFailure().GetCause().GetTimeoutFailureInfo().GetTimeoutType())
}

func (s *NexusWorkflowTestSuite) TestNexusOperationScheduleToStartTimeout(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())

	_, err := env.OperatorClient().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpointName,
			Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{
						Namespace: env.Namespace().String(),
						TaskQueue: "unreachable-for-test",
					},
				},
			},
		},
	})
	s.NoError(err)

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, "workflow")
	s.NoError(err)

	// Schedule the operation with a short schedule-to-close timeout
	pollResp, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.GetTaskToken(),
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:               endpointName,
						Service:                "service",
						Operation:              "operation",
						Input:                  testcore.MustToPayload(s.T(), "input"),
						ScheduleToStartTimeout: durationpb.New(2 * time.Second),
					},
				},
			},
		},
	})
	s.NoError(err)

	descResp, err := env.SdkClient().DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
	s.NoError(err)
	s.Len(descResp.PendingNexusOperations, 1)
	s.Equal(2*time.Second, descResp.PendingNexusOperations[0].ScheduleToStartTimeout.AsDuration())

	// Now wait for the timeout event
	pollResp, err = env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)

	// Verify we got a timeout event with the correct timeout type
	timedOutEvent := s.RequireHistoryEvent(pollResp.GetHistory().GetEvents(), enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT)
	s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START,
		timedOutEvent.GetNexusOperationTimedOutEventAttributes().GetFailure().GetCause().GetTimeoutFailureInfo().GetTimeoutType())

	// Complete the workflow
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.GetTaskToken(),
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
				},
			},
		},
	})
	s.NoError(err)
	s.NoError(run.Get(ctx, nil))
}

func (s *NexusWorkflowTestSuite) TestNexusOperationStartToCloseTimeout(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	// Handler that starts quickly (returns async) but never completes
	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			// Return async start immediately
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test-op-token"}, nil
		},
	}
	endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, "workflow")
	s.NoError(err)

	// Schedule the operation with a short start-to-close timeout
	pollResp, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.GetTaskToken(),
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:            endpointName,
						Service:             "service",
						Operation:           "operation",
						Input:               testcore.MustToPayload(s.T(), "input"),
						StartToCloseTimeout: durationpb.New(2 * time.Second),
					},
				},
			},
		},
	})
	s.NoError(err)

	descResp, err := env.SdkClient().DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
	s.NoError(err)
	s.Len(descResp.PendingNexusOperations, 1)
	s.Equal(2*time.Second, descResp.PendingNexusOperations[0].StartToCloseTimeout.AsDuration())

	// Wait for the started event first
	pollResp, err = env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)

	// Verify we got a started event
	s.RequireHistoryEvent(pollResp.GetHistory().GetEvents(), enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)

	// Respond to acknowledge the started event
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.GetTaskToken(),
	})
	s.NoError(err)

	// Now wait for the timeout event
	pollResp, err = env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)

	// Verify we got a timeout event with the correct timeout type
	timedOutEvent := s.RequireHistoryEvent(pollResp.GetHistory().GetEvents(), enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT)
	s.Equal(enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
		timedOutEvent.GetNexusOperationTimedOutEventAttributes().GetFailure().GetCause().GetTimeoutFailureInfo().GetTimeoutType())
	s.Contains(timedOutEvent.GetNexusOperationTimedOutEventAttributes().GetFailure().GetCause().GetMessage(), "operation timed out")

	// Complete the workflow
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.GetTaskToken(),
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
				},
			},
		},
	})
	s.NoError(err)
	s.NoError(run.Get(ctx, nil))
}

// unsignedCallbackToken encodes a completion as an unsigned (version 1) callback token without
// validating it.
func (s *NexusWorkflowTestSuite) unsignedCallbackToken(completion *tokenspb.NexusOperationCompletion) string {
	b, err := proto.Marshal(completion)
	s.NoError(err)
	token, err := json.Marshal(commonnexus.CallbackToken{
		Version: commonnexus.TokenVersion,
		Data:    base64.URLEncoding.EncodeToString(b),
	})
	s.NoError(err)
	return string(token)
}

// generateValidCallbackToken creates a valid callback token for testing with the given namespace, workflow, and run IDs
func (s *NexusWorkflowTestSuite) generateValidCallbackToken(namespaceID, workflowID, runID string) (string, error) {
	gen := commonnexus.NewCallbackTokenGenerator(tokensigntest.NewSigner(s.T(), nil, nil, nil))
	return gen.Tokenize(s.T().Context(), &tokenspb.NexusOperationCompletion{
		NamespaceId: namespaceID,
		WorkflowId:  workflowID,
		RunId:       runID,
		Ref: &persistencespb.StateMachineRef{
			Path: []*persistencespb.StateMachineKey{
				{
					Type: "nexusoperations.Operation",
					Id:   uuid.NewString(),
				},
			},
			MutableStateVersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: 1,
				TransitionCount:          1,
			},
			MachineInitialVersionedTransition: &persistencespb.VersionedTransition{
				NamespaceFailoverVersion: 1,
				TransitionCount:          0,
			},
		},
		RequestId: uuid.NewString(),
	})
}

func (s *NexusWorkflowTestSuite) sendNexusCompletionRequest(
	ctx context.Context,
	url string,
	completion nexusrpc.CompleteOperationOptions,
) error {
	c := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
		Serializer: commonnexus.PayloadSerializer,
	})
	return c.CompleteOperation(ctx, url, completion)
}

// NOTE: This test cannot use the SDK workflow package because there is a restriction that prevents setting the
// __temporal_system endpoint.
func (s *NexusWorkflowTestSuite) TestNexusOperationSystemEndpoint(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr(s.T().Name())

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, "workflow")
	s.NoError(err)

	pollResp, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  commonnexus.SystemEndpoint,
						Service:   "TestService",
						Operation: "TestOperation",
						Input:     testcore.MustToPayload(s.T(), "Temporal"),
					},
				},
			},
		},
	})
	s.NoError(err)

	// Poll for the completion
	pollResp, err = env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)

	// Find the NexusOperationCompleted event
	completedEvent := s.RequireHistoryEvent(pollResp.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
	result := completedEvent.GetNexusOperationCompletedEventAttributes().Result
	s.NotNil(result)
	s.Equal([]byte("true"), result.GetMetadata()[commonnexus.SystemPayloadMetadataKey])
	// TestOperation returns a proto message, so the result must be proto encoded, not JSON.
	s.Equal([]byte(dataBlobMessageType), result.GetMetadata()["messageType"])
	s.Equal([]byte(protobufEncoding), result.GetMetadata()["encoding"])

	// Complete the workflow
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
						Result: &commonpb.Payloads{
							Payloads: []*commonpb.Payload{result},
						},
					},
				},
			},
		},
	})
	s.NoError(err)
	var response commonpb.DataBlob
	s.NoError(run.Get(ctx, &response))
	data := response.Data
	s.Equal("Hello, Temporal", string(data))
}

// NOTE: This test cannot use the SDK workflow package because there is a restriction that prevents setting the
// __temporal_system endpoint.
func (s *NexusWorkflowTestSuite) TestNexusOperationSystemEndpoint_PayloadMetadataFlag(chasmEnabled bool) {
	env := s.newTestEnv(chasmEnabled)
	taskQueue := testcore.RandomizeStr(s.T().Name())

	run, err := env.SdkClient().ExecuteWorkflow(s.Context(), client.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, "workflow")
	s.NoError(err)

	pollResp, err := env.FrontendClient().PollWorkflowTaskQueue(s.Context(), &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(s.Context(), &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  commonnexus.SystemEndpoint,
						Service:   "TestService",
						Operation: "TestOperationWithPayload",
						Input:     testcore.MustToPayload(s.T(), "Temporal"),
					},
				},
			},
		},
	})
	s.NoError(err)

	// Poll for the completion
	pollResp, err = env.FrontendClient().PollWorkflowTaskQueue(s.Context(), &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: taskQueue,
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)

	// Find the NexusOperationCompleted event
	completedEvent := s.RequireHistoryEvent(pollResp.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
	result := completedEvent.GetNexusOperationCompletedEventAttributes().Result
	s.NotNil(result)
	// TestOperationWithPayload's response embeds a nested Payload, so the system payload metadata flag must be set.
	s.Equal([]byte("true"), result.GetMetadata()[commonnexus.SystemPayloadMetadataKey])
	s.Equal([]byte(payloadsMessageType), result.GetMetadata()["messageType"])
	s.Equal([]byte(protobufEncoding), result.GetMetadata()["encoding"])

	// Complete the workflow
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(s.Context(), &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
						Result: &commonpb.Payloads{
							Payloads: []*commonpb.Payload{result},
						},
					},
				},
			},
		},
	})
	s.NoError(err)
	s.NoError(run.Get(s.Context(), nil))
}

func (s *NexusWorkflowTestSuite) mutateCompletionComponentRef(
	token *tokenspb.NexusOperationCompletion,
	mutate func(*persistencespb.ChasmComponentRef),
) {
	s.T().Helper()

	ref := &persistencespb.ChasmComponentRef{}
	s.NoError(ref.Unmarshal(token.GetComponentRef()))

	mutate(ref)

	var err error
	token.ComponentRef, err = ref.Marshal()
	s.NoError(err)
}

// TestNexusOperationSurvivesResetCrossTree verifies that reset rebuilds a pending
// Nexus operation with the same creation predicate as live scheduling. This suite
// pins rollout to 100%, so flipping the boolean moves creation between HSM and CHASM.
func (s *NexusWorkflowTestSuite) TestNexusOperationSurvivesResetCrossTree(chasmEnabled bool) {
	// This test drives the creation-policy flag itself, so run it once (not per-suite-mode).
	if chasmEnabled {
		s.T().Skip("reset-reapply test controls the flag explicitly; run once via the HSM suite")
	}

	testCases := []struct {
		name string
		// enableChasmWorkflowOperations value at schedule time (true -> CHASM, false -> HSM).
		enableChasmAtSchedule bool
		// flip the flag before reset to exercise the realign-by-config behavior.
		flipFlagBeforeReset bool
	}{
		{name: "ChasmOpStaysChasm", enableChasmAtSchedule: true, flipFlagBeforeReset: false},
		{name: "HsmOpStaysHsm", enableChasmAtSchedule: false, flipFlagBeforeReset: false},
		{name: "ChasmOpRealignsToHsmAfterDowngrade", enableChasmAtSchedule: true, flipFlagBeforeReset: true},
		{name: "HsmOpRealignsToChasmAfterUpgrade", enableChasmAtSchedule: false, flipFlagBeforeReset: true},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func(s *NexusWorkflowTestSuite) {
			env := s.newTestEnv(true)
			ctx := s.Context()
			taskQueue := testcore.RandomizeStr(s.T().Name())
			env.OverrideDynamicConfig(chasmnexus.EnableChasmWorkflowOperations, tc.enableChasmAtSchedule)

			h := nexustest.Handler{
				OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
					return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
				},
				OnCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
					return nil
				},
			}
			endpointName := env.createRandomExternalNexusServer(ctx, s.T(), h)

			const awaitStartedUpdate = "await-started"
			callerWF := func(ctx workflow.Context) error {
				started := false
				if err := workflow.SetUpdateHandler(ctx, awaitStartedUpdate, func(ctx workflow.Context) error {
					return workflow.Await(ctx, func() bool { return started })
				}); err != nil {
					return err
				}
				c := workflow.NewNexusClient(endpointName, "service")
				fut := c.ExecuteOperation(ctx, "operation", "input", workflow.NexusOperationOptions{})
				var exec workflow.NexusOperationExecution
				if err := fut.GetNexusOperationExecution().Get(ctx, &exec); err != nil {
					return err
				}
				started = true
				workflow.GetSignalChannel(ctx, "done").Receive(ctx, nil)
				return nil
			}

			w := worker.New(env.SdkClient(), taskQueue, worker.Options{})
			w.RegisterWorkflow(callerWF)
			s.NoError(w.Start())
			defer w.Stop()

			// Block until the Nexus operation has started. Update-with-Start guarantees the update is accepted in
			// the first workflow task; a separate UpdateWorkflow call can land in a later task, which changes the
			// shape of the reset run's history asserted below.
			startOp := env.SdkClient().NewWithStartWorkflowOperation(client.StartWorkflowOptions{
				ID:                       testcore.RandomizeStr(s.T().Name()),
				TaskQueue:                taskQueue,
				WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
			}, callerWF)
			startedHandle, err := env.SdkClient().UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{
				StartWorkflowOperation: startOp,
				UpdateOptions: client.UpdateWorkflowOptions{
					UpdateName:   awaitStartedUpdate,
					WaitForStage: client.WorkflowUpdateStageCompleted,
				},
			})
			s.NoError(err)
			s.NoError(startedHandle.Get(ctx, nil))
			run, err := startOp.Get(ctx)
			s.NoError(err)

			// The operation is created in the tree implied by the schedule-time flag, in the original run.
			s.assertNexusOperationTree(ctx, env, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}, !tc.enableChasmAtSchedule)

			expectHSMAfterReset := !tc.enableChasmAtSchedule
			if tc.flipFlagBeforeReset {
				env.OverrideDynamicConfig(chasmnexus.EnableChasmWorkflowOperations, !tc.enableChasmAtSchedule)
				expectHSMAfterReset = tc.enableChasmAtSchedule
			}

			// Reset to the last completed workflow task; this rebuilds mutable state (including the Nexus op).
			hist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()})
			var lastWFT *historypb.HistoryEvent
			for _, e := range hist {
				if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
					lastWFT = e
				}
			}
			s.NotNil(lastWFT)
			resetResp, err := env.FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
				Namespace:                 env.Namespace().String(),
				WorkflowExecution:         &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
				Reason:                    "reset-reapply nexus operation test",
				WorkflowTaskFinishEventId: lastWFT.GetEventId(),
				RequestId:                 uuid.NewString(),
			})
			s.NoError(err)
			newRunID := resetResp.GetRunId()

			// After the rebuild the operation lives on the tree implied by the current flag, verified on the
			// specific post-reset run.
			s.assertNexusOperationTree(ctx, env, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: newRunID}, expectHSMAfterReset)

			// Signal only once the reset run has re-completed the update, otherwise the signal can be folded into
			// that workflow task and change the shape of the history asserted below.
			s.WaitForHistoryEventsSuffix(`
  WorkflowTaskCompleted
  WorkflowExecutionUpdateCompleted`,
				env.RequireHistoryFunc(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: newRunID}),
				10*time.Second,
				10*time.Millisecond)

			// Drive the reset run to completion, then assert on its final history.
			s.NoError(env.SdkClient().SignalWorkflow(ctx, run.GetID(), newRunID, "done", nil))
			s.NoError(env.SdkClient().GetWorkflow(ctx, run.GetID(), newRunID).Get(ctx, nil))

			// The reset run's full history is identical regardless of which tree holds the operation: the
			// operation is reapplied (events 6-7, NexusOperationScheduled/Started) onto the rebuilt tree, the
			// reset boundary is the synthetic WorkflowTaskFailed (event 10, Cause 20 = RESET_WORKFLOW), and the
			// run then replays and completes cleanly.
			newHist := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: newRunID})
			s.EqualHistoryEvents(`
  1 WorkflowExecutionStarted
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 WorkflowExecutionUpdateAccepted
  6 NexusOperationScheduled
  7 NexusOperationStarted
  8 WorkflowTaskScheduled
  9 WorkflowTaskStarted
 10 WorkflowTaskFailed {"Cause":20}
 11 WorkflowTaskScheduled
 12 WorkflowTaskStarted
 13 WorkflowTaskCompleted
 14 WorkflowExecutionUpdateCompleted
 15 WorkflowExecutionSignaled
 16 WorkflowTaskScheduled
 17 WorkflowTaskStarted
 18 WorkflowTaskCompleted
 19 WorkflowExecutionCompleted`, newHist)
		})
	}
}
