package tests

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testcontext"
	"go.temporal.io/server/service/worker/dummy"
	"go.temporal.io/server/service/worker/scheduler"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Each attempt writes a reservation, then a real scheduler. Exercise failures
// at both boundaries and response loss after both writes commit.
func TestScheduleCreateRetryFaults(t *testing.T) {
	t.Parallel()
	for _, original := range []string{"V1", "V2"} {
		for _, retry := range []string{"V1", "V2"} {
			for _, failure := range []string{"before reservation", "after reservation", "response lost"} {
				t.Run(original+"/"+failure+"/retry "+retry, func(t *testing.T) {
					t.Parallel()
					f := newScheduleCreateRetryFixture(t)
					const injected = "injected create failure"
					var disable func()
					if failure == "response lost" {
						disable = f.env.InjectResponseFault(func(req, _ any, handlerErr error) error {
							if _, ok := req.(*workflowservice.CreateScheduleRequest); ok && handlerErr == nil {
								return serviceerror.NewInvalidArgument(injected)
							}
							return nil
						})
					} else {
						disable = f.env.InjectRequestFault(func(req any) error {
							if scheduleCreatePhase(req, original, failure == "after reservation") {
								return serviceerror.NewInvalidArgument(injected)
							}
							return nil
						})
					}
					// A nonretryable injected error lets the test select the next frontend
					// path explicitly while preserving the same client request ID.
					err := f.create(original, "request")
					disable()
					require.ErrorContains(t, err, injected)
					before := f.realSchedulers()
					if failure == "response lost" {
						require.Equal(t, 1, before)
					} else {
						require.Zero(t, before)
					}
					err = f.create(retry, "request")
					f.requireResult(err, failure != "after reservation", false)
				})
			}
		}
	}
}

func TestScheduleCreateRetryConflictToken(t *testing.T) {
	t.Parallel()
	for _, original := range []string{"V1", "V2"} {
		for _, retry := range []string{"V1", "V2"} {
			t.Run(original+"/retry "+retry, func(t *testing.T) {
				t.Parallel()
				f := newScheduleCreateRetryFixture(t)
				var mu sync.Mutex
				creates := 0
				unregister := f.env.GetTestCluster().Host().GetGRPCFaultGenerator().RegisterRequestCallback(
					grpcfaults.Scope{NamespaceID: f.env.NamespaceID(), NamespaceName: f.env.Namespace()},
					func(_ context.Context, _ string, req any) *grpcfaults.Outcome {
						switch req.(type) {
						case *historyservice.StartWorkflowExecutionRequest, *schedulerpb.CreateSentinelRequest, *schedulerpb.CreateScheduleRequest:
							mu.Lock()
							creates++
							mu.Unlock()
						default:
						}
						return nil
					})
				t.Cleanup(unregister)
				first, err := f.createResponse(original, "request")
				require.NoError(t, err)
				mu.Lock()
				firstCreates := creates
				mu.Unlock()
				require.Equal(t, 2, firstCreates)
				repeated, err := f.createResponse(retry, "request")
				require.NoError(t, err)
				require.NotEmpty(t, first.GetConflictToken())
				require.Equal(t, first.GetConflictToken(), repeated.GetConflictToken())
				require.Equal(t, 1, f.realSchedulers())
				mu.Lock()
				retryCreates := creates - firstCreates
				mu.Unlock()
				wantRetryCreates := 2
				if original == "V1" && retry == "V2" {
					wantRetryCreates = 1
				}
				require.Equal(t, wantRetryCreates, retryCreates)
			})
		}
	}
}

// These are reachable persisted states. Explicit request IDs preserve the
// legacy encoding and exercise overlaps with the derived sentinel encoding.
func TestScheduleCreateRetryStates(t *testing.T) {
	t.Parallel()
	for _, state := range []string{
		"empty", "legacy dummy", "derived dummy", "closed legacy dummy", "closed derived dummy",
		"CHASM sentinel", "both reservations", "both legacy reservations",
		"closed legacy dummy and CHASM sentinel", "closed derived dummy and CHASM sentinel",
		"V1 real", "V2 real", "V1 real without reservation", "V2 real without reservation",
	} {
		for _, retry := range []string{"V1", "V2"} {
			for _, identity := range []string{"same", "foreign", "derived overlap", "reverse overlap"} {
				t.Run(state+"/retry "+retry+"/"+identity, func(t *testing.T) {
					t.Parallel()
					f := newScheduleCreateRetryFixture(t)
					ownerID := "request"
					if identity == "reverse overlap" {
						ownerID = "schedule-sentinel:request"
					}
					switch state {
					case "legacy dummy", "closed legacy dummy", "both legacy reservations", "closed legacy dummy and CHASM sentinel":
						f.plantDummy(ownerID)
					case "derived dummy", "closed derived dummy", "both reservations", "closed derived dummy and CHASM sentinel":
						f.plantDummy("schedule-sentinel:" + ownerID)
					case "V1 real without reservation", "V2 real without reservation":
						restore := f.env.OverrideDynamicConfig(dynamicconfig.EnableCHASMSchedulerSentinels, false)
						path := "V1"
						if state == "V2 real without reservation" {
							path = "V2"
						}
						err := f.create(path, ownerID)
						restore()
						require.NoError(t, err)
					case "V1 real":
						require.NoError(t, f.create("V1", ownerID))
					case "V2 real":
						require.NoError(t, f.create("V2", ownerID))
					default:
						require.Contains(t, []string{"empty", "CHASM sentinel"}, state)
					}
					if state == "closed legacy dummy" || state == "closed derived dummy" || state == "closed legacy dummy and CHASM sentinel" || state == "closed derived dummy and CHASM sentinel" {
						f.closeDummy()
					}
					if state == "CHASM sentinel" || state == "both reservations" || state == "both legacy reservations" || state == "closed legacy dummy and CHASM sentinel" || state == "closed derived dummy and CHASM sentinel" {
						_, err := f.env.GetTestCluster().SchedulerClient().CreateSentinel(f.ctx, &schedulerpb.CreateSentinelRequest{
							NamespaceId: f.env.NamespaceID().String(), Namespace: f.env.Namespace().String(), ScheduleId: f.id,
						})
						require.NoError(t, err)
					}
					requestID := "request"
					switch identity {
					case "foreign":
						requestID = "another-request"
					case "derived overlap":
						requestID = "schedule-sentinel:request"
					default:
						require.Contains(t, []string{"same", "reverse overlap"}, identity)
					}
					runsBefore := f.executionRuns()
					before := f.realSchedulers()
					err := f.create(retry, requestID)
					if before == 1 && identity != "same" {
						var conflict *serviceerror.WorkflowExecutionAlreadyStarted
						require.ErrorAs(t, err, &conflict)
						require.Equal(t, 1, f.realSchedulers())
						after := f.executionRuns()
						for i, run := range runsBefore {
							if run != "" {
								require.Equal(t, run, after[i], "a foreign create must preserve existing executions")
							}
						}
						return
					}
					if identity != "same" && before == 0 && state != "empty" && state != "closed legacy dummy" && state != "closed derived dummy" {
						f.requireResult(err, false, true)
						// A creator may use the other key space, but must preserve an
						// existing foreign reservation even when its ID matches the client ID.
						after := f.executionRuns()
						for i, run := range runsBefore {
							if run != "" {
								require.Equal(t, run, after[i])
							}
						}
						return
					}
					// Empty keys and retries of a completed create must succeed. An
					// interrupted create may either recover immediately or ask for a retry.
					f.requireResult(err, state == "empty" || before == 1, true)
				})
			}
		}
	}
}

// Hold both attempts after their reservations have committed. Exercise both
// completion orders, including deduplication against a closed V1 dummy.
func TestScheduleCreateRetryConcurrent(t *testing.T) {
	t.Parallel()
	for _, original := range []string{"V1", "V2"} {
		for _, foreign := range []bool{false, true} {
			for _, closed := range []bool{false, true} {
				for _, first := range []string{"V1", "V2"} {
					name := "running reservation"
					if closed {
						name = "closed reservation"
					}
					identity := "same request"
					if foreign {
						identity = "foreign request"
					}
					t.Run(original+" reserves first/"+name+"/"+identity+"/finish "+first+" first", func(t *testing.T) {
						t.Parallel()
						f := newScheduleCreateRetryFixture(t)
						if closed {
							f.plantDummy("schedule-sentinel:request")
							f.closeDummy()
						}
						arrivedV1, arrivedV2 := make(chan struct{}, 1), make(chan struct{}, 1)
						releaseV1, releaseV2 := make(chan struct{}), make(chan struct{})
						var onceV1, onceV2 sync.Once
						openV1 := func() { onceV1.Do(func() { close(releaseV1) }) }
						openV2 := func() { onceV2.Do(func() { close(releaseV2) }) }
						t.Cleanup(openV1)
						t.Cleanup(openV2)
						unregister := f.env.GetTestCluster().Host().GetGRPCFaultGenerator().RegisterRequestCallback(
							grpcfaults.Scope{NamespaceID: f.env.NamespaceID(), NamespaceName: f.env.Namespace()},
							func(ctx context.Context, _ string, req any) *grpcfaults.Outcome {
								var arrived chan struct{}
								var release chan struct{}
								switch {
								case scheduleCreatePhase(req, "V1", true):
									arrived, release = arrivedV1, releaseV1
								case scheduleCreatePhase(req, "V2", true):
									arrived, release = arrivedV2, releaseV2
								default:
									return nil
								}
								select {
								case arrived <- struct{}{}:
								default:
								}
								select {
								case <-release:
									return nil
								case <-ctx.Done():
									return &grpcfaults.Outcome{Error: ctx.Err()}
								}
							})
						t.Cleanup(unregister)
						requestV1 := "request"
						if foreign {
							requestV1 = "another-request"
						}
						resultV1, resultV2 := make(chan error, 1), make(chan error, 1)
						startV1 := func() {
							go func() { resultV1 <- f.create("V1", requestV1) }()
							await.Rcv(t, arrivedV1)
						}
						startV2 := func() {
							go func() { resultV2 <- f.create("V2", "request") }()
							await.Rcv(t, arrivedV2)
						}
						if original == "V1" {
							startV1()
							startV2()
						} else {
							startV2()
							startV1()
						}
						var errV1, errV2 error
						if first == "V1" {
							openV1()
							errV1 = await.Rcv(t, resultV1)
							openV2()
							errV2 = await.Rcv(t, resultV2)
						} else {
							openV2()
							errV2 = await.Rcv(t, resultV2)
							openV1()
							errV1 = await.Rcv(t, resultV1)
						}
						// Inspect persisted state before checking response classes so a double
						// creation remains visible even when an attempt returns an incorrect error.
						count := f.realSchedulers()
						require.LessOrEqual(t, count, 1, "both backend schedulers must never be active")
						for _, err := range []error{errV1, errV2} {
							if err == nil {
								require.Equal(t, 1, count)
							} else {
								if foreign {
									if _, conflict := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); conflict {
										continue
									}
								}
								var unavailable *serviceerror.Unavailable
								require.ErrorAs(t, err, &unavailable)
							}
						}
					})
				}
			}
		}
	}
}

// The callbacks operate at the RPC boundary before each frontend phase.
func scheduleCreatePhase(req any, path string, realPhase bool) bool {
	if path == "V2" {
		if realPhase {
			_, ok := req.(*schedulerpb.CreateScheduleRequest)
			return ok
		}
		if start, ok := req.(*historyservice.StartWorkflowExecutionRequest); ok {
			return start.GetStartRequest().GetWorkflowType().GetName() == dummy.DummyWFTypeName
		}
		return false
	}
	if realPhase {
		start, ok := req.(*historyservice.StartWorkflowExecutionRequest)
		return ok && start.GetStartRequest().GetWorkflowType().GetName() == scheduler.WorkflowType
	}
	_, ok := req.(*schedulerpb.CreateSentinelRequest)
	return ok
}

type scheduleCreateRetryFixture struct {
	t   *testing.T
	ctx context.Context
	env *testcore.TestEnv
	id  string
}

func newScheduleCreateRetryFixture(t *testing.T) *scheduleCreateRetryFixture {
	t.Helper()
	return &scheduleCreateRetryFixture{
		t: t, ctx: testcontext.For(t), id: "schedule",
		env: newScheduleEnv(t,
			testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
			testcore.WithDynamicConfig(dynamicconfig.EnableCHASMSchedulerCreation, false),
			testcore.WithDynamicConfig(dynamicconfig.EnableCHASMSchedulerSentinels, true)),
	}
}

func (f *scheduleCreateRetryFixture) create(path, requestID string) error {
	_, err := f.createResponse(path, requestID)
	return err
}

func (f *scheduleCreateRetryFixture) createResponse(path, requestID string) (*workflowservice.CreateScheduleResponse, error) {
	return f.env.FrontendClient().CreateSchedule(contextFactoryFor(path == "V2")(f.ctx), &workflowservice.CreateScheduleRequest{
		Namespace: f.env.Namespace().String(), ScheduleId: f.id, RequestId: requestID,
		Schedule: &schedulepb.Schedule{
			Spec:  &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
			State: &schedulepb.ScheduleState{Paused: true},
			Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{
				StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowId: "action", WorkflowType: &commonpb.WorkflowType{Name: "unused"}, TaskQueue: &taskqueuepb.TaskQueue{Name: "unused"},
				},
			}},
		},
	})
}

func (f *scheduleCreateRetryFixture) plantDummy(requestID string) {
	f.t.Helper()
	_, err := f.env.GetTestCluster().HistoryClient().StartWorkflowExecution(f.ctx, common.CreateHistoryStartWorkflowRequest(
		f.env.NamespaceID().String(), &workflowservice.StartWorkflowExecutionRequest{
			Namespace: f.env.Namespace().String(), WorkflowId: scheduler.WorkflowIDPrefix + f.id,
			WorkflowType: &commonpb.WorkflowType{Name: dummy.DummyWFTypeName},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: primitives.PerNSWorkerTaskQueue}, RequestId: requestID,
			WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		}, nil, nil, time.Now().UTC()))
	require.NoError(f.t, err)
}

func (f *scheduleCreateRetryFixture) closeDummy() {
	f.t.Helper()
	_, err := f.env.GetTestCluster().HistoryClient().TerminateWorkflowExecution(f.ctx, &historyservice.TerminateWorkflowExecutionRequest{
		NamespaceId: f.env.NamespaceID().String(),
		TerminateRequest: &workflowservice.TerminateWorkflowExecutionRequest{
			Namespace: f.env.Namespace().String(), WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: scheduler.WorkflowIDPrefix + f.id},
		},
	})
	require.NoError(f.t, err)
}

func (f *scheduleCreateRetryFixture) realSchedulers() int {
	f.t.Helper()
	count := 0
	v1, err := f.env.GetTestCluster().HistoryClient().DescribeWorkflowExecution(f.ctx, &historyservice.DescribeWorkflowExecutionRequest{
		NamespaceId: f.env.NamespaceID().String(),
		Request: &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: f.env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: scheduler.WorkflowIDPrefix + f.id},
		},
	})
	if err != nil {
		_, notFound := errors.AsType[*serviceerror.NotFound](err)
		require.True(f.t, notFound, "describe V1: %v", err)
	} else if v1.GetWorkflowExecutionInfo().GetType().GetName() == scheduler.WorkflowType &&
		v1.GetWorkflowExecutionInfo().GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		count++
	}
	resp, err := f.env.AdminClient().DescribeMutableState(f.ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: f.env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: f.id},
		Archetype: string(chasm.SchedulerArchetype),
	})
	if err == nil {
		state := resp.GetDatabaseMutableState()
		node := state.GetChasmNodes()[""]
		require.NotNil(f.t, node)
		var root schedulerpb.SchedulerState
		require.NoError(f.t, proto.Unmarshal(node.GetData().GetData(), &root))
		if !root.GetSentinel() && state.GetExecutionState().GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			count++
		}
	} else {
		_, notFound := errors.AsType[*serviceerror.NotFound](err)
		require.True(f.t, notFound, "describe CHASM: %v", err)
	}

	return count
}

func (f *scheduleCreateRetryFixture) requireResult(err error, mustSucceed, allowConflict bool) {
	f.t.Helper()
	count := f.realSchedulers()
	require.LessOrEqual(f.t, count, 1)
	if err == nil {
		require.Equal(f.t, 1, count, "success requires a real scheduler")
		return
	}
	if mustSucceed {
		require.NoError(f.t, err)
		return
	}
	if allowConflict {
		if _, ok := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); ok {
			return
		}
	}
	var unavailable *serviceerror.Unavailable
	require.ErrorAs(f.t, err, &unavailable, "an interrupted create must allow retry")
}

// Read running execution IDs independently of scheduler APIs, which hide sentinels.
func (f *scheduleCreateRetryFixture) executionRuns() [2]string {
	f.t.Helper()
	var runs [2]string
	for i, execution := range []struct{ id, archetype string }{
		{id: scheduler.WorkflowIDPrefix + f.id},
		{id: f.id, archetype: string(chasm.SchedulerArchetype)},
	} {
		resp, err := f.env.AdminClient().DescribeMutableState(f.ctx, &adminservice.DescribeMutableStateRequest{
			Namespace: f.env.Namespace().String(),
			Execution: &commonpb.WorkflowExecution{WorkflowId: execution.id}, Archetype: execution.archetype,
		})
		if err != nil {
			_, notFound := errors.AsType[*serviceerror.NotFound](err)
			require.True(f.t, notFound, "describe execution: %v", err)
			continue
		}
		state := resp.GetDatabaseMutableState().GetExecutionState()
		if state.GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			runs[i] = state.GetRunId()
		}
	}
	return runs
}
