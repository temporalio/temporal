package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// SchedulerWorkflowWithSpecBuilder exposes the internal workflow constructor to the external
// (scheduler_test) package so replay tests can vary the compute-limit configuration by injecting
// a SpecBuilder with specific Max/WarnIterations accessors. Compiled only under test.
func SchedulerWorkflowWithSpecBuilder(b *SpecBuilder) func(workflow.Context, *schedulespb.StartScheduleArgs) error {
	return func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, b, schedulerDynamicConfig{})
	}
}

// GenerateScheduledActionsForTest returns the actions generated at each supplied
// wakeup. Cursor bookkeeping stays inside the adapter.
func GenerateScheduledActionsForTest(
	ctx workflow.Context,
	args *schedulespb.StartScheduleArgs,
	ends []time.Time,
) ([][]*schedulespb.BufferedStart, error) {
	builder := NewSpecBuilder(dynamicconfig.GetIntPropertyFn(0), dynamicconfig.GetIntPropertyFn(0))
	spec, err := builder.NewCompiledSpec(args.Schedule.Spec)
	if err != nil {
		return nil, err
	}
	s := &scheduler{
		StartScheduleArgs: args,
		ctx:               ctx,
		logger:            workflow.GetLogger(ctx),
		metrics:           workflow.GetMetricsHandler(ctx),
		specBuilder:       builder,
		cspec:             spec,
		tweakables: TweakablePolicies{
			Version:              UseLastAction,
			DefaultCatchupWindow: time.Hour,
			NextTimeCacheV2Size:  10,
		},
	}
	var results [][]*schedulespb.BufferedStart
	for _, end := range ends {
		previousCount := len(s.State.BufferedStarts)
		_, lastAction := s.processTimeRange(
			s.State.LastProcessedTime.AsTime(), end,
			enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED, false, nil,
		)
		s.State.LastProcessedTime = timestamppb.New(lastAction)
		results = append(results, s.State.BufferedStarts[previousCount:])
	}
	return results, nil
}

// ParityOp is a mutation delivered to a V1 schedule at Start+At via signal.
// Exactly one of Patch or Update is set.
type ParityOp struct {
	At     time.Duration
	Patch  *schedulepb.SchedulePatch
	Update *schedulepb.Schedule
}

// ParityStart is one StartWorkflow activity call: its workflow ID and the
// workflow clock when it ran.
type ParityStart struct {
	WorkflowID string
	At         time.Time
}

// RunV1ForParity runs the real V1 scheduler workflow from start to
// start+horizon, delivering ops as signals, and returns every start plus the
// final Describe info. Callers must keep op and horizon offsets off task times.
func RunV1ForParity(
	t *testing.T,
	sched *schedulepb.Schedule,
	namespaceID, scheduleID string,
	start time.Time,
	ops []ParityOp,
	horizon time.Duration,
) ([]ParityStart, *schedulepb.ScheduleInfo) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetStartTime(start)

	var starts []ParityStart
	env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			starts = append(starts, ParityStart{WorkflowID: req.GetRequest().GetWorkflowId(), At: env.Now().UTC()})
			return &schedulespb.StartWorkflowResponse{RunId: "run-id", RealStartTime: timestamppb.New(env.Now())}, nil
		}).Maybe()

	for _, op := range ops {
		env.RegisterDelayedCallback(func() {
			if op.Patch != nil {
				env.SignalWorkflow(SignalNamePatch, op.Patch)
			} else {
				env.SignalWorkflow(SignalNameUpdate, &schedulespb.FullUpdateRequest{Schedule: op.Update})
			}
		}, op.At)
	}
	var info *schedulepb.ScheduleInfo
	env.RegisterDelayedCallback(func() {
		encoded, err := env.QueryWorkflow(QueryNameDescribe)
		require.NoError(t, err)
		var resp schedulespb.DescribeResponse
		require.NoError(t, encoded.Get(&resp))
		info = resp.GetInfo()
		// Cancellation can leave the workflow spinning on canceled timers.
		env.SignalWorkflow(SignalNameForceCAN, nil)
	}, horizon)

	env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: sched,
		State: &schedulespb.InternalState{
			Namespace:     "ns",
			NamespaceId:   namespaceID,
			ScheduleId:    scheduleID,
			ConflictToken: InitialConflictToken,
		},
	})
	require.True(t, env.IsWorkflowCompleted())
	require.NotNil(t, info, "V1 workflow ended before the horizon: %v", env.GetWorkflowError())
	var canErr *workflow.ContinueAsNewError
	require.ErrorAs(t, env.GetWorkflowError(), &canErr)
	return starts, info
}
