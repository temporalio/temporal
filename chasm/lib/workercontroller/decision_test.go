package workercontroller

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	scalingalgorithm "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/log"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const fakeAlgorithm iface.ScalingAlgorithmType = "wci-chasm-test-fake"

// fakeAlgo returns scripted responses; tests set the fields they need.
type fakeAlgo struct {
	// Defaults to invoke, as test-invoke's default algorithm.
	strategies   []compute.LaunchStrategy
	taskAddCalls int
	actions      []scalingalgorithm.ScalingAction
	status       iface.ScalingAlgorithmStatus
	nextPoll     *time.Duration
	seen         *scalingalgorithm.ScalingMetricsSnapshot
	validateErr  error
	regActions   []scalingalgorithm.ScalingAction
	// Returned for a group that serves nothing in the host region.
	inactive      *scalingalgorithm.MetricsPollResponse
	inactiveCalls int
}

var fake = &fakeAlgo{}

func init() {
	// Also the default for test-invoke, so specs without Scaling pass iface Validate() and reach the fake.
	scalingalgorithm.RegisterScalingAlgorithm(fakeAlgorithm, func(context.Context) (scalingalgorithm.ScalingAlgorithm, error) { return fake, nil }, iface.ComputeProviderTypeTestInvoke)
}

func (f *fakeAlgo) CompatibleLaunchStrategies() []compute.LaunchStrategy {
	if f.strategies != nil {
		return f.strategies
	}
	return []compute.LaunchStrategy{compute.LaunchStrategyInvoke}
}
func (f *fakeAlgo) ValidateConfig(context.Context, iface.ScalingAlgorithmConfig) error {
	return f.validateErr
}
func (f *fakeAlgo) ProcessTaskAdd(context.Context, iface.ScalingAlgorithmConfig, iface.ScalingAlgorithmStatus, iface.SignalTaskAddRequest) (*scalingalgorithm.TaskAddResponse, error) {
	f.taskAddCalls++
	return &scalingalgorithm.TaskAddResponse{Actions: f.actions, Status: f.status}, nil
}
func (f *fakeAlgo) ProcessDeferredScalingDecision(_ context.Context, _ iface.ScalingAlgorithmConfig, _ iface.ScalingAlgorithmStatus, _ iface.SignalTaskAddRequest, get scalingalgorithm.ScalingMetricsSnapshotGetter) (*scalingalgorithm.TaskAddResponse, error) {
	snapshot, err := get()
	f.seen = snapshot
	return &scalingalgorithm.TaskAddResponse{Actions: f.actions, Status: f.status}, err
}
func (f *fakeAlgo) ProcessMetricsPoll(_ context.Context, _ iface.ScalingAlgorithmConfig, _ iface.ScalingAlgorithmStatus, snapshot scalingalgorithm.ScalingMetricsSnapshot) (*scalingalgorithm.MetricsPollResponse, error) {
	f.seen = &snapshot
	return &scalingalgorithm.MetricsPollResponse{Actions: f.actions, Status: f.status, NextPoll: f.nextPoll}, nil
}
func (f *fakeAlgo) TaskQueueRegistrationActions(context.Context, iface.ScalingAlgorithmConfig, iface.ScalingAlgorithmStatus) (*scalingalgorithm.TaskQueueRegistrationResponse, error) {
	return &scalingalgorithm.TaskQueueRegistrationResponse{Actions: f.regActions}, nil
}

func (f *fakeAlgo) InactiveGroupActions(context.Context, iface.ScalingAlgorithmConfig, iface.ScalingAlgorithmStatus) (*scalingalgorithm.MetricsPollResponse, error) {
	f.inactiveCalls++
	if f.inactive == nil {
		return &scalingalgorithm.MetricsPollResponse{}, nil
	}
	return f.inactive, nil
}

func newDecisionTest(t *testing.T, script fakeAlgo) (*WorkerControllerInstance, *ScalingGroup, *chasm.MockMutableContext) {
	t.Helper()
	*fake = script
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return testNow }}}
	group := NewScalingGroup("g")
	w := &WorkerControllerInstance{
		WorkerControllerInstanceState: &workercontrollerpb.WorkerControllerInstanceState{
			Status: workercontrollerpb.WCI_STATUS_RUNNING,
			ScalingGroupSpecs: map[string]*workercontrollerpb.ScalingGroupSpec{"g": {
				TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
				Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"},
				Scaling:   &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(fakeAlgorithm)},
			}},
		},
		ScalingGroups: chasm.Map[string, *ScalingGroup]{"g": chasm.NewComponentField(ctx, group)},
	}
	return w, group, ctx
}

func TestProcessTaskAdd_DecidesAndStoresStatus(t *testing.T) {
	w, group, ctx := newDecisionTest(t, fakeAlgo{
		actions: []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(3))}},
		status:  iface.ScalingAlgorithmStatus{"n": float64(1)},
	})

	require.NoError(t, w.ProcessTaskAdd(ctx, &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, nil, ""))

	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, group.Status)
	require.EqualValues(t, 3, group.DesiredSize)
	require.Len(t, ctx.Tasks, 1)
	require.Equal(t, "wci/test-invoke", ctx.Tasks[0].Attributes.Destination)
	status, err := group.algorithmStatus()
	require.NoError(t, err)
	require.Equal(t, iface.ScalingAlgorithmStatus{"n": float64(1)}, status)
}

func TestProcessTaskAdd_IgnoresOtherTaskTypes(t *testing.T) {
	w, _, ctx := newDecisionTest(t, fakeAlgo{})
	require.NoError(t, w.ProcessTaskAdd(ctx, &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY}, nil, ""))
	require.Zero(t, fake.taskAddCalls)
	require.Empty(t, ctx.Tasks)
}

func TestProcessTaskAdd_DefersWithTheEvent(t *testing.T) {
	w, _, ctx := newDecisionTest(t, fakeAlgo{
		actions: []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeDeferredScalingDecision}},
	})
	event := &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, TaskQueueName: "tq"}

	origin := newOrigin(testNow, wcimetrics.PathTaskAdd)
	require.NoError(t, w.ProcessTaskAdd(ctx, event, origin, ""))

	require.Len(t, ctx.Tasks, 1)
	task := ctx.Tasks[0].Payload.(*workercontrollerpb.DeferredDecisionTask)
	require.Equal(t, "g", task.GetScalingGroupId())
	require.Equal(t, "tq", task.GetTaskAdd().GetTaskQueueName())
	require.True(t, proto.Equal(origin, task.GetOrigin()), "the deferred decision keeps the task-add's trigger")
}

func TestScalingOrigins_PerPath(t *testing.T) {
	actions := []scalingalgorithm.ScalingAction{
		{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(3))},
		{Action: scalingalgorithm.ActionTypeInvokeWorker},
	}
	pollStart := testNow.Add(-time.Second)
	w, group, ctx := newDecisionTest(t, fakeAlgo{actions: actions})
	require.NoError(t, w.ProcessMetricsPoll(ctx, &scalingalgorithm.ScalingMetricsSnapshot{}, pollStart, ""))
	require.True(t, proto.Equal(newOrigin(pollStart, wcimetrics.PathPullStats), group.ResizeOrigin))
	require.True(t, proto.Equal(newOrigin(pollStart, wcimetrics.PathPullStats), group.InvokeOrigin))

	origin := newOrigin(testNow, wcimetrics.PathTaskAdd)
	w, group, ctx = newDecisionTest(t, fakeAlgo{actions: actions})
	require.NoError(t, w.ProcessDeferredScalingDecision(ctx, "g", &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, nil, &scalingalgorithm.ScalingMetricsSnapshot{}, origin))
	require.True(t, proto.Equal(origin, group.ResizeOrigin))
	require.True(t, proto.Equal(origin, group.InvokeOrigin))
}

func TestProcessMetricsPoll_RearmsAtEarliestAndDropsDeferral(t *testing.T) {
	next := time.Minute
	w, _, ctx := newDecisionTest(t, fakeAlgo{
		actions:  []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeDeferredScalingDecision}},
		nextPoll: &next,
	})

	require.NoError(t, w.ProcessMetricsPoll(ctx, &scalingalgorithm.ScalingMetricsSnapshot{}, testNow, ""))

	require.Equal(t, testNow.Add(time.Minute), w.NextPollTime.AsTime())
	require.Len(t, ctx.Tasks, 1, "only the re-armed timer, the nested deferral is dropped")
	require.Equal(t, testNow.Add(time.Minute), ctx.Tasks[0].Attributes.ScheduledTime)
	require.IsType(t, &workercontrollerpb.MetricsPollTimerTask{}, ctx.Tasks[0].Payload)
}

func TestProcessMetricsPoll_ClampsAndHandlesFailedFetch(t *testing.T) {
	tooSoon := time.Second
	w, _, ctx := newDecisionTest(t, fakeAlgo{nextPoll: &tooSoon})
	require.NoError(t, w.ProcessMetricsPoll(ctx, &scalingalgorithm.ScalingMetricsSnapshot{}, testNow, ""))
	require.Equal(t, testNow.Add(minPollInterval), w.NextPollTime.AsTime())

	w, _, ctx = newDecisionTest(t, fakeAlgo{})
	require.NoError(t, w.ProcessMetricsPoll(ctx, nil, testNow, ""))
	require.Less(t, w.NextPollTime.AsTime().Sub(testNow), maxPollInterval, "a failed fetch retries early")
	require.Nil(t, fake.seen, "a failed fetch skips the algorithms")
}

// A failed fetch retries after about 30 s, doubling per consecutive failure to the 5-minute cap; a successful poll
// resets the count and uses the algorithms' next poll again.
func TestProcessMetricsPoll_FailedFetchBacksOff(t *testing.T) {
	within := func(t *testing.T, got, base time.Duration) {
		t.Helper()
		lo := time.Duration(float64(base) * (1 - pollRetryJitter))
		hi := min(time.Duration(float64(base)*(1+pollRetryJitter)), maxPollInterval)
		require.GreaterOrEqual(t, got, lo)
		require.LessOrEqual(t, got, hi)
	}
	next := 2 * time.Minute
	w, _, ctx := newDecisionTest(t, fakeAlgo{nextPoll: &next})
	for i, base := range []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute} {
		require.NoError(t, w.ProcessMetricsPoll(ctx, nil, testNow, ""))
		require.EqualValues(t, i+1, w.PollFailures)
		within(t, w.NextPollTime.AsTime().Sub(testNow), base)
	}

	require.NoError(t, w.ProcessMetricsPoll(ctx, &scalingalgorithm.ScalingMetricsSnapshot{}, testNow, ""))
	require.Zero(t, w.PollFailures)
	require.Equal(t, testNow.Add(next), w.NextPollTime.AsTime(), "a success uses the algorithms' next poll")
}

// The jitter stays within its bound and the delay never passes the cap.
func TestPollRetryDelayBounds(t *testing.T) {
	for range 200 {
		d := pollRetryDelay(1)
		require.GreaterOrEqual(t, d, time.Duration(float64(minPollInterval)*(1-pollRetryJitter)))
		require.LessOrEqual(t, d, time.Duration(float64(minPollInterval)*(1+pollRetryJitter)))
		require.LessOrEqual(t, pollRetryDelay(100), maxPollInterval)
	}
}

func TestProcessDeferredScalingDecision_UsesPrefetchedSnapshot(t *testing.T) {
	w, group, ctx := newDecisionTest(t, fakeAlgo{
		actions: []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(2))}},
	})
	snapshot := &scalingalgorithm.ScalingMetricsSnapshot{
		Workflow: &iface.QueueTypeScalingMetrics{LastBacklogCount: 7},
		Activity: &iface.QueueTypeScalingMetrics{LastBacklogCount: 9},
	}

	require.NoError(t, w.ProcessDeferredScalingDecision(ctx, "g", &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, nil, snapshot, nil))

	require.EqualValues(t, 7, fake.seen.Workflow.LastBacklogCount)
	require.Nil(t, fake.seen.Activity, "filtered to the group's task types")
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, group.Status)
}

// A task from a superseded timer, or from a state the root has left, fails Validate.
func TestTimerValidation(t *testing.T) {
	current := timestamppb.New(testNow)
	stale := timestamppb.New(testNow.Add(-time.Minute))
	for _, tc := range []struct {
		name   string
		status workercontrollerpb.WciStatus
		time   *timestamppb.Timestamp
		want   bool
	}{
		{name: "current", status: workercontrollerpb.WCI_STATUS_RUNNING, time: current, want: true},
		{name: "superseded", status: workercontrollerpb.WCI_STATUS_RUNNING, time: stale},
		{name: "migrating", status: workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW, time: current},
		{name: "deleted", status: workercontrollerpb.WCI_STATUS_DELETED, time: current},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := rootAt(tc.status)
			w.NextPollTime = current
			w.NextValidationTime = current

			ok, err := (&MetricsPollTimerTaskHandler{}).Validate(nil, w, chasm.TaskInvocation{}, &workercontrollerpb.MetricsPollTimerTask{PollTime: tc.time})
			require.NoError(t, err)
			require.Equal(t, tc.want, ok)
			ok, err = (&ValidateSpecTaskHandler{}).Validate(nil, w, chasm.TaskInvocation{}, &workercontrollerpb.ValidateSpecTask{ValidationTime: tc.time})
			require.NoError(t, err)
			require.Equal(t, tc.want, ok)
		})
	}
}

func TestConstructorsArmTimers(t *testing.T) {
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return testNow }}}
	w := NewWorkerControllerInstance(ctx, "dep", "build", nil, testValidationInterval)
	require.Equal(t, testNow.Add(maxPollInterval), w.NextPollTime.AsTime())
	require.Equal(t, testNow.Add(testValidationInterval), w.NextValidationTime.AsTime())
}

func TestSnapshotFromDescribe(t *testing.T) {
	stats := func(backlog int64, age time.Duration) *taskqueuepb.TaskQueueStats {
		return &taskqueuepb.TaskQueueStats{ApproximateBacklogCount: backlog, ApproximateBacklogAge: durationpb.New(age), TasksAddRate: 1, TasksDispatchRate: 2}
	}
	snapshot := snapshotFromDescribe(&workflowservice.DescribeWorkerDeploymentVersionResponse{
		VersionTaskQueues: []*workflowservice.DescribeWorkerDeploymentVersionResponse_VersionTaskQueue{
			{Type: enumspb.TASK_QUEUE_TYPE_WORKFLOW, Stats: stats(3, time.Second)},
			{Type: enumspb.TASK_QUEUE_TYPE_WORKFLOW, Stats: stats(4, time.Minute)},
			{Type: enumspb.TASK_QUEUE_TYPE_ACTIVITY},
		},
	})
	require.EqualValues(t, 7, snapshot.Workflow.LastBacklogCount)
	require.Equal(t, time.Minute, snapshot.Workflow.LastBacklogAge)
	require.InDelta(t, 2, snapshot.Workflow.LastArrivalRate, 1e-9)
	require.Zero(t, snapshot.Activity.LastBacklogCount)
}

const testEast, testWest = "aws-us-east-1", "aws-us-west-2"

// newRegionalTest has groups "east" and "west", each serving WORKFLOW only in its region.
func newRegionalTest(t *testing.T, script fakeAlgo) (*WorkerControllerInstance, map[string]*ScalingGroup, *chasm.MockMutableContext) {
	t.Helper()
	w, _, ctx := newDecisionTest(t, script)
	groups := map[string]*ScalingGroup{}
	w.ScalingGroupSpecs = map[string]*workercontrollerpb.ScalingGroupSpec{}
	w.ScalingGroups = chasm.Map[string, *ScalingGroup]{}
	for id, region := range map[string]string{"east": testEast, "west": testWest} {
		w.ScalingGroupSpecs[id] = &workercontrollerpb.ScalingGroupSpec{
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			RegionIds: []string{region},
			Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"},
			Scaling:   &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(fakeAlgorithm)},
		}
		groups[id] = NewScalingGroup(id)
		w.ScalingGroups[id] = chasm.NewComponentField(ctx, groups[id])
	}
	return w, groups, ctx
}

func TestProcessTaskAdd_PicksHostRegionGroup(t *testing.T) {
	for _, tc := range []struct{ host, want string }{{testEast, "east"}, {testWest, "west"}, {"", ""}} {
		t.Run(tc.want, func(t *testing.T) {
			w, groups, ctx := newRegionalTest(t, fakeAlgo{status: iface.ScalingAlgorithmStatus{"seen": true}})
			require.NoError(t, w.ProcessTaskAdd(ctx, &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, nil, tc.host))
			for id, g := range groups {
				require.Equal(t, id == tc.want, g.AlgorithmStatus != nil, "only the host region's group decides: %s", id)
			}
		})
	}
}

func TestProcessMetricsPoll_InactiveGroupScalesDown(t *testing.T) {
	w, groups, ctx := newRegionalTest(t, fakeAlgo{
		status:   iface.ScalingAlgorithmStatus{"active": true},
		inactive: &scalingalgorithm.MetricsPollResponse{Actions: []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(0))}}},
	})
	require.NoError(t, groups["west"].setAlgorithmStatus(iface.ScalingAlgorithmStatus{"stale": true}))

	require.NoError(t, w.ProcessMetricsPoll(ctx, &scalingalgorithm.ScalingMetricsSnapshot{}, testNow, testEast))
	require.Equal(t, 1, fake.inactiveCalls, "only west serves nothing here")
	require.Nil(t, groups["west"].AlgorithmStatus, "a nil status starts the group fresh when it serves again")
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, groups["west"].Status, "its worker set scales to 0")
	require.EqualValues(t, 0, groups["west"].DesiredSize)
	status, err := groups["east"].algorithmStatus()
	require.NoError(t, err)
	require.Equal(t, iface.ScalingAlgorithmStatus{"active": true}, status)
}

func TestDeferredDecisionCarriesEffectiveTaskTypes(t *testing.T) {
	w, _, ctx := newRegionalTest(t, fakeAlgo{actions: []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeDeferredScalingDecision}}})
	require.NoError(t, w.ProcessTaskAdd(ctx, &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, nil, testEast))
	var task *workercontrollerpb.DeferredDecisionTask
	for _, t := range ctx.Tasks {
		if d, ok := t.Payload.(*workercontrollerpb.DeferredDecisionTask); ok {
			task = d
		}
	}
	require.NotNil(t, task)
	require.Equal(t, "east", task.GetScalingGroupId())
	require.Equal(t, []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW}, task.GetEffectiveTaskTypes())

	// The decision uses the carried types, whatever region runs it.
	fake.actions = nil
	snapshot := &scalingalgorithm.ScalingMetricsSnapshot{Workflow: &iface.QueueTypeScalingMetrics{LastBacklogCount: 7}}
	require.NoError(t, w.ProcessDeferredScalingDecision(ctx, "east", task.GetTaskAdd(), task.GetEffectiveTaskTypes(), snapshot, nil))
	require.EqualValues(t, 7, fake.seen.Workflow.LastBacklogCount)
}

func TestRegistrationSkipsGroupsInactiveHere(t *testing.T) {
	w, _, _ := newRegionalTest(t, fakeAlgo{regActions: []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeInvokeWorker}}})
	provider := &fakeCompute{}
	regs, err := registerTaskQueues(context.Background(), context.Background(), &fakeFrontend{}, provider, log.NewNoopLogger(),
		compute.RequestContext{}, w.spec(), nil, testEast)
	require.NoError(t, err)
	require.Len(t, provider.calls, 1, "only the group serving here registers")
	require.Contains(t, regs, "east")
	require.NotContains(t, regs, "west")
}

func TestTaskDestination(t *testing.T) {
	spec := func(regions ...string) *workercontrollerpb.ScalingGroupSpec {
		return &workercontrollerpb.ScalingGroupSpec{Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "aws-lambda"}, RegionIds: regions}
	}
	require.Equal(t, "wci/aws-lambda", taskDestination(spec()))
	require.Equal(t, "wci/aws-lambda/aws-us-east-1", taskDestination(spec(testEast)))
	require.Equal(t, taskDestination(spec(testEast, testWest)), taskDestination(spec(testWest, testEast)), "order-insensitive")
	require.NotEqual(t, taskDestination(spec(testEast)), taskDestination(spec(testWest)))

	nexus := func(endpoint string) *workercontrollerpb.ScalingGroupSpec {
		return &workercontrollerpb.ScalingGroupSpec{Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "nexus", NexusEndpoint: endpoint}}
	}
	require.Equal(t, "wci/nexus/a", taskDestination(nexus("a")), "each customer endpoint has its own breaker")
	require.NotEqual(t, taskDestination(nexus("a")), taskDestination(nexus("b")))
}

// Each region's compute tasks get their own outbound breaker key.
func TestRegionalComputeTasksHaveRegionalDestinations(t *testing.T) {
	for _, tc := range []struct {
		name   string
		action scalingalgorithm.ScalingAction
	}{
		{name: "resize", action: scalingalgorithm.ScalingAction{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(2))}},
		{name: "invoke", action: scalingalgorithm.ScalingAction{Action: scalingalgorithm.ActionTypeInvokeWorker}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, _, ctx := newRegionalTest(t, fakeAlgo{actions: []scalingalgorithm.ScalingAction{tc.action}})
			require.NoError(t, w.ProcessTaskAdd(ctx, &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, nil, testEast))
			var destinations []string
			for _, task := range ctx.Tasks {
				switch task.Payload.(type) {
				case *workercontrollerpb.ResizeTask, *workercontrollerpb.InvokeTask:
					destinations = append(destinations, task.Attributes.Destination)
				default:
				}
			}
			require.Equal(t, []string{"wci/test-invoke/" + testEast}, destinations)
		})
	}
}

// A poll re-drives what a lost task left stuck, once it's overdue past what that task could take; a step still
// within its budget is left alone.
func TestProcessMetricsPoll_HealsStuckSteps(t *testing.T) {
	long := computeTaskTimeout + maxPollInterval + time.Minute
	recent := time.Minute
	ago := func(d time.Duration) *timestamppb.Timestamp { return timestamppb.New(testNow.Add(-d)) }
	tasksOf := func(ctx *chasm.MockMutableContext) []string {
		var out []string
		for _, task := range ctx.Tasks {
			switch task.Payload.(type) {
			case *workercontrollerpb.ResizeTask:
				out = append(out, "resize")
			case *workercontrollerpb.InvokeTask:
				out = append(out, "invoke")
			case *workercontrollerpb.ValidateSpecTask:
				out = append(out, "validate")
			default:
			}
		}
		return out
	}
	for _, tc := range []struct {
		name  string
		setup func(*WorkerControllerInstance, *ScalingGroup)
		want  []string
		check func(*testing.T, *WorkerControllerInstance, *ScalingGroup)
	}{
		{"lost backoff timer", func(_ *WorkerControllerInstance, g *ScalingGroup) {
			g.Status, g.Attempt, g.NextAttemptTime = workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, 1, ago(maxPollInterval+time.Minute)
		}, []string{"resize"}, func(t *testing.T, _ *WorkerControllerInstance, g *ScalingGroup) {
			require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, g.Status)
		}},
		{"backoff in time", func(_ *WorkerControllerInstance, g *ScalingGroup) {
			g.Status, g.Attempt, g.NextAttemptTime = workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, 1, ago(recent)
		}, nil, nil},
		{"lost resize task", func(_ *WorkerControllerInstance, g *ScalingGroup) {
			g.Status, g.Attempt, g.ResizeScheduledTime = workercontrollerpb.SCALING_GROUP_STATUS_SCALING, 1, ago(long)
		}, []string{"resize"}, func(t *testing.T, _ *WorkerControllerInstance, g *ScalingGroup) {
			require.EqualValues(t, 2, g.Attempt, "the lost task is stale if it still runs")
		}},
		{"slow resize", func(_ *WorkerControllerInstance, g *ScalingGroup) {
			g.Status, g.Attempt, g.ResizeScheduledTime = workercontrollerpb.SCALING_GROUP_STATUS_SCALING, 1, ago(recent)
		}, nil, nil},
		{"lost invoke", func(_ *WorkerControllerInstance, g *ScalingGroup) {
			g.InflightInvokeId, g.InflightInvokeAttempt, g.InvokeScheduledTime = 7, 2, ago(long)
		}, []string{"invoke"}, func(t *testing.T, _ *WorkerControllerInstance, g *ScalingGroup) {
			require.NotEqualValues(t, 7, g.InflightInvokeId, "a fresh request, so the lost one is stale")
			require.EqualValues(t, 1, g.InflightInvokeAttempt)
		}},
		{"invoke in flight", func(_ *WorkerControllerInstance, g *ScalingGroup) {
			g.InflightInvokeId, g.InflightInvokeAttempt, g.InvokeScheduledTime = 7, 1, ago(recent)
		}, nil, nil},
		{"overdue validation timer", func(w *WorkerControllerInstance, _ *ScalingGroup) {
			w.NextValidationTime = ago(maxPollInterval + time.Minute)
		}, []string{"validate"}, func(t *testing.T, w *WorkerControllerInstance, _ *ScalingGroup) {
			require.Equal(t, testNow, w.NextValidationTime.AsTime())
		}},
		{"validation timer in time", func(w *WorkerControllerInstance, _ *ScalingGroup) {
			w.NextValidationTime = ago(recent)
		}, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, g, ctx := newDecisionTest(t, fakeAlgo{})
			tc.setup(w, g)
			require.NoError(t, w.ProcessMetricsPoll(ctx, nil, testNow, ""))
			require.Equal(t, tc.want, tasksOf(ctx))
			if tc.check != nil {
				tc.check(t, w, g)
			}
		})
	}
}

// An inactive worker set whose scale-down never landed is sized to 0 from its persisted applied size, whatever the
// algorithm returns; invoke groups have no worker set to size.
func TestProcessMetricsPoll_InactiveWorkerSetScalesToZeroFromAppliedSize(t *testing.T) {
	for _, tc := range []struct {
		name       string
		strategies []compute.LaunchStrategy
		applied    int32
		want       workercontrollerpb.ScalingGroupStatus
	}{
		{"worker set still up", []compute.LaunchStrategy{compute.LaunchStrategyWorkerSet}, 5, workercontrollerpb.SCALING_GROUP_STATUS_SCALING},
		{"worker set size unknown", []compute.LaunchStrategy{compute.LaunchStrategyWorkerSet}, -1, workercontrollerpb.SCALING_GROUP_STATUS_SCALING},
		{"worker set already 0", []compute.LaunchStrategy{compute.LaunchStrategyWorkerSet}, 0, workercontrollerpb.SCALING_GROUP_STATUS_IDLE},
		{"invoke", nil, 5, workercontrollerpb.SCALING_GROUP_STATUS_IDLE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, groups, ctx := newRegionalTest(t, fakeAlgo{strategies: tc.strategies, inactive: &scalingalgorithm.MetricsPollResponse{}})
			groups["west"].AppliedSize = tc.applied
			require.NoError(t, w.ProcessMetricsPoll(ctx, &scalingalgorithm.ScalingMetricsSnapshot{}, testNow, testEast))
			require.Equal(t, tc.want, groups["west"].Status)
			if tc.want == workercontrollerpb.SCALING_GROUP_STATUS_SCALING {
				require.EqualValues(t, 0, groups["west"].DesiredSize)
			}
		})
	}
}
