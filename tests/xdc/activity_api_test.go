package xdc

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/callback"
	chasmnexus "go.temporal.io/server/chasm/lib/nexusoperation"
	serverclient "go.temporal.io/server/client"
	matchingclient "go.temporal.io/server/client/matching"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/nexus/nexustest"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testcontext"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/tqid"
	historyserviceimpl "go.temporal.io/server/service/history"
	"go.temporal.io/server/service/history/hsm/nexusoperations"
	"go.temporal.io/server/service/history/tasks"
	servertemporal "go.temporal.io/server/temporal"
	"go.temporal.io/server/tests/testcore"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

type (
	ActivityFunctions func() (string, error)
	WorkflowFunction  func(context2 workflow.Context) error

	ActivityApiStateReplicationSuite struct {
		xdcBaseSuite
	}
)

func TestActivityApiStateReplicationSuite(t *testing.T) {
	s := new(ActivityApiStateReplicationSuite)
	suite.Run(t, s)
}

func (s *ActivityApiStateReplicationSuite) SetupSuite() {
	if s.dynamicConfigOverrides == nil {
		s.dynamicConfigOverrides = make(map[dynamicconfig.Key]any)
	}
	s.setupSuite()
}

func (s *ActivityApiStateReplicationSuite) SetupTest() {
	s.setupTest()
}

func (s *ActivityApiStateReplicationSuite) TearDownSuite() {
	s.tearDownSuite()
}

func (s *ActivityApiStateReplicationSuite) TestPauseActivityFailover() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	activityPausedCn := make(chan struct{})
	var activityWasPaused atomic.Bool
	var startedActivityCount atomic.Int32

	activityFunction := func() (string, error) {
		startedActivityCount.Add(1)
		if activityWasPaused.Load() == false {
			activityErr := errors.New("bad-luck-please-retry")
			return "", activityErr
		}
		s.waitForChannel(ctx, activityPausedCn)
		return "done!", nil
	}

	workflowFn := s.makeWorkflowFunc(activityFunction)

	ns := s.createGlobalNamespace()
	activeSDKClient, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[0].Host().FrontendGRPCAddress(),
		Namespace: ns,
		Logger:    log.NewSdkLogger(s.logger),
	})
	s.NoError(err)

	taskQueue := testcore.RandomizeStr("tq")
	worker1 := sdkworker.New(activeSDKClient, taskQueue, sdkworker.Options{})

	worker1.RegisterWorkflow(workflowFn)
	worker1.RegisterActivity(activityFunction)

	s.NoError(worker1.Start())
	defer worker1.Stop()

	// start a workflow
	workflowOptions := sdkclient.StartWorkflowOptions{
		ID:        testcore.RandomizeStr("wfid-" + s.T().Name()),
		TaskQueue: taskQueue,
	}

	workflowRun, err := activeSDKClient.ExecuteWorkflow(ctx, workflowOptions, workflowFn)
	s.NoError(err)

	// wait for activity to start/fail few times
	s.EventuallyWithT(func(t *assert.CollectT) {
		description, err := activeSDKClient.DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
		require.NoError(t, err)
		require.Len(t, description.GetPendingActivities(), 1)
		require.Greater(t, startedActivityCount.Load(), int32(2))
	}, 5*time.Second, 200*time.Millisecond)

	// pause the activity in cluster0
	pauseRequest := &workflowservice.PauseActivityRequest{
		Namespace: ns,
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: workflowRun.GetID(),
		},
		Activity: &workflowservice.PauseActivityRequest_Id{Id: "activity-id"},
	}
	pauseResp, err := s.clusters[0].Host().FrontendClient().PauseActivity(ctx, pauseRequest)
	s.NoError(err)
	s.NotNil(pauseResp)

	// verify activity is paused is cluster0
	s.EventuallyWithT(func(t *assert.CollectT) {
		description, err := activeSDKClient.DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
		require.NoError(t, err)
		require.Len(t, description.PendingActivities, 1)
		require.True(t, description.PendingActivities[0].Paused)
	}, 5*time.Second, 200*time.Millisecond)

	// update the activity properties in cluster0
	updateRequest := &workflowservice.UpdateActivityOptionsRequest{
		Namespace: ns,
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: workflowRun.GetID(),
		},
		Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: "activity-id"},
		ActivityOptions: &activitypb.ActivityOptions{
			RetryPolicy: &commonpb.RetryPolicy{
				InitialInterval: durationpb.New(2 * time.Second),
				MaximumAttempts: 10,
			},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"retry_policy.initial_interval", "retry_policy.maximum_attempts"}},
	}
	respUpdate, err := s.clusters[0].Host().FrontendClient().UpdateActivityOptions(ctx, updateRequest)
	s.NoError(err)
	s.NotNil(respUpdate)

	// verify activity is updated in cluster0
	s.EventuallyWithT(func(t *assert.CollectT) {
		description, err := activeSDKClient.DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
		require.NoError(t, err)
		require.NotNil(t, description.GetPendingActivities())
		if description.GetPendingActivities() != nil {
			require.Len(t, description.PendingActivities, 1)
			require.True(t, description.PendingActivities[0].Paused)
			require.Nil(t, description.PendingActivities[0].CurrentRetryInterval)
		}
	}, 5*time.Second, 200*time.Millisecond)

	// reset the activity in cluster0, while keeping it paused
	resetRequest := &workflowservice.ResetActivityRequest{
		Namespace: ns,
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: workflowRun.GetID(),
		},
		Activity:   &workflowservice.ResetActivityRequest_Id{Id: "activity-id"},
		KeepPaused: true,
	}
	resetResp, err := s.clusters[0].Host().FrontendClient().ResetActivity(ctx, resetRequest)
	s.NoError(err)
	s.NotNil(resetResp)

	// verify activity is reset, updated and paused in cluster0
	s.EventuallyWithT(func(t *assert.CollectT) {
		description, err := activeSDKClient.DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
		require.NoError(t, err)
		require.NotNil(t, description.GetPendingActivities())
		if description.GetPendingActivities() != nil {
			require.Len(t, description.PendingActivities, 1)
			require.True(t, description.PendingActivities[0].Paused)
			require.Equal(t, int32(1), description.PendingActivities[0].Attempt)
			require.Nil(t, description.PendingActivities[0].CurrentRetryInterval)
		}
	}, 5*time.Second, 200*time.Millisecond)

	// stop worker1 so cluster0 won't make any progress on the activity (just in case)
	worker1.Stop()

	// failover to standby cluster
	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)

	// get standby client
	standbyClient, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[1].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)
	s.NotNil(standbyClient)

	// verify activity is still paused in cluster1
	s.EventuallyWithT(func(t *assert.CollectT) {
		description, err := standbyClient.DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
		require.NoError(t, err)
		require.NotNil(t, description.GetPendingActivities())
		if description.GetPendingActivities() != nil {
			require.Len(t, description.PendingActivities, 1)
			require.True(t, description.PendingActivities[0].Paused)
			require.Nil(t, description.PendingActivities[0].CurrentRetryInterval)
			require.Equal(t, int32(10), description.PendingActivities[0].MaximumAttempts)
		}
	}, 5*time.Second, 200*time.Millisecond)

	// start worker2
	worker2 := sdkworker.New(standbyClient, taskQueue, sdkworker.Options{})
	worker2.RegisterWorkflow(workflowFn)
	worker2.RegisterActivity(activityFunction)
	s.NoError(worker2.Start())
	defer worker2.Stop()

	// let the activity make progress once unpaused
	activityWasPaused.Store(true)

	// unpause the activity in cluster1
	unpauseRequest := &workflowservice.UnpauseActivityRequest{
		Namespace: ns,
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: workflowRun.GetID(),
		},
		Activity: &workflowservice.UnpauseActivityRequest_Id{Id: "activity-id"},
	}
	unpauseResp, err := s.clusters[1].Host().FrontendClient().UnpauseActivity(ctx, unpauseRequest)
	s.NoError(err)
	s.NotNil(unpauseResp)

	// unblock the activity
	activityPausedCn <- struct{}{}

	// wait for activity to finish
	var out string
	err = workflowRun.Get(ctx, &out)

	s.NoError(err)
}

func (s *ActivityApiStateReplicationSuite) makeWorkflowFunc(activityFunction ActivityFunctions) WorkflowFunction {
	initialRetryInterval := 1 * time.Second
	scheduleToCloseTimeout := 30 * time.Minute
	startToCloseTimeout := 15 * time.Minute

	activityRetryPolicy := &temporal.RetryPolicy{
		InitialInterval:    initialRetryInterval,
		BackoffCoefficient: 1,
	}

	return func(ctx workflow.Context) error {

		var ret string
		err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:             "activity-id",
			DisableEagerExecution:  true,
			StartToCloseTimeout:    startToCloseTimeout,
			ScheduleToCloseTimeout: scheduleToCloseTimeout,
			RetryPolicy:            activityRetryPolicy,
		}), activityFunction).Get(ctx, &ret)
		return err
	}
}

func (s *ActivityApiStateReplicationSuite) waitForChannel(ctx context.Context, ch chan struct{}) {
	s.T().Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		s.FailNow("context timeout while waiting for channel")
	}
}

type WorkflowActivityHandoffReplicationSuite struct {
	retryClock *retryTestClock
	xdcBaseSuite
}

type WorkflowActivitySpilloverSuite struct {
	xdcBaseSuite
	spilloverGate *workflowActivitySpilloverGate
}

type workflowActivitySpilloverGate struct {
	workflowID  atomic.Pointer[string]
	activeHost  atomic.Pointer[string]
	standbySeen atomic.Bool
	first       chan workflowActivityDispatch
	second      chan workflowActivityDispatch
	release     chan struct{}
}

type workflowActivityDispatch struct {
	address string
	request *matchingservice.AddActivityTaskRequest
	err     error
}

type workflowActivityFactoryProvider struct {
	base serverclient.FactoryProvider
	gate *workflowActivitySpilloverGate
}

func (p *workflowActivityFactoryProvider) NewFactory(
	rpcFactory common.RPCFactory, monitor membership.Monitor, metricsHandler metrics.Handler,
	dc *dynamicconfig.Collection, hooks testhooks.TestHooks, shards int32, logger, throttledLogger log.Logger,
) serverclient.Factory {
	return &workflowActivityFactory{
		Factory: p.base.NewFactory(rpcFactory, monitor, metricsHandler, dc, hooks, shards, logger, throttledLogger),
		gate:    p.gate, address: rpcFactory.GetGRPCListener().Addr().String(),
	}
}

type workflowActivityFactory struct {
	serverclient.Factory
	gate    *workflowActivitySpilloverGate
	address string
}

func (f *workflowActivityFactory) NewMatchingClientWithTimeout(
	lookup serverclient.NamespaceIDToNameFunc, timeout, longPollTimeout time.Duration,
) (matchingservice.MatchingServiceClient, error) {
	matching, err := f.Factory.NewMatchingClientWithTimeout(lookup, timeout, longPollTimeout)
	if err != nil {
		return nil, err
	}
	return &workflowActivityMatching{MatchingServiceClient: matching, gate: f.gate, address: f.address}, nil
}

type workflowActivityMatching struct {
	matchingservice.MatchingServiceClient
	gate    *workflowActivitySpilloverGate
	address string
}

func (m *workflowActivityMatching) Route(partition tqid.Partition) (string, error) {
	return m.MatchingServiceClient.(matchingclient.RoutingClient).Route(partition)
}

func (m *workflowActivityMatching) NextRouteChange(partition tqid.Partition) time.Time {
	return m.MatchingServiceClient.(matchingclient.RouteChangeClient).NextRouteChange(partition)
}

func (m *workflowActivityMatching) AddActivityTask(
	ctx context.Context, request *matchingservice.AddActivityTaskRequest, opts ...grpc.CallOption,
) (*matchingservice.AddActivityTaskResponse, error) {
	id := m.gate.workflowID.Load()
	if id != nil && request.GetExecution().GetWorkflowId() == *id {
		dispatch := workflowActivityDispatch{address: m.address, request: common.CloneProto(request)}
		if m.gate.activeHost.CompareAndSwap(nil, &m.address) {
			m.gate.first <- dispatch
		}
		if *m.gate.activeHost.Load() == m.address {
			select {
			case <-m.gate.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		} else if m.gate.standbySeen.CompareAndSwap(false, true) {
			response, err := m.MatchingServiceClient.AddActivityTask(ctx, request, opts...)
			dispatch.err = err
			m.gate.second <- dispatch
			return response, err
		}
	}
	return m.MatchingServiceClient.AddActivityTask(ctx, request, opts...)
}

type retryTestClock struct {
	clock.RealTimeSource
	mu      sync.Mutex
	anchor  time.Time
	offset  time.Duration
	ceiling time.Time
}

func (c *retryTestClock) nowLocked(wall time.Time) time.Time {
	now := wall.Add(-c.offset)
	if !c.ceiling.IsZero() && now.After(c.ceiling) {
		return c.ceiling
	}
	return now
}

func (c *retryTestClock) freeze() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.anchor.IsZero() {
		c.anchor = time.Now()
		c.ceiling = c.anchor.UTC()
		return
	}
	c.ceiling = c.nowLocked(c.anchor.Add(time.Since(c.anchor)).UTC())
}

// Resume lets History time advance up to the ceiling. A zero ceiling lets time advance freely.
func (c *retryTestClock) resume(ceiling time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	wall := c.anchor.Add(time.Since(c.anchor)).UTC()
	c.offset = wall.Sub(c.nowLocked(wall))
	c.ceiling = ceiling
}

func (c *retryTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.anchor.IsZero() {
		return time.Now().UTC()
	}
	return c.nowLocked(c.anchor.Add(time.Since(c.anchor)).UTC())
}

func (c *retryTestClock) Since(t time.Time) time.Duration { return c.Now().Sub(t) }

func TestWorkflowActivityHandoffReplicationSuite(t *testing.T) {
	t.Parallel()
	s := &WorkflowActivityHandoffReplicationSuite{}
	// The subprocess owns its History clock and cannot affect parallel test suites.
	if os.Getenv("TEMPORAL_XDC_RETRY_CLOCK_TEST") != "" {
		s.retryClock = &retryTestClock{}
		originalModule := historyserviceimpl.Module
		historyserviceimpl.Module = fx.Options(originalModule, fx.Decorate(func() clock.TimeSource { return s.retryClock }))
		defer func() { historyserviceimpl.Module = originalModule }()
	}
	s.enableTransitionHistory = true
	suite.Run(t, s)
}

func (s *WorkflowActivityHandoffReplicationSuite) SetupSuite() {
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableChasm.Key():                        true,
		dynamicconfig.WorkflowActivityHandoffEnabled.Key():     true,
		chasmnexus.EnableChasmWorkflowOperations.Key():         true,
		chasmnexus.ChasmWorkflowOperationsRolloutPercent.Key(): 100,
		callback.AllowedAddresses.Key():                        []any{map[string]any{"Pattern": "*", "AllowInsecure": true}},
	}
	s.setupSuite(
		testcore.WithClusterHistoryTaskRecorder(),
		testcore.WithReplicationStreamRecorder(),
		testcore.WithDCRedirectionPolicy(config.DCRedirectionPolicy{Policy: interceptor.DCRedirectionPolicyAllAPIsForwarding}),
	)
}

func TestWorkflowActivitySpilloverSuite(t *testing.T) {
	t.Parallel()
	s := &WorkflowActivitySpilloverSuite{}
	s.enableTransitionHistory = true
	suite.Run(t, s)
}

func (s *WorkflowActivitySpilloverSuite) SetupSuite() {
	s.spilloverGate = &workflowActivitySpilloverGate{
		first: make(chan workflowActivityDispatch, 1), second: make(chan workflowActivityDispatch, 1), release: make(chan struct{}),
	}
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableChasm.Key():                    true,
		dynamicconfig.WorkflowActivityHandoffEnabled.Key(): true,
		dynamicconfig.ChasmStandbyTaskDiscardDelay.Key():   time.Second,
	}
	s.setupSuite(
		testcore.WithAdditionalServerOptions(servertemporal.WithClientFactoryProvider(&workflowActivityFactoryProvider{
			base: serverclient.NewFactoryProvider(), gate: s.spilloverGate,
		})),
		testcore.WithDCRedirectionPolicy(config.DCRedirectionPolicy{Policy: interceptor.DCRedirectionPolicyAllAPIsForwarding}),
	)
}

func (s *WorkflowActivitySpilloverSuite) SetupTest()     { s.setupTest() }
func (s *WorkflowActivitySpilloverSuite) TearDownSuite() { s.tearDownSuite() }

func (s *WorkflowActivityHandoffReplicationSuite) SetupTest()     { s.setupTest() }
func (s *WorkflowActivityHandoffReplicationSuite) TearDownSuite() { s.tearDownSuite() }

func (s *WorkflowActivitySpilloverSuite) TestStandbySpilloverWorkflowActivity() {
	t := s.T()
	ctx := testcontext.For(t, testcontext.WithTimeout(90*time.Second))
	ns := s.createGlobalNamespace()
	tv := testvars.New(t)
	workflowID := tv.WorkflowID()
	s.spilloverGate.workflowID.Store(&workflowID)
	var releaseOnce sync.Once
	defer func() {
		s.spilloverGate.workflowID.Store(nil)
		releaseOnce.Do(func() { close(s.spilloverGate.release) })
	}()
	frontend := s.clusters[0].FrontendClient()
	workflowQueue := &taskqueuepb.TaskQueue{Name: tv.TaskQueue().GetName() + "-workflow"}
	// Advance replication time on the same shard without contending for the
	// activity workflow's lease while its dispatch is being processed.
	clockWorkflowID := workflowID + "-replication-clock"
	clockRun, err := frontend.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: clockWorkflowID, WorkflowType: tv.WorkflowType(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: tv.TaskQueue().GetName() + "-clock"}, RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	started, err := frontend.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: workflowID, WorkflowType: tv.WorkflowType(), TaskQueue: workflowQueue, RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	wft, err := frontend.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: workflowQueue})
	require.NoError(t, err)
	_, err = frontend.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, TaskToken: wft.GetTaskToken(), Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
				StartToCloseTimeout: durationpb.New(time.Hour), HandoffOptions: &activitypb.HandoffOptions{},
			}},
		}},
	})
	require.NoError(t, err)
	var active, standby workflowActivityDispatch
	select {
	case active = <-s.spilloverGate.first:
	case <-ctx.Done():
		t.Fatal("active dispatch did not reach the gate")
	}
	progressCtx, stopProgress := context.WithCancel(ctx)
	defer stopProgress()
	progressErr := make(chan error, 1)
	progressDone := make(chan struct{}, 1)
	go func() {
		defer func() { progressDone <- struct{}{} }()
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			_, err := frontend.SignalWorkflowExecution(progressCtx, &workflowservice.SignalWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: clockWorkflowID, RunId: clockRun.GetRunId()},
				SignalName: "advance-replication", RequestId: uuid.NewString(),
			})
			if err != nil {
				if progressCtx.Err() == nil {
					progressErr <- err
				}
				return
			}
			select {
			case <-ticker.C:
			case <-progressCtx.Done():
				return
			}
		}
	}()
	await.Require(ctx, t, func(t *await.T) {
		standbyCtx := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
		response, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: started.GetRunId()},
		})
		require.NoError(t, err)
		require.Len(t, response.GetPendingActivities(), 1)
	}, 25*time.Second, 200*time.Millisecond)
	select {
	case standby = <-s.spilloverGate.second:
	case err = <-progressErr:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("standby did not spill the pending dispatch")
	}
	stopProgress()
	await.Rcv(t, progressDone)
	require.NoError(t, standby.err)
	hostRequest := &adminservice.DescribeHistoryHostRequest{
		Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: started.GetRunId()},
	}
	activeHost, err := s.clusters[0].AdminClient().DescribeHistoryHost(ctx, hostRequest)
	require.NoError(t, err)
	standbyHost, err := s.clusters[1].AdminClient().DescribeHistoryHost(ctx, hostRequest)
	require.NoError(t, err)
	require.Equal(t, activeHost.GetAddress(), active.address, "the first dispatch must originate on the active history host")
	require.Equal(t, standbyHost.GetAddress(), standby.address, "spillover must originate on the standby history host")
	protorequire.ProtoEqual(t, active.request.GetExecution(), standby.request.GetExecution())
	require.NotEmpty(t, standby.request.GetComponentRef())
	require.Equal(t, active.request.GetScheduledEventId(), standby.request.GetScheduledEventId())
	require.Equal(t, active.request.GetStamp(), standby.request.GetStamp())
	protorequire.ProtoEqual(t, active.request.GetTaskQueue(), standby.request.GetTaskQueue())
	releaseOnce.Do(func() { close(s.spilloverGate.release) })
	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	task, err := s.clusters[1].FrontendClient().PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: tv.TaskQueue()})
	require.NoError(t, err)
	require.Equal(t, started.GetRunId(), task.GetWorkflowExecution().GetRunId())
	_, err = s.clusters[1].FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: task.GetTaskToken()})
	require.NoError(t, err)
}

func (s *WorkflowActivityHandoffReplicationSuite) TestExistingWorkflowRejectsHistoryOnlyHandoffAdmission() {
	t := s.T()
	ctx := testcontext.For(t, testcontext.WithTimeout(90*time.Second))
	ns := s.createGlobalNamespace()
	tv := testvars.New(t)
	client := s.clusters[0].FrontendClient()
	started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(), TaskQueue: tv.TaskQueue(), RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	s.clusters[0].OverrideDynamicConfig(t, dynamicconfig.EnableTransitionHistory, []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: ns}, Value: false,
	}})
	workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
	})
	require.NoError(t, err)
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, TaskToken: workflowTask.GetTaskToken(), Identity: tv.WorkerIdentity(),
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
				ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
					StartToCloseTimeout: durationpb.New(time.Hour), HandoffOptions: &activitypb.HandoffOptions{},
				},
			},
		}},
	})
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.ErrorContains(t, err, "requires state-based replication")
	description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()},
	})
	require.NoError(t, err)
	require.Empty(t, description.GetPendingActivities())
}

func (s *WorkflowActivityHandoffReplicationSuite) TestHandoffStateBeforeFailover() {
	for _, tc := range []struct {
		name          string
		handedOff     bool
		removeOptions bool
	}{
		{name: "before handoff"},
		{name: "after handoff", handedOff: true},
		{name: "after options removal", handedOff: true, removeOptions: true},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			ctx := testcontext.For(t, testcontext.WithTimeout(90*time.Second))
			ns := s.createGlobalNamespace()
			tv := testvars.New(t)
			client := s.clusters[0].FrontendClient()
			namespaceInfo, err := client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
			require.NoError(t, err)
			namespaceID := namespaceInfo.GetNamespaceInfo().GetId()
			workflowQueue := &taskqueuepb.TaskQueue{Name: tv.TaskQueue().GetName() + "-workflow"}
			started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: ns, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(), TaskQueue: workflowQueue, RequestId: uuid.NewString(),
			})
			require.NoError(t, err)
			workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: ns, TaskQueue: workflowQueue, Identity: tv.WorkerIdentity(),
			})
			require.NoError(t, err)
			_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: ns, TaskToken: workflowTask.GetTaskToken(), Identity: tv.WorkerIdentity(),
				Commands: []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
						ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
							ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
							StartToCloseTimeout: durationpb.New(time.Hour), HeartbeatTimeout: durationpb.New(time.Minute), HandoffOptions: &activitypb.HandoffOptions{},
						},
					},
				}},
			})
			require.NoError(t, err)
			task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
				Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
			})
			require.NoError(t, err)
			require.NotEmpty(t, task.GetTaskToken())
			if tc.handedOff {
				_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
					Namespace: ns, TaskToken: task.GetTaskToken(),
				})
				require.NoError(t, err)
				_, err = client.RecordActivityTaskHeartbeat(ctx, &workflowservice.RecordActivityTaskHeartbeatRequest{
					Namespace: ns, TaskToken: task.GetTaskToken(), Details: payloads.EncodeString("replicated heartbeat"),
				})
				require.NoError(t, err)
			}
			updatedOptions := &activitypb.ActivityOptions{}
			if !tc.removeOptions {
				updatedOptions.HandoffOptions = &activitypb.HandoffOptions{HandoffToCloseTimeout: durationpb.New(30 * time.Minute)}
			}
			_, err = client.UpdateActivityOptions(ctx, &workflowservice.UpdateActivityOptionsRequest{
				Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()},
				Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: tv.ActivityID()},
				ActivityOptions: updatedOptions,
				UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"handoff_options"}},
			})
			require.NoError(t, err)
			// An ordinary timeout update must not turn a CHASM activity into a legacy activity.
			timeoutUpdate, err := client.UpdateActivityOptions(ctx, &workflowservice.UpdateActivityOptionsRequest{
				Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()},
				Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: tv.ActivityID()},
				ActivityOptions: &activitypb.ActivityOptions{StartToCloseTimeout: durationpb.New(2 * time.Hour)},
				UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"start_to_close_timeout"}},
			})
			require.NoError(t, err)
			require.Equal(t, 2*time.Hour, timeoutUpdate.GetActivityOptions().GetStartToCloseTimeout().AsDuration())
			describe := &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()},
			}
			persistedRequest := &persistence.GetWorkflowExecutionRequest{
				ShardID:     common.WorkflowIDToHistoryShard(namespaceID, tv.WorkflowID(), s.numHistoryShards),
				NamespaceID: namespaceID, WorkflowID: tv.WorkflowID(), RunID: started.GetRunId(), ArchetypeID: chasm.WorkflowArchetypeID,
			}
			timerSchedules := func(test require.TestingT, nodes map[string]*persistencespb.ChasmNode) []string {
				var schedules []string
				for encodedPath, node := range nodes {
					path, err := chasm.DefaultPathEncoder.Decode(encodedPath)
					require.NoError(test, err)
					if len(path) < 2 || path[0] != "Activities" {
						continue
					}
					for _, timer := range node.GetMetadata().GetComponentAttributes().GetPureTasks() {
						schedules = append(schedules, fmt.Sprintf("%s/%d/%s", encodedPath, timer.GetTypeId(), timer.GetScheduledTime().AsTime().UTC().Format(time.RFC3339Nano)))
					}
				}
				slices.Sort(schedules)
				return schedules
			}
			activeState, err := s.clusters[0].ExecutionManager().GetWorkflowExecution(ctx, persistedRequest)
			require.NoError(t, err)
			require.Len(t, activeState.State.ActivityInfos, 1)
			var scheduledID int64
			for _, info := range activeState.State.ActivityInfos {
				scheduledID = info.GetScheduledEventId()
				require.Zero(t, info.GetStartToCloseTimeout().AsDuration())
				require.Zero(t, info.GetScheduleToCloseTimeout().AsDuration())
			}
			activityPath := fmt.Sprintf("Activities#%d", scheduledID)
			require.Contains(t, activeState.State.ChasmNodes, activityPath, "options update must preserve the CHASM activity")
			activeTimers := timerSchedules(t, activeState.State.ChasmNodes)
			require.NotEmpty(t, activeTimers, "the active activity must have scheduled timers")
			before, err := client.DescribeWorkflowExecution(ctx, describe)
			require.NoError(t, err)
			require.Len(t, before.GetPendingActivities(), 1)
			require.Equal(t, tc.handedOff, before.GetPendingActivities()[0].GetHandedOff())
			if tc.handedOff {
				protorequire.ProtoEqual(t, payloads.EncodeString("replicated heartbeat"), before.GetPendingActivities()[0].GetHeartbeatDetails())
			}
			if tc.removeOptions {
				require.Nil(t, before.GetPendingActivities()[0].GetActivityOptions().GetHandoffOptions())
			} else {
				require.Equal(t, 30*time.Minute, before.GetPendingActivities()[0].GetActivityOptions().GetHandoffOptions().GetHandoffToCloseTimeout().AsDuration())
			}
			await.Require(ctx, t, func(t *await.T) {
				standbyCtx := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
				replicated, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, describe)
				require.NoError(t, err)
				require.Len(t, replicated.GetPendingActivities(), 1)
				require.Equal(t, tc.handedOff, replicated.GetPendingActivities()[0].GetHandedOff())
				protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetHandoffTime(), replicated.GetPendingActivities()[0].GetHandoffTime())
				protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetHeartbeatDetails(), replicated.GetPendingActivities()[0].GetHeartbeatDetails())
				protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetLastHeartbeatTime(), replicated.GetPendingActivities()[0].GetLastHeartbeatTime())
				protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetLastStartedTime(), replicated.GetPendingActivities()[0].GetLastStartedTime())
				require.Equal(t, before.GetPendingActivities()[0].GetAttempt(), replicated.GetPendingActivities()[0].GetAttempt())
				require.Equal(t, before.GetPendingActivities()[0].GetHandoffAttempt(), replicated.GetPendingActivities()[0].GetHandoffAttempt())
				protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetActivityOptions().GetHandoffOptions(), replicated.GetPendingActivities()[0].GetActivityOptions().GetHandoffOptions())
				persisted, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(t.Context(), persistedRequest)
				require.NoError(t, err)
				require.Len(t, persisted.State.ActivityInfos, 1)
				for _, info := range persisted.State.ActivityInfos {
					require.Equal(t, tv.ActivityID(), info.GetActivityId())
					require.Equal(t, scheduledID, info.GetScheduledEventId())
					require.Zero(t, info.GetStartToCloseTimeout().AsDuration())
					require.Zero(t, info.GetScheduleToCloseTimeout().AsDuration())
				}
				require.Contains(t, persisted.State.ChasmNodes, activityPath, "replication must preserve the CHASM activity")
				history, err := s.clusters[1].FrontendClient().GetWorkflowExecutionHistory(standbyCtx, &workflowservice.GetWorkflowExecutionHistoryRequest{
					Namespace: ns, Execution: describe.GetExecution(),
				})
				require.NoError(t, err)
				var scheduled bool
				for _, event := range history.GetHistory().GetEvents() {
					if event.GetEventId() == scheduledID {
						require.NotNil(t, event.GetActivityTaskScheduledEventAttributes().GetHandoffOptions())
						scheduled = true
					}
				}
				require.True(t, scheduled, "standby history must contain the projected activity's schedule event")
				require.Equal(t, activeTimers, timerSchedules(t, persisted.State.ChasmNodes), "standby must preserve logical timer deadlines")
				var childExists bool
				for encodedPath := range persisted.State.ChasmNodes {
					path, err := chasm.DefaultPathEncoder.Decode(encodedPath)
					require.NoError(t, err)
					childExists = childExists || (len(path) > 1 && path[0] == "Activities")
				}
				require.True(t, childExists, "standby must contain the replicated activity child")
			}, 15*time.Second, 100*time.Millisecond)
			if !tc.handedOff {
				recorder := s.clusters[0].GetReplicationStreamRecorder()
				require.NotNil(t, recorder)
				hasActivityNode := func(test require.TestingT, nodes map[string]*persistencespb.ChasmNode) bool {
					for encodedPath := range nodes {
						path, err := chasm.DefaultPathEncoder.Decode(encodedPath)
						require.NoError(test, err)
						if len(path) > 1 && path[0] == "Activities" {
							return true
						}
					}
					return false
				}
				await.Require(ctx, t, func(t *await.T) {
					var found bool
					for _, message := range recorder.GetMessages() {
						if message.Direction != testcore.DirectionServerSend {
							continue
						}
						response := testcore.ExtractReplicationMessages(message.Request)
						for _, replicationTask := range response.GetReplicationTasks() {
							artifact := replicationTask.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact()
							if artifact == nil || len(artifact.GetEventBatches()) == 0 {
								continue
							}
							mutation := artifact.GetSyncWorkflowStateMutationAttributes().GetStateMutation()
							if mutation != nil && mutation.GetExecutionInfo().GetWorkflowId() == tv.WorkflowID() &&
								len(mutation.GetUpdatedActivityInfos()) > 0 && hasActivityNode(t, mutation.GetUpdatedChasmNodes()) {
								found = true
							}
							snapshot := artifact.GetSyncWorkflowStateSnapshotAttributes().GetState()
							if snapshot != nil && snapshot.GetExecutionInfo().GetWorkflowId() == tv.WorkflowID() &&
								len(snapshot.GetActivityInfos()) > 0 && hasActivityNode(t, snapshot.GetChasmNodes()) {
								found = true
							}
						}
					}
					require.True(t, found, "replication must carry history, the activity projection and CHASM nodes together")
				}, 15*time.Second, 100*time.Millisecond)
			}
			if !tc.handedOff {
				standbyCtx := metadata.AppendToOutgoingContext(ctx, interceptor.DCRedirectionContextHeaderName, "false")
				_, err = s.clusters[1].FrontendClient().RespondActivityTaskHandoff(standbyCtx, &workflowservice.RespondActivityTaskHandoffRequest{
					Namespace: ns, TaskToken: task.GetTaskToken(),
				})
				require.ErrorAs(t, err, new(*serviceerror.NamespaceNotActive))
				standby, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, describe)
				require.NoError(t, err)
				require.Len(t, standby.GetPendingActivities(), 1)
				require.False(t, standby.GetPendingActivities()[0].GetHandedOff(), "a request to standby must not advance the activity")
			}
			standbyTaskRecorder := s.clusters[1].GetHistoryTaskRecorder()
			require.NotNil(t, standbyTaskRecorder)
			priorTransfers := len(standbyTaskRecorder.GetAllRecordedTasks()[tasks.CategoryTransfer])
			s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
			if tc.handedOff {
				_, err = s.clusters[1].AdminClient().RefreshWorkflowTasks(ctx, &adminservice.RefreshWorkflowTasksRequest{
					NamespaceId: namespaceID, Execution: describe.GetExecution(), ArchetypeId: chasm.WorkflowArchetypeID,
				})
				require.NoError(t, err)
				for _, record := range standbyTaskRecorder.GetAllRecordedTasks()[tasks.CategoryTransfer][priorTransfers:] {
					if record.WorkflowID != tv.WorkflowID() || record.RunID != started.GetRunId() {
						continue
					}
					if task, ok := record.Task.(*tasks.ChasmTask); ok {
						require.NotEqual(t, chasm.GenerateTypeID(chasm.FullyQualifiedName("activity", "dispatch")), task.Info.GetTypeId(), "failover and task refresh must not redispatch a handed-off activity")
					}
				}
			}
			newActiveState, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(ctx, persistedRequest)
			require.NoError(t, err)
			require.Contains(t, newActiveState.State.ChasmNodes, activityPath, "failover must preserve the CHASM activity")
			require.Contains(t, newActiveState.State.ActivityInfos, scheduledID)
			require.Zero(t, newActiveState.State.ActivityInfos[scheduledID].GetStartToCloseTimeout().AsDuration())
			require.Zero(t, newActiveState.State.ActivityInfos[scheduledID].GetScheduleToCloseTimeout().AsDuration())
			require.Equal(t, activeTimers, timerSchedules(t, newActiveState.State.ChasmNodes), "failover must preserve logical timer deadlines")
			after, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(ctx, describe)
			require.NoError(t, err)
			require.Len(t, after.GetPendingActivities(), 1)
			require.Equal(t, before.GetPendingActivities()[0].GetHandedOff(), after.GetPendingActivities()[0].GetHandedOff(), "failover must preserve the handoff state")
			protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetActivityOptions().GetHandoffOptions(), after.GetPendingActivities()[0].GetActivityOptions().GetHandoffOptions())
			protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetHandoffTime(), after.GetPendingActivities()[0].GetHandoffTime())
			protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetHeartbeatDetails(), after.GetPendingActivities()[0].GetHeartbeatDetails())
			protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetLastHeartbeatTime(), after.GetPendingActivities()[0].GetLastHeartbeatTime())
			protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetLastStartedTime(), after.GetPendingActivities()[0].GetLastStartedTime())
			require.Equal(t, before.GetPendingActivities()[0].GetAttempt(), after.GetPendingActivities()[0].GetAttempt())
			require.Equal(t, before.GetPendingActivities()[0].GetHandoffAttempt(), after.GetPendingActivities()[0].GetHandoffAttempt())
			if tc.handedOff && !tc.removeOptions {
				_, err = s.clusters[1].FrontendClient().RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
					Namespace: ns, TaskToken: task.GetTaskToken(),
				})
				require.NoError(t, err)
				replayed, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(ctx, describe)
				require.NoError(t, err)
				require.Len(t, replayed.GetPendingActivities(), 1)
				protorequire.ProtoEqual(t, before.GetPendingActivities()[0].GetHandoffTime(), replayed.GetPendingActivities()[0].GetHandoffTime())
			}
			if !tc.handedOff {
				_, err = s.clusters[1].FrontendClient().RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
					Namespace: ns, TaskToken: task.GetTaskToken(),
				})
				require.NoError(t, err)
			}
			_, err = s.clusters[1].FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: ns, TaskToken: task.GetTaskToken(),
			})
			require.NoError(t, err)
			await.Require(ctx, t, func(t *await.T) {
				persisted, err := s.clusters[0].ExecutionManager().GetWorkflowExecution(t.Context(), persistedRequest)
				require.NoError(t, err)
				for encodedPath := range persisted.State.ChasmNodes {
					path, err := chasm.DefaultPathEncoder.Decode(encodedPath)
					require.NoError(t, err)
					require.False(t, len(path) > 1 && path[0] == "Activities", "closed child must be deleted on standby")
				}
				require.Empty(t, persisted.State.ActivityInfos)
			}, 15*time.Second, 100*time.Millisecond)
		})
	}
}

// activityOwnsRecordedTimer matches a side-effect task by path or a tree-wide
// pure timer by the scheduled time of a logical timer on the Activity.
func activityOwnsRecordedTimer(t require.TestingT, task tasks.Task, nodes map[string]*persistencespb.ChasmNode, scheduledID int64) bool {
	wantPath := []string{"Activities", fmt.Sprint(scheduledID)}
	switch timer := task.(type) {
	case *tasks.ChasmTask:
		return len(timer.Info.GetPath()) >= len(wantPath) && slices.Equal(timer.Info.GetPath()[:len(wantPath)], wantPath)
	case *tasks.ChasmTaskPure:
		for encodedPath, node := range nodes {
			path, err := chasm.DefaultPathEncoder.Decode(encodedPath)
			require.NoError(t, err)
			if len(path) < len(wantPath) || !slices.Equal(path[:len(wantPath)], wantPath) {
				continue
			}
			for _, logicalTimer := range node.GetMetadata().GetComponentAttributes().GetPureTasks() {
				// History rounds physical timer visibility up to the persistence precision.
				expected := logicalTimer.GetScheduledTime().AsTime().Add(common.ScheduledTaskMinPrecision).Truncate(common.ScheduledTaskMinPrecision)
				if timer.GetVisibilityTime().Equal(expected) {
					return true
				}
			}
		}
	default:
	}
	return false
}

func (s *WorkflowActivityHandoffReplicationSuite) TestScheduledActivityDispatchAfterFailover() {
	t := s.T()
	ctx := testcontext.For(t, testcontext.WithTimeout(90*time.Second))
	for _, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(t, dynamicconfig.WorkflowPauseEnabled, true)
	}
	ns := s.createGlobalNamespace()
	tv := testvars.New(t)
	client := s.clusters[0].FrontendClient()
	namespaceInfo, err := client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	workflowQueue := &taskqueuepb.TaskQueue{Name: tv.TaskQueue().GetName() + "-workflow"}
	started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(), TaskQueue: workflowQueue, RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	wft, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: workflowQueue})
	require.NoError(t, err)
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, TaskToken: wft.GetTaskToken(), Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
				StartToCloseTimeout: durationpb.New(time.Hour), ScheduleToCloseTimeout: durationpb.New(2 * time.Hour), HandoffOptions: &activitypb.HandoffOptions{},
			}},
		}},
	})
	require.NoError(t, err)
	execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()}
	await.Require(ctx, t, func(t *await.T) {
		standbyCtx := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
		description, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, &workflowservice.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution})
		require.NoError(t, err)
		require.Len(t, description.GetPendingActivities(), 1)
		require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, description.GetPendingActivities()[0].GetState())
	}, 15*time.Second, 100*time.Millisecond)
	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	recorder := s.clusters[1].GetHistoryTaskRecorder()
	require.NotNil(t, recorder)
	priorTimers := len(recorder.GetAllRecordedTasks()[tasks.CategoryTimer])
	_, err = s.clusters[1].AdminClient().RefreshWorkflowTasks(ctx, &adminservice.RefreshWorkflowTasksRequest{
		NamespaceId: namespaceInfo.GetNamespaceInfo().GetId(), Execution: execution, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	require.NoError(t, err)
	persisted, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{
		ShardID:     common.WorkflowIDToHistoryShard(namespaceInfo.GetNamespaceInfo().GetId(), tv.WorkflowID(), s.numHistoryShards),
		NamespaceID: namespaceInfo.GetNamespaceInfo().GetId(), WorkflowID: tv.WorkflowID(), RunID: started.GetRunId(), ArchetypeID: chasm.WorkflowArchetypeID,
	})
	require.NoError(t, err)
	require.Len(t, persisted.State.ActivityInfos, 1)
	var scheduledID int64
	for id := range persisted.State.ActivityInfos {
		scheduledID = id
	}
	var recoveredTimers int
	for _, record := range recorder.GetAllRecordedTasks()[tasks.CategoryTimer][priorTimers:] {
		if record.WorkflowID == tv.WorkflowID() && record.RunID == started.GetRunId() &&
			activityOwnsRecordedTimer(t, record.Task, persisted.State.ChasmNodes, scheduledID) {
			recoveredTimers++
		}
	}
	require.Positive(t, recoveredTimers, "refresh must regenerate a CHASM timer on the new active")
	captured := make(chan *historyservice.RecordActivityTaskStartedRequest, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	var intercepted atomic.Bool
	removeFault := s.clusters[1].Host().GetGRPCFaultGenerator().RegisterRequestCallback(
		grpcfaults.Scope{NamespaceID: namespace.ID(namespaceInfo.GetNamespaceInfo().GetId())},
		func(ctx context.Context, _ string, req any) *grpcfaults.Outcome {
			start, ok := req.(*historyservice.RecordActivityTaskStartedRequest)
			if !ok || start.GetWorkflowExecution().GetWorkflowId() != tv.WorkflowID() || !intercepted.CompareAndSwap(false, true) {
				return nil
			}
			captured <- common.CloneProto(start)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		})
	defer removeFault()
	type pollResult struct {
		task *workflowservice.PollActivityTaskQueueResponse
		err  error
	}
	result := make(chan pollResult, 1)
	go func() {
		task, err := s.clusters[1].FrontendClient().PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: tv.TaskQueue()})
		result <- pollResult{task: task, err: err}
	}()
	stale := await.Rcv(t, captured)
	_, err = s.clusters[1].FrontendClient().PauseWorkflowExecution(ctx, &workflowservice.PauseWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	_, err = s.clusters[1].FrontendClient().UnpauseWorkflowExecution(ctx, &workflowservice.UnpauseWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	_, err = s.clusters[1].HistoryClient().RecordActivityTaskStarted(ctx, stale)
	require.ErrorContains(t, err, "activity attempt stamp mismatch")
	releaseOnce.Do(func() { close(release) })
	outcome := await.Rcv(t, result)
	require.NoError(t, outcome.err)
	task := outcome.task
	token, err := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
	require.NoError(t, err)
	require.NotEmpty(t, token.GetComponentRef())
	_, err = s.clusters[1].FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: task.GetTaskToken()})
	require.NoError(t, err)
}

func (s *WorkflowActivityHandoffReplicationSuite) TestDispatchValidityBeforeFailover() {
	for _, tc := range []struct {
		name       string
		invalidate bool
	}{{name: "current"}, {name: "invalidated", invalidate: true}} {
		s.Run(tc.name, func() {
			t := s.T()
			ctx := testcontext.For(t, testcontext.WithTimeout(90*time.Second))
			for _, cluster := range s.clusters {
				cluster.OverrideDynamicConfig(t, dynamicconfig.WorkflowPauseEnabled, true)
			}
			ns := s.createGlobalNamespace()
			tv := testvars.New(t)
			client := s.clusters[0].FrontendClient()
			namespaceInfo, err := client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
			require.NoError(t, err)
			workflowQueue := &taskqueuepb.TaskQueue{Name: tv.TaskQueue().GetName() + "-workflow"}
			started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: ns, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(), TaskQueue: workflowQueue, RequestId: uuid.NewString(),
			})
			require.NoError(t, err)
			wft, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: workflowQueue})
			require.NoError(t, err)
			_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: ns, TaskToken: wft.GetTaskToken(), Commands: []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
						StartToCloseTimeout: durationpb.New(time.Hour), ScheduleToCloseTimeout: durationpb.New(2 * time.Hour), HandoffOptions: &activitypb.HandoffOptions{},
					}},
				}},
			})
			require.NoError(t, err)
			captured := make(chan *historyservice.RecordActivityTaskStartedRequest, 1)
			var intercepted atomic.Bool
			removeFault := s.clusters[0].Host().GetGRPCFaultGenerator().RegisterRequestCallback(
				grpcfaults.Scope{NamespaceID: namespace.ID(namespaceInfo.GetNamespaceInfo().GetId())},
				func(_ context.Context, _ string, req any) *grpcfaults.Outcome {
					start, ok := req.(*historyservice.RecordActivityTaskStartedRequest)
					if !ok || start.GetWorkflowExecution().GetWorkflowId() != tv.WorkflowID() {
						return nil
					}
					if intercepted.CompareAndSwap(false, true) {
						captured <- common.CloneProto(start)
					}
					return &grpcfaults.Outcome{Error: serviceerror.NewUnavailable("hold activity pickup")}
				})
			defer removeFault()
			pollCtx, cancelPoll := context.WithCancel(ctx)
			defer cancelPoll()
			pollCtx = metadata.AppendToOutgoingContext(pollCtx, interceptor.DCRedirectionContextHeaderName, "false")
			pollDone := make(chan struct{})
			go func() {
				defer close(pollDone)
				_, _ = client.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: tv.TaskQueue()})
			}()
			stale := await.Rcv(t, captured)
			cancelPoll()
			<-pollDone
			if tc.invalidate {
				_, err = client.PauseWorkflowExecution(ctx, &workflowservice.PauseWorkflowExecutionRequest{
					Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), RequestId: uuid.NewString(),
				})
				require.NoError(t, err)
				_, err = client.UnpauseWorkflowExecution(ctx, &workflowservice.UnpauseWorkflowExecutionRequest{
					Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), RequestId: uuid.NewString(),
				})
				require.NoError(t, err)
			}
			persistedRequest := &persistence.GetWorkflowExecutionRequest{
				ShardID:     common.WorkflowIDToHistoryShard(namespaceInfo.GetNamespaceInfo().GetId(), tv.WorkflowID(), s.numHistoryShards),
				NamespaceID: namespaceInfo.GetNamespaceInfo().GetId(), WorkflowID: tv.WorkflowID(), RunID: started.GetRunId(), ArchetypeID: chasm.WorkflowArchetypeID,
			}
			active, err := s.clusters[0].ExecutionManager().GetWorkflowExecution(ctx, persistedRequest)
			require.NoError(t, err)
			var activityPath string
			for encoded := range active.State.ChasmNodes {
				path, err := chasm.DefaultPathEncoder.Decode(encoded)
				require.NoError(t, err)
				if len(path) == 2 && path[0] == "Activities" {
					activityPath = encoded
				}
			}
			require.NotEmpty(t, activityPath)
			await.Require(ctx, t, func(t *await.T) {
				standby, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(t.Context(), persistedRequest)
				require.NoError(t, err)
				require.Contains(t, standby.State.ChasmNodes, activityPath)
				activeNode := active.State.ChasmNodes[activityPath]
				standbyNode := standby.State.ChasmNodes[activityPath]
				protorequire.ProtoEqual(t, activeNode.GetData(), standbyNode.GetData())
				protorequire.ProtoEqual(t, activeNode.GetMetadata().GetInitialVersionedTransition(), standbyNode.GetMetadata().GetInitialVersionedTransition())
				protorequire.ProtoEqual(t, activeNode.GetMetadata().GetLastUpdateVersionedTransition(), standbyNode.GetMetadata().GetLastUpdateVersionedTransition())
				require.Equal(t, activeNode.GetMetadata().GetComponentAttributes().GetTypeId(), standbyNode.GetMetadata().GetComponentAttributes().GetTypeId())
			}, 15*time.Second, 100*time.Millisecond)
			s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
			if !tc.invalidate {
				description, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
					Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()},
				})
				require.NoError(t, err)
				require.Len(t, description.GetPendingActivities(), 1)
				require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, description.GetPendingActivities()[0].GetState())
			}
			_, err = s.clusters[1].HistoryClient().RecordActivityTaskStarted(ctx, stale)
			if tc.invalidate {
				require.ErrorContains(t, err, "activity attempt stamp mismatch")
			} else {
				require.NoError(t, err, "a current dispatch must remain valid after failover")
			}
		})
	}
}

func (s *WorkflowActivityHandoffReplicationSuite) TestMixedOwnerFailover() {
	t := s.T()
	ctx := testcontext.For(t, testcontext.WithTimeout(90*time.Second))
	ns := s.createGlobalNamespace()
	tv := testvars.New(t)
	client := s.clusters[0].FrontendClient()
	nexusStarted := make(chan struct{}, 1)
	listenAddr := nexustest.AllocListenAddress()
	nexustest.NewNexusServer(t, listenAddr, nexustest.Handler{
		OnStartOperation: func(context.Context, string, string, *nexus.LazyValue, nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			select {
			case nexusStarted <- struct{}{}:
			default:
			}
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "pending"}, nil
		},
	})
	endpointName := testcore.RandomizedNexusEndpoint(t.Name())
	for _, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(t, nexusoperations.CallbackURLTemplate,
			"http://"+cluster.Host().FrontendHTTPAddress()+"/namespaces/{{.NamespaceName}}/nexus/callback")
		_, err := cluster.OperatorClient().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{Name: endpointName, Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_External_{External: &nexuspb.EndpointTarget_External{Url: "http://" + listenAddr}},
			}},
		})
		require.NoError(t, err)
	}
	workflowQueue := &taskqueuepb.TaskQueue{Name: tv.TaskQueue().GetName() + "-workflow"}
	legacyQueue := &taskqueuepb.TaskQueue{Name: tv.TaskQueue().GetName() + "-legacy"}
	started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(), TaskQueue: workflowQueue, RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: ns, TaskQueue: workflowQueue, Identity: tv.WorkerIdentity(),
	})
	require.NoError(t, err)
	newCommand := func(id string, queue *taskqueuepb.TaskQueue, options *activitypb.HandoffOptions) *commandpb.Command {
		return &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
				ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: id, ActivityType: tv.ActivityType(), TaskQueue: queue,
					StartToCloseTimeout: durationpb.New(time.Hour), HandoffOptions: options,
				},
			},
		}
	}
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, TaskToken: workflowTask.GetTaskToken(), Identity: tv.WorkerIdentity(),
		Commands: []*commandpb.Command{
			newCommand("chasm", tv.TaskQueue(), &activitypb.HandoffOptions{}),
			newCommand("mutable", legacyQueue, nil),
			{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint: endpointName, Service: "service", Operation: "pending", ScheduleToCloseTimeout: durationpb.New(time.Hour),
				},
			}},
		},
	})
	require.NoError(t, err)
	select {
	case <-nexusStarted:
	case <-ctx.Done():
		t.Fatal("Nexus operation did not start")
	}
	namespaceInfo, err := client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	describe := &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()},
	}
	history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: ns, Execution: describe.GetExecution(),
	})
	require.NoError(t, err)
	scheduledIDs := make(map[string]int64)
	for _, event := range history.GetHistory().GetEvents() {
		if attributes := event.GetActivityTaskScheduledEventAttributes(); attributes != nil {
			scheduledIDs[attributes.GetActivityId()] = event.GetEventId()
		}
	}
	require.Len(t, scheduledIDs, 2)
	refresh := &adminservice.RefreshWorkflowTasksRequest{
		NamespaceId: namespaceInfo.GetNamespaceInfo().GetId(), Execution: describe.GetExecution(), ArchetypeId: chasm.WorkflowArchetypeID,
	}
	persistedRequest := &persistence.GetWorkflowExecutionRequest{
		ShardID:     common.WorkflowIDToHistoryShard(namespaceInfo.GetNamespaceInfo().GetId(), tv.WorkflowID(), s.numHistoryShards),
		NamespaceID: namespaceInfo.GetNamespaceInfo().GetId(), WorkflowID: tv.WorkflowID(), RunID: started.GetRunId(), ArchetypeID: chasm.WorkflowArchetypeID,
	}
	beforeRefresh, err := s.clusters[0].ExecutionManager().GetWorkflowExecution(ctx, persistedRequest)
	require.NoError(t, err)
	require.NotEmpty(t, beforeRefresh.State.GetExecutionInfo().GetTransitionHistory(), "the workflow must have transition history before refresh")
	recorder := s.clusters[0].GetHistoryTaskRecorder()
	require.NotNil(t, recorder)
	priorTasks := len(recorder.GetAllRecordedTasks()[tasks.CategoryTransfer])
	_, err = s.clusters[0].AdminClient().RefreshWorkflowTasks(ctx, refresh)
	require.NoError(t, err)
	afterRefresh, err := s.clusters[0].ExecutionManager().GetWorkflowExecution(ctx, persistedRequest)
	require.NoError(t, err)
	require.NotEmpty(t, afterRefresh.State.GetExecutionInfo().GetTransitionHistory(), "task refresh must preserve transition history")
	newTasks := recorder.GetAllRecordedTasks()[tasks.CategoryTransfer][priorTasks:]
	var legacyDispatches, chasmLegacyDispatches, chasmTasks int
	for _, record := range newTasks {
		if record.WorkflowID != tv.WorkflowID() || record.RunID != started.GetRunId() {
			continue
		}
		switch task := record.Task.(type) {
		case *tasks.ActivityTask:
			if task.ScheduledEventID == scheduledIDs["mutable"] {
				legacyDispatches++
			}
			if task.ScheduledEventID == scheduledIDs["chasm"] {
				chasmLegacyDispatches++
			}
		case *tasks.ChasmTask:
			chasmTasks++
		default:
			continue
		}
	}
	require.Positive(t, legacyDispatches, "refresh must regenerate the mutable-state activity task")
	require.Zero(t, chasmLegacyDispatches, "refresh must not generate a legacy task for the CHASM activity")
	require.Positive(t, chasmTasks, "refresh must regenerate a CHASM task")
	poll := func(queue *taskqueuepb.TaskQueue) *workflowservice.PollActivityTaskQueueResponse {
		t.Helper()
		task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace: ns, TaskQueue: queue, Identity: tv.WorkerIdentity(),
		})
		require.NoError(t, err)
		require.NotEmpty(t, task.GetTaskToken())
		return task
	}
	chasmTask := poll(tv.TaskQueue())
	legacyTask := poll(legacyQueue)
	chasmToken, err := tasktoken.NewSerializer().Deserialize(chasmTask.GetTaskToken())
	require.NoError(t, err)
	require.NotEmpty(t, chasmToken.GetComponentRef(), "CHASM activity must dispatch with its persisted owner")
	legacyToken, err := tasktoken.NewSerializer().Deserialize(legacyTask.GetTaskToken())
	require.NoError(t, err)
	require.Empty(t, legacyToken.GetComponentRef(), "mutable-state activity must dispatch with its persisted owner")
	_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
		Namespace: ns, TaskToken: chasmTask.GetTaskToken(),
	})
	require.NoError(t, err)
	_, err = s.clusters[0].AdminClient().RefreshWorkflowTasks(ctx, refresh)
	require.NoError(t, err)
	await.Require(ctx, t, func(t *await.T) {
		standbyCtx := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
		resp, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, describe)
		require.NoError(t, err)
		require.Len(t, resp.GetPendingActivities(), 2)
		byID := make(map[string]*workflowpb.PendingActivityInfo)
		for _, info := range resp.GetPendingActivities() {
			byID[info.GetActivityId()] = info
		}
		require.NotNil(t, byID["chasm"])
		require.NotNil(t, byID["mutable"])
		require.True(t, byID["chasm"].GetHandedOff())
		require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_STARTED, byID["mutable"].GetState())
		require.Len(t, resp.GetPendingNexusOperations(), 1)
		require.Equal(t, "pending", resp.GetPendingNexusOperations()[0].GetOperation())
		persisted, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(t.Context(), persistedRequest)
		require.NoError(t, err)
		var nexusChildExists bool
		for encodedPath := range persisted.State.ChasmNodes {
			path, err := chasm.DefaultPathEncoder.Decode(encodedPath)
			require.NoError(t, err)
			nexusChildExists = nexusChildExists || (len(path) > 1 && path[0] == "Operations")
		}
		require.True(t, nexusChildExists, "the unrelated Nexus operation must be CHASM-owned on standby")
	}, 15*time.Second, 100*time.Millisecond)
	standbyRecorder := s.clusters[1].GetHistoryTaskRecorder()
	require.NotNil(t, standbyRecorder)
	projectionTransfers := len(standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTransfer])
	projectionTimers := len(standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTimer])
	_, err = client.PauseActivityExecution(ctx, &workflowservice.PauseActivityExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), ActivityId: "chasm", RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	await.Require(ctx, t, func(t *await.T) {
		persisted, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(t.Context(), persistedRequest)
		require.NoError(t, err)
		info := persisted.State.ActivityInfos[scheduledIDs["chasm"]]
		require.NotNil(t, info)
		require.True(t, info.GetPaused(), "the CHASM activity's mutable-state projection must reach standby")
		standbyCtx := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
		description, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, describe)
		require.NoError(t, err)
		var found bool
		for _, pending := range description.GetPendingActivities() {
			if pending.GetActivityId() == "chasm" {
				found = true
				require.True(t, pending.GetPaused())
				require.True(t, pending.GetHandedOff())
				require.Equal(t, chasmTask.GetAttempt(), pending.GetAttempt())
				require.Equal(t, chasmTask.GetHandoffAttempt(), pending.GetHandoffAttempt())
			}
		}
		require.True(t, found)
	}, 15*time.Second, 100*time.Millisecond)
	for _, record := range standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTransfer][projectionTransfers:] {
		if record.WorkflowID == tv.WorkflowID() && record.RunID == started.GetRunId() {
			if task, ok := record.Task.(*tasks.ActivityTask); ok {
				require.NotEqual(t, scheduledIDs["chasm"], task.ScheduledEventID)
			}
		}
	}
	for _, record := range standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTimer][projectionTimers:] {
		if record.WorkflowID == tv.WorkflowID() && record.RunID == started.GetRunId() {
			if task, ok := record.Task.(*tasks.ActivityRetryTimerTask); ok {
				require.NotEqual(t, scheduledIDs["chasm"], task.EventID)
			}
		}
	}
	_, err = client.UnpauseActivityExecution(ctx, &workflowservice.UnpauseActivityExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), ActivityId: "chasm", RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	await.Require(ctx, t, func(t *await.T) {
		persisted, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(t.Context(), persistedRequest)
		require.NoError(t, err)
		info := persisted.State.ActivityInfos[scheduledIDs["chasm"]]
		require.NotNil(t, info)
		require.False(t, info.GetPaused())
	}, 15*time.Second, 100*time.Millisecond)
	standbyBeforeLegacyChange, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(ctx, persistedRequest)
	require.NoError(t, err)
	standbyTransferCount := len(standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTransfer])
	_, err = client.PauseActivityExecution(ctx, &workflowservice.PauseActivityExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), ActivityId: "mutable", RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	await.Require(ctx, t, func(t *await.T) {
		standbyCtx := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
		description, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, describe)
		require.NoError(t, err)
		var legacyPaused bool
		for _, pending := range description.GetPendingActivities() {
			if pending.GetActivityId() == "mutable" {
				legacyPaused = pending.GetPaused()
			}
		}
		require.True(t, legacyPaused, "the legacy activity mutation must reach standby")
		persisted, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(t.Context(), persistedRequest)
		require.NoError(t, err)
		var activityNodes int
		for key, node := range standbyBeforeLegacyChange.State.ChasmNodes {
			path, err := chasm.DefaultPathEncoder.Decode(key)
			require.NoError(t, err)
			if len(path) > 1 && path[0] == "Activities" {
				activityNodes++
				protorequire.ProtoEqual(t, node, persisted.State.ChasmNodes[key])
			}
		}
		require.Positive(t, activityNodes)
	}, 15*time.Second, 100*time.Millisecond)
	for _, record := range standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTransfer][standbyTransferCount:] {
		if record.WorkflowID != tv.WorkflowID() || record.RunID != started.GetRunId() {
			continue
		}
		if task, ok := record.Task.(*tasks.ActivityTask); ok {
			require.NotEqual(t, scheduledIDs["chasm"], task.ScheduledEventID, "legacy mutation must not generate legacy dispatch for the CHASM child")
		}
	}
	_, err = client.UnpauseActivityExecution(ctx, &workflowservice.UnpauseActivityExecutionRequest{
		Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), ActivityId: "mutable", RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	_, err = s.clusters[1].AdminClient().RefreshWorkflowTasks(ctx, refresh)
	require.NoError(t, err)
	for _, task := range []*workflowservice.PollActivityTaskQueueResponse{chasmTask, legacyTask} {
		_, err = s.clusters[1].FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
			Namespace: ns, TaskToken: task.GetTaskToken(),
		})
		require.NoError(t, err)
	}
	after, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(ctx, describe)
	require.NoError(t, err)
	require.Empty(t, after.GetPendingActivities())
	require.Len(t, after.GetPendingNexusOperations(), 1)
	require.Equal(t, "pending", after.GetPendingNexusOperations()[0].GetOperation())
}

func (s *WorkflowActivityHandoffReplicationSuite) runWithRetryClock(t *testing.T) bool {
	t.Helper()
	if s.retryClock != nil {
		return true
	}
	parts := strings.Split(t.Name(), "/")
	for i, part := range parts {
		parts[i] = "^" + regexp.QuoteMeta(part) + "$"
	}
	args := []string{"-test.run=" + strings.Join(parts, "/"), "-test.v"}
	if deadline, ok := t.Deadline(); ok {
		args = append(args, "-test.timeout="+time.Until(deadline).String())
	}
	if testing.Short() {
		args = append(args, "-test.short")
	}
	flag.Visit(func(f *flag.Flag) {
		if !strings.HasPrefix(f.Name, "test.") || f.Name == "test.gocoverdir" {
			args = append(args, "-"+f.Name+"="+f.Value.String())
		}
	})
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), "TEMPORAL_XDC_RETRY_CLOCK_TEST="+t.Name())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("isolated retry test failed: %v\n%s", err, out)
	}
	require.Contains(t, string(out), "--- PASS: "+t.Name()+" ", "isolated retry test must run the requested case")
	return false
}

func (s *WorkflowActivityHandoffReplicationSuite) onRetryPoll(t *testing.T, nsID, identity string, onPoll func()) {
	t.Helper()
	var once sync.Once
	remove := s.clusters[1].Host().GetGRPCFaultGenerator().RegisterRequestCallback(grpcfaults.Scope{NamespaceID: namespace.ID(nsID)}, func(_ context.Context, _ string, req any) *grpcfaults.Outcome {
		poll, ok := req.(*matchingservice.PollActivityTaskQueueRequest)
		if ok && poll.GetPollRequest().GetIdentity() == identity {
			once.Do(onPoll)
		}
		return nil
	})
	t.Cleanup(remove)
}

type retryDispatch struct {
	runID            string
	scheduledEventID int64
	stamp            int32
	at               time.Time
}

func (s *WorkflowActivityHandoffReplicationSuite) observeRetryDispatches(namespaceID, workflowID string) func() []retryDispatch {
	if s.retryClock == nil {
		return nil
	}
	var mu sync.Mutex
	var dispatches []retryDispatch
	for _, cluster := range s.clusters {
		remove := cluster.Host().GetGRPCFaultGenerator().RegisterRequestCallback(
			grpcfaults.Scope{NamespaceID: namespace.ID(namespaceID)},
			func(_ context.Context, _ string, request any) *grpcfaults.Outcome {
				add, ok := request.(*matchingservice.AddActivityTaskRequest)
				if !ok || add.GetExecution().GetWorkflowId() != workflowID {
					return nil
				}
				mu.Lock()
				dispatches = append(dispatches, retryDispatch{add.GetExecution().GetRunId(), add.GetScheduledEventId(), add.GetStamp(), s.retryClock.Now()})
				mu.Unlock()
				return nil
			})
		s.T().Cleanup(remove)
	}
	return func() []retryDispatch {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(dispatches)
	}
}

func (s *WorkflowActivityHandoffReplicationSuite) requireRetryDispatchAfter(
	dispatches []retryDispatch, runID string, eventID int64, stamp int32, deadline time.Time,
) {
	t := s.T()
	t.Helper()
	var found bool
	for _, dispatch := range dispatches {
		if dispatch.runID == runID && dispatch.scheduledEventID == eventID && dispatch.stamp == stamp {
			found = true
			require.False(t, dispatch.at.Before(deadline), "retry was dispatched before its deadline")
		}
	}
	require.True(t, found, "retry dispatch must reach Matching")
}

func (s *WorkflowActivityHandoffReplicationSuite) startRetryingActivity(
	ctx context.Context,
	namespaceName string,
	tv *testvars.TestVars,
	retryInterval time.Duration,
	afterHandoff bool,
) (*workflowservice.StartWorkflowExecutionResponse, *workflowservice.PollActivityTaskQueueResponse) {
	t := s.T()
	t.Helper()
	client := s.clusters[0].FrontendClient()
	workflowQueue := &taskqueuepb.TaskQueue{Name: tv.TaskQueue().GetName() + "-workflow"}
	started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: namespaceName, WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(), TaskQueue: workflowQueue, RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: namespaceName, TaskQueue: workflowQueue, Identity: tv.WorkerIdentity(),
	})
	require.NoError(t, err)
	retryPolicy := &commonpb.RetryPolicy{InitialInterval: durationpb.New(retryInterval), MaximumInterval: durationpb.New(retryInterval), MaximumAttempts: 3}
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: namespaceName, TaskToken: workflowTask.GetTaskToken(), Identity: tv.WorkerIdentity(),
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
				ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
					StartToCloseTimeout: durationpb.New(3 * time.Hour), RetryPolicy: retryPolicy,
					HandoffOptions: &activitypb.HandoffOptions{RetryPolicy: common.CloneProto(retryPolicy)},
				},
			},
		}},
	})
	require.NoError(t, err)
	task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: namespaceName, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
	})
	require.NoError(t, err)
	require.NotEmpty(t, task.GetTaskToken())
	if afterHandoff {
		_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{Namespace: namespaceName, TaskToken: task.GetTaskToken()})
		require.NoError(t, err)
	}
	if s.retryClock != nil {
		s.retryClock.freeze()
	}
	_, err = client.RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
		Namespace: namespaceName, TaskToken: task.GetTaskToken(),
		Failure: &failurepb.Failure{Message: "retry before failover", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retryable"},
		}},
	})
	require.NoError(t, err)
	return started, task
}

func (s *WorkflowActivityHandoffReplicationSuite) TestRetryBackoffBeforeFailover() {
	for _, tc := range []struct {
		name             string
		afterHandoff     bool
		originalDeadline bool
	}{
		{name: "handoff retry"},
		{name: "activity retry", afterHandoff: true},
		{name: "handoff retry original deadline", originalDeadline: true},
		{name: "activity retry original deadline", afterHandoff: true, originalDeadline: true},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			if tc.originalDeadline && !s.runWithRetryClock(t) {
				return
			}
			ctx := testcontext.For(t, testcontext.WithTimeout(145*time.Second))
			ns := s.createGlobalNamespace()
			tv := testvars.New(t)
			client := s.clusters[0].FrontendClient()
			namespaceInfo, err := client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
			require.NoError(t, err)
			dispatches := s.observeRetryDispatches(namespaceInfo.GetNamespaceInfo().GetId(), tv.WorkflowID())
			retryInterval := time.Hour
			if tc.originalDeadline {
				retryInterval = 45 * time.Second
			}
			started, task := s.startRetryingActivity(ctx, ns, tv, retryInterval, tc.afterHandoff)
			describe := &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()},
			}
			before, err := client.DescribeWorkflowExecution(ctx, describe)
			require.NoError(t, err)
			require.Len(t, before.GetPendingActivities(), 1)
			pending := before.GetPendingActivities()[0]
			require.NotNil(t, pending.GetCurrentRetryInterval())
			require.NotNil(t, pending.GetNextAttemptScheduleTime())
			await.Require(ctx, t, func(t *await.T) {
				standbyCtx := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
				replicated, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, describe)
				require.NoError(t, err)
				require.Len(t, replicated.GetPendingActivities(), 1)
				r := replicated.GetPendingActivities()[0]
				require.Equal(t, pending.GetAttempt(), r.GetAttempt())
				require.Equal(t, pending.GetHandoffAttempt(), r.GetHandoffAttempt())
				protorequire.ProtoEqual(t, pending.GetCurrentRetryInterval(), r.GetCurrentRetryInterval())
				protorequire.ProtoEqual(t, pending.GetNextAttemptScheduleTime(), r.GetNextAttemptScheduleTime())
			}, 15*time.Second, 100*time.Millisecond)
			s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
			after, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(ctx, describe)
			require.NoError(t, err)
			require.Len(t, after.GetPendingActivities(), 1)
			protorequire.ProtoEqual(t, pending.GetNextAttemptScheduleTime(), after.GetPendingActivities()[0].GetNextAttemptScheduleTime())
			originalToken, err := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
			require.NoError(t, err)
			recorder := s.clusters[1].GetHistoryTaskRecorder()
			require.NotNil(t, recorder)
			beforeTimers := len(recorder.GetAllRecordedTasks()[tasks.CategoryTimer])
			_, err = s.clusters[1].AdminClient().RefreshWorkflowTasks(ctx, &adminservice.RefreshWorkflowTasksRequest{
				NamespaceId: namespaceInfo.GetNamespaceInfo().GetId(), Execution: describe.GetExecution(), ArchetypeId: chasm.WorkflowArchetypeID,
			})
			require.NoError(t, err)
			persisted, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{
				ShardID:     common.WorkflowIDToHistoryShard(namespaceInfo.GetNamespaceInfo().GetId(), tv.WorkflowID(), s.numHistoryShards),
				NamespaceID: namespaceInfo.GetNamespaceInfo().GetId(), WorkflowID: tv.WorkflowID(), RunID: started.GetRunId(), ArchetypeID: chasm.WorkflowArchetypeID,
			})
			require.NoError(t, err)
			var chasmTimers int
			for _, record := range recorder.GetAllRecordedTasks()[tasks.CategoryTimer][beforeTimers:] {
				if record.WorkflowID != tv.WorkflowID() || record.RunID != started.GetRunId() {
					continue
				}
				switch timer := record.Task.(type) {
				case *tasks.ActivityRetryTimerTask:
					require.NotEqual(t, originalToken.GetScheduledEventId(), timer.EventID, "retry-pending CHASM activity must not get a legacy retry timer after failover")
				case *tasks.ActivityTimeoutTask:
					require.NotEqual(t, originalToken.GetScheduledEventId(), timer.EventID, "retry-pending CHASM activity must not get a legacy timeout timer after failover")
				case *tasks.ChasmTask, *tasks.ChasmTaskPure:
					if activityOwnsRecordedTimer(t, record.Task, persisted.State.ChasmNodes, originalToken.GetScheduledEventId()) {
						chasmTimers++
					}
				default:
				}
			}
			require.Positive(t, chasmTimers, "refresh must regenerate CHASM timers after failover")
			var retryTaskFound bool
			for key, node := range persisted.State.ChasmNodes {
				path, err := chasm.DefaultPathEncoder.Decode(key)
				require.NoError(t, err)
				if len(path) < 2 || path[0] != "Activities" || path[1] != fmt.Sprint(originalToken.GetScheduledEventId()) {
					continue
				}
				for _, scheduled := range node.GetMetadata().GetComponentAttributes().GetSideEffectTasks() {
					if scheduled.GetTypeId() == chasm.GenerateTypeID(chasm.FullyQualifiedName("activity", "dispatch")) && scheduled.GetScheduledTime().AsTime().Equal(pending.GetNextAttemptScheduleTime().AsTime()) {
						retryTaskFound = true
					}
				}
			}
			require.True(t, retryTaskFound, "the CHASM activity must retain its own retry task at the recorded deadline after failover")
			_, err = s.clusters[1].FrontendClient().RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{Namespace: ns, TaskToken: task.GetTaskToken()})
			require.ErrorAs(t, err, new(*serviceerror.NotFound))
			if !tc.originalDeadline {
				fastRetry := &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Millisecond), MaximumInterval: durationpb.New(time.Millisecond), MaximumAttempts: 3}
				updated := &activitypb.ActivityOptions{RetryPolicy: fastRetry}
				mask := "retry_policy"
				if !tc.afterHandoff {
					updated = &activitypb.ActivityOptions{HandoffOptions: &activitypb.HandoffOptions{RetryPolicy: fastRetry}}
					mask = "handoff_options"
				}
				_, err = s.clusters[1].FrontendClient().UpdateActivityOptions(ctx, &workflowservice.UpdateActivityOptionsRequest{
					Namespace: ns, Execution: describe.GetExecution(), Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: tv.ActivityID()},
					ActivityOptions: updated, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{mask}},
				})
				require.NoError(t, err)
			}
			if tc.originalDeadline {
				s.onRetryPoll(t, namespaceInfo.GetNamespaceInfo().GetId(), tv.WorkerIdentity(), func() { s.retryClock.resume(time.Time{}) })
				require.True(t, s.retryClock.Now().Before(pending.GetNextAttemptScheduleTime().AsTime()), "poll must begin before the original retry deadline")
			}
			retryTask, err := s.clusters[1].FrontendClient().PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
				Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
			})
			require.NoError(t, err)
			require.NotEmpty(t, retryTask.GetTaskToken())
			if tc.originalDeadline {
				require.False(t, s.retryClock.Now().Before(pending.GetNextAttemptScheduleTime().AsTime()), "retry must not be observed before its original deadline")
				if tc.afterHandoff {
					require.NotNil(t, retryTask.GetStartedTime())
					require.False(t, retryTask.GetStartedTime().AsTime().Before(pending.GetNextAttemptScheduleTime().AsTime()))
				}
			}
			retryToken, err := tasktoken.NewSerializer().Deserialize(retryTask.GetTaskToken())
			require.NoError(t, err)
			require.NotEmpty(t, retryToken.GetComponentRef(), "the retry must use the persisted CHASM owner")
			require.Equal(t, originalToken.GetScheduledEventId(), retryToken.GetScheduledEventId())
			if tc.originalDeadline {
				s.requireRetryDispatchAfter(dispatches(), started.GetRunId(), originalToken.GetScheduledEventId(), retryToken.GetActivityAttemptStamp(), pending.GetNextAttemptScheduleTime().AsTime())
			}
			if tc.afterHandoff {
				require.EqualValues(t, 2, retryTask.GetAttempt())
				require.EqualValues(t, 1, retryTask.GetHandoffAttempt())
			} else {
				require.EqualValues(t, 1, retryTask.GetAttempt())
				require.EqualValues(t, 2, retryTask.GetHandoffAttempt())
			}
			_, err = s.clusters[1].FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: ns, TaskToken: retryTask.GetTaskToken(),
			})
			require.NoError(t, err)
		})
	}
}

func (s *WorkflowActivityHandoffReplicationSuite) TestUpdatedPendingRetryPolicyBeforeFailover() {
	for _, tc := range []struct {
		name         string
		afterHandoff bool
	}{
		{name: "handoff retry"},
		{name: "activity retry", afterHandoff: true},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			if !s.runWithRetryClock(t) {
				return
			}
			ctx := testcontext.For(t, testcontext.WithTimeout(145*time.Second))
			ns := s.createGlobalNamespace()
			tv := testvars.New(t)
			client := s.clusters[0].FrontendClient()
			namespaceInfo, err := client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
			require.NoError(t, err)
			dispatches := s.observeRetryDispatches(namespaceInfo.GetNamespaceInfo().GetId(), tv.WorkflowID())
			started, task := s.startRetryingActivity(ctx, ns, tv, time.Hour, tc.afterHandoff)
			execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()}
			describe := &workflowservice.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: execution}
			original, err := client.DescribeWorkflowExecution(ctx, describe)
			require.NoError(t, err)
			require.Len(t, original.GetPendingActivities(), 1)
			require.Equal(t, time.Hour, original.GetPendingActivities()[0].GetCurrentRetryInterval().AsDuration())
			require.NotNil(t, original.GetPendingActivities()[0].GetNextAttemptScheduleTime())
			token, err := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
			require.NoError(t, err)
			persistedRequest := &persistence.GetWorkflowExecutionRequest{
				ShardID:     common.WorkflowIDToHistoryShard(namespaceInfo.GetNamespaceInfo().GetId(), tv.WorkflowID(), s.numHistoryShards),
				NamespaceID: namespaceInfo.GetNamespaceInfo().GetId(), WorkflowID: tv.WorkflowID(), RunID: started.GetRunId(), ArchetypeID: chasm.WorkflowArchetypeID,
			}
			standbyRecorder := s.clusters[1].GetHistoryTaskRecorder()
			require.NotNil(t, standbyRecorder)
			priorTransfers := len(standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTransfer])
			priorTimers := len(standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTimer])
			_, err = client.PauseActivityExecution(ctx, &workflowservice.PauseActivityExecutionRequest{
				Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), ActivityId: tv.ActivityID(), RequestId: uuid.NewString(),
			})
			require.NoError(t, err)
			await.Require(ctx, t, func(t *await.T) {
				persisted, err := s.clusters[1].ExecutionManager().GetWorkflowExecution(t.Context(), persistedRequest)
				require.NoError(t, err)
				info := persisted.State.ActivityInfos[token.GetScheduledEventId()]
				require.NotNil(t, info)
				require.True(t, info.GetPaused(), "the CHASM activity projection must replicate")
				standbyCtx := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
				description, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, describe)
				require.NoError(t, err)
				require.Len(t, description.GetPendingActivities(), 1)
				pending := description.GetPendingActivities()[0]
				require.True(t, pending.GetPaused())
				require.Equal(t, original.GetPendingActivities()[0].GetAttempt(), pending.GetAttempt())
				require.Equal(t, original.GetPendingActivities()[0].GetHandoffAttempt(), pending.GetHandoffAttempt())
			}, 15*time.Second, 100*time.Millisecond)
			for _, record := range standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTransfer][priorTransfers:] {
				if record.WorkflowID == tv.WorkflowID() && record.RunID == started.GetRunId() {
					if legacy, ok := record.Task.(*tasks.ActivityTask); ok {
						require.NotEqual(t, token.GetScheduledEventId(), legacy.ScheduledEventID)
					}
				}
			}
			for _, record := range standbyRecorder.GetAllRecordedTasks()[tasks.CategoryTimer][priorTimers:] {
				if record.WorkflowID == tv.WorkflowID() && record.RunID == started.GetRunId() {
					if legacy, ok := record.Task.(*tasks.ActivityRetryTimerTask); ok {
						require.NotEqual(t, token.GetScheduledEventId(), legacy.EventID)
					}
				}
			}
			_, err = client.UnpauseActivityExecution(ctx, &workflowservice.UnpauseActivityExecutionRequest{
				Namespace: ns, WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), ActivityId: tv.ActivityID(), RequestId: uuid.NewString(),
			})
			require.NoError(t, err)
			fastRetry := &commonpb.RetryPolicy{InitialInterval: durationpb.New(45 * time.Second), MaximumInterval: durationpb.New(45 * time.Second), MaximumAttempts: 3}
			updated := &activitypb.ActivityOptions{RetryPolicy: fastRetry}
			mask := "retry_policy"
			if !tc.afterHandoff {
				updated = &activitypb.ActivityOptions{HandoffOptions: &activitypb.HandoffOptions{RetryPolicy: fastRetry}}
				mask = "handoff_options"
			}
			updateResponse, err := client.UpdateActivityOptions(ctx, &workflowservice.UpdateActivityOptionsRequest{
				Namespace: ns, Execution: execution, Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: tv.ActivityID()},
				ActivityOptions: updated, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{mask}},
			})
			require.NoError(t, err)
			policy := func(options *activitypb.ActivityOptions) *commonpb.RetryPolicy {
				if tc.afterHandoff {
					return options.GetRetryPolicy()
				}
				return options.GetHandoffOptions().GetRetryPolicy()
			}
			expectedPolicy := policy(updateResponse.GetActivityOptions())
			require.Equal(t, 45*time.Second, expectedPolicy.GetInitialInterval().AsDuration())
			before, err := client.DescribeWorkflowExecution(ctx, describe)
			require.NoError(t, err)
			require.Len(t, before.GetPendingActivities(), 1)
			pending := before.GetPendingActivities()[0]
			require.Equal(t, 45*time.Second, pending.GetCurrentRetryInterval().AsDuration())
			require.NotNil(t, pending.GetNextAttemptScheduleTime())
			require.True(t, pending.GetNextAttemptScheduleTime().AsTime().Before(original.GetPendingActivities()[0].GetNextAttemptScheduleTime().AsTime()))
			await.Require(ctx, t, func(t *await.T) {
				standbyCtx := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
				replicated, err := s.clusters[1].FrontendClient().DescribeWorkflowExecution(standbyCtx, describe)
				require.NoError(t, err)
				require.Len(t, replicated.GetPendingActivities(), 1)
				protorequire.ProtoEqual(t, expectedPolicy, policy(replicated.GetPendingActivities()[0].GetActivityOptions()))
				protorequire.ProtoEqual(t, pending.GetCurrentRetryInterval(), replicated.GetPendingActivities()[0].GetCurrentRetryInterval())
				protorequire.ProtoEqual(t, pending.GetNextAttemptScheduleTime(), replicated.GetPendingActivities()[0].GetNextAttemptScheduleTime())
			}, 15*time.Second, 100*time.Millisecond)
			s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
			client = s.clusters[1].FrontendClient()
			after, err := client.DescribeWorkflowExecution(ctx, describe)
			require.NoError(t, err)
			require.Len(t, after.GetPendingActivities(), 1)
			require.Equal(t, pending.GetAttempt(), after.GetPendingActivities()[0].GetAttempt(), "failover must preserve the activity attempt")
			require.Equal(t, pending.GetHandoffAttempt(), after.GetPendingActivities()[0].GetHandoffAttempt(), "failover must preserve the handoff attempt")
			protorequire.ProtoEqual(t, expectedPolicy, policy(after.GetPendingActivities()[0].GetActivityOptions()))
			protorequire.ProtoEqual(t, pending.GetCurrentRetryInterval(), after.GetPendingActivities()[0].GetCurrentRetryInterval())
			protorequire.ProtoEqual(t, pending.GetNextAttemptScheduleTime(), after.GetPendingActivities()[0].GetNextAttemptScheduleTime())
			_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{Namespace: ns, TaskToken: task.GetTaskToken()})
			require.ErrorAs(t, err, new(*serviceerror.NotFound))
			deadline := pending.GetNextAttemptScheduleTime().AsTime()
			poll := func(ctx context.Context, identity string) (*workflowservice.PollActivityTaskQueueResponse, error) {
				return client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: ns, TaskQueue: tv.TaskQueue(), Identity: identity,
				})
			}
			if !tc.afterHandoff {
				cutoff := deadline.Add(-time.Second)
				require.True(t, s.retryClock.Now().Before(cutoff))
				earlyIdentity := tv.WorkerIdentity() + "-early"
				s.onRetryPoll(t, namespaceInfo.GetNamespaceInfo().GetId(), earlyIdentity, func() { s.retryClock.resume(cutoff) })
				for s.retryClock.Now().Before(cutoff) {
					early, err := poll(ctx, earlyIdentity)
					require.NoError(t, err)
					require.Empty(t, early.GetTaskToken(), "handoff retry was dispatched before its revised deadline")
				}
				require.True(t, s.retryClock.Now().Equal(cutoff), "early polling must stop at the predeadline clock ceiling")
			}
			s.onRetryPoll(t, namespaceInfo.GetNamespaceInfo().GetId(), tv.WorkerIdentity(), func() { s.retryClock.resume(time.Time{}) })
			retryTask, err := poll(ctx, tv.WorkerIdentity())
			require.NoError(t, err)
			require.NotEmpty(t, retryTask.GetTaskToken())
			require.False(t, s.retryClock.Now().Before(deadline), "retry must not be observed before its revised deadline")
			if tc.afterHandoff {
				require.NotNil(t, retryTask.GetStartedTime())
				require.False(t, retryTask.GetStartedTime().AsTime().Before(pending.GetNextAttemptScheduleTime().AsTime()))
			}
			retryToken, err := tasktoken.NewSerializer().Deserialize(retryTask.GetTaskToken())
			require.NoError(t, err)
			require.NotEmpty(t, retryToken.GetComponentRef())
			require.Equal(t, token.GetScheduledEventId(), retryToken.GetScheduledEventId())
			s.requireRetryDispatchAfter(dispatches(), started.GetRunId(), token.GetScheduledEventId(), retryToken.GetActivityAttemptStamp(), pending.GetNextAttemptScheduleTime().AsTime())
			if tc.afterHandoff {
				require.EqualValues(t, 2, retryTask.GetAttempt())
				require.EqualValues(t, 1, retryTask.GetHandoffAttempt())
			} else {
				require.EqualValues(t, 1, retryTask.GetAttempt())
				require.EqualValues(t, 2, retryTask.GetHandoffAttempt())
			}
			_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: retryTask.GetTaskToken()})
			require.NoError(t, err)
		})
	}
}

// Standalone activities use state-based replication; keep this setup separate from the WFA suite.
type StandaloneActivityStateReplicationSuite struct {
	xdcBaseSuite
}

func TestStandaloneActivityStateReplicationSuite(t *testing.T) {
	t.Parallel()

	s := new(StandaloneActivityStateReplicationSuite)
	s.enableTransitionHistory = true
	suite.Run(t, s)
}

func (s *StandaloneActivityStateReplicationSuite) SetupSuite() {
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableChasm.Key():                         true,
		activity.Enabled.Key():                                  true,
		activity.StandaloneHandoffEnabled.Key():                 true,
		activity.EnableStandaloneActivityOperatorCommands.Key(): true,
	}
	s.setupSuite(testcore.WithDCRedirectionPolicy(config.DCRedirectionPolicy{Policy: interceptor.DCRedirectionPolicyAllAPIsForwarding}))
}

func (s *StandaloneActivityStateReplicationSuite) SetupTest() {
	s.setupTest()
}

func (s *StandaloneActivityStateReplicationSuite) TearDownSuite() {
	s.tearDownSuite()
}

// Failover must preserve live option changes, accepted handoff and pending retry state.
func (s *StandaloneActivityStateReplicationSuite) TestHandoffFailover() {
	for _, testCase := range []struct {
		name                   string
		handoffRetry           bool
		expectedRunState       enumspb.PendingActivityState
		expectedHandoffAttempt int32
	}{
		{name: "HandedOff", expectedRunState: enumspb.PENDING_ACTIVITY_STATE_HANDED_OFF, expectedHandoffAttempt: 1},
		{name: "StartToCloseExpiresDuringHandoffBackoff", handoffRetry: true, expectedRunState: enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, expectedHandoffAttempt: 2},
	} {
		s.Run(testCase.name, func() {
			t := s.T()
			ctx := testcontext.For(t, testcontext.WithTimeout(90*time.Second))
			ns := s.createGlobalNamespace()
			tv := testvars.New(t)
			request := &workflowservice.StartActivityExecutionRequest{
				Namespace: ns, ActivityId: tv.ActivityID(), ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
				StartToCloseTimeout: durationpb.New(time.Hour),
				RetryPolicy:         &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 1, MaximumAttempts: 3},
				HandoffOptions: &activitypb.HandoffOptions{
					StartToHandoffTimeout: durationpb.New(time.Hour), HandoffToCloseTimeout: durationpb.New(time.Hour),
					RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 3},
				},
			}
			if !testCase.handoffRetry {
				request.HandoffOptions = nil
			}

			started, err := s.clusters[0].FrontendClient().StartActivityExecution(ctx, request)
			require.NoError(t, err)

			poll := func(client workflowservice.WorkflowServiceClient) *workflowservice.PollActivityTaskQueueResponse {
				t.Helper()
				task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: ns, TaskQueue: request.TaskQueue, Identity: tv.WorkerIdentity(),
				})
				require.NoError(t, err)
				require.NotEmpty(t, task.GetTaskToken())
				return task
			}
			task := poll(s.clusters[0].FrontendClient())
			firstTask := task
			handoff := &workflowservice.RespondActivityTaskHandoffRequest{Namespace: ns, TaskToken: task.GetTaskToken()}
			if testCase.handoffRetry {
				// The hour-long backoff keeps the retry pending throughout replication and failover.
				_, err = s.clusters[0].FrontendClient().RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
					Namespace: ns, TaskToken: task.GetTaskToken(),
					Failure: &failurepb.Failure{
						Message: "retry before failover",
						FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
							ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retryable"},
						},
					},
				})
			} else {
				// The standby frontend forwards the handoff to the namespace's active cluster.
				_, err = s.clusters[1].FrontendClient().RespondActivityTaskHandoff(ctx, handoff)
			}
			require.NoError(t, err)

			describe := &workflowservice.DescribeActivityExecutionRequest{
				Namespace: ns, ActivityId: request.ActivityId, RunId: started.GetRunId(),
				IncludeOutcome: true, IncludeLastFailure: true,
			}
			before, err := s.clusters[0].FrontendClient().DescribeActivityExecution(ctx, describe)
			require.NoError(t, err)
			require.Equal(t, testCase.expectedRunState, before.GetInfo().GetRunState())
			require.EqualValues(t, 1, before.GetInfo().GetAttempt())
			require.Equal(t, !testCase.handoffRetry, before.GetInfo().GetHandedOff())
			if !testCase.handoffRetry {
				require.Zero(t, before.GetInfo().GetHandoffAttempt())
				require.Nil(t, before.GetInfo().GetHandoffOptions())
				require.NotNil(t, before.GetInfo().GetHandoffTime())
			} else {
				require.Equal(t, testCase.expectedHandoffAttempt, before.GetInfo().GetHandoffAttempt())
			}

			// Convert reporting-only handoff to configured completion, or replace the pending retry's policy.
			updated, err := s.clusters[0].FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
				Namespace: ns, ActivityId: request.ActivityId, RunId: started.GetRunId(),
				ActivityOptions: &activitypb.ActivityOptions{
					StartToCloseTimeout: durationpb.New(30 * time.Minute),
					HandoffOptions: &activitypb.HandoffOptions{
						StartToHandoffTimeout: durationpb.New(30 * time.Minute),
						HandoffToCloseTimeout: durationpb.New(30 * time.Minute),
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval: durationpb.New(time.Nanosecond), MaximumAttempts: 3,
						},
					},
				},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"start_to_close_timeout", "handoff_options"}},
			})
			require.NoError(t, err)
			afterUpdate, err := s.clusters[0].FrontendClient().DescribeActivityExecution(ctx, describe)
			require.NoError(t, err)
			require.Equal(t, testCase.expectedHandoffAttempt, afterUpdate.GetInfo().GetHandoffAttempt())
			protorequire.ProtoEqual(t, before.GetInfo().GetHandoffTime(), afterUpdate.GetInfo().GetHandoffTime())
			protorequire.ProtoEqual(t, updated.GetActivityOptions().GetHandoffOptions(), afterUpdate.GetInfo().GetHandoffOptions())
			require.Equal(t, 30*time.Minute, afterUpdate.GetInfo().GetStartToCloseTimeout().AsDuration())
			if testCase.handoffRetry {
				// The revised delay has elapsed. Describe hides it, but no worker picks up the queued retry.
				require.Nil(t, afterUpdate.GetInfo().GetCurrentRetryInterval())
				protorequire.ProtoEqual(t, before.GetInfo().GetLastAttemptCompleteTime(), afterUpdate.GetInfo().GetLastAttemptCompleteTime())
			}
			before = afterUpdate

			// Wait for the application state on standby before changing namespace ownership.
			await.Require(ctx, t, func(t *await.T) {
				// Read standby state directly instead of forwarding this check to the active cluster.
				standbyContext := metadata.AppendToOutgoingContext(t.Context(), interceptor.DCRedirectionContextHeaderName, "false")
				replicated, err := s.clusters[1].FrontendClient().DescribeActivityExecution(standbyContext, describe)
				require.NoError(t, err)
				require.Equal(t, testCase.expectedRunState, replicated.GetInfo().GetRunState())
				require.EqualValues(t, 1, replicated.GetInfo().GetAttempt())
				require.Equal(t, testCase.expectedHandoffAttempt, replicated.GetInfo().GetHandoffAttempt())
				require.Equal(t, before.GetInfo().GetHandedOff(), replicated.GetInfo().GetHandedOff())
				protorequire.ProtoEqual(t, before.GetInfo().GetHandoffTime(), replicated.GetInfo().GetHandoffTime())
				protorequire.ProtoEqual(t, before.GetInfo().GetHandoffOptions(), replicated.GetInfo().GetHandoffOptions())
				protorequire.ProtoEqual(t, before.GetInfo().GetStartToCloseTimeout(), replicated.GetInfo().GetStartToCloseTimeout())
				protorequire.ProtoEqual(t, before.GetInfo().GetCurrentRetryInterval(), replicated.GetInfo().GetCurrentRetryInterval())
				protorequire.ProtoEqual(t, before.GetInfo().GetLastAttemptCompleteTime(), replicated.GetInfo().GetLastAttemptCompleteTime())
			}, 15*time.Second, 100*time.Millisecond)

			s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
			client := s.clusters[1].FrontendClient()
			if testCase.handoffRetry {
				_, err = client.RespondActivityTaskHandoff(ctx, handoff)
				require.ErrorAs(t, err, new(*serviceerror.NotFound))

				// The revised retry must dispatch after failover without advancing the activity attempt.
				task = poll(client)
				require.EqualValues(t, 1, task.GetAttempt())
				require.EqualValues(t, 2, task.GetHandoffAttempt())
				protorequire.ProtoEqual(t, firstTask.GetStartedTime(), task.GetStartedTime())
				protorequire.ProtoEqual(t, firstTask.GetCurrentAttemptScheduledTime(), task.GetCurrentAttemptScheduledTime())
				protorequire.ProtoEqual(t, before.GetInfo().GetHandoffOptions(), task.GetHandoffOptions())
				protorequire.ProtoEqual(t, before.GetInfo().GetStartToCloseTimeout(), task.GetStartToCloseTimeout())

				// Put that delivery back in a long backoff to check its replicated carried clock.
				_, err = client.RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
					Namespace: ns, TaskToken: task.GetTaskToken(),
					Failure: &failurepb.Failure{
						Message: "retry after failover",
						FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
							ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
								Type: "retryable", NextRetryDelay: durationpb.New(time.Hour),
							},
						},
					},
				})
				require.NoError(t, err)

				// Expire the replicated carried clock while no worker can pick up the retry.
				_, err = client.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
					Namespace: ns, ActivityId: request.ActivityId, RunId: started.GetRunId(),
					ActivityOptions: &activitypb.ActivityOptions{StartToCloseTimeout: durationpb.New(time.Nanosecond)},
					UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"start_to_close_timeout"}},
				})
				require.NoError(t, err)
				await.Require(ctx, t, func(t *await.T) {
					response, err := client.DescribeActivityExecution(t.Context(), describe)
					require.NoError(t, err)
					require.EqualValues(t, 2, response.GetInfo().GetAttempt())
					require.EqualValues(t, 1, response.GetInfo().GetHandoffAttempt())
					require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, response.GetInfo().GetRunState())
					require.Equal(t, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, response.GetInfo().GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
				}, 15*time.Second, 100*time.Millisecond)

				// The edit capped both phase timeouts; restore all three before the next pickup.
				restored, err := client.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
					Namespace: ns, ActivityId: request.ActivityId, RunId: started.GetRunId(),
					ActivityOptions: &activitypb.ActivityOptions{
						StartToCloseTimeout: durationpb.New(time.Hour),
						HandoffOptions: &activitypb.HandoffOptions{
							StartToHandoffTimeout: durationpb.New(time.Hour),
							HandoffToCloseTimeout: durationpb.New(time.Hour),
						},
					},
					UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{
						"start_to_close_timeout",
						"handoff_options.start_to_handoff_timeout",
						"handoff_options.handoff_to_close_timeout",
					}},
				})
				require.NoError(t, err)
				protorequire.ProtoEqual(t, request.GetStartToCloseTimeout(), restored.GetActivityOptions().GetStartToCloseTimeout())
				protorequire.ProtoEqual(t, request.GetHandoffOptions().GetStartToHandoffTimeout(), restored.GetActivityOptions().GetHandoffOptions().GetStartToHandoffTimeout())
				protorequire.ProtoEqual(t, request.GetHandoffOptions().GetHandoffToCloseTimeout(), restored.GetActivityOptions().GetHandoffOptions().GetHandoffToCloseTimeout())

				task = poll(client)
				require.EqualValues(t, 2, task.GetAttempt())
				require.EqualValues(t, 1, task.GetHandoffAttempt())
			} else {
				// The original token still works, and duplicate handoff retains the accepted timestamp.
				_, err = client.RespondActivityTaskHandoff(ctx, handoff)
				require.NoError(t, err)
				after, err := client.DescribeActivityExecution(ctx, describe)
				require.NoError(t, err)
				protorequire.ProtoEqual(t, before.GetInfo().GetHandoffTime(), after.GetInfo().GetHandoffTime())
				protorequire.ProtoEqual(t, before.GetInfo().GetHandoffOptions(), after.GetInfo().GetHandoffOptions())
				protorequire.ProtoEqual(t, before.GetInfo().GetStartToCloseTimeout(), after.GetInfo().GetStartToCloseTimeout())
			}

			result := payloads.EncodeString("done")
			_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: ns, TaskToken: task.GetTaskToken(), Result: result,
			})
			require.NoError(t, err)
			for _, cluster := range s.clusters {
				await.Require(ctx, t, func(t *await.T) {
					closed, err := cluster.FrontendClient().DescribeActivityExecution(t.Context(), describe)
					require.NoError(t, err)
					require.Equal(t, enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED, closed.GetInfo().GetStatus())
					require.False(t, closed.GetInfo().GetHandedOff())
					protorequire.ProtoEqual(t, result, closed.GetOutcome().GetResult())
				}, 15*time.Second, 100*time.Millisecond)
			}
		})
	}
}
