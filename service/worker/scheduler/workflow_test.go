package scheduler

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/protoassert"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	workflowSuite struct {
		suite.Suite
		testsuite.WorkflowTestSuite
		env     *testsuite.TestWorkflowEnvironment
		metrics *capturingMetricsHandler
	}

	capturingMetricsHandler struct {
		timers []capturedTimer
		// The SDK increments counters from local-activity goroutines.
		countersMu sync.Mutex
		counters   map[string]int64
	}

	capturedTimer struct {
		name  string
		value time.Duration
	}

	capturingMetricsCounter struct {
		handler *capturingMetricsHandler
		name    string
	}
	noopMetricsGauge      struct{}
	capturingMetricsTimer struct {
		handler *capturingMetricsHandler
		name    string
	}
)

var (
	baseStartTime = time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC)
)

func TestWorkflow(t *testing.T) {
	suite.Run(t, new(workflowSuite))
}

func (s *workflowSuite) SetupTest() {
	s.metrics = &capturingMetricsHandler{}
	s.SetMetricsHandler(s.metrics)
	s.env = s.NewTestWorkflowEnvironment()
}

func (h *capturingMetricsHandler) WithTags(map[string]string) sdkclient.MetricsHandler {
	return h
}

func (h *capturingMetricsHandler) Counter(name string) sdkclient.MetricsCounter {
	return capturingMetricsCounter{handler: h, name: name}
}

func (h *capturingMetricsHandler) Gauge(string) sdkclient.MetricsGauge {
	return noopMetricsGauge{}
}

func (h *capturingMetricsHandler) Timer(name string) sdkclient.MetricsTimer {
	return capturingMetricsTimer{handler: h, name: name}
}

func (h *capturingMetricsHandler) counter(name string) int64 {
	h.countersMu.Lock()
	defer h.countersMu.Unlock()
	return h.counters[name]
}

func (h *capturingMetricsHandler) timerValues(name string) []time.Duration {
	var values []time.Duration
	for _, timer := range h.timers {
		if timer.name == name {
			values = append(values, timer.value)
		}
	}
	return values
}

func (c capturingMetricsCounter) Inc(delta int64) {
	c.handler.countersMu.Lock()
	defer c.handler.countersMu.Unlock()
	if c.handler.counters == nil {
		c.handler.counters = make(map[string]int64)
	}
	c.handler.counters[c.name] += delta
}

func (noopMetricsGauge) Update(float64) {}

func (t capturingMetricsTimer) Record(value time.Duration) {
	t.handler.timers = append(t.handler.timers, capturedTimer{name: t.name, value: value})
}

func (s *workflowSuite) AfterTest(suiteName, testName string) {
	s.env.AssertExpectations(s.T())
}

// test helpers

func (s *workflowSuite) now() time.Time {
	return s.env.Now().UTC() // env.Now() returns local time by default, force to UTC
}

func (s *workflowSuite) defaultAction(id string) *schedulepb.ScheduleAction {
	return &schedulepb.ScheduleAction{
		Action: &schedulepb.ScheduleAction_StartWorkflow{
			StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
				WorkflowId:   id,
				WorkflowType: &commonpb.WorkflowType{Name: "mywf"},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: "mytq"},
				Memo: &commonpb.Memo{
					Fields: map[string]*commonpb.Payload{
						"mymemo": payload.EncodeString("value"),
					},
				},
				SearchAttributes: &commonpb.SearchAttributes{
					IndexedFields: map[string]*commonpb.Payload{
						"myfield": payload.EncodeString("value"),
					},
				},
			},
		},
	}
}

func (s *workflowSuite) run(sched *schedulepb.Schedule, iterations int) {
	// test workflows will run until "completion", in our case that means until
	// continue-as-new. we only need a small number of iterations to test, though.
	s.runWorkflowFn(SchedulerWorkflow, sched, iterations)
}

func (s *workflowSuite) runWorkflowFn(wf any, sched *schedulepb.Schedule, iterations int) {
	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = iterations

	// fixed start time
	s.env.SetStartTime(baseStartTime)

	// fill this in so callers don't need to
	if sched.Action == nil {
		sched.Action = s.defaultAction("myid")
	}

	s.env.ExecuteWorkflow(wf, &schedulespb.StartScheduleArgs{
		Schedule: sched,
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})
}

func (s *workflowSuite) describe() *schedulespb.DescribeResponse {
	encoded, err := s.env.QueryWorkflow(QueryNameDescribe)
	s.NoError(err)
	var resp schedulespb.DescribeResponse
	s.NoError(encoded.Get(&resp))
	return &resp
}

func (s *workflowSuite) runningWorkflows() []string {
	desc := s.describe()
	var out []string
	for _, ex := range desc.Info.RunningWorkflows {
		out = append(out, ex.WorkflowId)
	}
	return out
}

// Low-level mock helpers:

func (s *workflowSuite) expectStart(f func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error)) *testsuite.MockCallWrapper {
	return s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Once().Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			resp, err := f(req)
			if resp == nil && err == nil { // fill in defaults so callers can be more concise
				resp = &schedulespb.StartWorkflowResponse{
					RunId:         uuid.NewString(),
					RealStartTime: timestamppb.New(s.env.Now()),
				}
			}

			return resp, err
		})
}

func (s *workflowSuite) expectWatch(f func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error)) *testsuite.MockCallWrapper {
	return s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.Anything).Once().Return(
		func(_ context.Context, req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
			return f(req)
		})
}

func (s *workflowSuite) expectCancel(f func(req *schedulespb.CancelWorkflowRequest) error) *testsuite.MockCallWrapper {
	return s.env.OnActivity(new(activities).CancelWorkflow, mock.Anything, mock.Anything).Once().Return(
		func(_ context.Context, req *schedulespb.CancelWorkflowRequest) error {
			return f(req)
		})
}

func (s *workflowSuite) expectTerminate(f func(req *schedulespb.TerminateWorkflowRequest) error) *testsuite.MockCallWrapper {
	return s.env.OnActivity(new(activities).TerminateWorkflow, mock.Anything, mock.Anything).Once().Return(
		func(_ context.Context, req *schedulespb.TerminateWorkflowRequest) error {
			return f(req)
		})
}

// High-level mock helpers. This is a small meta-test-framework: it runs a schedule across
// multiple workflow executions with continue-as-new, breaking at a variety of points. To do
// this it has to reinitialize the workflow test framework each time, since the framework only
// supports a single workflow execution. That means we have to reinitialize our activity mocks
// and delayed executions, which means they have to be supplied to runAcrossContinue as data.

type workflowRun struct {
	id             string
	start, end     time.Time
	startTolerance time.Duration
	result         enumspb.WorkflowExecutionStatus
}

type runAcrossContinueState struct {
	started  map[string]time.Time
	finished bool
}

func (s *workflowSuite) setupMocksForWorkflows(runs []workflowRun, state *runAcrossContinueState) {
	// capture this to avoid races between end of one test and start of next
	env := s.env

	for _, run := range runs {
		// set up start
		matchStart := mock.MatchedBy(func(req *schedulespb.StartWorkflowRequest) bool {
			return req.Request.WorkflowId == run.id
		})
		s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, matchStart).Times(0).Maybe().Return(
			func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
				if prev, ok := state.started[req.Request.WorkflowId]; ok {
					s.Failf("multiple starts", "for %s at %s (prev %s)", req.Request.WorkflowId, s.now(), prev)
				}
				state.started[req.Request.WorkflowId] = s.now()
				overhead := time.Duration(100+rand.Intn(100)) * time.Millisecond
				return &schedulespb.StartWorkflowResponse{
					RunId:         uuid.NewString(),
					RealStartTime: timestamppb.New(s.now().Add(overhead)),
				}, nil
			})
		// set up short-poll watchers
		matchShortPoll := mock.MatchedBy(func(req *schedulespb.WatchWorkflowRequest) bool {
			return req.Execution.WorkflowId == run.id && !req.LongPoll
		})
		s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, matchShortPoll).Times(0).Maybe().Return(
			func(_ context.Context, req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
				if s.now().Before(run.end) {
					return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}, nil
				}
				return &schedulespb.WatchWorkflowResponse{Status: run.result}, nil
			})
		// set up long-poll watchers
		matchLongPoll := mock.MatchedBy(func(req *schedulespb.WatchWorkflowRequest) bool {
			return req.Execution.WorkflowId == run.id && req.LongPoll
		})
		s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, matchLongPoll).Times(0).Maybe().AfterFn(func() time.Duration {
			// this can be called after end of workflow, use captured env
			return run.end.Sub(env.Now().UTC())
		}).Return(func(_ context.Context, req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
			return &schedulespb.WatchWorkflowResponse{Status: run.result}, nil
		})
	}
	// catch unexpected starts
	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Times(0).Maybe().Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			s.Failf("unexpected start", "for %s at %s", req.Request.WorkflowId, s.now())
			return nil, nil
		})
}

type delayedCallback struct {
	at         time.Time
	f          func()
	finishTest bool
}

func (s *workflowSuite) setupDelayedCallbacks(start time.Time, cbs []delayedCallback, state *runAcrossContinueState) {
	for _, cb := range cbs {
		if delay := cb.at.Sub(start); delay > 0 {
			if cb.finishTest {
				cb.f = func() {
					s.env.SetCurrentHistoryLength(impossibleHistorySize) // signals workflow loop to exit
					state.finished = true                                // signals test to exit
				}
			}
			s.env.RegisterDelayedCallback(cb.f, delay)
		}
	}
}

func (s *workflowSuite) runAcrossContinue(
	runs []workflowRun,
	cbs []delayedCallback,
	sched *schedulepb.Schedule,
) {
	// fill this in so callers don't need to
	sched.Action = s.defaultAction("myid")

	for _, every := range []int{1, 2, 3, 5, 7, 11, 1000} {
		s.T().Logf("running %s with continue-as-new every %d iterations", s.T().Name(), every)

		startTime := baseStartTime
		startArgs := &schedulespb.StartScheduleArgs{
			Schedule: sched,
			State: &schedulespb.InternalState{
				Namespace:     "myns",
				NamespaceId:   "mynsid",
				ScheduleId:    "myschedule",
				ConflictToken: InitialConflictToken,
			},
		}
		CurrentTweakablePolicies.IterationsBeforeContinueAsNew = every
		state := runAcrossContinueState{
			started: make(map[string]time.Time),
		}
		for {
			s.env = s.NewTestWorkflowEnvironment()
			s.env.SetStartTime(startTime)

			s.setupMocksForWorkflows(runs, &state)
			s.setupDelayedCallbacks(startTime, cbs, &state)

			s.T().Logf("starting workflow with CAN every %d iterations, start time %s",
				CurrentTweakablePolicies.IterationsBeforeContinueAsNew, startTime)
			s.env.ExecuteWorkflow(SchedulerWorkflow, startArgs)
			s.T().Logf("finished workflow, time is now %s, finished is %v", s.now(), state.finished)

			s.True(s.env.IsWorkflowCompleted())
			result := s.env.GetWorkflowError()
			var canErr *workflow.ContinueAsNewError
			s.Require().ErrorAs(result, &canErr, "result: %v", result)

			s.env.AssertExpectations(s.T())

			if state.finished {
				break
			}

			startTime = s.now()
			startArgs = nil
			s.Require().NoError(payloads.Decode(canErr.Input, &startArgs))
		}
		// check starts that we actually got
		s.Require().Lenf(state.started, len(runs), "started %#v", state.started)
		for _, run := range runs {
			actual := state.started[run.id]
			inRange := !actual.Before(run.start.Add(-run.startTolerance)) && !actual.After(run.start.Add(run.startTolerance))
			s.Truef(inRange, "%v != %v for %s", run.start, state.started[run.id], run.id)
		}
	}
}

func (s *workflowSuite) TestStart() {
	// written using low-level mocks so we can test all fields in the start request

	userMetadata := &sdkpb.UserMetadata{
		Summary: &commonpb.Payload{
			Metadata: map[string][]byte{"test_key": []byte(`test_val`)},
			Data:     []byte(`Test summary Data`),
		},
		Details: &commonpb.Payload{
			Metadata: map[string][]byte{"test_key": []byte(`test_val`)},
			Data:     []byte(`Test Details Data`),
		},
	}
	versioningOverride := &workflowpb.VersioningOverride{
		Override: &workflowpb.VersioningOverride_Pinned{
			Pinned: &workflowpb.VersioningOverride_PinnedOverride{
				Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
				Version: &deploymentpb.WorkerDeploymentVersion{
					DeploymentName: "mydeployment",
					BuildId:        "mybuild",
				},
			},
		},
	}
	action := s.defaultAction("myid")
	action.Action.(*schedulepb.ScheduleAction_StartWorkflow).StartWorkflow.UserMetadata = userMetadata
	action.Action.(*schedulepb.ScheduleAction_StartWorkflow).StartWorkflow.VersioningOverride = versioningOverride

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC).Equal(s.now()))
		s.Nil(req.Request.LastCompletionResult)
		s.Nil(req.Request.ContinuedFailure)
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		s.NotEmpty(req.Request.RequestId)
		s.Equal("mywf", req.Request.WorkflowType.Name)
		s.Equal("mytq", req.Request.TaskQueue.Name)
		s.Equal(`"value"`, payload.ToString(req.Request.Memo.Fields["mymemo"]))
		s.Equal(`"value"`, payload.ToString(req.Request.SearchAttributes.IndexedFields["myfield"]))
		s.Equal(`"myschedule"`, payload.ToString(req.Request.SearchAttributes.IndexedFields[sadefs.TemporalScheduledById]))
		s.Equal(`"2022-06-01T00:15:00Z"`, payload.ToString(req.Request.SearchAttributes.IndexedFields[sadefs.TemporalScheduledStartTime]))
		protoassert.ProtoEqual(s.T(), userMetadata, req.Request.GetUserMetadata())
		protorequire.ProtoEqual(s.T(), versioningOverride, req.Request.GetVersioningOverride())

		return nil, nil
	})

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(55 * time.Minute),
			}},
		},
		Action: action,
	}, 2)
	// two iterations to start one workflow: first will sleep, second will start and then sleep again
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestMigratedBufferedStartPreservesIdempotencyIDs() {
	// MigrationHandoffFixes isn't yet the shipped CurrentTweakablePolicies.Version
	// (see the TODO on CurrentTweakablePolicies in workflow.go), so force it here to
	// exercise the branch regardless of the current rollout state.
	prevVersion := CurrentTweakablePolicies.Version
	CurrentTweakablePolicies.Version = MigrationHandoffFixes
	defer func() { CurrentTweakablePolicies.Version = prevVersion }()

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("migrated-workflow-id", req.Request.WorkflowId)
		s.Equal("migrated-request-id", req.Request.RequestId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 1
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, s.migratedStartScheduleArgs())
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestMigratedBufferedStartUsesLegacyIDsAtOldVersion() {
	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = TriggerImmediatelyTimestamp

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("configured-workflow-id-2022-06-01T00:00:00Z", req.Request.WorkflowId)
		s.NotEmpty(req.Request.RequestId)
		s.NotEqual("migrated-request-id", req.Request.RequestId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 1
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, s.migratedStartScheduleArgs())
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestNativeBufferedStartFallsBackAtNewVersion() {
	// Complement to TestMigratedBufferedStart*: a schedule that never went through
	// CHASM has BufferedStart.WorkflowId/RequestId empty (the common case -- see
	// the proto comment on those fields), even once MigrationHandoffFixes is
	// active. Guards against the migrated-ID branch swallowing the native-start
	// fallback (legacy generated workflow ID, including the AlwaysAppendTimestamp
	// suffix, and a freshly generated request ID).
	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = MigrationHandoffFixes

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		s.NotEmpty(req.Request.RequestId)
		return nil, nil
	})

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(55 * time.Minute),
			}},
		},
	}, 2)
	// two iterations to start one workflow: first will sleep, second will start and then sleep again
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) migratedStartScheduleArgs() *schedulespb.StartScheduleArgs {
	return &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
			},
			Action: s.defaultAction("configured-workflow-id"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
			BufferedStarts: []*schedulespb.BufferedStart{{
				NominalTime:   timestamppb.New(baseStartTime),
				ActualTime:    timestamppb.New(baseStartTime),
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
				Manual:        true,
				RequestId:     "migrated-request-id",
				WorkflowId:    "migrated-workflow-id",
			}},
		},
	}
}

func (s *workflowSuite) TestInitialPatch() {
	// written using low-level mocks so we can set initial patch

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:00:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:00:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			CloseTime: timestamppb.New(baseStartTime.Add(10 * time.Minute)),
		}, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 2
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(55 * time.Minute),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
		InitialPatch: &schedulepb.SchedulePatch{
			TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{},
		},
	})
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
	// The prior action closed (00:10) before the next start was even due (00:15), so the next
	// start ran exactly on time -- it was never blocked waiting on the prior action. DesiredTime
	// must stay at ActualTime, reporting zero delay, not the idle gap since the prior close.
	s.Equal([]time.Duration{0}, s.metrics.timerValues(metrics.ScheduleActionDelay.Name()))
}

// TestRefreshCompletionDesiredTimeBacklog verifies the actual regression this fix targets: a
// refresh discovering that the prior action closed AFTER the next buffered start's own due time
// -- i.e. that start was genuinely blocked waiting on it -- backdates DesiredTime, so
// ScheduleActionDelay measures from the real close instead of the start's original scheduled
// time.
//
// A long-poll watcher gets installed as soon as a start is buffered behind a still-running
// action, so that watcher (not a later refresh) is what normally discovers a genuine backlog's
// completion. To exercise the refresh path specifically, this test never lets the long-poll
// watcher resolve; discovery instead comes from an explicit refresh signal, mirroring the
// watcher-interruption/worker-restart case described where refreshWorkflows finds a completion
// the long-poll watcher missed.
func (s *workflowSuite) TestRefreshCompletionDesiredTimeBacklog() {
	prevVersion := CurrentTweakablePolicies.Version
	CurrentTweakablePolicies.Version = RefreshCompletionDesiredTime
	defer func() { CurrentTweakablePolicies.Version = prevVersion }()

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:00:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	// The first scheduled tick (:15) buffers behind the still-running manual action.
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:00:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}, nil
	})
	// A long-poll watcher is installed right after. Resolve it well after the explicit refresh
	// below is expected to have already discovered completion and started the buffered action,
	// so discovery here is unambiguously via refresh; this resolution becomes a harmless,
	// already-a-no-op duplicate (BufferedStarts is empty and the action is no longer running by
	// then).
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.MatchedBy(func(req *schedulespb.WatchWorkflowRequest) bool {
		return req.LongPoll
	})).Once().AfterFn(func() time.Duration {
		return 20 * time.Minute
	}).Return(func(ctx context.Context, req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		return &schedulespb.WatchWorkflowResponse{
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			CloseTime: timestamppb.New(baseStartTime.Add(20 * time.Minute)),
		}, nil
	})
	// An explicit refresh signal at :25 discovers the manual action actually closed at :20 --
	// after the buffered start's own due time of :15, i.e. genuinely blocked.
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNameRefresh, nil)
	}, 25*time.Minute)
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 25, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:00:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			CloseTime: timestamppb.New(baseStartTime.Add(20 * time.Minute)),
		}, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 25, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 3
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(15 * time.Minute),
				}},
			},
			Action: s.defaultAction("myid"),
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
			},
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
		InitialPatch: &schedulepb.SchedulePatch{
			TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{},
		},
	})
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
	// Blocked from :15 (its own due time) until :20 (when the prior action actually closed):
	// zero delay here would hide the very bug this test exists to catch.
	s.Equal([]time.Duration{5 * time.Minute}, s.metrics.timerValues(metrics.ScheduleActionDelay.Name()))
}

// TestRefreshCompletionDesiredTimeBacklogAtOldVersion pins the pre-fix behavior for histories
// recorded below RefreshCompletionDesiredTime: it runs the exact same genuinely-blocked scenario
// as TestRefreshCompletionDesiredTimeBacklog above (refresh discovers a close after the buffered
// start's own due time), but at the old version, where the refresh path must stay a no-op even
// though the close time would otherwise qualify for backdating. This is the case the version gate
// exists to protect: without it, a mixed-fleet rolling deploy of this fix could have an old binary
// record a continue-as-new Input with DesiredTime unset, and a new binary later replay that same
// history and compute DesiredTime differently, breaking determinism.
func (s *workflowSuite) TestRefreshCompletionDesiredTimeBacklogAtOldVersion() {
	prevVersion := CurrentTweakablePolicies.Version
	CurrentTweakablePolicies.Version = TriggerImmediatelyTimestamp
	defer func() { CurrentTweakablePolicies.Version = prevVersion }()

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:00:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:00:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}, nil
	})
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.MatchedBy(func(req *schedulespb.WatchWorkflowRequest) bool {
		return req.LongPoll
	})).Once().AfterFn(func() time.Duration {
		return 20 * time.Minute
	}).Return(func(ctx context.Context, req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		return &schedulespb.WatchWorkflowResponse{
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			CloseTime: timestamppb.New(baseStartTime.Add(20 * time.Minute)),
		}, nil
	})
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNameRefresh, nil)
	}, 25*time.Minute)
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 25, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:00:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			CloseTime: timestamppb.New(baseStartTime.Add(20 * time.Minute)),
		}, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 25, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 3
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(15 * time.Minute),
				}},
			},
			Action: s.defaultAction("myid"),
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
			},
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
		InitialPatch: &schedulepb.SchedulePatch{
			TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{},
		},
	})
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
	// Falls back to the scheduled (actual) time, not the prior action's close time: due at :15,
	// started at :25, a 10 minute delay -- the pre-fix baseline. If this ever comes back 5 minutes
	// (the fixed value from the sibling test above), the version gate has stopped doing its job.
	s.Equal([]time.Duration{10 * time.Minute}, s.metrics.timerValues(metrics.ScheduleActionDelay.Name()))
}

func TestShouldBackdateDesiredTime(t *testing.T) {
	base := baseStartTime
	dueAt15 := timestamppb.New(base.Add(15 * time.Minute))

	dueAt10 := timestamppb.New(base.Add(10 * time.Minute))
	dueAt20 := timestamppb.New(base.Add(20 * time.Minute))
	dueAt25 := timestamppb.New(base.Add(25 * time.Minute))

	testCases := []struct {
		name                      string
		long                      bool
		closeTime                 *timestamppb.Timestamp
		currentDesiredTime        *timestamppb.Timestamp
		nextActualTime            *timestamppb.Timestamp
		nextResolvedOverlapPolicy enumspb.ScheduleOverlapPolicy
		want                      bool
	}{
		{
			name: "long poll always backdates regardless of policy or timing",
			long: true,
			// close before due and ALLOW_ALL would both independently forbid backdating on the
			// refresh path; the long-poll path predates and ignores both.
			closeTime:                 timestamppb.New(base.Add(10 * time.Minute)),
			nextActualTime:            dueAt15,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
			want:                      true,
		},
		{
			name:                      "refresh with nil close time never backdates",
			long:                      false,
			closeTime:                 nil,
			nextActualTime:            dueAt15,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
			want:                      false,
		},
		{
			name:                      "refresh with close before due time does not backdate: start ran on time",
			long:                      false,
			closeTime:                 timestamppb.New(base.Add(10 * time.Minute)),
			nextActualTime:            dueAt15,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
			want:                      false,
		},
		{
			name:                      "refresh with close after due time backdates under BUFFER_ONE: genuinely blocked",
			long:                      false,
			closeTime:                 timestamppb.New(base.Add(20 * time.Minute)),
			nextActualTime:            dueAt15,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
			want:                      true,
		},
		{
			name:                      "refresh with close after due time backdates under BUFFER_ALL",
			long:                      false,
			closeTime:                 timestamppb.New(base.Add(20 * time.Minute)),
			nextActualTime:            dueAt15,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
			want:                      true,
		},
		{
			name:                      "refresh with close after due time backdates under CANCEL_OTHER",
			long:                      false,
			closeTime:                 timestamppb.New(base.Add(20 * time.Minute)),
			nextActualTime:            dueAt15,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER,
			want:                      true,
		},
		{
			name:                      "refresh with close after due time backdates under TERMINATE_OTHER",
			long:                      false,
			closeTime:                 timestamppb.New(base.Add(20 * time.Minute)),
			nextActualTime:            dueAt15,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER,
			want:                      true,
		},
		{
			name:                      "refresh with close after due time backdates under SKIP",
			long:                      false,
			closeTime:                 timestamppb.New(base.Add(20 * time.Minute)),
			nextActualTime:            dueAt15,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
			want:                      true,
		},
		{
			// The regression this test guards against: a schedule policy change to ALLOW_ALL
			// means processBuffer starts this entry regardless of isRunning, so it was never
			// blocked on the workflow whose close the refresh just discovered. Backdating here
			// would understate schedule_action_delay by attributing an unrelated close time.
			name:                      "refresh with close after due time does NOT backdate under ALLOW_ALL",
			long:                      false,
			closeTime:                 timestamppb.New(base.Add(20 * time.Minute)),
			nextActualTime:            dueAt15,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
			want:                      false,
		},
		{
			// refreshWorkflows calls this once per tracked RunningWorkflows execution. If a
			// later-processed result closed earlier than one already recorded this pass, it must
			// not overwrite the later (maximum) close time with an earlier one.
			name:                      "refresh does NOT overwrite a later already-recorded close time with an earlier one",
			long:                      false,
			closeTime:                 dueAt20,
			currentDesiredTime:        dueAt25,
			nextActualTime:            dueAt10,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
			want:                      false,
		},
		{
			name:                      "refresh DOES move the close time forward when the new one is later",
			long:                      false,
			closeTime:                 dueAt25,
			currentDesiredTime:        dueAt20,
			nextActualTime:            dueAt10,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
			want:                      true,
		},
		{
			name:                      "refresh with no prior desired time set backdates normally",
			long:                      false,
			closeTime:                 dueAt20,
			currentDesiredTime:        nil,
			nextActualTime:            dueAt10,
			nextResolvedOverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
			want:                      true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := shouldBackdateDesiredTime(
				tc.long,
				tc.closeTime,
				tc.currentDesiredTime,
				tc.nextActualTime,
				tc.nextResolvedOverlapPolicy,
			)
			require.Equal(t, tc.want, got)
		})
	}
}

func (s *workflowSuite) TestCatchupWindow() {
	// written using low-level mocks so we can set initial state

	// one catchup
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-05-31T23:17:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 17, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-05-31T23:17:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil
	})
	// one on time
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 17, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:17:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	s.env.RegisterDelayedCallback(func() {
		s.Equal(int64(5), s.describe().Info.MissedCatchupWindow)
	}, 18*time.Minute)

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 2
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Calendar: []*schedulepb.CalendarSpec{{
					Minute: "17",
					Hour:   "*",
				}},
			},
			Action: s.defaultAction("myid"),
			Policies: &schedulepb.SchedulePolicies{
				CatchupWindow: durationpb.New(1 * time.Hour),
			},
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
			// workflow "woke up" after 6 hours
			LastProcessedTime: timestamppb.New(time.Date(2022, 5, 31, 18, 0, 0, 0, time.UTC)),
		},
	})
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestCatchupWindowWhilePaused() {
	// written using low-level mocks so we can set initial state

	s.env.RegisterDelayedCallback(func() {
		// should not count any "misses" since we were paused
		s.Equal(int64(0), s.describe().Info.MissedCatchupWindow)
		// unpause just to make the test end cleanly
		s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{Unpause: "go ahead"})
	}, 3*time.Minute)
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 17, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:17:00Z", req.Request.WorkflowId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 3
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Calendar: []*schedulepb.CalendarSpec{{
					Minute: "17",
					Hour:   "*",
				}},
			},
			Action: s.defaultAction("myid"),
			Policies: &schedulepb.SchedulePolicies{
				CatchupWindow: durationpb.New(1 * time.Hour),
			},
			State: &schedulepb.ScheduleState{
				Paused: true,
			},
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
			// workflow "woke up" after 6 hours
			LastProcessedTime: timestamppb.New(time.Date(2022, 5, 31, 18, 0, 0, 0, time.UTC)),
		},
	})
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()), s.env.GetWorkflowError())
}

func (s *workflowSuite) TestOverlapSkip() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T00:05:00Z",
				start:  time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 12, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// :10 is skipped
			{
				id:     "myid-2022-06-01T00:15:00Z",
				start:  time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 17, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 0, 11, 0, 0, time.UTC),
				f: func() {
					s.Equal(int64(1), s.describe().Info.OverlapSkipped)
					s.Equal([]string{"myid-2022-06-01T00:05:00Z"}, s.runningWorkflows())
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 16, 0, 0, time.UTC),
				f: func() {
					s.Equal([]string{"myid-2022-06-01T00:15:00Z"}, s.runningWorkflows())
				},
			},
			{
				at:         time.Date(2022, 6, 1, 0, 18, 0, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(5 * time.Minute),
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
			},
		},
	)
}

func (s *workflowSuite) TestOverlapBufferOne() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T00:05:00Z",
				start:  time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 27, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// first buffered one:
			{
				id:     "myid-2022-06-01T00:10:00Z",
				start:  time.Date(2022, 6, 1, 0, 27, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 29, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// skipped over :15, :20, :25
			{
				id:     "myid-2022-06-01T00:30:00Z",
				start:  time.Date(2022, 6, 1, 0, 30, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 39, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 0, 6, 0, 0, time.UTC),
				f:  func() { s.Equal([]string{"myid-2022-06-01T00:05:00Z"}, s.runningWorkflows()) },
			},
			{
				at: time.Date(2022, 6, 1, 0, 11, 0, 0, time.UTC),
				f: func() {
					s.Equal(int64(1), s.describe().Info.BufferSize)
					s.Equal(int64(0), s.describe().Info.OverlapSkipped)
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 16, 0, 0, time.UTC),
				f: func() {
					s.Equal(int64(1), s.describe().Info.BufferSize)
					s.Equal(int64(1), s.describe().Info.OverlapSkipped)
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 26, 0, 0, time.UTC),
				f: func() {
					s.Equal(int64(1), s.describe().Info.BufferSize)
					s.Equal(int64(3), s.describe().Info.OverlapSkipped)
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 31, 0, 0, time.UTC),
				f:  func() { s.Equal([]string{"myid-2022-06-01T00:30:00Z"}, s.runningWorkflows()) },
			},
			{
				at: time.Date(2022, 6, 1, 0, 32, 0, 0, time.UTC),
				f: func() {
					s.Equal(int64(0), s.describe().Info.BufferSize)
					s.Equal(int64(3), s.describe().Info.OverlapSkipped)
				},
			},
			{
				at:         time.Date(2022, 6, 1, 0, 34, 59, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(5 * time.Minute),
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
			},
		},
	)
}

func (s *workflowSuite) TestOverlapBufferAll() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T00:05:00Z",
				start:  time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 17, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// first buffered one:
			{
				id:     "myid-2022-06-01T00:10:00Z",
				start:  time.Date(2022, 6, 1, 0, 17, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 19, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// next buffered one, and also one more gets buffered:
			{
				id:     "myid-2022-06-01T00:15:00Z",
				start:  time.Date(2022, 6, 1, 0, 19, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 22, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// still buffered:
			{
				id:     "myid-2022-06-01T00:20:00Z",
				start:  time.Date(2022, 6, 1, 0, 22, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 23, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// finally back on track:
			{
				id:     "myid-2022-06-01T00:25:00Z",
				start:  time.Date(2022, 6, 1, 0, 25, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 27, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 0, 20, 0, 0, time.UTC),
				f:  func() { s.Equal([]string{"myid-2022-06-01T00:15:00Z"}, s.runningWorkflows()) },
			},
			{
				at: time.Date(2022, 6, 1, 0, 22, 30, 0, time.UTC),
				f:  func() { s.Equal([]string{"myid-2022-06-01T00:20:00Z"}, s.runningWorkflows()) },
			},
			{
				at:         time.Date(2022, 6, 1, 0, 29, 30, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(5 * time.Minute),
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
			},
		},
	)
}

func (s *workflowSuite) TestBufferLimit() {
	originalMaxBufferSize := CurrentTweakablePolicies.MaxBufferSize
	CurrentTweakablePolicies.MaxBufferSize = 2
	defer func() { CurrentTweakablePolicies.MaxBufferSize = originalMaxBufferSize }()

	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T00:05:00Z",
				start:  time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 22, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// first buffered one:
			{
				id:     "myid-2022-06-01T00:10:00Z",
				start:  time.Date(2022, 6, 1, 0, 22, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 23, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// next buffered one, and also one more gets buffered:
			{
				id:     "myid-2022-06-01T00:15:00Z",
				start:  time.Date(2022, 6, 1, 0, 23, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 24, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// run :20 does not fit in the buffer. finally back on track for :25
			{
				id:     "myid-2022-06-01T00:25:00Z",
				start:  time.Date(2022, 6, 1, 0, 25, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 27, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 0, 20, 30, 0, time.UTC),
				f: func() {
					s.Equal([]string{"myid-2022-06-01T00:05:00Z"}, s.runningWorkflows())
					s.Equal(int64(2), s.describe().Info.BufferSize)
					s.Equal(int64(1), s.describe().Info.BufferDropped)
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 23, 30, 0, time.UTC),
				f: func() {
					s.Equal([]string{"myid-2022-06-01T00:15:00Z"}, s.runningWorkflows())
					s.Equal(int64(0), s.describe().Info.BufferSize)
					s.Equal(int64(1), s.describe().Info.BufferDropped)
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 25, 30, 0, time.UTC),
				f: func() {
					s.Equal([]string{"myid-2022-06-01T00:25:00Z"}, s.runningWorkflows())
					s.Equal(int64(0), s.describe().Info.BufferSize)
					s.Equal(int64(1), s.describe().Info.BufferDropped)
				},
			},
			{
				at:         time.Date(2022, 6, 1, 0, 29, 30, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(5 * time.Minute),
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
			},
		},
	)
}

func (s *workflowSuite) TestOverlapCancel() {
	// written using low-level mocks so we can mock CancelWorkflow without adding support in
	// the framework

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 1, 10, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}, nil
	})
	// will cancel and then long poll to wait for it
	s.expectCancel(func(req *schedulespb.CancelWorkflowRequest) error {
		s.True(time.Date(2022, 6, 1, 1, 10, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Execution.WorkflowId)
		return nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 1, 10, 15, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Execution.WorkflowId)
		s.True(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil
	}).After(15 * time.Second)
	// now it'll run the next one
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 1, 10, 15, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T01:10:00Z", req.Request.WorkflowId)
		return nil, nil
	})

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(55 * time.Minute),
			}},
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER,
		},
	}, 4)
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestOverlapTerminate() {
	// written using low-level mocks so we can mock TerminateWorkflow without adding support in
	// the framework

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 1, 10, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}, nil
	})
	// will terminate and then long poll to wait for it (could be improved since
	// we don't have to wait after terminate)
	s.expectTerminate(func(req *schedulespb.TerminateWorkflowRequest) error {
		s.True(time.Date(2022, 6, 1, 1, 10, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Execution.WorkflowId)
		return nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 1, 10, 1, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Execution.WorkflowId)
		s.True(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		}, nil
	}).After(1 * time.Second)
	// now it'll run the next one
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 1, 10, 1, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T01:10:00Z", req.Request.WorkflowId)
		return nil, nil
	})

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(55 * time.Minute),
			}},
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER,
		},
	}, 4)
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestOverlapAllowAll() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T00:05:00Z",
				start:  time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 17, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T00:10:00Z",
				start:  time.Date(2022, 6, 1, 0, 10, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 22, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T00:15:00Z",
				start:  time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 16, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T00:20:00Z",
				start:  time.Date(2022, 6, 1, 0, 20, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 22, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at:         time.Date(2022, 6, 1, 0, 24, 30, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(5 * time.Minute),
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
			},
		},
	)
}

func (s *workflowSuite) TestFailedStart() {
	s.T().Skip("the workflow test framework seems to have bugs around local activities that fail")

	// written using low-level mocks so we can fail a StartWorkflow

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:05:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 10, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:05:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil
	})
	// failed start, but doesn't do anything else until next scheduled time
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 10, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:10:00Z", req.Request.WorkflowId)
		return nil, errors.New("failed to start!")
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	// TODO: buffer two or more starts using backfill, then have the first start fail, and
	// check that the second start is attempted immediately after, without sleeping.

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(5 * time.Minute),
			}},
		},
	}, 4)
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestLastCompletionResultAndContinuedFailure() {
	// written using low-level mocks so we can return results/failures and check fields of
	// start workflow requests

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:05:00Z", req.Request.WorkflowId)
		s.Nil(req.Request.LastCompletionResult)
		s.Nil(req.Request.ContinuedFailure)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:05:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			ResultFailure: &schedulespb.WatchWorkflowResponse_Result{
				Result: payloads.EncodeString("res1"),
			},
		}, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:10:00Z", req.Request.WorkflowId)
		s.Equal(`["res1"]`, payloads.ToString(req.Request.LastCompletionResult))
		s.Nil(req.Request.ContinuedFailure)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:10:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
			ResultFailure: &schedulespb.WatchWorkflowResponse_Failure{
				Failure: &failurepb.Failure{Message: "oops"},
			},
		}, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		s.Equal(`["res1"]`, payloads.ToString(req.Request.LastCompletionResult))
		s.Equal(`oops`, req.Request.ContinuedFailure.Message)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:15:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			ResultFailure: &schedulespb.WatchWorkflowResponse_Result{
				Result: payloads.EncodeString("works again"),
			},
		}, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:20:00Z", req.Request.WorkflowId)
		s.Equal(`["works again"]`, payloads.ToString(req.Request.LastCompletionResult))
		s.Nil(req.Request.ContinuedFailure)
		return nil, nil
	})

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(5 * time.Minute),
			}},
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		},
	}, 5)
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestOnlyStartForAllowAll() {
	// written using low-level mocks so we can check fields of start workflow requests

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:05:00Z", req.Request.WorkflowId)
		s.Nil(req.Request.LastCompletionResult)
		s.Nil(req.Request.ContinuedFailure)
		return nil, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:10:00Z", req.Request.WorkflowId)
		s.Nil(req.Request.LastCompletionResult)
		s.Nil(req.Request.ContinuedFailure)
		return nil, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		s.Nil(req.Request.LastCompletionResult)
		s.Nil(req.Request.ContinuedFailure)
		return nil, nil
	})

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(5 * time.Minute),
			}},
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		},
	}, 4)
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestPauseOnFailure() {
	// written using low-level mocks so we can return failures

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:05:00Z", req.Request.WorkflowId)
		s.Nil(req.Request.LastCompletionResult)
		s.Nil(req.Request.ContinuedFailure)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 10, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:05:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
			ResultFailure: &schedulespb.WatchWorkflowResponse_Failure{
				Failure: &failurepb.Failure{Message: "oops"},
			},
		}, nil
	})
	s.env.RegisterDelayedCallback(func() {
		s.False(s.describe().Schedule.State.Paused)
	}, 9*time.Minute)
	s.env.RegisterDelayedCallback(func() {
		desc := s.describe()
		s.True(desc.Schedule.State.Paused)
		s.Contains(desc.Schedule.State.Notes, "paused due to workflow failure")
		s.Contains(desc.Schedule.State.Notes, "oops")
	}, 11*time.Minute)

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(5 * time.Minute),
			}},
		},
		Policies: &schedulepb.SchedulePolicies{
			PauseOnFailure: true,
		},
	}, 3)
	s.True(s.env.IsWorkflowCompleted())
	// doesn't end properly since it sleeps forever after pausing
}

func (s *workflowSuite) TestCompileError() {
	// written using low-level mocks since it sleeps forever

	s.env.RegisterDelayedCallback(func() {
		s.Contains(s.describe().Info.InvalidScheduleError, "Month is not in range [1-12]")
	}, 1*time.Minute)

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Calendar: []*schedulepb.CalendarSpec{{
				Month: "juneuary",
			}},
		},
	}, 1)
	// doesn't end properly since it sleeps forever
}

func (s *workflowSuite) TestTriggerImmediate() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T00:15:00Z",
				start:  time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 40, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T00:30:00Z",
				start:  time.Date(2022, 6, 1, 0, 30, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 50, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 0, 20, 0, 0, time.UTC),
				f: func() {
					// this gets skipped because a scheduled run is still running
					s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
						TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{
							ScheduledTime: timestamppb.New(time.Date(2022, 6, 1, 0, 20, 0, 0, time.UTC)),
						},
					})
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 25, 0, 0, time.UTC),
				f: func() {
					// Validate that the first trigger was skipped
					desc := s.describe()
					s.Equal(int64(1), desc.Info.OverlapSkipped, "First trigger should have been skipped due to overlap policy")
					s.Equal([]string{"myid-2022-06-01T00:15:00Z"}, s.runningWorkflows(), "Only the scheduled workflow should be running")
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 30, 0, 0, time.UTC),
				f: func() {
					// this one runs with overridden overlap policy
					s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
						TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{
							ScheduledTime: timestamppb.New(time.Date(2022, 6, 1, 0, 30, 0, 0, time.UTC)),
							OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
						},
					})
				},
			},
			{
				at:         time.Date(2022, 6, 1, 0, 54, 0, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(55 * time.Minute),
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
			},
		},
	)
}

func (s *workflowSuite) TestBackfill() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-05-31T19:00:00Z",
				start:  time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 9, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-05-31T19:17:00Z",
				start:  time.Date(2022, 6, 1, 0, 9, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 13, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-05-31T19:34:00Z",
				start:  time.Date(2022, 6, 1, 0, 13, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 23, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-05-31T19:51:00Z",
				start:  time.Date(2022, 6, 1, 0, 23, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 25, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// this is the scheduled one
			{
				id:     "myid-2022-07-31T19:00:00Z",
				start:  time.Date(2022, 7, 31, 19, 0, 0, 0, time.UTC),
				end:    time.Date(2022, 7, 31, 19, 5, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC),
				f: func() {
					s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
						BackfillRequest: []*schedulepb.BackfillRequest{{
							StartTime:     timestamppb.New(time.Date(2022, 5, 31, 0, 0, 0, 0, time.UTC)),
							EndTime:       timestamppb.New(time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC)),
							OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
						}},
					})
				},
			},
			{
				at:         time.Date(2022, 7, 31, 19, 6, 0, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Calendar: []*schedulepb.CalendarSpec{{
					Minute:     "*/17",
					Hour:       "19",
					DayOfMonth: "31",
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
			},
		},
	)
}

func (s *workflowSuite) TestBackfillInclusiveStartEnd() {
	s.runAcrossContinue(
		[]workflowRun{
			// if start and end time were not inclusive, this backfill run would not exist
			{
				id:     "myid-2022-05-31T19:17:00Z",
				start:  time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 9, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// this is the scheduled one
			{
				id:     "myid-2022-07-31T19:00:00Z",
				start:  time.Date(2022, 7, 31, 19, 0, 0, 0, time.UTC),
				end:    time.Date(2022, 7, 31, 19, 5, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 0, 5, 0, 0, time.UTC),
				f: func() {
					triggerBackfillTime := time.Date(2022, 5, 31, 19, 17, 0, 0, time.UTC)
					triggerBackfill := &schedulepb.BackfillRequest{
						StartTime:     timestamppb.New(triggerBackfillTime),
						EndTime:       timestamppb.New(triggerBackfillTime),
						OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
					}

					ignoreBackfillTime := triggerBackfillTime.Add(500 * time.Millisecond)
					ignoreBackfill := &schedulepb.BackfillRequest{
						StartTime:     timestamppb.New(ignoreBackfillTime),
						EndTime:       timestamppb.New(ignoreBackfillTime),
						OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
					}

					s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
						BackfillRequest: []*schedulepb.BackfillRequest{triggerBackfill, ignoreBackfill},
					})
				},
			},
			{
				at:         time.Date(2022, 7, 31, 19, 6, 0, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Calendar: []*schedulepb.CalendarSpec{{
					Minute:     "*/17",
					Hour:       "19",
					DayOfMonth: "31",
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
			},
		},
	)
}

func (s *workflowSuite) TestHugeBackfillAllowAll() {
	prevTweakables := CurrentTweakablePolicies
	CurrentTweakablePolicies.MaxBufferSize = 30 // make smaller for testing
	defer func() { CurrentTweakablePolicies = prevTweakables }()

	// This has been run for up to 5000, but it takes a very long time. Run only 100 normally.
	const backfillRuns = 100
	const backfills = 4
	// The number that we process per iteration, with a 1s sleep per iteration, makes an
	// effective "rate limit" for processing allow-all backfills. This is different from the
	// explicit rate limit.
	rateLimit := CurrentTweakablePolicies.BackfillsPerIteration

	base := time.Date(2001, 8, 6, 0, 0, 0, 0, time.UTC)
	runs := make([]workflowRun, backfillRuns)
	for i := range runs {
		t := base.Add(time.Duration(i) * time.Hour)
		actual := baseStartTime.Add(time.Minute).Add(time.Duration(i/rateLimit) * time.Second)
		runs[i] = workflowRun{
			id:    "myid-" + t.Format(time.RFC3339),
			start: actual,
			// increase this number if this test fails for no reason:
			startTolerance: 8 * time.Second, // the "rate limit" isn't exact
			end:            actual.Add(time.Minute),
			result:         enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		}
	}

	delayedCallbacks := make([]delayedCallback, backfills)
	for i := range delayedCallbacks {
		delayedCallbacks[i] = delayedCallback{
			// test environment seems to get confused if the callback falls on the same instant
			// as a workflow timer, so use an odd interval to force it to be different.
			at: baseStartTime.Add(time.Minute).Add(time.Duration(i) * 1113 * time.Millisecond),
			f: func() {
				s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
					BackfillRequest: []*schedulepb.BackfillRequest{{
						StartTime:     timestamppb.New(base.Add(time.Duration(i*backfillRuns/backfills) * time.Hour)),
						EndTime:       timestamppb.New(base.Add(time.Duration((i+1)*backfillRuns/backfills-1) * time.Hour)),
						OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
					}},
				})
			},
		}
	}

	delayedCallbacks = append(delayedCallbacks, delayedCallback{
		at:         baseStartTime.Add(50 * time.Minute),
		finishTest: true,
	})

	s.runAcrossContinue(
		runs,
		delayedCallbacks,
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
			},
		},
	)
}

func (s *workflowSuite) TestHugeBackfillBuffer() {
	prevTweakables := CurrentTweakablePolicies
	CurrentTweakablePolicies.MaxBufferSize = 30 // make smaller for testing
	defer func() { CurrentTweakablePolicies = prevTweakables }()

	// This has been run for up to 3000, but it takes a very long time. Run only 100 normally.
	const backfillRuns = 100
	const backfills = 4

	base := time.Date(2001, 8, 6, 0, 0, 0, 0, time.UTC)
	runs := make([]workflowRun, backfillRuns)
	duration := 56 * time.Second
	for i := range runs {
		t := base.Add(time.Duration(i) * time.Hour)
		actual := baseStartTime.Add(time.Minute).Add(time.Duration(i) * duration)
		runs[i] = workflowRun{
			id:     "myid-" + t.Format(time.RFC3339),
			start:  actual,
			end:    actual.Add(duration),
			result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		}
	}
	testEnd := baseStartTime.Add(time.Minute).Add(time.Duration(backfillRuns) * duration)
	// also add normal runs during the time it takes them all to run
	for t := baseStartTime.Add(time.Hour); t.Before(testEnd); t = t.Add(time.Hour) {
		runs = append(runs, workflowRun{
			id:     "myid-" + t.Format(time.RFC3339),
			start:  t,
			end:    t.Add(duration),
			result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		})
	}

	delayedCallbacks := make([]delayedCallback, backfills)
	for i := range delayedCallbacks {
		delayedCallbacks[i] = delayedCallback{
			at: baseStartTime.Add(time.Minute).Add(time.Duration(i) * 1113 * time.Millisecond),
			f: func() {
				s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
					BackfillRequest: []*schedulepb.BackfillRequest{{
						StartTime:     timestamppb.New(base.Add(time.Duration(i*backfillRuns/backfills) * time.Hour)),
						EndTime:       timestamppb.New(base.Add(time.Duration((i+1)*backfillRuns/backfills-1) * time.Hour)),
						OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
					}},
				})
			},
		}
	}

	delayedCallbacks = append(delayedCallbacks, delayedCallback{
		at:         testEnd,
		finishTest: true,
	})

	s.runAcrossContinue(
		runs,
		delayedCallbacks,
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
			},
		},
	)
}

func (s *workflowSuite) TestPause() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T00:03:00Z",
				start:  time.Date(2022, 6, 1, 0, 3, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 4, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T00:06:00Z",
				start:  time.Date(2022, 6, 1, 0, 6, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 7, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// paused for a while
			{
				id:     "myid-2022-06-01T00:27:00Z",
				start:  time.Date(2022, 6, 1, 0, 27, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 28, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 0, 7, 7, 0, time.UTC),
				f: func() {
					s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
						Pause: "paused",
					})
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 12, 7, 0, time.UTC),
				f: func() {
					desc := s.describe()
					s.True(desc.Schedule.State.Paused)
					s.Equal("paused", desc.Schedule.State.Notes)
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 26, 7, 0, time.UTC),
				f: func() {
					s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
						Unpause: "go ahead",
					})
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 28, 7, 0, time.UTC),
				f: func() {
					desc := s.describe()
					s.False(desc.Schedule.State.Paused)
					s.Equal("go ahead", desc.Schedule.State.Notes)
				},
			},
			{
				at:         time.Date(2022, 6, 1, 0, 28, 8, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(3 * time.Minute),
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
			},
		},
	)
}

// An update that pauses the schedule, followed by a patch that unpauses it, must leave the
// schedule unpaused, also when both signals reach the scheduler in the same workflow task.
func (s *workflowSuite) TestUpdateThenUnpauseInSameTask() {
	s.testUpdateAndUnpause(0, ProcessSignalsInOrder, true)
}

// Control: the same signals one second apart, so they land in separate workflow tasks.
func (s *workflowSuite) TestUpdateThenUnpauseInSeparateTasks() {
	s.testUpdateAndUnpause(time.Second, ProcessSignalsInOrder, true)
}

func (s *workflowSuite) TestUnpauseThenUpdateInSameTask() {
	s.testUpdateAndUnpause(0, ProcessSignalsInOrder, false)
}

func (s *workflowSuite) TestUnpauseThenUpdateWhileStartPending() {
	prevVersion := CurrentTweakablePolicies.Version
	CurrentTweakablePolicies.Version = ProcessSignalsInOrder
	defer func() { CurrentTweakablePolicies.Version = prevVersion }()

	update := &schedulespb.FullUpdateRequest{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(5 * time.Second)}},
			},
			Action: s.defaultAction("myid"),
			State: &schedulepb.ScheduleState{
				Paused:           true,
				LimitedActions:   true,
				RemainingActions: 10,
			},
		},
	}
	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).
		Maybe().AfterFn(func() time.Duration { return 2 * time.Second }).Return(
		&schedulespb.StartWorkflowResponse{RunId: uuid.NewString(), RealStartTime: timestamppb.Now()}, nil)
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.Anything).Maybe().Return(
		&schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil)

	var paused bool
	var described bool
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflowSkippingWorkflowTask(SignalNamePatch, &schedulepb.SchedulePatch{Unpause: "go ahead"})
	}, 1*time.Minute)
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNameUpdate, update)
	}, 1*time.Minute+100*time.Millisecond)
	s.env.RegisterDelayedCallback(func() {
		paused = s.describe().GetSchedule().GetState().GetPaused()
		described = true
		s.env.SignalWorkflow(SignalNameForceCAN, nil)
	}, 1*time.Minute+6*time.Second)

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(5 * time.Second)}},
		},
	}, 100)
	s.True(described)
	s.True(paused, "the pausing update arrived after the unpause and must win")
}

func (s *workflowSuite) TestUpdateThenUnpauseInSameTaskAtOldVersion() {
	s.testUpdateAndUnpause(0, RefreshCompletionDesiredTime, true)
}

func (s *workflowSuite) testUpdateAndUnpause(gap time.Duration, version SchedulerWorkflowVersion, updateFirst bool) {
	prevVersion := CurrentTweakablePolicies.Version
	CurrentTweakablePolicies.Version = version
	defer func() { CurrentTweakablePolicies.Version = prevVersion }()

	var paused bool
	var described bool
	update := &schedulespb.FullUpdateRequest{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(5 * time.Second)}},
			},
			Action: s.defaultAction("myid"),
			State: &schedulepb.ScheduleState{
				Paused:           true,
				LimitedActions:   true,
				RemainingActions: 10,
			},
		},
	}
	s.env.RegisterDelayedCallback(func() {
		if gap == 0 {
			// Deliver the first signal without running a workflow task, so that both
			// signals land in the same workflow task.
			if updateFirst {
				s.env.SignalWorkflowSkippingWorkflowTask(SignalNameUpdate, update)
				s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{Unpause: "go ahead"})
			} else {
				s.env.SignalWorkflowSkippingWorkflowTask(SignalNamePatch, &schedulepb.SchedulePatch{Unpause: "go ahead"})
				s.env.SignalWorkflow(SignalNameUpdate, update)
			}
		} else {
			s.env.SignalWorkflow(SignalNameUpdate, update)
		}
	}, 1*time.Minute)
	if gap != 0 {
		s.env.RegisterDelayedCallback(func() {
			s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{Unpause: "go ahead"})
		}, 1*time.Minute+gap)
	}
	s.env.RegisterDelayedCallback(func() {
		paused = s.describe().GetSchedule().GetState().GetPaused()
		described = true
		s.env.SignalWorkflow(SignalNameForceCAN, nil)
	}, 1*time.Minute+gap+500*time.Millisecond)
	// Once unpaused, the 5s interval starts workflows; they are not watched here.
	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Maybe().Return(
		&schedulespb.StartWorkflowResponse{RunId: uuid.NewString(), RealStartTime: timestamppb.Now()}, nil)
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.Anything).Maybe().Return(
		func(ctx context.Context, _ *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})

	s.run(&schedulepb.Schedule{}, 100)
	s.True(described)
	if version < ProcessSignalsInOrder {
		s.True(paused, "old histories must retain patch-before-update processing")
	} else if updateFirst {
		s.False(paused, "the unpause sent after the update was lost: the schedule is still paused")
	} else {
		s.True(paused, "the update sent after the unpause must leave the schedule paused")
	}
}

// A trigger and an unpause patch that reach the scheduler in the same workflow task must both
// take effect.
func (s *workflowSuite) TestTwoPatchesInSameTask() {
	s.testTwoPatchesInSameTask(ProcessSignalsInOrder)
}

func (s *workflowSuite) TestTwoPatchesInSameTaskAtOldVersion() {
	s.testTwoPatchesInSameTask(RefreshCompletionDesiredTime)
}

func (s *workflowSuite) testTwoPatchesInSameTask(version SchedulerWorkflowVersion) {
	prevVersion := CurrentTweakablePolicies.Version
	CurrentTweakablePolicies.Version = version
	defer func() { CurrentTweakablePolicies.Version = prevVersion }()

	var paused bool
	started := 0
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflowSkippingWorkflowTask(SignalNamePatch, &schedulepb.SchedulePatch{
			TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
		})
		s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{Unpause: "go ahead"})
	}, 1*time.Minute)
	s.env.RegisterDelayedCallback(func() {
		paused = s.describe().GetSchedule().GetState().GetPaused()
		s.env.SignalWorkflow(SignalNameForceCAN, nil)
	}, 2*time.Minute)
	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Maybe().Return(
		func(context.Context, *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			started++
			return &schedulespb.StartWorkflowResponse{RunId: uuid.NewString(), RealStartTime: timestamppb.Now()}, nil
		})
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.Anything).Maybe().Return(
		func(ctx context.Context, _ *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})

	s.run(&schedulepb.Schedule{State: &schedulepb.ScheduleState{Paused: true}}, 100)
	s.False(paused, "unpause lost")
	if version >= ProcessSignalsInOrder {
		s.Equal(1, started, "the trigger sent with the unpause was lost")
	} else {
		s.Zero(started, "old histories must retain the single pending patch slot")
	}
}

func (s *workflowSuite) TestUpdate() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T00:03:00Z",
				start:  time.Date(2022, 6, 1, 0, 3, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 7, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// :06 skipped because still running
			{
				id:     "myid-2022-06-01T00:09:00Z",
				start:  time.Date(2022, 6, 1, 0, 9, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 12, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			// updated to every 5m + allow all
			{
				id:     "newid-2022-06-01T00:10:00Z",
				start:  time.Date(2022, 6, 1, 0, 10, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 16, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "newid-2022-06-01T00:15:00Z",
				start:  time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 0, 19, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 0, 9, 5, 0, time.UTC),
				f: func() {
					// shouldn't crash
					s.env.SignalWorkflow(SignalNameUpdate, nil)
					s.env.SignalWorkflow(SignalNameUpdate, &schedulespb.FullUpdateRequest{})
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 9, 7, 0, time.UTC),
				f: func() {
					desc := s.describe()
					s.env.SignalWorkflow(SignalNameUpdate, &schedulespb.FullUpdateRequest{
						ConflictToken: desc.ConflictToken,
						Schedule: &schedulepb.Schedule{
							Spec: &schedulepb.ScheduleSpec{
								Interval: []*schedulepb.IntervalSpec{{
									Interval: durationpb.New(5 * time.Minute),
								}},
							},
							Policies: &schedulepb.SchedulePolicies{
								OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
							},
							Action: s.defaultAction("newid"),
						},
						SearchAttributes: &commonpb.SearchAttributes{
							IndexedFields: map[string]*commonpb.Payload{
								"myfield": payload.EncodeString("another value"),
							},
						},
					})
				},
			},
			{
				at: time.Date(2022, 6, 1, 0, 12, 7, 0, time.UTC),
				f: func() {
					desc := s.describe()
					s.env.SignalWorkflow(SignalNameUpdate, &schedulespb.FullUpdateRequest{
						ConflictToken: desc.ConflictToken + 37, // conflict, should not take effect
						Schedule:      &schedulepb.Schedule{},
					})
				},
			},
			{
				at:         time.Date(2022, 6, 1, 0, 19, 30, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(3 * time.Minute),
				}},
			},
			Policies: &schedulepb.SchedulePolicies{
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
			},
		},
	)
}

func (s *workflowSuite) TestUpdateNotRetroactive() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T01:00:00Z",
				start:  time.Date(2022, 6, 1, 1, 0, 0, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 1, 0, 30, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "newid-2022-06-01T01:07:20Z",
				start:  time.Date(2022, 6, 1, 1, 7, 20, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 1, 7, 30, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "newid-2022-06-01T01:07:40Z",
				start:  time.Date(2022, 6, 1, 1, 7, 40, 0, time.UTC),
				end:    time.Date(2022, 6, 1, 1, 7, 50, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 1, 7, 10, 0, time.UTC),
				f: func() {
					s.env.SignalWorkflow(SignalNameUpdate, &schedulespb.FullUpdateRequest{
						Schedule: &schedulepb.Schedule{
							Spec: &schedulepb.ScheduleSpec{
								Interval: []*schedulepb.IntervalSpec{{
									Interval: durationpb.New(20 * time.Second),
								}},
							},
							Action: s.defaultAction("newid"),
						},
					})
				},
			},
			// After the update above modifies the schedule, we should discard any newly
			// scheduled times that are scheduled prior to the update time.
			{
				at: time.Date(2022, 6, 1, 1, 7, 12, 0, time.UTC),
				f: func() {
					desc := s.describe()
					times := desc.Info.FutureActionTimes
					s.True(times[0].AsTime().After(desc.Info.UpdateTime.AsTime()), "getFutureActionTimes returned an action preceding the update time after a schedule change")
				},
			},
			{
				at:         time.Date(2022, 6, 1, 1, 7, 55, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
		},
	)
}

// Tests that an update between a nominal time and jittered time for a start, that doesn't
// modify that start, will still start it.
func (s *workflowSuite) TestUpdateBetweenNominalAndJitter() {
	spec := &schedulepb.ScheduleSpec{
		Interval: []*schedulepb.IntervalSpec{{
			Interval: durationpb.New(1 * time.Hour),
		}},
		Jitter: durationpb.New(1 * time.Hour),
	}
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T01:00:00Z",
				start:  time.Date(2022, 6, 1, 1, 49, 22, 594000000, time.UTC),
				end:    time.Date(2022, 6, 1, 1, 53, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T02:00:00Z",
				start:  time.Date(2022, 6, 1, 2, 2, 39, 204000000, time.UTC),
				end:    time.Date(2022, 6, 1, 2, 11, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "newid-2022-06-01T03:00:00Z",
				start:  time.Date(2022, 6, 1, 3, 37, 29, 538000000, time.UTC),
				end:    time.Date(2022, 6, 1, 3, 41, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "newid-2022-06-01T04:00:00Z",
				start:  time.Date(2022, 6, 1, 4, 23, 34, 755000000, time.UTC),
				end:    time.Date(2022, 6, 1, 4, 27, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				// update after nominal time 03:00:00 but before jittered time 03:37:29
				at: time.Date(2022, 6, 1, 3, 22, 10, 0, time.UTC),
				f: func() {
					s.env.SignalWorkflow(SignalNameUpdate, &schedulespb.FullUpdateRequest{
						Schedule: &schedulepb.Schedule{
							Spec:   spec,
							Action: s.defaultAction("newid"),
						},
					})
				},
			},
			{
				at:         time.Date(2022, 6, 1, 5, 0, 0, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: spec,
		},
	)
}

// Tests that a signal between a nominal time and jittered time for a start won't interrupt the start.
func (s *workflowSuite) TestSignalBetweenNominalAndJittered() {
	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T01:00:00Z",
				start:  time.Date(2022, 6, 1, 1, 49, 22, 594000000, time.UTC),
				end:    time.Date(2022, 6, 1, 1, 53, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T02:00:00Z",
				start:  time.Date(2022, 6, 1, 2, 2, 39, 204000000, time.UTC),
				end:    time.Date(2022, 6, 1, 2, 11, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T03:00:00Z",
				start:  time.Date(2022, 6, 1, 3, 37, 29, 538000000, time.UTC),
				end:    time.Date(2022, 6, 1, 3, 41, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T04:00:00Z",
				start:  time.Date(2022, 6, 1, 4, 23, 34, 755000000, time.UTC),
				end:    time.Date(2022, 6, 1, 4, 27, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				// signal between nominal and jittered time
				at: time.Date(2022, 6, 1, 3, 22, 10, 0, time.UTC),
				f: func() {
					s.env.SignalWorkflow(SignalNameRefresh, nil)
				},
			},
			{
				at:         time.Date(2022, 6, 1, 5, 0, 0, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
				Jitter: durationpb.New(1 * time.Hour),
			},
		},
	)
}

func (s *workflowSuite) TestPauseUnpauseBetweenNominalAndJittered() {
	s.T().Skip("this illustrates an existing bug")

	s.runAcrossContinue(
		[]workflowRun{
			{
				id:     "myid-2022-06-01T01:00:00Z",
				start:  time.Date(2022, 6, 1, 1, 49, 22, 594000000, time.UTC),
				end:    time.Date(2022, 6, 1, 1, 53, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T02:00:00Z",
				start:  time.Date(2022, 6, 1, 2, 2, 39, 204000000, time.UTC),
				end:    time.Date(2022, 6, 1, 2, 11, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T03:00:00Z",
				start:  time.Date(2022, 6, 1, 3, 37, 29, 538000000, time.UTC),
				end:    time.Date(2022, 6, 1, 3, 41, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
			{
				id:     "myid-2022-06-01T04:00:00Z",
				start:  time.Date(2022, 6, 1, 4, 23, 34, 755000000, time.UTC),
				end:    time.Date(2022, 6, 1, 4, 27, 0, 0, time.UTC),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			},
		},
		[]delayedCallback{
			{
				at: time.Date(2022, 6, 1, 3, 20, 0, 0, time.UTC),
				f: func() {
					s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{Pause: "paused"})
				},
			},
			{
				at: time.Date(2022, 6, 1, 3, 30, 0, 0, time.UTC),
				f: func() {
					s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{Unpause: "go ahead"})
				},
			},
			{
				at:         time.Date(2022, 6, 1, 5, 0, 0, 0, time.UTC),
				finishTest: true,
			},
		},
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
				Jitter: durationpb.New(1 * time.Hour),
			},
		},
	)
}

func (s *workflowSuite) TestLimitedActions() {
	// written using low-level mocks so we can sleep forever

	// limited to 2
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 3, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:03:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 6, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:03:00Z", req.Execution.WorkflowId)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 6, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:06:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	// does not watch again at :09, but does at :10
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 10, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:06:00Z", req.Execution.WorkflowId)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil
	})

	s.env.RegisterDelayedCallback(func() {
		desc := s.describe()
		s.Equal(int64(2), desc.Schedule.State.RemainingActions)
		s.Len(desc.Info.FutureActionTimes, 2)
	}, 1*time.Minute)
	s.env.RegisterDelayedCallback(func() {
		desc := s.describe()
		s.Equal(int64(1), desc.Schedule.State.RemainingActions)
		s.Len(desc.Info.FutureActionTimes, 1)
	}, 5*time.Minute)
	s.env.RegisterDelayedCallback(func() {
		desc := s.describe()
		s.Equal(int64(0), desc.Schedule.State.RemainingActions)
		s.Empty(desc.Info.FutureActionTimes)
		s.Len(s.runningWorkflows(), 1)
	}, 7*time.Minute)
	s.env.RegisterDelayedCallback(func() {
		// hasn't updated yet since we slept past :09
		s.Len(s.runningWorkflows(), 1)
		s.env.SignalWorkflow(SignalNameRefresh, nil)
	}, 10*time.Minute)
	s.env.RegisterDelayedCallback(func() {
		s.Empty(s.runningWorkflows())
	}, 10*time.Minute+1*time.Second)

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(3 * time.Minute),
			}},
		},
		State: &schedulepb.ScheduleState{
			LimitedActions:   true,
			RemainingActions: 2,
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		},
	}, 4)
	s.True(s.env.IsWorkflowCompleted())
	// doesn't end properly since it sleeps forever after pausing
}

func (s *workflowSuite) TestLotsOfIterations() {
	// This is mostly testing GetNextTime caching logic.
	const runIterations = 30
	const backfillIterations = 3

	runs := make([]workflowRun, runIterations)
	for i := range runs {
		t := time.Date(2022, 6, 1, i, 27+i%2, 0, 0, time.UTC)
		runs[i] = workflowRun{
			id:     "myid-" + t.Format(time.RFC3339),
			start:  t,
			end:    t.Add(time.Duration(5+i%7) * time.Minute),
			result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		}
	}
	testEnd := runs[len(runs)-1].end.Add(time.Second)

	delayedCallbacks := make([]delayedCallback, backfillIterations)

	// schedule some callbacks to spray backfills among scheduled runs
	// each call back adds random number of backfills in [10, 20) range
	for i := range delayedCallbacks {

		maxRuns := rand.Intn(10) + 10
		// a point in time to send the callback request
		offset := i * runIterations / backfillIterations
		callbackTime := time.Date(2022, 6, 1, offset, 2, 0, 0, time.UTC)
		// start time for callback request
		callBackRangeStartTime := time.Date(2022, 5, i, 0, 0, 0, 0, time.UTC)

		// add/process maxRuns schedules
		for j := range maxRuns {
			runStartTime := time.Date(2022, 5, i, j, 27+j%2, 0, 0, time.UTC)
			runs = append(runs, workflowRun{
				id:     "myid-" + runStartTime.Format(time.RFC3339),
				start:  callbackTime.Add(time.Duration(j) * time.Minute),
				end:    callbackTime.Add(time.Duration(j+1) * time.Minute),
				result: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			})
		}

		delayedCallbacks[i] = delayedCallback{
			at: callbackTime,
			f: func() {
				s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
					BackfillRequest: []*schedulepb.BackfillRequest{{
						StartTime:     timestamppb.New(callBackRangeStartTime),
						EndTime:       timestamppb.New(callBackRangeStartTime.Add(time.Duration(maxRuns) * time.Hour)),
						OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
					}},
				})
			},
		}
	}

	delayedCallbacks = append(delayedCallbacks, delayedCallback{
		at:         testEnd,
		finishTest: true,
	})

	s.runAcrossContinue(
		runs,
		delayedCallbacks,
		&schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Calendar: []*schedulepb.CalendarSpec{
					{Minute: "27", Hour: "0/2"},
					{Minute: "28", Hour: "1/2"},
				},
			},
		},
	)
}

func (s *workflowSuite) TestExitScheduleWorkflowWhenNoActions() {
	scheduleId := "myschedule"
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 15, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Request.WorkflowId)
		return nil, nil
	})
	s.expectWatch(func(req *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 30, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:15:00Z", req.Execution.WorkflowId)
		s.False(req.LongPoll)
		return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil
	})
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 0, 30, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T00:30:00Z", req.Request.WorkflowId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 5
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(15 * time.Minute),
				}},
			},
			State: &schedulepb.ScheduleState{
				LimitedActions:   true,
				RemainingActions: 2,
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    scheduleId,
			ConflictToken: InitialConflictToken,
		},
	})
	s.True(s.env.IsWorkflowCompleted())
	s.False(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
	s.Equal(s.env.Now().Sub(time.Date(2022, 6, 1, 0, 30, 0, 0, time.UTC)), CurrentTweakablePolicies.RetentionTime)
}

func (s *workflowSuite) TestExitScheduleWorkflowWhenNoNextTime() {
	scheduleId := "myschedule"
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.True(time.Date(2022, 6, 1, 1, 0, 0, 0, time.UTC).Equal(s.now()))
		s.Equal("myid-2022-06-01T01:00:00Z", req.Request.WorkflowId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 3
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Calendar: []*schedulepb.CalendarSpec{{
					Year:       "2022",
					Month:      "June",
					DayOfMonth: "1",
					Hour:       "1",
					Minute:     "0",
					Second:     "0",
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    scheduleId,
			ConflictToken: InitialConflictToken,
		},
	})
	s.True(s.env.IsWorkflowCompleted())
	s.False(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
	s.Equal(s.env.Now().Sub(time.Date(2022, 6, 1, 1, 0, 0, 0, time.UTC)), CurrentTweakablePolicies.RetentionTime)
}

func (s *workflowSuite) TestExitScheduleWorkflowWhenEmpty() {
	scheduleId := "myschedule"

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 3
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    scheduleId,
			ConflictToken: InitialConflictToken,
		},
	})

	s.True(s.env.IsWorkflowCompleted())
	s.False(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
	s.Equal(s.env.Now().Sub(baseStartTime), CurrentTweakablePolicies.RetentionTime)
}

func (s *workflowSuite) TestCANByIterations() {
	// written using low-level mocks so we can control iteration count

	const iters = 30
	// note: one fewer run than iters since the first doesn't start anything
	for i := 1; i < iters; i++ {
		t := baseStartTime.Add(5 * time.Minute * time.Duration(i))
		s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			s.Equal("myid-"+t.Format(time.RFC3339), req.Request.WorkflowId)
			return nil, nil
		})
	}
	// this one catches and fails if we go over
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Fail("too many starts")
		return nil, nil
	}).Times(0).Maybe()

	// this is ignored because we set iters explicitly
	s.env.RegisterDelayedCallback(func() {
		s.env.SetContinueAsNewSuggested(true)
	}, 5*time.Minute*iters/2-time.Second)

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(5 * time.Minute),
			}},
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		},
	}, iters)
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestCANBySuggested() {
	// written using low-level mocks so we can control iteration count

	const iters = 30
	// note: one fewer run than iters since the first doesn't start anything
	for i := 1; i < iters; i++ {
		t := baseStartTime.Add(5 * time.Minute * time.Duration(i))
		s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			s.Equal("myid-"+t.Format(time.RFC3339), req.Request.WorkflowId)
			return nil, nil
		})
	}
	// this one catches and fails if we go over
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Fail("too many starts", req.Request.WorkflowId)
		return nil, nil
	}).Times(0).Maybe()

	s.env.RegisterDelayedCallback(func() {
		s.env.SetContinueAsNewSuggested(true)
	}, 5*time.Minute*iters-time.Second)

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(5 * time.Minute),
			}},
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		},
	}, 0) // 0 means use suggested
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestCANBySuggestedWithSignals() {
	// written using low-level mocks so we can control iteration count

	runs := []time.Duration{
		1 * time.Minute,
		2 * time.Minute,
		3 * time.Minute,
		5 * time.Minute, // suggestCAN will be true for this signal
		8 * time.Minute, // this one won't be reached
	}
	suggestCANAt := 4 * time.Minute
	for _, d := range runs {
		t := baseStartTime.Add(d)
		s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			s.Equal("myid-"+t.Format(time.RFC3339), req.Request.WorkflowId)
			return nil, nil
		})
		if d > suggestCANAt {
			// the first one after the CAN flag is flipped will run, further ones will not
			break
		}
	}
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Fail("too many starts", req.Request.WorkflowId)
		return nil, nil
	}).Times(0).Maybe()

	s.env.RegisterDelayedCallback(func() {
		s.env.SetContinueAsNewSuggested(true)
	}, suggestCANAt)

	for _, d := range runs {
		s.env.RegisterDelayedCallback(func() {
			s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
				TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{},
			})
		}, d)
	}

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(100 * time.Minute),
			}},
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		},
		State: &schedulepb.ScheduleState{
			Paused: true,
		},
	}, 0) // 0 means use suggested
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestCANBySignal() {
	// written using low-level mocks so we can control iteration count

	const iters = 30
	// note: one fewer run than iters since the first doesn't start anything
	for i := 1; i < iters; i++ {
		t := baseStartTime.Add(5 * time.Minute * time.Duration(i))
		s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			s.Equal("myid-"+t.Format(time.RFC3339), req.Request.WorkflowId)
			return nil, nil
		})
	}
	// this one catches and fails if we go over
	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Fail("too many starts", req.Request.WorkflowId)
		return nil, nil
	}).Times(0).Maybe()

	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNameForceCAN, nil)
	}, 5*time.Minute*iters-time.Second)

	s.run(&schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{
				Interval: durationpb.New(5 * time.Minute),
			}},
		},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		},
	}, 0) // 0 means use suggested
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

func (s *workflowSuite) TestMigrateSuccess() {
	// Mock MigrateSchedule activity to succeed.
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Once().Return(nil)

	// Enable migration and request it via signal after the first iteration.
	enableMigration := false
	s.env.RegisterDelayedCallback(func() {
		enableMigration = true
		s.env.SignalWorkflow(SignalNameMigrateToChasm, nil)
	}, 1*time.Second)

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return enableMigration }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	// Workflow should complete successfully (not CAN) after migration.
	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())
}

func (s *workflowSuite) TestAutoMigrateReconcilesRunningWorkflowBeforeCheck() {
	// The early-refresh behavior is gated on MigrationHandoffFixes, which is
	// intentionally NOT yet the shipped CurrentTweakablePolicies.Version (it is
	// activated in a follow-up deploy for rollback safety -- see the TODO on
	// CurrentTweakablePolicies in workflow.go). Force the version here so this
	// guard exercises the branch regardless of the current rollout state.
	prevVersion := CurrentTweakablePolicies.Version
	CurrentTweakablePolicies.Version = MigrationHandoffFixes
	defer func() { CurrentTweakablePolicies.Version = prevVersion }()

	staleWID := "myid-2022-06-01T00:00:00Z"

	// The refresh watcher reports the stale workflow as already completed.
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.Anything).Return(
		&schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil)

	// No action should ever be started: migration must happen during the idle
	// window before the first action fires.
	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Times(0).Maybe().Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			s.Failf("unexpected start", "for %s at %s", req.Request.WorkflowId, s.now())
			return nil, nil
		})

	var migratedAt time.Time
	migrated := false
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Once().Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrated = true
			migratedAt = s.now()
			return nil
		})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		// enableCHASMMigration=true, migrateWithRunningWorkflows=false (guard on).
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return true }, migrateWithRunningWorkflows: func() bool { return false }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		Info: &schedulepb.ScheduleInfo{
			RunningWorkflows: []*commonpb.WorkflowExecution{{WorkflowId: staleWID}},
		},
		State: &schedulespb.InternalState{
			Namespace:         "myns",
			NamespaceId:       "mynsid",
			ScheduleId:        "myschedule",
			ConflictToken:     InitialConflictToken,
			LastProcessedTime: timestamppb.New(baseStartTime),
			// Mimics processTimeRange having just buffered an action: production
			// sets NeedRefresh in that path, and it is what previously ran only
			// inside processBuffer, after the eligibility check.
			NeedRefresh: true,
		},
	})

	s.True(s.env.IsWorkflowCompleted())
	s.Require().NoError(s.env.GetWorkflowError(), "schedule should migrate (complete), not defer/CAN")
	s.True(migrated, "MigrateScheduleToChasm should have been called via auto-eligibility")
	s.True(migratedAt.Before(baseStartTime.Add(time.Hour)),
		"migration should occur in the idle window before the first action fires, at %s", migratedAt)
}

// TestAutoMigrateStaysDeferredAtOldVersionWhileBusy is the old-version
// counterpart to TestAutoMigrateReconcilesRunningWorkflowBeforeCheck: identical
// setup (a stale RunningWorkflows entry plus NeedRefresh), but run at the
// version that predates MigrationHandoffFixes. It pins the bug the fix
// addresses: the eligibility check reads len(RunningWorkflows) before that same
// iteration's processBuffer() call reconciles it via NeedRefresh, so migration
// is deferred during what would otherwise be the idle window -- even though the
// "running" workflow has already completed. Without the fix, this schedule
// continues-as-new instead of migrating.
func (s *workflowSuite) TestAutoMigrateStaysDeferredAtOldVersionWhileBusy() {
	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = TriggerImmediatelyTimestamp

	staleWID := "myid-2022-06-01T00:00:00Z"

	// The refresh watcher reports the stale workflow as already completed.
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.Anything).Return(
		&schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil)

	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Times(0).Maybe().Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			s.Failf("unexpected start", "for %s at %s", req.Request.WorkflowId, s.now())
			return nil, nil
		})

	// At the pre-fix version, the eligibility check still sees the stale (not
	// yet reconciled) RunningWorkflows entry, so migration must not fire in this
	// iteration.
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Times(0).Maybe().Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			s.Fail("migration should not run at the pre-fix version while RunningWorkflows looks busy")
			return nil
		})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 1
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		// enableCHASMMigration=true, migrateWithRunningWorkflows=false (guard on) --
		// same knobs as TestAutoMigrateReconcilesRunningWorkflowBeforeCheck.
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return true }, migrateWithRunningWorkflows: func() bool { return false }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		Info: &schedulepb.ScheduleInfo{
			RunningWorkflows: []*commonpb.WorkflowExecution{{WorkflowId: staleWID}},
		},
		State: &schedulespb.InternalState{
			Namespace:         "myns",
			NamespaceId:       "mynsid",
			ScheduleId:        "myschedule",
			ConflictToken:     InitialConflictToken,
			LastProcessedTime: timestamppb.New(baseStartTime),
			NeedRefresh:       true,
		},
	})

	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()),
		"schedule should continue-as-new (deferring migration), not complete")
}

func (s *workflowSuite) TestMigrateFailure() {
	// Mock MigrateSchedule activity to always fail. Migration is retried
	// each iteration since PendingMigration is persisted in State.
	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			return errors.New("migration failed")
		})

	// Enable migration and request it via signal after the first iteration.
	enableMigration := false
	s.env.RegisterDelayedCallback(func() {
		enableMigration = true
		s.env.SignalWorkflow(SignalNameMigrateToChasm, nil)
	}, 1*time.Second)

	// After ~5 iterations (5 hours of simulated time), the workflow should
	// still be running -- migration failed but the scheduler continues.
	stillRunning := false
	s.env.RegisterDelayedCallback(func() {
		stillRunning = !s.env.IsWorkflowCompleted()
	}, 5*time.Hour)

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return enableMigration }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	s.True(stillRunning, "workflow should still be running after migration failure")
	// Migration is attempted every iteration after the signal. The first
	// iteration runs before the signal, so total calls = iterations - 1.
	s.Equal(99, migrateCalls, "migration should be retried each iteration")

	// Verify PendingMigration is persisted in CAN state.
	var canErr *workflow.ContinueAsNewError
	s.Require().ErrorAs(s.env.GetWorkflowError(), &canErr)
	var canArgs schedulespb.StartScheduleArgs
	s.Require().NoError(payloads.Decode(canErr.Input, &canArgs))
	s.True(canArgs.State.PendingMigration, "PendingMigration should be set in CAN state")
}

func (s *workflowSuite) TestMigrateFailureThenRetrySuccess() {
	// First attempt fails, second attempt succeeds (on next run loop iteration).
	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			if migrateCalls == 1 {
				return errors.New("migration failed")
			}
			return nil
		})

	// Enable migration and request it via signal after the first iteration.
	enableMigration := false
	s.env.RegisterDelayedCallback(func() {
		enableMigration = true
		s.env.SignalWorkflow(SignalNameMigrateToChasm, nil)
	}, 1*time.Second)

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return enableMigration }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	// Migration should succeed on second attempt without a new signal,
	// proving PendingMigration persists across run loop iterations.
	s.True(s.env.IsWorkflowCompleted())
	s.Require().NoError(s.env.GetWorkflowError())
	s.Equal(2, migrateCalls, "migration should fail once then succeed on retry")
}

func (s *workflowSuite) TestMigrateFailureThenSignal() {
	// Mock MigrateSchedule activity to always fail.
	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			return errors.New("migration failed")
		})

	// Enable migration and request it via signal after the first iteration.
	enableMigration := false
	s.env.RegisterDelayedCallback(func() {
		enableMigration = true
		s.env.SignalWorkflow(SignalNameMigrateToChasm, nil)
	}, 1*time.Second)
	// After migration failure, send a pause patch and verify it's processed,
	// proving the workflow kept running and still handles signals.
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNamePatch, &schedulepb.SchedulePatch{
			Pause: "paused after failed migration",
		})
	}, 5*time.Second)

	stillRunning := false
	s.env.RegisterDelayedCallback(func() {
		desc := s.describe()
		s.True(desc.Schedule.State.Paused)
		s.Equal("paused after failed migration", desc.Schedule.State.Notes)
		stillRunning = !s.env.IsWorkflowCompleted()
		// Send force-CAN to unblock the workflow (paused with no timer).
		s.env.SignalWorkflow(SignalNameForceCAN, nil)
	}, 10*time.Second)

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return enableMigration }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	s.True(stillRunning, "workflow should still be running after migration failure")
	// 2 calls: the migrate signal (1s) and pause signal (5s) each trigger an
	// iteration with PendingMigration=true. The force-CAN signal (10s) causes
	// the loop to break before migration runs on that iteration.
	s.Equal(2, migrateCalls, "migration should be retried on subsequent iterations")

	// Verify PendingMigration is persisted in CAN state.
	var canErr *workflow.ContinueAsNewError
	s.Require().ErrorAs(s.env.GetWorkflowError(), &canErr)
	var canArgs schedulespb.StartScheduleArgs
	s.Require().NoError(payloads.Decode(canErr.Input, &canArgs))
	s.True(canArgs.State.PendingMigration, "PendingMigration should be set in CAN state")
}

// TestMigrateRollbackDoesNotBlockScheduleActions verifies the actual
// rollback-safety property: once EnableCHASMSchedulerMigration is rolled back
// mid-flight, the pending migration keeps failing (mirroring the real
// activity's own live disabled-check -- see
// TestMigrateScheduleToChasm_MigrationDisabled), but the V1 schedule itself
// is entirely unaffected -- it keeps firing its own actions on schedule. A
// stuck, perpetually-failing migration must never block the schedule's real
// work.
//
// Pinned pre-v13: from v13 on the reset clears PendingMigration, so migration stops
// retrying entirely (see TestMigrateRollbackClearsPendingMigrationAtNewVersion).
func (s *workflowSuite) TestMigrateRollbackDoesNotBlockScheduleActions() {
	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = TriggerImmediatelyTimestamp

	enableMigration := true
	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			if !enableMigration {
				// What the real activity returns once its own live
				// migrationEnabled() check goes false.
				return errors.New("MigrateScheduleToChasm: migration is currently disabled")
			}
			return errors.New("migration failed")
		})

	startCalls := 0
	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			startCalls++
			return &schedulespb.StartWorkflowResponse{
				RunId:         uuid.NewString(),
				RealStartTime: timestamppb.New(s.now()),
			}, nil
		})
	// Report every fired workflow as immediately completed so the default
	// SKIP overlap policy never withholds the next scheduled action.
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.Anything).Return(
		&schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil)

	// Roll the flag back shortly after start -- well before the schedule's
	// own hourly actions fire -- simulating an operator reverting the
	// migration switch shortly after a bounced attempt.
	s.env.RegisterDelayedCallback(func() {
		enableMigration = false
	}, 1*time.Minute)

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return enableMigration }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()), "schedule should keep running (CAN), not fail or get stuck")
	s.Greater(migrateCalls, 1, "migration should keep retrying (and failing) throughout")
	s.GreaterOrEqual(startCalls, 3, "schedule should keep firing its own actions on schedule despite the stuck migration")
}

func (s *workflowSuite) TestMigrateDynamicConfig() {
	// Enable migration by threading enableCHASMMigration=true through the closure (race-safe).
	// Mock MigrateSchedule activity to succeed.
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Once().Return(nil)

	prevTweakables := CurrentTweakablePolicies
	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	defer func() { CurrentTweakablePolicies = prevTweakables }()

	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return true }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	// Workflow should complete successfully (not CAN) after migration triggered by tweakable.
	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())
}

// TestMigrateDynamicConfigFlipsMidRun verifies that the enableCHASMMigration
// closure is re-evaluated every iteration: the first iteration sees migration
// disabled and does nothing, then the DC flips on, and a later iteration picks
// it up and migrates without needing continue-as-new.
func (s *workflowSuite) TestMigrateDynamicConfigFlipsMidRun() {
	enabled := false
	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			return nil
		})

	prevTweakables := CurrentTweakablePolicies
	// Enough iterations to span the flip; allow short intervals so the loop
	// advances quickly under test time.
	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 10
	defer func() { CurrentTweakablePolicies = prevTweakables }()

	// Flip the closure between iteration 1 and iteration 2 (1h interval).
	s.env.RegisterDelayedCallback(func() {
		enabled = true
	}, 30*time.Minute)

	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return enabled }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	s.True(s.env.IsWorkflowCompleted())
	s.Require().NoError(s.env.GetWorkflowError(), "workflow should complete after the dynamic flip triggers migration")
	s.Equal(1, migrateCalls, "migration should fire exactly once, after the DC flips")
}

func (s *workflowSuite) TestMigrateDynamicConfigFailure() {
	// Enable migration by threading enableCHASMMigration=true through the closure (race-safe),
	// but activity fails.
	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			return errors.New("migration failed")
		})

	prevTweakables := CurrentTweakablePolicies
	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 5
	defer func() { CurrentTweakablePolicies = prevTweakables }()

	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return true }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	// Workflow should CAN after all iterations, not terminate.
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
	// Migration attempted every iteration.
	s.Equal(5, migrateCalls)

	// PendingMigration should be preserved in CAN state.
	var canErr *workflow.ContinueAsNewError
	s.Require().ErrorAs(s.env.GetWorkflowError(), &canErr)
	var canArgs schedulespb.StartScheduleArgs
	s.Require().NoError(payloads.Decode(canErr.Input, &canArgs))
	s.True(canArgs.State.PendingMigration, "PendingMigration should be set in CAN state")
}

func (s *workflowSuite) TestMigrateDynamicConfigDisabledNoMigration() {
	// Ensure migration does NOT happen when EnableCHASMMigration is false (default).
	prevTweakables := CurrentTweakablePolicies
	CurrentTweakablePolicies.EnableCHASMMigration = false
	defer func() { CurrentTweakablePolicies = prevTweakables }()

	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Maybe().Return(
		func(context.Context, *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			return &schedulespb.StartWorkflowResponse{
				RunId:         uuid.NewString(),
				RealStartTime: timestamppb.New(s.env.Now()),
			}, nil
		})
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.Anything).Maybe().Return(
		&schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil)

	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Maybe().Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			return nil
		})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 3
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{
					Interval: durationpb.New(1 * time.Hour),
				}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	// Workflow should CAN normally without attempting migration.
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
	s.Zero(migrateCalls)
}

// migratedStartArgs builds StartScheduleArgs with a single BufferedStart, so tests can
// vary just the migration-carried identity fields and the overlap policy.
func (s *workflowSuite) migratedStartArgs(start *schedulespb.BufferedStart) *schedulespb.StartScheduleArgs {
	return &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
			},
			Action: s.defaultAction("configured-workflow-id"),
		},
		State: &schedulespb.InternalState{
			Namespace:      "myns",
			NamespaceId:    "mynsid",
			ScheduleId:     "myschedule",
			ConflictToken:  InitialConflictToken,
			BufferedStarts: []*schedulespb.BufferedStart{start},
		},
	}
}

// The rollback conversion only fills fields that were empty, so a start can arrive back
// in V1 with a workflow ID but no request ID. The two fields are read independently.
func (s *workflowSuite) TestMigratedBufferedStartKeepsWorkflowIdWithGeneratedRequestId() {
	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = MigrationHandoffFixes

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("migrated-workflow-id", req.Request.WorkflowId)
		s.NotEmpty(req.Request.RequestId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 1
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, s.migratedStartArgs(&schedulespb.BufferedStart{
		NominalTime:   timestamppb.New(baseStartTime),
		ActualTime:    timestamppb.New(baseStartTime),
		OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		Manual:        true,
		WorkflowId:    "migrated-workflow-id",
	}))
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

// Mirror of the above: request ID preserved, workflow ID falls back to V1's legacy
// derivation.
func (s *workflowSuite) TestMigratedBufferedStartKeepsRequestIdWithGeneratedWorkflowId() {
	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = MigrationHandoffFixes

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("configured-workflow-id-2022-06-01T00:00:00Z", req.Request.WorkflowId)
		s.Equal("migrated-request-id", req.Request.RequestId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 1
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, s.migratedStartArgs(&schedulespb.BufferedStart{
		NominalTime:   timestamppb.New(baseStartTime),
		ActualTime:    timestamppb.New(baseStartTime),
		OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		Manual:        true,
		RequestId:     "migrated-request-id",
	}))
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

// A migrated workflow ID already carries the nominal-time suffix (V2 applies it
// unconditionally), so the suffix must be suppressed for any overlap policy, not just
// ALLOW_ALL, or the ID comes back doubled and no longer dedups against V2's run.
func (s *workflowSuite) TestMigratedBufferedStartSkipsTimestampSuffixForNonAllowAll() {
	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = MigrationHandoffFixes
	s.True(CurrentTweakablePolicies.AlwaysAppendTimestamp,
		"this test is only meaningful while AlwaysAppendTimestamp is on")

	s.expectStart(func(req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
		s.Equal("configured-workflow-id-2022-06-01T00:00:00Z", req.Request.WorkflowId)
		s.Equal("migrated-request-id", req.Request.RequestId)
		return nil, nil
	})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 1
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(SchedulerWorkflow, s.migratedStartArgs(&schedulespb.BufferedStart{
		NominalTime:   timestamppb.New(baseStartTime),
		ActualTime:    timestamppb.New(baseStartTime),
		OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		// Precomputed as V2 would: base ID + truncated nominal time.
		WorkflowId: "configured-workflow-id-2022-06-01T00:00:00Z",
		RequestId:  "migrated-request-id",
	}))
	s.True(s.env.IsWorkflowCompleted())
	s.True(workflow.IsContinueAsNewError(s.env.GetWorkflowError()))
}

// Once migration is rolled back with a migration still pending, the pending flag must be
// dropped so the schedule stops retrying instead of migrating late.
func (s *workflowSuite) TestMigrateRollbackClearsPendingMigrationAtNewVersion() {
	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = MigrationHandoffFixes

	enableMigration := true
	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			return errors.New("migration failed")
		})

	// Roll the flag back, then wake the workflow so it re-reads tweakables.
	s.env.RegisterDelayedCallback(func() {
		enableMigration = false
		s.env.SignalWorkflow(SignalNameRefresh, nil)
	}, 1*time.Second)
	// Wake it once more, to prove no further migration attempt is made.
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNameRefresh, nil)
	}, 5*time.Second)
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNameForceCAN, nil)
	}, 10*time.Second)

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return enableMigration }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(1 * time.Hour)}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	s.Equal(1, migrateCalls, "migration must not be retried after the rollback")

	var canErr *workflow.ContinueAsNewError
	s.Require().ErrorAs(s.env.GetWorkflowError(), &canErr)
	var canArgs schedulespb.StartScheduleArgs
	s.Require().NoError(payloads.Decode(canErr.Input, &canArgs))
	s.False(canArgs.State.PendingMigration, "PendingMigration should be cleared after rollback")
}

// Pre-v13 counterpart: the reset is version-gated, so an older recorded version must
// keep retrying and keep the flag across continue-as-new.
func (s *workflowSuite) TestMigrateRollbackKeepsPendingMigrationAtOldVersion() {
	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = TriggerImmediatelyTimestamp

	enableMigration := true
	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			return errors.New("migration failed")
		})

	s.env.RegisterDelayedCallback(func() {
		enableMigration = false
		s.env.SignalWorkflow(SignalNameRefresh, nil)
	}, 1*time.Second)
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNameRefresh, nil)
	}, 5*time.Second)
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNameForceCAN, nil)
	}, 10*time.Second)

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return enableMigration }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(1 * time.Hour)}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	s.Greater(migrateCalls, 1, "pre-v13 behavior is unchanged: migration keeps being retried")

	var canErr *workflow.ContinueAsNewError
	s.Require().ErrorAs(s.env.GetWorkflowError(), &canErr)
	var canArgs schedulespb.StartScheduleArgs
	s.Require().NoError(payloads.Decode(canErr.Input, &canArgs))
	s.True(canArgs.State.PendingMigration, "pre-v13, PendingMigration survives continue-as-new")
}

// The workflow's EnableCHASMMigration tweakable ANDs the namespace bool with the rollout
// percent (fx.go), which defaults to 0, while the activity guard reads only the bool. So
// an operator migrating one schedule on demand (bool on, percent 0, migrate signal)
// passes the activity guard but reads as rolled back to the reset, which drops
// PendingMigration before executeMigration runs.
func (s *workflowSuite) TestOperatorMigrateSignalSurvivesRolloutPercentZero() {
	s.T().Skip("known gap: the v13 rollback reset discards operator-initiated migrations " +
		"whenever CHASMSchedulerMigrationRolloutPercent is 0 (its default)")

	previousTweakables := CurrentTweakablePolicies
	defer func() { CurrentTweakablePolicies = previousTweakables }()
	CurrentTweakablePolicies.Version = MigrationHandoffFixes

	migrateCalls := 0
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(context.Context, *schedulerpb.CreateFromMigrationStateRequest) error {
			migrateCalls++
			return nil
		})

	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(SignalNameMigrateToChasm, nil)
	}, 1*time.Second)

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		// enableCHASMMigration=false models rolloutPercent=0 with the namespace bool on.
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return false }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(1 * time.Hour)}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:     "myns",
			NamespaceId:   "mynsid",
			ScheduleId:    "myschedule",
			ConflictToken: InitialConflictToken,
		},
	})

	s.Equal(1, migrateCalls, "an operator-requested migration must not be discarded by the rollback reset")
	s.Require().NoError(s.env.GetWorkflowError(), "workflow should complete after a successful migration")
}

// An auto-selected schedule with an in-progress backfill must not migrate until the backfill
// has drained, since converting an in-flight backfill can duplicate or drop slots.
func (s *workflowSuite) TestAutoMigrateDeferredUntilBackfillCompletes() {
	backfillStart := time.Date(2022, 5, 30, 0, 0, 0, 0, time.UTC)
	backfillEnd := time.Date(2022, 5, 31, 0, 0, 0, 0, time.UTC)

	var starts []time.Time
	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			starts = append(starts, s.now())
			return &schedulespb.StartWorkflowResponse{RunId: uuid.NewString(), RealStartTime: timestamppb.New(s.now())}, nil
		})

	// Run the real gate against the request the workflow actually builds.
	gate := newTestActivities(&mockSchedulerClient{}, "mynsid")
	gate.autoMigrationSelected = func(string) bool { return true }
	deferrals := 0
	var migratedAt time.Time
	var startsAtMigration int
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(ctx context.Context, req *schedulerpb.CreateFromMigrationStateRequest) error {
			err := gate.MigrateScheduleToChasm(ctx, req)
			if err != nil {
				deferrals++
				return err
			}
			migratedAt = s.now()
			startsAtMigration = len(starts)
			return nil
		})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return true }, migrateWithRunningWorkflows: func() bool { return true }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:         "myns",
			NamespaceId:       "mynsid",
			ScheduleId:        "myschedule",
			ConflictToken:     InitialConflictToken,
			LastProcessedTime: timestamppb.New(baseStartTime),
			OngoingBackfills: []*schedulepb.BackfillRequest{{
				StartTime:     timestamppb.New(backfillStart),
				EndTime:       timestamppb.New(backfillEnd),
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
			}},
		},
	})

	s.Require().True(s.env.IsWorkflowCompleted())
	s.Require().NoError(s.env.GetWorkflowError())
	s.Require().False(migratedAt.IsZero(), "schedule should eventually migrate")
	s.Require().Positive(deferrals, "migration should be deferred while the backfill is in progress")
	// 24 hourly slots in (backfillStart, backfillEnd]; all must be started by V1 before handoff.
	s.Require().Len(starts, 24)
	s.Require().Equal(len(starts), startsAtMigration, "no backfill start may happen after migration")
	// Nothing re-wakes the workflow once the backfill drains, so the retry waits for the next
	// scheduled action (its start is handed to V2 as a buffered start, not issued by V1).
	s.Require().Equal(baseStartTime.Add(time.Hour), migratedAt)
	s.Require().Equal(3, deferrals, "BackfillsPerIteration=10 drains 24 slots in 3 iterations")
	s.Require().Equal(int64(deferrals), s.metrics.counter(metrics.ScheduleMigrationDeferred.Name()))
	s.Require().Zero(s.metrics.counter(metrics.ScheduleMigrationFailed.Name()))
}

// A deferral leaves PendingMigration set, and the workflow checks running workflows only when
// setting it. With running workflows disallowed, a backfill-launched run must still block
// migration after the backfill drains.
func (s *workflowSuite) TestAutoMigrateDeferredWhileBackfillRunIsRunning() {
	runEnd := baseStartTime.Add(150 * time.Minute)

	var starts []time.Time
	s.env.OnActivity(new(activities).StartWorkflow, mock.Anything, mock.Anything).Return(
		func(_ context.Context, req *schedulespb.StartWorkflowRequest) (*schedulespb.StartWorkflowResponse, error) {
			starts = append(starts, s.now())
			return &schedulespb.StartWorkflowResponse{RunId: uuid.NewString(), RealStartTime: timestamppb.New(s.now())}, nil
		})
	// Completion is discovered by refresh, like a missed watcher. The +3h refresh is after
	// runEnd, but the workflow checks migration before it refreshes, so +4h is the first clean
	// attempt.
	s.env.OnActivity(new(activities).WatchWorkflow, mock.Anything, mock.Anything).Maybe().Return(
		func(context.Context, *schedulespb.WatchWorkflowRequest) (*schedulespb.WatchWorkflowResponse, error) {
			if s.now().Before(runEnd) {
				return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}, nil
			}
			return &schedulespb.WatchWorkflowResponse{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}, nil
		})
	for _, at := range []time.Duration{time.Hour, 3 * time.Hour, 4 * time.Hour} {
		s.env.RegisterDelayedCallback(func() { s.env.SignalWorkflow(SignalNameRefresh, nil) }, at)
	}

	// Run the real gate against the request the workflow actually builds.
	gate := newTestActivities(&mockSchedulerClient{}, "mynsid")
	gate.autoMigrationSelected = func(string) bool { return true }
	gate.migrateWithRunningWorkflows = func() bool { return false }
	deferrals := map[string]int{}
	var migratedAt time.Time
	s.env.OnActivity(new(activities).MigrateScheduleToChasm, mock.Anything, mock.Anything).Return(
		func(ctx context.Context, req *schedulerpb.CreateFromMigrationStateRequest) error {
			err := gate.MigrateScheduleToChasm(ctx, req)
			if appErr, ok := errors.AsType[*temporal.ApplicationError](err); ok {
				deferrals[appErr.Type()]++
				return err
			}
			s.Require().NoError(err)
			s.Require().False(hasRunningWorkflows(req.GetState()), "migrated with a running workflow")
			migratedAt = s.now()
			return nil
		})

	CurrentTweakablePolicies.IterationsBeforeContinueAsNew = 100
	s.env.SetStartTime(baseStartTime)
	s.env.ExecuteWorkflow(func(ctx workflow.Context, args *schedulespb.StartScheduleArgs) error {
		return schedulerWorkflowWithSpecBuilder(ctx, args, newSpecBuilderForTest(0, 0),
			schedulerDynamicConfig{enableCHASMMigration: func() bool { return true }, migrateWithRunningWorkflows: func() bool { return false }})
	}, &schedulespb.StartScheduleArgs{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				// Daily, so the backfilled run is the only one in the window.
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(24 * time.Hour)}},
			},
			Action: s.defaultAction("myid"),
		},
		State: &schedulespb.InternalState{
			Namespace:         "myns",
			NamespaceId:       "mynsid",
			ScheduleId:        "myschedule",
			ConflictToken:     InitialConflictToken,
			LastProcessedTime: timestamppb.New(baseStartTime),
			OngoingBackfills: []*schedulepb.BackfillRequest{{
				// Covers the previous day's slot only.
				StartTime:     timestamppb.New(baseStartTime.Add(-24*time.Hour - 30*time.Minute)),
				EndTime:       timestamppb.New(baseStartTime.Add(-24*time.Hour + 30*time.Minute)),
				OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
			}},
		},
	})

	s.Require().True(s.env.IsWorkflowCompleted())
	s.Require().NoError(s.env.GetWorkflowError())
	s.Require().Len(starts, 1, "only the backfilled run starts before migration")
	s.Require().Equal(1, deferrals[errTypeMigrationDeferredBackfill])
	s.Require().Equal(2, deferrals[errTypeMigrationDeferredRunningWorkflows])
	s.Require().Equal(baseStartTime.Add(4*time.Hour), migratedAt, "migrates once V1 sees the backfilled run complete")
	s.Require().Equal(int64(deferrals[errTypeMigrationDeferredBackfill]+deferrals[errTypeMigrationDeferredRunningWorkflows]),
		s.metrics.counter(metrics.ScheduleMigrationDeferred.Name()))
	s.Require().Zero(s.metrics.counter(metrics.ScheduleMigrationFailed.Name()))
}
