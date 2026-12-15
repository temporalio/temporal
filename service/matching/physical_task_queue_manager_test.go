package matching

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/goro"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/worker/workerdeployment"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestNonNegligibleBacklogPriority(t *testing.T) {
	const negligibleAge = time.Minute
	active := newPriorityBacklogManagerForTest(negligibleAge, map[priorityKey]time.Duration{
		1: negligibleAge / 2,
		3: 2 * negligibleAge,
		5: 2 * negligibleAge,
	})
	draining := newFairBacklogManagerForTest(negligibleAge, map[priorityKey]time.Duration{
		1: negligibleAge / 2,
		2: 2 * negligibleAge,
		4: 2 * negligibleAge,
	})
	physicalQueue := &physicalTaskQueueManagerImpl{
		backlogMgr:      active,
		drainBacklogMgr: draining,
	}

	require.Equal(t, priorityKey(3), active.NonNegligibleBacklogPriority())
	require.Equal(t, priorityKey(2), draining.NonNegligibleBacklogPriority())
	require.Equal(t, priorityKey(2), physicalQueue.NonNegligibleBacklogPriority())
	require.Zero(t, newPriorityBacklogManagerForTest(negligibleAge, nil).NonNegligibleBacklogPriority())
}

func TestNonNegligibleBacklogPriority_EmptySubqueueWithZeroThreshold(t *testing.T) {
	priority := newPriorityBacklogManagerForTest(0, map[priorityKey]time.Duration{3: time.Second})
	priority.subqueues[0].backlogAge = newBacklogAgeTracker()
	fair := newFairBacklogManagerForTest(0, map[priorityKey]time.Duration{3: time.Second})
	fair.subqueues[0].backlogAge = newBacklogAgeTracker()

	require.Zero(t, priority.NonNegligibleBacklogPriority())
	require.Zero(t, fair.NonNegligibleBacklogPriority())
}

func newPriorityBacklogManagerForTest(
	negligibleAge time.Duration,
	backlogs map[priorityKey]time.Duration,
) *priBacklogManagerImpl {
	priorities := make(map[subqueueIndex]priorityKey, len(backlogs))
	manager := &priBacklogManagerImpl{
		config:             &taskQueueConfig{BacklogNegligibleAge: func() time.Duration { return negligibleAge }},
		priorityBySubqueue: priorities,
		subqueues:          make([]*priTaskReader, len(backlogs)),
	}
	for priority, age := range backlogs {
		subqueue := subqueueIndex(len(priorities))
		priorities[subqueue] = priority
		reader := &priTaskReader{backlogAge: newBacklogAgeTracker()}
		reader.backlogAge.record(timestamppb.New(time.Now().Add(-age)), 1)
		manager.subqueues[subqueue] = reader
	}
	return manager
}

func newFairBacklogManagerForTest(
	negligibleAge time.Duration,
	backlogs map[priorityKey]time.Duration,
) *fairBacklogManagerImpl {
	priorities := make(map[subqueueIndex]priorityKey, len(backlogs))
	manager := &fairBacklogManagerImpl{
		config:             &taskQueueConfig{BacklogNegligibleAge: func() time.Duration { return negligibleAge }},
		priorityBySubqueue: priorities,
		subqueues:          make([]*fairTaskReader, len(backlogs)),
	}
	for priority, age := range backlogs {
		subqueue := subqueueIndex(len(priorities))
		priorities[subqueue] = priority
		reader := &fairTaskReader{backlogAge: newBacklogAgeTracker()}
		reader.backlogAge.record(timestamppb.New(time.Now().Add(-age)), 1)
		manager.subqueues[subqueue] = reader
	}
	return manager
}

var rpsInf = math.Inf(1)

const (
	defaultNamespaceId = "deadbeef-0000-4567-890a-bcdef0123456"
	defaultRootTqID    = "tq"
)

type PhysicalTaskQueueManagerTestSuite struct {
	suite.Suite

	fairness             bool
	config               *Config
	controller           *gomock.Controller
	physicalTaskQueueKey *PhysicalTaskQueueKey
	matchingClientMock   *matchingservicemock.MockMatchingServiceClient
	tqMgr                *physicalTaskQueueManagerImpl
}

func TestPhysicalTaskQueueManager_Pri_Suite(t *testing.T) {
	suite.Run(t, &PhysicalTaskQueueManagerTestSuite{})
}

func TestPhysicalTaskQueueManager_Fair_TestSuite(t *testing.T) {
	suite.Run(t, &PhysicalTaskQueueManagerTestSuite{fairness: true})
}

// SetupSubTest rebuilds the manager for each subtest so table cases cannot leak tracker state.
func (s *PhysicalTaskQueueManagerTestSuite) SetupSubTest() {
	s.SetupTest()
}

func (s *PhysicalTaskQueueManagerTestSuite) SetupTest() {
	s.config = defaultTestConfig()
	s.controller = gomock.NewController(s.T())
	logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)

	nsName := namespace.Name("ns-name")
	ns, registry := createMockNamespaceCache(s.controller, nsName)

	engine := createTestMatchingEngine(logger, s.controller, s.config, nil, registry)
	engine.metricsHandler = metricstest.NewCaptureHandler()

	s.physicalTaskQueueKey = defaultTqId()
	prtn := s.physicalTaskQueueKey.Partition()
	tqConfig := newTaskQueueConfig(prtn.TaskQueue(), engine.config, nsName)
	onFatalErr := func(unloadCause) { s.T().Fatal("user data manager called onFatalErr") }
	udMgr := newUserDataManager(engine.taskManager, engine.matchingRawClient, onFatalErr, nil, nil, prtn, tqConfig, engine.logger, engine.namespaceRegistry)

	prtnMgr, err := newTaskQueuePartitionManager(engine, ns, prtn, tqConfig, engine.logger, nil, metrics.NoopMetricsHandler, udMgr)
	s.NoError(err)
	engine.partitions[prtn.Key()] = prtnMgr
	prtnMgr.config.EnableFairness = s.fairness

	s.tqMgr, err = newPhysicalTaskQueueManager(prtnMgr, s.physicalTaskQueueKey)
	s.NoError(err)
	prtnMgr.defaultQueueFuture.Set(s.tqMgr, nil)
}

/*
TODO(pri): rewrite or delete this test
func TestReaderSignaling(t *testing.T) {
	readerNotifications := make(chan struct{}, 1)
	clearNotifications := func() {
		for len(readerNotifications) > 0 {
			<-readerNotifications
		}
	}
	tqMgr := mustCreateTestPhysicalTaskQueueManager(t, gomock.NewController(t))

	// redirect taskReader signals into our local channel
	s.tqMgr.backlogMgr.taskReader.notifyC = readerNotifications

	s.tqMgr.Start()
	defer s.tqMgr.Stop(unloadCauseUnspecified)

	// shut down the taskReader so it doesn't steal notifications from us
	s.tqMgr.backlogMgr.taskReader.gorogrp.Cancel()
	s.tqMgr.backlogMgr.taskReader.gorogrp.Wait()

	clearNotifications()

	err := s.tqMgr.SpoolTask(&persistencespb.TaskInfo{
		CreateTime: timestamp.TimePtr(time.Now().UTC()),
	})
	require.NoError(t, err)
	require.Len(t, readerNotifications, 1,
		"Spool task should signal taskReader")

	clearNotifications()
	poller, _ := runOneShotPoller(context.Background(), t, tqMgr, makePollMetadata(rpsInf))
	defer poller.Cancel()

	task := newInternalTaskForSyncMatch(&persistencespb.TaskInfo{
		CreateTime: timestamp.TimePtr(time.Now().UTC()),
	}, nil)
	outcome, _, err := s.tqMgr.TrySyncMatch(context.TODO(), task)
	require.NoError(t, err)
	require.Equal(t, syncMatchSuccess, outcome)
	require.Len(t, readerNotifications, 0,
		"Sync match should not signal taskReader")
}
*/

func makePollMetadata(rps float64) *pollMetadata {
	return &pollMetadata{taskQueueMetadata: &taskqueuepb.TaskQueueMetadata{
		MaxTasksPerSecond: &wrapperspb.DoubleValue{
			Value: rps,
		},
	}}
}

// runOneShotPoller spawns a goroutine to call tqMgr.PollTask on the provided tqMgr.
// The second return value is a channel of either error or *internalTask.
func runOneShotPoller(ctx context.Context, t testing.TB, tqm *physicalTaskQueueManagerImpl, metadata *pollMetadata) (*goro.Handle, chan any) {
	t.Helper()
	out := make(chan any, 1)
	handle := goro.NewHandle(ctx).Go(func(ctx context.Context) error {
		task, err := tqm.PollTask(ctx, metadata)
		if task == nil {
			out <- err
			return nil
		}
		task.finish(err)
		out <- task
		return nil
	})
	await.RequireTrue(t, tqm.matcher.HasWaitingPoller, await.Timeout(time.Second), await.PollFixed(time.Millisecond))
	return handle, out
}

func defaultTqId() *PhysicalTaskQueueKey {
	return newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 0)
}

// getTaskManager returns the underlying testTaskManager (which is accessed differently
// depending on mode)
func (s *PhysicalTaskQueueManagerTestSuite) getTaskManager() *testTaskManager {
	if s.fairness {
		return s.tqMgr.partitionMgr.engine.fairTaskManager.(*testTaskManager)
	}
	return s.tqMgr.partitionMgr.engine.taskManager.(*testTaskManager)
}

/*
TestSingleSessionAcquisitionPoll tests acquisition through the physical queue manager:
1. Poll an unassigned sticky queue and let the matcher forward to the normal queue.
2. Return a workflow task, an empty response, or an RPC error, including a NoWait poll.
3. Only a successful task acquisition records assignment; RangeID and the loaded queue stay unchanged.
4. The poll refreshes the physical queue's idle timer.
*/
func (s *PhysicalTaskQueueManagerTestSuite) TestSingleSessionAcquisitionPoll() {
	for _, tc := range []struct {
		name   string
		empty  bool
		noWait bool
		err    error
	}{
		{name: "workflow task"},
		{name: "empty poll", empty: true},
		{name: "no wait", noWait: true},
		{name: "rpc failure", err: serviceerror.NewUnavailable("matching unavailable")},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			tv := testvars.New(t)
			queue := s.tqMgr
			partition := queue.partitionMgr.partition.TaskQueue().StickyPartition(tv.StickyTaskQueue().GetName())
			queue.partitionMgr.partition = partition
			queue.queue = UnversionedQueueKey(partition)
			queue.backlogMgr.getDB().queue = queue.queue
			_, err := queue.backlogMgr.getDB().RenewLease(t.Context())
			require.NoError(t, err)
			initialRangeID := queue.backlogMgr.getDB().RangeID()
			queue.partitionMgr.engine.partitions[partition.Key()] = queue.partitionMgr
			client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
			queue.matchingClient = client
			queue.matcher.partition = partition
			queue.matcher.client = client
			metadata := &pollMetadata{
				sessionOptions: &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
					SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: partition.RpcName()},
				}},
				deploymentOptions:      tv.WorkerDeploymentOptions(true),
				workerInstanceKey:      tv.WorkerInstanceKey(),
				workerControlTaskQueue: tv.Any().String(),
				conditions:             &matchingservice.PollConditions{NoWait: tc.noWait},
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			ctx = context.WithValue(ctx, identityKey, tv.WorkerIdentity())
			ctx = context.WithValue(ctx, pollerIDKey, tv.Any().String())
			response := &matchingservice.PollWorkflowTaskQueueResponse{TaskToken: []byte("token"), WorkflowExecution: tv.WorkflowExecution()}
			if tc.empty {
				response.TaskToken = nil
			}
			client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any()).Return(response, tc.err)
			clock := clock.NewEventTimeSource()
			idle := false
			queue.liveness = newLiveness(clock, func() time.Duration { return time.Minute }, func() { idle = true })
			queue.liveness.Start()
			defer queue.liveness.Stop()
			clock.Advance(30 * time.Second)
			task, err := queue.PollTask(ctx, metadata)
			switch {
			case tc.err != nil:
				require.ErrorIs(t, err, tc.err)
			case tc.empty:
				require.ErrorIs(t, err, errNoTasks)
			default:
				require.NoError(t, err)
				require.Same(t, response, task.pollWorkflowTaskQueueResponse())
			}
			require.Equal(t, initialRangeID, queue.backlogMgr.getDB().RangeID())
			require.Same(t, queue.partitionMgr, queue.partitionMgr.engine.partitions[partition.Key()], "assignment must not unload the partition")
			require.NoError(t, queue.tqCtx.Err())
			var assigned string
			if !tc.empty && tc.err == nil {
				assigned = tv.WorkflowID()
			}
			require.Equal(t, assigned, queue.ExclusiveWorkerWorkflowID())
			clock.Advance(30 * time.Second)
			require.False(t, idle, "the acquisition poll must refresh the sticky queue's idle timer")
			clock.Advance(30 * time.Second)
			require.True(t, idle)
		})
	}
}

/*
TestSingleSessionAcquisitionPollCancellation tests cancellation through the physical queue manager:
1. Begin acquisition and block the forwarded normal-queue poll.
2. Cancel the caller or stop the sticky queue's context.
3. Verify the forwarded poll ends with cancellation.
*/
// Caller cancellation or the sticky task queue shutting down should cancel the long poll
func (s *PhysicalTaskQueueManagerTestSuite) TestSingleSessionAcquisitionPollCancellation() {
	for _, sourceStops := range []bool{false, true} {
		name := "caller cancels"
		if sourceStops {
			name = "sticky queue stops"
		}
		s.Run(name, func() {
			t := s.T()
			queue := s.tqMgr
			queue.partitionMgr.partition = queue.partitionMgr.partition.TaskQueue().StickyPartition("session")
			queue.queue = UnversionedQueueKey(queue.partitionMgr.partition)
			client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
			queue.matchingClient = client
			queue.matcher.partition = queue.partitionMgr.partition
			queue.matcher.client = client
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entered := make(chan struct{})
			client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any()).DoAndReturn(
				func(callCtx context.Context, _ *matchingservice.PollWorkflowTaskQueueRequest, _ ...grpc.CallOption) (*matchingservice.PollWorkflowTaskQueueResponse, error) {
					close(entered)
					<-callCtx.Done()
					return nil, callCtx.Err()
				})
			done := make(chan error, 1)
			go func() {
				_, err := queue.PollTask(ctx, &pollMetadata{sessionOptions: &sessionpb.WorkerSessionOptions{
					Admission: &sessionpb.WorkerSessionOptions_SingleSession{SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "session"}},
				}})
				done <- err
			}()
			await.Rcv(t, entered)
			if sourceStops {
				queue.tqCtxCancel()
				require.NoError(t, ctx.Err())
			} else {
				cancel()
			}
			require.ErrorIs(t, await.Rcv(t, done), context.Canceled)
		})
	}
}

// TestRecordTaskAdd_FairnessKeyTag verifies the inflow counter tasks_added carries the
// task's fairness key, gated by breakdownByFairnessKey (mirroring the dispatch metrics).
func (s *PhysicalTaskQueueManagerTestSuite) TestRecordTaskAdd_FairnessKeyTag() {
	cases := []struct {
		name      string
		breakdown bool
		wantKey   string
	}{
		{"breakdown enabled tags the real key", true, "orders"},
		{"breakdown disabled omits the key", false, "__omitted__"},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			handler := metricstest.NewCaptureHandler()
			s.tqMgr.metricsHandler = handler
			s.tqMgr.partitionMgr.config.BreakdownMetricsByFairnessKey = func() bool { return tc.breakdown }

			capture := handler.StartCapture()
			defer handler.StopCapture(capture)

			s.tqMgr.RecordTaskAdd(metrics.TaskAddResultBacklog, false, enumspb.VERSIONING_BEHAVIOR_UNSPECIFIED, "orders")

			recs := capture.Snapshot()[metrics.TasksAddedCounter.Name()]
			s.Require().Len(recs, 1)
			s.Equal(tc.wantKey, recs[0].Tags[metrics.FairnessKeyTagName])
		})
	}
}

func (s *PhysicalTaskQueueManagerTestSuite) TestCheckIdleTaskQueue() {
	// Idle
	s.tqMgr.Start()
	time.Sleep(50 * time.Millisecond) // nolint:forbidigo
	s.Equal(common.DaemonStatusStarted, atomic.LoadInt32(&s.tqMgr.status))
	s.tqMgr.Stop(unloadCauseShuttingDown)
	s.Equal(common.DaemonStatusStopped, atomic.LoadInt32(&s.tqMgr.status))

	s.SetupTest()

	// Active poll-er
	s.tqMgr.Start()
	s.tqMgr.pollerHistory.updatePollerInfo("test-poll", &pollMetadata{})
	s.Len(s.tqMgr.GetAllPollerInfo(), 1)
	time.Sleep(50 * time.Millisecond) // nolint:forbidigo
	s.Equal(common.DaemonStatusStarted, atomic.LoadInt32(&s.tqMgr.status))
	s.tqMgr.Stop(unloadCauseUnspecified)
	s.Equal(common.DaemonStatusStopped, atomic.LoadInt32(&s.tqMgr.status))

	s.SetupTest()

	// Active adding task
	s.tqMgr.Start()
	s.Empty(s.tqMgr.GetAllPollerInfo())
	time.Sleep(50 * time.Millisecond) // nolint:forbidigo
	s.Equal(common.DaemonStatusStarted, atomic.LoadInt32(&s.tqMgr.status))
	s.tqMgr.Stop(unloadCauseUnspecified)
	s.Equal(common.DaemonStatusStopped, atomic.LoadInt32(&s.tqMgr.status))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestAddTaskStandby() {
	ns := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{},
		&persistencespb.NamespaceConfig{},
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
		},
		cluster.TestAlternativeClusterInitialFailoverVersion,
	)

	// we need to override the mockNamespaceCache to return a passive namespace
	mockNamespaceCache := namespace.NewMockRegistry(s.controller)
	mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(ns, nil).AnyTimes()
	mockNamespaceCache.EXPECT().GetNamespaceName(gomock.Any()).Return(ns.Name(), nil).AnyTimes()
	s.tqMgr.namespaceRegistry = mockNamespaceCache

	s.tqMgr.Start()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	err := s.tqMgr.WaitUntilInitialized(ctx)
	s.Require().NoError(err)
	defer s.tqMgr.Stop(unloadCauseShuttingDown)
	cancel()

	// stop taskWriter so that we can check if there's any call to it
	// otherwise the task persist process is async and hard to test
	s.tqMgr.tqCtxCancel()

	err = s.tqMgr.SpoolTask(&persistencespb.TaskInfo{
		CreateTime: timestamp.TimePtr(time.Now().UTC()),
	})
	s.Equal(errShutdown, err) // task writer was stopped above
}

func (s *PhysicalTaskQueueManagerTestSuite) TestTQMDoesFinalUpdateOnIdleUnload() {
	s.config.MaxTaskQueueIdleTime = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(1 * time.Second)
	s.tqMgr.Start()
	defer s.tqMgr.Stop(unloadCauseShuttingDown)
	s.Require().NoError(s.tqMgr.WaitUntilInitialized(context.Background()))

	tm := s.getTaskManager()
	baseline := tm.getUpdateCount(s.physicalTaskQueueKey)

	// The final update is skipped if nothing changed, so change something.
	updateBacklogStatsForTest(s.tqMgr.backlogMgr.getDB(), 1, time.Time{})

	s.EventuallyWithT(func(collect *assert.CollectT) {
		// will unload due to idleness
		require.Equal(collect, baseline+1, tm.getUpdateCount(s.physicalTaskQueueKey))
	}, 5*time.Second, 100*time.Millisecond)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestTQMDoesNotDoFinalUpdateOnOwnershipLost() {
	// TODO: use mocks instead of testTaskManager so we can do synchronization better instead of sleeps
	s.config.UpdateAckInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(100 * time.Millisecond)
	s.tqMgr.Start()

	// wait for goroutines to start and to acquire rangeid lock
	time.Sleep(10 * time.Millisecond) // nolint:forbidigo

	tm := s.getTaskManager()

	// Fresh fair/new-matcher queues drain the other backlog on startup. This
	// completes immediately (nothing to drain) and persists otherHasTasks=false.
	// Wait for it to settle so it doesn't race with the assertions below, then
	// capture the resulting write count as our baseline.
	await.RequireTrue(s.T(), func() bool {
		return s.tqMgr.getDrainBacklogMgr() == nil
	}, await.Timeout(5*time.Second), await.PollFixed(20*time.Millisecond))
	baseline := tm.getUpdateCount(s.physicalTaskQueueKey)

	// simulate stolen lock
	ptm := tm.getQueueDataByKey(s.physicalTaskQueueKey)
	ptm.Lock()
	ptm.rangeID++
	ptm.Unlock()

	// change something to ensure it does the periodic write
	s.tqMgr.backlogMgr.getDB().updateAckLevelAndBacklogStats(0, 123456, 10, time.Time{})

	// on the next periodic write, it'll fail due to conflict and unload the task queue
	s.Eventually(func() bool {
		return s.tqMgr.tqCtx.Err() != nil
	}, 5*time.Second, 20*time.Millisecond)

	// no additional updates beyond the failed periodic write (which counts as "1");
	// in particular, no final update is done during shutdown after losing ownership.
	s.Equal(baseline+1, tm.getUpdateCount(s.physicalTaskQueueKey))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestTQMInterruptsPollOnClose() {
	s.tqMgr.Start()

	pollStart := time.Now()
	pollCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, pollCh := runOneShotPoller(pollCtx, s.T(), s.tqMgr, makePollMetadata(rpsInf))

	s.tqMgr.Stop(unloadCauseUnspecified) // should interrupt poller

	<-pollCh
	s.Less(time.Since(pollStart), 4*time.Second)
}

// pollScalingTask builds a minimal task carrying just the source and create time that
// makePollerScalingDecisionImpl reads off it.
func pollScalingTask(source enumsspb.TaskSource, createTime time.Time) *internalTask {
	return &internalTask{
		source: source,
		event: &genericTaskInfo{
			AllocatedTaskInfo: &persistencespb.AllocatedTaskInfo{
				Data: &persistencespb.TaskInfo{CreateTime: timestamppb.New(createTime)},
			},
		},
	}
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingUpOnBacklog() {
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl

	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 100,
		ApproximateBacklogAge:   durationpb.New(1 * time.Minute),
	}

	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.NotNil(decision)
	s.GreaterOrEqual(decision.PollRequestDeltaSuggestion, int32(1))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingUpAddRateExceedsDispatchRate() {
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl

	fakeStats := &taskqueuepb.TaskQueueStats{
		TasksAddRate:      100,
		TasksDispatchRate: 10,
	}

	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.NotNil(decision)
	s.GreaterOrEqual(decision.PollRequestDeltaSuggestion, int32(1))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingUpUsesDefaultRatioThreshold() {
	// defaultTestConfig pins the add-to-dispatch ratio threshold to 1.2, so a ratio just below it
	// should not scale up while a ratio just above it should.
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl

	// 110/100 = 1.1, below the 1.2 threshold.
	belowThreshold := &taskqueuepb.TaskQueueStats{TasksAddRate: 110, TasksDispatchRate: 100}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return belowThreshold })
	s.Nil(decision)

	// 130/100 = 1.3, above the 1.2 threshold.
	aboveThreshold := &taskqueuepb.TaskQueueStats{TasksAddRate: 130, TasksDispatchRate: 100}
	decision = s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return aboveThreshold })
	s.NotNil(decision)
	s.GreaterOrEqual(decision.PollRequestDeltaSuggestion, int32(1))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingUpRatioThresholdIsConfigurable() {
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl

	// 100/10 = 10, which would scale up under the test config's 1.2 threshold. Raising the threshold
	// above the actual ratio should suppress the scale-up.
	highRatio := &taskqueuepb.TaskQueueStats{TasksAddRate: 100, TasksDispatchRate: 10}
	s.tqMgr.partitionMgr.config.PollerScalingTaskAddToDispatchRatio = func() float64 { return 20 }
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return highRatio })
	s.Nil(decision)

	// 110/100 = 1.1, which would not scale up under the test config's 1.2 threshold. Lowering the
	// threshold below the actual ratio should trigger a scale-up.
	lowRatio := &taskqueuepb.TaskQueueStats{TasksAddRate: 110, TasksDispatchRate: 100}
	s.tqMgr.partitionMgr.config.PollerScalingTaskAddToDispatchRatio = func() float64 { return 1.0 }
	decision = s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return lowRatio })
	s.NotNil(decision)
	s.GreaterOrEqual(decision.PollRequestDeltaSuggestion, int32(1))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingNoChangeOnNoBacklogFastMatch() {
	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 0,
		ApproximateBacklogAge:   durationpb.New(0),
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.Nil(decision)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingNonRootPartition() {
	// Non-root partitions only get to emit decisions on high backlog
	f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
	s.NoError(err)
	partition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(1)
	s.tqMgr.partitionMgr.partition = partition
	// Also disable rate limit to ensure that's not why nil is returned here
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl

	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 100,
		ApproximateBacklogAge:   durationpb.New(1 * time.Minute),
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.NotNil(decision)
	s.GreaterOrEqual(decision.PollRequestDeltaSuggestion, int32(1))

	fakeStats.ApproximateBacklogCount = 0
	decision = s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.Nil(decision)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingStickyQueue() {
	// Sticky queues aren't considered root, but unlike non-root normal partitions they have a
	// complete view of their data, so they should still emit scaling decisions beyond backlog.
	f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
	s.Require().NoError(err)
	stickyPartition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).StickyPartition("sticky-name")
	s.False(stickyPartition.IsRoot())
	s.tqMgr.queue = UnversionedQueueKey(stickyPartition)
	// Disable rate limit to ensure that's not why a decision is returned here.
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl

	// No backlog, but add rate exceeds dispatch rate: a non-root normal partition would return nil
	// here, but a sticky queue should still suggest a scale-up.
	fakeStats := &taskqueuepb.TaskQueueStats{
		TasksAddRate:      100,
		TasksDispatchRate: 10,
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.NotNil(decision)
	s.GreaterOrEqual(decision.PollRequestDeltaSuggestion, int32(1))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingWorkerCommandsQueue() {
	f, err := tqid.NewTaskQueueFamily(namespaceID, taskQueueName)
	s.Require().NoError(err)
	partition := f.TaskQueue(enumspb.TASK_QUEUE_TYPE_NEXUS).WorkerCommandsPartition()
	s.False(partition.IsRoot())
	s.False(partition.SupportsPartitions())
	s.tqMgr.queue = UnversionedQueueKey(partition)

	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl

	fakeStats := &taskqueuepb.TaskQueueStats{
		TasksAddRate:      100,
		TasksDispatchRate: 10,
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.Require().NotNil(decision)
	s.GreaterOrEqual(decision.PollRequestDeltaSuggestion, int32(1))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingDownOnLongSyncMatch() {
	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 0,
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now().Add(-2*time.Second), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.LessOrEqual(decision.PollRequestDeltaSuggestion, int32(-1))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingHoldOnLongBacklogMatch() {
	// Backlog task with long poll wait and no sustained backlog: no scaling decision.
	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 0,
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now().Add(-2*time.Second), pollScalingTask(enumsspb.TASK_SOURCE_DB_BACKLOG, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.Nil(decision)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingBacklogFallsThruToScaleUp() {
	// Backlog task with long poll wait and sustained backlog: scale up (+1).
	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 100,
		ApproximateBacklogAge:   durationpb.New(1 * time.Minute),
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now().Add(-2*time.Second), pollScalingTask(enumsspb.TASK_SOURCE_DB_BACKLOG, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.NotNil(decision)
	s.Equal(int32(1), decision.PollRequestDeltaSuggestion)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingHoldOnTaskQueueRateLimited() {
	// Long poll + backlog task + rate limit active: suppress -1 (backlog), then hold instead of +1 (rate limited).
	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 100,
		ApproximateBacklogAge:   durationpb.New(1 * time.Minute),
		RateLimitingActive:      true,
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now().Add(-2*time.Second), pollScalingTask(enumsspb.TASK_SOURCE_DB_BACKLOG, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.Nil(decision)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingDecisionMetricTaskQueueRateLimited() {
	handler := s.enablePollerScaleDecisionMetrics()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)

	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 100,
		ApproximateBacklogAge:   durationpb.New(1 * time.Minute),
		RateLimitingActive:      true,
	}
	s.tqMgr.makePollerScalingDecisionImpl(time.Now().Add(-2*time.Second), pollScalingTask(enumsspb.TASK_SOURCE_DB_BACKLOG, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.assertPollerScaleDecision(capture, metrics.PollerScaleDecisionHold, metrics.PollerScaleReasonTaskQueueRateLimited)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingDecisionsAreRateLimited() {
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).Times(1)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(false).Times(1)
	s.tqMgr.pollerScalingRateLimiter = rl

	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 100,
		ApproximateBacklogAge:   durationpb.New(1 * time.Minute),
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.GreaterOrEqual(decision.PollRequestDeltaSuggestion, int32(1))

	decision = s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.Nil(decision)
}

// enablePollerScaleDecisionMetrics swaps in a capturing metrics handler and turns on the
// poller_scale_decision metric for the manager under test, returning the handler for assertions.
func (s *PhysicalTaskQueueManagerTestSuite) enablePollerScaleDecisionMetrics() *metricstest.CaptureHandler {
	handler := metricstest.NewCaptureHandler()
	s.tqMgr.metricsHandler = handler
	s.tqMgr.partitionMgr.config.EnablePollerScalingDecisionMetrics = func() bool { return true }
	return handler
}

// assertPollerScaleDecision asserts that exactly one poller_scale_decision metric was captured
// with the expected decision (direction) and reason tags.
func (s *PhysicalTaskQueueManagerTestSuite) assertPollerScaleDecision(capture *metricstest.Capture, wantDecision string, wantReason metrics.ReasonString) {
	recordings := capture.Snapshot()[metrics.PollerScaleDecisionCounter.Name()]
	s.Require().Len(recordings, 1)
	s.Equal(int64(1), recordings[0].Value)
	s.Equal(wantDecision, recordings[0].Tags[metrics.PollerScaleDecisionTag(wantDecision).Key])
	s.Equal(string(wantReason), recordings[0].Tags[metrics.ReasonTag(wantReason).Key])
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingDecisionMetricScaleDownIdle() {
	handler := s.enablePollerScaleDecisionMetrics()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)

	fakeStats := &taskqueuepb.TaskQueueStats{ApproximateBacklogCount: 0}
	s.tqMgr.makePollerScalingDecisionImpl(time.Now().Add(-2*time.Second), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.assertPollerScaleDecision(capture, metrics.PollerScaleDecisionDown, metrics.PollerScaleReasonIdle)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingDecisionMetricScaleUpDelay() {
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl
	handler := s.enablePollerScaleDecisionMetrics()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)

	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 100,
		ApproximateBacklogAge:   durationpb.New(1 * time.Minute),
	}
	s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.assertPollerScaleDecision(capture, metrics.PollerScaleDecisionUp, metrics.PollerScaleReasonDelay)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingDecisionMetricScaleUpRatio() {
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl
	handler := s.enablePollerScaleDecisionMetrics()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)

	fakeStats := &taskqueuepb.TaskQueueStats{
		TasksAddRate:      100,
		TasksDispatchRate: 10,
	}
	s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.assertPollerScaleDecision(capture, metrics.PollerScaleDecisionUp, metrics.PollerScaleReasonRatio)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingDecisionMetricHoldRateLimited() {
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(false).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl
	handler := s.enablePollerScaleDecisionMetrics()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)

	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 100,
		ApproximateBacklogAge:   durationpb.New(1 * time.Minute),
	}
	s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.assertPollerScaleDecision(capture, metrics.PollerScaleDecisionHold, metrics.PollerScaleReasonRateLimited)
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingDecisionMetricNoSignalNotEmitted() {
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl
	handler := s.enablePollerScaleDecisionMetrics()
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)

	// No backlog and add rate does not exceed dispatch rate: delta stays 0, so no decision is
	// issued and nothing should be emitted even with the metric enabled.
	fakeStats := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: 0,
		TasksAddRate:            10,
		TasksDispatchRate:       100,
	}
	decision := s.tqMgr.makePollerScalingDecisionImpl(time.Now(), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.Nil(decision)
	s.Empty(capture.Snapshot()[metrics.PollerScaleDecisionCounter.Name()])
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingDecisionMetricNotEmittedWhenDisabled() {
	handler := metricstest.NewCaptureHandler()
	s.tqMgr.metricsHandler = handler
	s.tqMgr.partitionMgr.config.EnablePollerScalingDecisionMetrics = func() bool { return false }
	capture := handler.StartCapture()
	defer handler.StopCapture(capture)

	fakeStats := &taskqueuepb.TaskQueueStats{ApproximateBacklogCount: 0}
	s.tqMgr.makePollerScalingDecisionImpl(time.Now().Add(-2*time.Second), pollScalingTask(enumsspb.TASK_SOURCE_HISTORY, time.Now()), func() *taskqueuepb.TaskQueueStats { return fakeStats })
	s.Empty(capture.Snapshot()[metrics.PollerScaleDecisionCounter.Name()])
}

// TestDrainCompletionNoReloadDraining tests that after drain completes:
// 1. OtherHasTasks is set to false in persisted metadata
// 2. On reload, no draining is set up and no persistence calls are made to the migration table
func TestDrainCompletionNoReloadDraining(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)

	config := defaultTestConfig()
	config.UpdateAckInterval = dynamicconfig.GetDurationPropertyFnFilteredByTaskQueue(50 * time.Millisecond)

	nsName := namespace.Name("ns-name")
	ns, registry := createMockNamespaceCache(controller, nsName)

	engine := createTestMatchingEngine(logger, controller, config, nil, registry)
	engine.metricsHandler = metricstest.NewCaptureHandler()

	// Get the test task managers
	priTm := engine.taskManager.(*testTaskManager)
	fairTm := engine.fairTaskManager.(*testTaskManager)

	physicalTaskQueueKey := defaultTqId()
	prtn := physicalTaskQueueKey.Partition()
	tqConfig := newTaskQueueConfig(prtn.TaskQueue(), engine.config, nsName)
	onFatalErr := func(unloadCause) { t.Fatal("user data manager called onFatalErr") }
	udMgr := newUserDataManager(engine.taskManager, engine.matchingRawClient, onFatalErr, nil, nil, prtn, tqConfig, engine.logger, engine.namespaceRegistry)

	prtnMgr, err := newTaskQueuePartitionManager(engine, ns, prtn, tqConfig, engine.logger, nil, metrics.NoopMetricsHandler, udMgr)
	require.NoError(t, err)
	engine.partitions[prtn.Key()] = prtnMgr

	prtnMgr.config.EnableFairness = true

	tqMgr, err := newPhysicalTaskQueueManager(prtnMgr, physicalTaskQueueKey)
	require.NoError(t, err)
	prtnMgr.defaultQueueFuture.Set(tqMgr, nil)

	tqMgr.Start()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err = tqMgr.WaitUntilInitialized(ctx)
	cancel()
	require.NoError(t, err)

	// grab referencs to these to peek inside
	priQueueData := priTm.getQueueDataByKey(physicalTaskQueueKey)
	fairQueueData := fairTm.getQueueDataByKey(physicalTaskQueueKey)

	// wait for both to be loaded
	require.Eventually(t, func() bool {
		pri, fair := priQueueData.persistenceStats(), fairQueueData.persistenceStats()
		return (pri.updateCount > 0 || pri.createCount > 0) && (fair.updateCount > 0 || fair.createCount > 0)
	}, 2*time.Second, 10*time.Millisecond, "both tables should be loaded")

	// since the pri table is empty, drain should complete quickly.
	// wait for drain completion (drainbacklogmgr becomes nil) and
	// otherhastasks is false in persistence
	require.Eventually(t, func() bool {
		fairQueueData.Lock()
		otherHasTasks := fairQueueData.info.OtherHasTasks
		fairQueueData.Unlock()
		return tqMgr.getDrainBacklogMgr() == nil && !otherHasTasks
	}, 5*time.Second, 50*time.Millisecond, "drain should complete")

	// unload
	prtnMgr.Stop(unloadCauseUnspecified)

	// record current counts
	prevPriStats, prevFairStats := priQueueData.persistenceStats(), fairQueueData.persistenceStats()

	// create a new manager (reload)
	prtnMgr2, err := newTaskQueuePartitionManager(engine, ns, prtn, tqConfig, engine.logger, nil, metrics.NoopMetricsHandler, udMgr)
	require.NoError(t, err)
	engine.partitions[prtn.Key()] = prtnMgr2

	prtnMgr2.config.EnableFairness = true

	tqMgr2, err := newPhysicalTaskQueueManager(prtnMgr2, physicalTaskQueueKey)
	require.NoError(t, err)
	prtnMgr2.defaultQueueFuture.Set(tqMgr2, nil)

	tqMgr2.Start()
	defer tqMgr2.Stop(unloadCauseShuttingDown)

	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	err = tqMgr2.WaitUntilInitialized(ctx)
	cancel()
	require.NoError(t, err)

	// wait for fair queue to be updated on reload
	require.Eventually(t, func() bool {
		return fairQueueData.persistenceStats().updateCount > prevFairStats.updateCount
	}, 2*time.Second, 10*time.Millisecond, "fair table should be updated on reload")

	// verify no draining is set up on reload
	require.Nil(t, tqMgr2.getDrainBacklogMgr(), "draining should not be set up after reload")

	// verify no new persistence calls on pri queue
	assert.Equal(t, prevPriStats.updateCount, priQueueData.persistenceStats().updateCount,
		"no new UpdateTaskQueue calls should be made to drained table after reload")
}

// syncMatchOneTask waits for PollTask to return so the task trackers are up to date.
func (s *PhysicalTaskQueueManagerTestSuite) syncMatchOneTask(metadata *pollMetadata, forwardInfo *taskqueuespb.TaskForwardInfo) {
	ctx := s.T().Context()
	poller, pollResult := runOneShotPoller(ctx, s.T(), s.tqMgr, metadata)
	defer poller.Cancel()

	task := newInternalTaskForSyncMatch(&persistencespb.TaskInfo{
		CreateTime: timestamppb.New(time.Now()),
	}, forwardInfo, 0, nil)

	outcome, _, err := s.tqMgr.TrySyncMatch(ctx, task)
	s.Require().NoError(err)
	s.Require().Equal(syncMatchSuccess, outcome)
	s.Require().IsType(&internalTask{}, await.Rcv(s.T(), pollResult), "poller should have received the task")
}

func (s *PhysicalTaskQueueManagerTestSuite) TestSyncMatchRateCountsLocallyAddedTasks() {
	// Counterpart to TestSyncMatchRateExcludesForwardedTasks: a locally added task is counted.
	s.syncMatchOneTask(makePollMetadata(rpsInf), nil)

	addRate, syncMatchRate := s.tqMgr.getAggregateRates()
	s.Positive(addRate)
	s.Positive(syncMatchRate)
}

// A task added at the root can match a poll forwarded from a child.
// Counting both the add and the match at the root keeps the v2 ratio from asking for another poller.
func (s *PhysicalTaskQueueManagerTestSuite) TestSyncMatchRateCountsMatchesOnForwardedPolls() {
	s.useSignalsV2ForPollerScaling(true)
	s.tqMgr.partitionMgr.config.PollerScalingTaskAddToDispatchRatio = func() float64 { return 1.2 }
	ts := s.freezePollScalingTime()
	metadata := makePollMetadata(rpsInf)
	metadata.forwardedFrom = "/_sys/" + taskQueueName + "/1"

	// Add the task at the root and match it with the poll from child partition 1.
	s.syncMatchOneTask(metadata, nil)

	// Advance one second so each event contributes one task per second to its rate.
	ts.Update(ts.Now().Add(time.Second))

	addRate, syncMatchRate := s.tqMgr.getAggregateRates()
	s.Require().InDelta(1, addRate, 1e-6)
	s.Require().InDelta(addRate, syncMatchRate, 1e-6)
	s.Require().False(s.tqMgr.ratioSignalFiring(nil))
	// The child that forwarded the poll records the dispatch.
	stats := s.tqMgr.GetStatsByPriority(true)
	s.Require().Zero(stats[int32(s.tqMgr.config.DefaultPriorityKey)].GetTasksDispatchRate())
}

func (s *PhysicalTaskQueueManagerTestSuite) TestSyncMatchRateExcludesForwardedTasks() {
	// TrySyncMatch does not count a forwarded task as added on this partition, so a match of one
	// must not count toward the sync match rate either.
	s.syncMatchOneTask(makePollMetadata(rpsInf), &taskqueuespb.TaskForwardInfo{
		SourcePartition: "/_sys/" + taskQueueName + "/1",
		TaskSource:      enumsspb.TASK_SOURCE_HISTORY,
	})

	addRate, syncMatchRate := s.tqMgr.getAggregateRates()
	s.Zero(addRate, "a forwarded task is not an add on this partition")
	s.Zero(syncMatchRate, "a forwarded task must not count toward the sync match rate")
}

// With the failpoint on, a task does not match a waiting poller. With it off, it does.
func (s *PhysicalTaskQueueManagerTestSuite) TestSkipSyncMatchFailpoint() {
	fpRegistry := failpoint.NewRegistry()
	s.tqMgr.partitionMgr.engine.failpointRegistry = fpRegistry
	skip := failpointtest.Inject(s.T(), fpRegistry, SkipSyncMatch).On()

	// A poller is waiting.
	ctx := s.T().Context()
	poller, pollResult := runOneShotPoller(ctx, s.T(), s.tqMgr, makePollMetadata(rpsInf))
	defer poller.Cancel()
	newTask := func() *internalTask {
		return newInternalTaskForSyncMatch(&persistencespb.TaskInfo{
			CreateTime: timestamppb.New(time.Now()),
		}, nil, 0, nil)
	}

	// With the failpoint, the task does not match.
	outcome, _, err := s.tqMgr.TrySyncMatch(ctx, newTask())
	s.Require().NoError(err)
	s.Require().Equal(syncMatchNoPoller, outcome)

	// Without it, the task matches the poller.
	skip.Disable()
	outcome, _, err = s.tqMgr.TrySyncMatch(ctx, newTask())
	s.Require().NoError(err)
	s.Require().Equal(syncMatchSuccess, outcome)
	s.Require().IsType(&internalTask{}, await.Rcv(s.T(), pollResult), "poller should have received the task")
}

// useSignalsV2ForPollerScaling sets matching.useSignalsV2ForPollerScaling for the manager under
// test and removes the decision rate limit so every call yields a decision.
func (s *PhysicalTaskQueueManagerTestSuite) useSignalsV2ForPollerScaling(enabled bool) {
	rl := quotas.NewMockRateLimiter(s.controller)
	rl.EXPECT().AllowN(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	s.tqMgr.pollerScalingRateLimiter = rl
	s.tqMgr.partitionMgr.config.UseSignalsV2ForPollerScaling = func() bool { return enabled }
}

// freezePollScalingTime installs a controllable time source. The backlog threshold is 200ms, so
// poll scaling decisions race wall time without it. Call it before any task tracker is created:
// newTaskTracker captures the engine time source.
func (s *PhysicalTaskQueueManagerTestSuite) freezePollScalingTime() *clock.EventTimeSource {
	ts := clock.NewEventTimeSource()
	ts.Update(time.Now())
	s.tqMgr.partitionMgr.engine.timeSource = ts
	return ts
}

// seedTaskTrackers records task counts and advances the clock so rate() has a nonzero divisor. The
// advance must stay under the 5s bucket size or the counts rotate out of the circular buffer.
func (s *PhysicalTaskQueueManagerTestSuite) seedTaskTrackers(ts *clock.EventTimeSource, added, syncMatched int) {
	pri := s.tqMgr.config.DefaultPriorityKey
	s.tqMgr.incTaskTracker(s.tqMgr.tasksAdded, pri, added)
	s.tqMgr.incTaskTracker(s.tqMgr.tasksSyncMatched, pri, syncMatched)
	ts.Update(ts.Now().Add(time.Second))
}

func (s *PhysicalTaskQueueManagerTestSuite) TestPollScalingSignalsV2() {
	cases := []struct {
		name         string
		v2Enabled    bool
		taskAge      time.Duration
		taskSource   enumsspb.TaskSource
		added        int
		syncMatched  int
		stats        *taskqueuepb.TaskQueueStats
		wantDelta    int32
		wantDecision string
		wantReason   metrics.ReasonString
	}{
		{
			name:         "dispatch latency above threshold scales up",
			v2Enabled:    true,
			taskAge:      500 * time.Millisecond,
			taskSource:   enumsspb.TASK_SOURCE_DB_BACKLOG,
			stats:        &taskqueuepb.TaskQueueStats{},
			wantDelta:    1,
			wantDecision: metrics.PollerScaleDecisionUp,
			wantReason:   metrics.PollerScaleReasonDelay,
		},
		{
			name:       "dispatch latency below threshold holds",
			v2Enabled:  true,
			taskAge:    50 * time.Millisecond,
			taskSource: enumsspb.TASK_SOURCE_HISTORY,
			stats:      &taskqueuepb.TaskQueueStats{TasksAddRate: 10, TasksDispatchRate: 100},
		},
		{
			name:         "add rate outpacing sync match rate scales up",
			v2Enabled:    true,
			taskSource:   enumsspb.TASK_SOURCE_HISTORY,
			added:        300,
			syncMatched:  100,
			stats:        &taskqueuepb.TaskQueueStats{TasksAddRate: 1, TasksDispatchRate: 100},
			wantDelta:    1,
			wantDecision: metrics.PollerScaleDecisionUp,
			wantReason:   metrics.PollerScaleReasonRatio,
		},
		{
			name:         "zero sync match rate scales up",
			v2Enabled:    true,
			taskSource:   enumsspb.TASK_SOURCE_HISTORY,
			added:        100,
			stats:        &taskqueuepb.TaskQueueStats{TasksAddRate: 10, TasksDispatchRate: 100},
			wantDelta:    1,
			wantDecision: metrics.PollerScaleDecisionUp,
			wantReason:   metrics.PollerScaleReasonRatio,
		},
		{
			name:       "no local rates holds and ignores stats",
			v2Enabled:  true,
			taskSource: enumsspb.TASK_SOURCE_HISTORY,
			stats:      &taskqueuepb.TaskQueueStats{TasksAddRate: 100, TasksDispatchRate: 10},
		},
		{
			name:         "task queue rate limit suppresses a latency scale up",
			v2Enabled:    true,
			taskAge:      500 * time.Millisecond,
			taskSource:   enumsspb.TASK_SOURCE_DB_BACKLOG,
			stats:        &taskqueuepb.TaskQueueStats{RateLimitingActive: true},
			wantDecision: metrics.PollerScaleDecisionHold,
			wantReason:   metrics.PollerScaleReasonTaskQueueRateLimited,
		},
		{
			name:       "disabled ignores task create time",
			v2Enabled:  false,
			taskAge:    time.Hour,
			taskSource: enumsspb.TASK_SOURCE_DB_BACKLOG,
			stats:      &taskqueuepb.TaskQueueStats{ApproximateBacklogCount: 0},
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.useSignalsV2ForPollerScaling(tc.v2Enabled)
			ts := s.freezePollScalingTime()
			handler := s.enablePollerScaleDecisionMetrics()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)

			if tc.added != 0 || tc.syncMatched != 0 {
				s.seedTaskTrackers(ts, tc.added, tc.syncMatched)
			}

			decision := s.tqMgr.makePollerScalingDecisionImpl(
				ts.Now(), pollScalingTask(tc.taskSource, ts.Now().Add(-tc.taskAge)),
				func() *taskqueuepb.TaskQueueStats { return tc.stats },
			)

			if tc.wantDelta == 0 {
				s.Nil(decision)
			} else {
				s.Require().NotNil(decision)
				s.Equal(tc.wantDelta, decision.PollRequestDeltaSuggestion)
			}

			if tc.wantDecision == "" {
				s.Empty(capture.Snapshot()[metrics.PollerScaleDecisionCounter.Name()])
			} else {
				s.assertPollerScaleDecision(capture, tc.wantDecision, tc.wantReason)
			}
		})
	}
}

func TestIsDeploymentVersionInUserData(t *testing.T) {
	t.Parallel()

	const (
		deploymentName = "my-deployment"
		buildID        = "build-1"
	)

	deployment := &deploymentpb.Deployment{
		SeriesName: deploymentName,
		BuildId:    buildID,
	}
	version := worker_versioning.DeploymentVersionFromDeployment(deployment)

	tests := []struct {
		name     string
		userData *persistencespb.VersionedTaskQueueUserData
		want     bool
	}{
		{
			name:     "version present",
			userData: userDataWithDeploymentVersion(deploymentName, buildID),
			want:     true,
		},
		{
			name:     "version missing",
			userData: userDataWithDeploymentVersion(deploymentName, "other-build"),
			want:     false,
		},
		{
			name: "empty deployment data",
			userData: &persistencespb.VersionedTaskQueueUserData{
				Data: &persistencespb.TaskQueueUserData{},
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			controller := gomock.NewController(t)
			logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)
			config := defaultTestConfig()

			nsName := namespace.Name("ns-name")
			ns, registry := createMockNamespaceCache(controller, nsName)

			engine := createTestMatchingEngine(logger, controller, config, nil, registry)

			queueKey := DeploymentQueueKey(
				newTestTaskQueue(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(0),
				deployment,
			)
			partition := queueKey.Partition()
			tqConfig := newTaskQueueConfig(partition.TaskQueue(), engine.config, nsName)

			partitionMgr, err := newTaskQueuePartitionManager(engine, ns, partition, tqConfig, engine.logger, nil, metrics.NoopMetricsHandler, &mockUserDataManager{data: tc.userData})
			require.NoError(t, err)

			tqMgr, err := newPhysicalTaskQueueManager(partitionMgr, queueKey)
			require.NoError(t, err)

			got, err := tqMgr.isDeploymentVersionInUserData(version)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// The monitor starts only when registration succeeds and the poll ends
// while the version is still missing from user data.
func TestDeploymentVersionMonitorStartConditions(t *testing.T) {
	t.Parallel()

	const (
		deploymentName = "my-deployment"
		buildID        = "build-1"
	)

	tests := []struct {
		name               string
		registerErr        error
		wantMonitorRunning bool
		wantErr            error
	}{
		{
			name:               "registration fails - monitor not started",
			registerErr:        errors.New("registration failed"),
			wantMonitorRunning: false,
			wantErr:            errDeploymentVersionNotReady,
		},
		{
			name:               "poll canceled while version missing - monitor started",
			registerErr:        nil,
			wantMonitorRunning: true,
			wantErr:            context.Canceled,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			deployment := &deploymentpb.Deployment{
				SeriesName: deploymentName,
				BuildId:    buildID,
			}
			ns, tqMgr, deploymentClient := setupVersionedTQManager(t, deployment, tc.registerErr)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			deploymentClient.onRegister = cancel

			pollMetadata := &pollMetadata{
				deploymentOptions: &deploymentpb.WorkerDeploymentOptions{
					WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
					DeploymentName:       deploymentName,
					BuildId:              buildID,
				},
			}

			err := tqMgr.ensureRegisteredInDeploymentVersion(ctx, ns, pollMetadata)

			require.ErrorIs(t, err, tc.wantErr)
			require.True(t, deploymentClient.called, "RegisterTaskQueueWorker should have been called")
			require.Equal(t, tc.wantMonitorRunning, tqMgr.deploymentVersionMonitorRunning.Load(),
				"monitor should only start when the propagation wait ends without the version")
		})
	}
}

func TestDeploymentVersionMonitorNotStartedWhenVersionAppearsAfterRegistration(t *testing.T) {
	t.Parallel()

	deployment := &deploymentpb.Deployment{
		SeriesName: "my-deployment",
		BuildId:    "build-1",
	}
	ns, tqMgr, deploymentClient := setupVersionedTQManager(t, deployment, nil)
	deploymentClient.onRegister = func() {
		userDataMgr := tqMgr.partitionMgr.userDataManager.(*mockUserDataManager)
		userDataMgr.Lock()
		defer userDataMgr.Unlock()
		userDataMgr.data = userDataWithDeploymentVersion(deployment.SeriesName, deployment.BuildId)
	}

	err := tqMgr.ensureRegisteredInDeploymentVersion(t.Context(), ns, &pollMetadata{
		deploymentOptions: &deploymentpb.WorkerDeploymentOptions{
			WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
			DeploymentName:       deployment.SeriesName,
			BuildId:              deployment.BuildId,
		},
	})

	require.NoError(t, err)
	require.True(t, deploymentClient.called)
	require.False(t, tqMgr.deploymentVersionMonitorRunning.Load())
}

// Count only registrations rejected by matching's task queue version limit.
// At the limit, registration must still reach the deployment client so it can forget old versions.
func TestTaskQueueVersionLimitReachedMetricIsEmitted(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		overLimit bool
	}{
		{name: "at limit allows registration"},
		{name: "over limit records rejection", overLimit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			deployment := &deploymentpb.Deployment{SeriesName: "deployment", BuildId: "new-build"}
			ns, tqMgr, deploymentClient := setupVersionedTQManager(t, deployment, nil)
			tqMgr.partitionMgr.engine.config.MaxVersionsInTaskQueue = dynamicconfig.GetIntPropertyFnFilteredByNamespace(1)
			handler := metricstest.NewCaptureHandler()
			tqMgr.partitionMgr.engine.metricsHandler = handler
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)

			// The poller's new build is absent; existing drained versions still count toward the limit.
			data := userDataWithDeploymentVersion(deployment.SeriesName, "old-build")
			versions := data.Data.PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].DeploymentData.DeploymentsData[deployment.SeriesName].Versions
			versions["old-build"].Status = enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED
			if tc.overLimit {
				versions["other-build"] = &deploymentspb.WorkerDeploymentVersionData{Status: enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED}
			}
			tqMgr.partitionMgr.userDataManager.(*mockUserDataManager).data = data
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			// Cancel when registration is called so the test doesn't wait for user data.
			deploymentClient.onRegister = cancel

			err := tqMgr.ensureRegisteredInDeploymentVersion(ctx, ns, &pollMetadata{
				deploymentOptions: &deploymentpb.WorkerDeploymentOptions{
					WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
					DeploymentName:       deployment.SeriesName,
					BuildId:              deployment.BuildId,
				},
			})

			recordings := capture.SnapshotMetric(metrics.WorkerDeploymentLimitExceeded.Name())
			if tc.overLimit {
				var exhausted *serviceerror.ResourceExhausted
				require.ErrorAs(t, err, &exhausted)
				require.Equal(t, enumspb.RESOURCE_EXHAUSTED_CAUSE_WORKER_DEPLOYMENT_LIMITS, exhausted.Cause)
				require.False(t, deploymentClient.called)
				require.Len(t, recordings, 1)
				require.Equal(t, int64(1), recordings[0].Value)
				require.Equal(t, map[string]string{"namespace": ns.Name().String(), "limit_type": "versions_per_task_queue"}, recordings[0].Tags)
			} else {
				require.ErrorIs(t, err, context.Canceled)
				require.True(t, deploymentClient.called)
				require.Empty(t, recordings)
			}
		})
	}
}

// setupVersionedTQManager creates a physicalTaskQueueManagerImpl for a versioned
// deployment with empty user data and a fake deployment client.
func setupVersionedTQManager(
	t *testing.T,
	deployment *deploymentpb.Deployment,
	registerErr error,
) (*namespace.Namespace, *physicalTaskQueueManagerImpl, *fakeDeploymentClient) {
	t.Helper()

	controller := gomock.NewController(t)
	logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)
	logger.Expect(testlogger.Error, "error while registering version")
	logger.Expect(testlogger.Warn, "Worker deployment version not yet in user data; background monitoring active")

	config := defaultTestConfig()
	config.EnableDeploymentVersions = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

	nsName := namespace.Name("ns-name")
	ns, registry := createMockNamespaceCache(controller, nsName)

	deploymentClient := &fakeDeploymentClient{registerErr: registerErr}
	engine := createTestMatchingEngine(logger, controller, config, nil, registry)
	engine.workerDeploymentClient = deploymentClient
	engine.testHooks = testhooks.NewTestHooks()
	testhooks.Set(engine.testHooks, testhooks.MatchingDeploymentRegisterErrorBackoff, time.Duration(0), ns.ID())

	queueKey := DeploymentQueueKey(
		newTestTaskQueue(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(0),
		deployment,
	)
	partition := queueKey.Partition()
	tqConfig := newTaskQueueConfig(partition.TaskQueue(), engine.config, nsName)

	partitionMgr, err := newTaskQueuePartitionManager(engine, ns, partition, tqConfig, engine.logger, engine.throttledLogger, metrics.NoopMetricsHandler, &mockUserDataManager{})
	require.NoError(t, err)

	tqMgr, err := newPhysicalTaskQueueManager(partitionMgr, queueKey)
	require.NoError(t, err)

	// Cancel tqCtx on cleanup to stop any monitor goroutine.
	t.Cleanup(tqMgr.tqCtxCancel)

	return ns, tqMgr, deploymentClient
}

// fakeDeploymentClient implements workerdeployment.Client for testing.
// Only RegisterTaskQueueWorker is implemented; all other methods panic if called.
type fakeDeploymentClient struct {
	workerdeployment.Client
	registerErr error
	called      bool
	onRegister  func()
}

func (f *fakeDeploymentClient) RegisterTaskQueueWorker(
	_ context.Context,
	_ *namespace.Namespace,
	_, _ string,
	_ string,
	_ enumspb.TaskQueueType,
	_ string,
) error {
	f.called = true
	if f.onRegister != nil {
		f.onRegister()
	}
	return f.registerErr
}

func userDataWithDeploymentVersion(deploymentName, buildID string) *persistencespb.VersionedTaskQueueUserData {
	return &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
							deploymentName: {
								Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
									buildID: {UpdateTime: timestamppb.Now()},
								},
							},
						},
					},
				},
			},
		},
	}
}

func multiSessionOptions() *sessionpb.WorkerSessionOptions {
	return &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_MultiSession{
		MultiSession: &sessionpb.MultiSessionOptions{},
	}}
}
