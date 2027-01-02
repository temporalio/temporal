package matching

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/service/matching/fc"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type PriMatcherSuite struct {
	suite.Suite
	controller *gomock.Controller
	logger     log.Logger
	// metricsHandler is used by newTestMatcher. It acts as a no-op until a test starts a capture.
	metricsHandler *metricstest.CaptureHandler
}

func TestPriMatcherSuite(t *testing.T) {
	t.Parallel()
	suite.Run(t, new(PriMatcherSuite))
}

func (s *PriMatcherSuite) SetupTest() {
	s.controller = gomock.NewController(s.T())
	s.logger = testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
	s.metricsHandler = metricstest.NewCaptureHandler()
}

var testMatcherTaskQueue = tqid.UnsafeTaskQueueFamily("nsid", "tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW)

// testMatcherOpts configures newTestMatcher. The zero value is a root partition with no
// client and no validator.
type testMatcherOpts struct {
	// partition of testMatcherTaskQueue to use. Defaults to the root partition. Child
	// partitions get a forwarder that uses client.
	partition *tqid.NormalPartition
	client    matchingservice.MatchingServiceClient
	validator taskValidator
	// config, if set, can modify the task queue config before the matcher is created.
	config func(*taskQueueConfig)
}

// newTestMatcher returns a priTaskMatcher for tests. It's not started: the caller should call
// Start (after adding any initial tasks) and Stop.
func (s *PriMatcherSuite) newTestMatcher(ctx context.Context, opts testMatcherOpts) *priTaskMatcher {
	cfg := newTaskQueueConfig(testMatcherTaskQueue, NewConfig(dynamicconfig.NewNoopCollection()), "nsname")
	if opts.config != nil {
		opts.config(cfg)
	}
	partition := opts.partition
	if partition == nil {
		partition = testMatcherTaskQueue.RootPartition()
	}
	var fwdr *priForwarder
	if partition.IsChild() {
		var err error
		fwdr, err = newPriForwarder(&cfg.forwarderConfig, UnversionedQueueKey(partition), opts.client, testhooks.TestHooks{})
		if err != nil {
			panic(err) // only fails for non-normal partitions
		}
	}
	userDataManager := &mockUserDataManager{}
	ts := clock.NewRealTimeSource()
	rateLimitManager := newRateLimitManager(userDataManager, cfg, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	rateLimitManager.Start()
	s.T().Cleanup(rateLimitManager.Stop)
	readiness := fc.NewReadiness(ts, nil, fc.NewReadinessConfig(dynamicconfig.NewNoopCollection()))
	s.T().Cleanup(readiness.Stop)
	return newPriTaskMatcher(
		ctx,
		cfg,
		partition,
		fwdr,
		opts.client,
		opts.validator,
		s.logger,
		s.metricsHandler,
		newFCManager(partition, &mockUserDataManager{}, rateLimitManager, readiness, dynamicconfig.GetBoolPropertyFn(false)),
		func(syncMatchOutcome) {}, // onBlocked
		func() {},                 // markAlive
		func() string { return "workflow" },
		func(string) error { return nil },
	)
}

func (s *PriMatcherSuite) newBacklogTask(id int64, done chan taskResponse) *internalTask {
	task := newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
		TaskId: id,
		Data: &persistencespb.TaskInfo{
			CreateTime: timestamppb.Now(),
		},
	}, func(_ *internalTask, res taskResponse) {
		done <- res
	})
	task.resetMatcherState()
	return task
}

// TestValidatorWorksOnRoot tests that the validator goroutine can pick up tasks
// on a root partition (where there is no forwarder).
func (s *PriMatcherSuite) TestValidatorWorksOnRoot() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var validatorValidatedTask atomic.Bool

	// record validator calls
	mockValidator := NewMocktaskValidator(s.controller)
	mockValidator.EXPECT().maybeValidate(gomock.Any(), gomock.Any()).DoAndReturn(func(task *persistencespb.AllocatedTaskInfo, taskType enumspb.TaskQueueType) bool {
		validatorValidatedTask.Store(true)
		return true // task is valid
	})

	tm := s.newTestMatcher(ctx, testMatcherOpts{validator: mockValidator})
	tm.Start()
	defer tm.Stop()

	completionCalled := make(chan taskResponse)
	task := newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
		TaskId: 1,
		Data: &persistencespb.TaskInfo{
			CreateTime: timestamppb.Now(),
		},
	}, func(t *internalTask, res taskResponse) {
		completionCalled <- res
	})

	// add the task
	task.resetMatcherState()
	_ = tm.AddTask(task)

	// validator should pick up and check task
	select {
	case res := <-completionCalled:
		// error should be errReprocessTask
		s.ErrorIs(res.err(), errReprocessTask) //nolint:testifylint
	case <-time.After(2 * time.Second):
		s.Fail("Timeout waiting for validator to process task")
	}

	s.True(validatorValidatedTask.Load(), "Validator should have called maybeValidate")
}

// TestForwardPollRetriesOnResourceExhausted verifies that when a child partition's
// ForwardPoll gets a ResourceExhausted error (rate limited), the poller is re-enqueued
// with forwarding still enabled and retries until it succeeds. This is a regression test
// for a bug where ForwardPoll permanently disabled forwarding on transient rate-limit
// errors, causing polls to wait for the full 60s timeout instead of retrying.
func (s *PriMatcherSuite) TestForwardPollRetriesOnResourceExhausted() {
	// Use synctest to virtualize time so the backoff sleep is instant.
	synctest.Test(s.T(), func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		mockClient := matchingservicemock.NewMockMatchingServiceClient(s.controller)

		// First ForwardPoll call: return ResourceExhausted (simulating rate limit storm).
		// Second call: return a valid task response.
		rateLimitErr := serviceerror.NewResourceExhausted(
			enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "rate limit exceeded",
		)
		taskToken := []byte("test-task-token")

		gomock.InOrder(
			mockClient.EXPECT().
				PollWorkflowTaskQueue(gomock.Any(), gomock.Any(), gomock.Any()).
				Return(nil, rateLimitErr),
			mockClient.EXPECT().
				PollWorkflowTaskQueue(gomock.Any(), gomock.Any(), gomock.Any()).
				Return(&matchingservice.PollWorkflowTaskQueueResponse{
					TaskToken: taskToken,
				}, nil),
		)

		tm := s.newTestMatcher(ctx, testMatcherOpts{
			partition: testMatcherTaskQueue.NormalPartition(1),
			client:    mockClient,
			config: func(cfg *taskQueueConfig) {
				// Use a generous poll timeout so we can distinguish retry success from timeout.
				cfg.LongPollExpirationInterval = func() time.Duration { return 10 * time.Second }
			},
		})
		tm.Start()
		defer tm.Stop()

		// Poll from the child partition. The forwardPolls goroutine should:
		// 1. Pick up this poller
		// 2. Try ForwardPoll → get ResourceExhausted
		// 3. Re-enqueue poller with forwarding still enabled
		// 4. Try ForwardPoll again → succeed with task token
		// 5. Return the task to the poller
		pollCtx, pollCancel := context.WithTimeout(ctx, 5*time.Second)
		defer pollCancel()

		task, err := tm.Poll(pollCtx, &pollMetadata{})
		require.NoError(t, err)
		require.NotNil(t, task, "poll should have received a task via forwarding retry")
		require.True(t, task.isStarted(), "task should be a started (forwarded) task")
		require.Equal(t, taskToken, task.started.workflowTaskInfo.TaskToken)
	})
}

// TestValidatorDrop_SetsDropReason verifies that when the root-partition validator
// rejects a backlog task, it finishes the task with the right drop reason — which
// reader.completeTask records in tasks_dropped: expired_memory for a time-expired task,
// invalid for one that only failed validation.
func (s *PriMatcherSuite) TestValidatorDrop_SetsDropReason() {
	cases := []struct {
		name       string
		expiryTime *timestamppb.Timestamp
		wantReason dropReason
	}{
		{"ExpiredMemory", timestamppb.New(time.Now().Add(-time.Hour)), dropReasonExpiredMemory},
		{"Invalid", nil, dropReasonInvalid},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			// Validator rejects every task it sees, forcing the drop path.
			mockValidator := NewMocktaskValidator(s.controller)
			mockValidator.EXPECT().maybeValidate(gomock.Any(), gomock.Any()).Return(false).AnyTimes()

			// root partition -> validateTasksOnRoot path
			tm := s.newTestMatcher(ctx, testMatcherOpts{validator: mockValidator})
			tm.Start()
			defer tm.Stop()

			completionCalled := make(chan taskResponse, 1)
			task := newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
				TaskId: 1,
				Data: &persistencespb.TaskInfo{
					CreateTime: timestamppb.Now(),
					ExpiryTime: tc.expiryTime,
				},
			}, func(_ *internalTask, res taskResponse) {
				completionCalled <- res
			})

			task.resetMatcherState()
			_ = tm.AddTask(task)

			select {
			case res := <-completionCalled:
				s.Require().NoError(res.err()) // task is dropped, not reprocessed
				s.Equal(tc.wantReason, res.dropReason)
			case <-time.After(2 * time.Second):
				s.Fail("timed out waiting for validator to drop task")
			}
		})
	}
}

// testConcurrencyClient blocks in Wait. Batch should not be called, since a child partition
// doesn't reserve or commit tasks that it forwards.
type testConcurrencyClient struct {
	fcpb.ConcurrencyServiceClient
}

func (c *testConcurrencyClient) Batch(
	context.Context,
	*fcpb.ConcurrencyServiceBatchRequest,
	...grpc.CallOption,
) (*fcpb.ConcurrencyServiceBatchResponse, error) {
	return nil, errors.New("unexpected Batch call")
}

func (c *testConcurrencyClient) Wait(
	ctx context.Context,
	_ *fcpb.ConcurrencyServiceWaitRequest,
	_ ...grpc.CallOption,
) (*fcpb.ConcurrencyServiceWaitResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestForwardTaskAppliesLimiterHints verifies that when forwarding fails, the child partition
// applies the flow control hints returned by the parent before rolling back its check, so that
// it stops forwarding tasks that the parent has no slots for.
func (s *PriMatcherSuite) TestForwardTaskAppliesLimiterHints() {
	synctest.Test(s.T(), func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		tq := tqid.UnsafeTaskQueueFamily("nsid", "tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY)
		childPartition := tq.NormalPartition(1)
		cfg := newTaskQueueConfig(tq, NewConfig(dynamicconfig.NewNoopCollection()), "nsname")

		userDataManager := &mockUserDataManager{data: &persistencespb.VersionedTaskQueueUserData{
			Data: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {
						Config: &taskqueuepb.TaskQueueConfig{
							QueueConcurrencyLimit: &taskqueuepb.ConcurrencyLimitConfig{
								ConcurrencyLimit: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 5},
							},
						},
					},
				},
			},
		}}
		ts := clock.NewRealTimeSource()
		rateLimitManager := newRateLimitManager(userDataManager, cfg, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
		rateLimitManager.Start()
		defer rateLimitManager.Stop()
		readiness := fc.NewReadiness(ts, &testConcurrencyClient{}, fc.NewReadinessConfig(dynamicconfig.NewNoopCollection()))
		defer readiness.Stop()
		fcManager := newFCManager(childPartition, userDataManager, rateLimitManager, readiness, func() bool { return true })

		// parent has no slots available
		hints, err := proto.Marshal(&taskqueuespb.LimiterHints{Hints: []*taskqueuespb.LimiterHint{{
			LimiterType:        enumsspb.LIMITER_TYPE_CONCURRENCY,
			Key:                fcManager.wholeQueueConcurrencyLimiterKey(),
			Generation:         2,
			AvailableSlotsHint: 0,
		}}})
		require.NoError(t, err)
		mockClient := matchingservicemock.NewMockMatchingServiceClient(s.controller)
		mockClient.EXPECT().
			AddActivityTask(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, _ *matchingservice.AddActivityTaskRequest, opts ...grpc.CallOption) (*matchingservice.AddActivityTaskResponse, error) {
				for _, opt := range opts {
					if trailerOpt, ok := opt.(grpc.TrailerCallOption); ok {
						*trailerOpt.TrailerAddr = metadata.Pairs(limiterHintsTrailerName, string(hints))
					}
				}
				return nil, errRemoteSyncMatchFailed
			}).
			Times(1)

		fwdr, err := newPriForwarder(&cfg.forwarderConfig, UnversionedQueueKey(childPartition), mockClient, testhooks.TestHooks{})
		require.NoError(t, err)

		tm := newPriTaskMatcher(
			ctx,
			cfg,
			childPartition,
			fwdr,
			mockClient,
			nil, // no validator needed on child
			s.logger,
			metrics.NoopMetricsHandler,
			fcManager,
			func(syncMatchOutcome) {},
			func() {},
			func() string { return "workflow" },
			func(string) error { return nil },
		)
		tm.Start()
		defer tm.Stop()
		synctest.Wait()

		offer := func() syncMatchOutcome {
			task := newInternalTaskForSyncMatch(&persistencespb.TaskInfo{CreateTime: timestamppb.Now()}, nil, 0, nil)
			cfg.setDefaultPriority(task)
			outcome, _, err := tm.Offer(ctx, task)
			require.NoError(t, err)
			return outcome
		}

		// Takes the optimistic initial token and forwards. The parent rejects it and says there
		// are no slots.
		require.Equal(t, syncMatchNoPoller, offer())
		synctest.Wait()

		// The hint superseded our check token, so rollback didn't return it, and we don't
		// forward again.
		require.Equal(t, syncMatchConcurrencyLimited, offer())
	})
}

func newTestBacklogTask(age time.Duration, completionFunc func(*internalTask, taskResponse)) *internalTask {
	task := newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
		TaskId: 1,
		Data: &persistencespb.TaskInfo{
			CreateTime: timestamppb.New(time.Now().Add(-age)),
			ExpiryTime: timestamppb.New(time.Now().Add(time.Hour)),
		},
	}, completionFunc)
	task.resetMatcherState()
	return task
}

// TestChildOfferForwardsToParent checks that a sync match offer on a child partition with no
// local pollers is forwarded to the parent, and that the parent's response determines the
// outcome.
func (s *PriMatcherSuite) TestChildOfferForwardsToParent() {
	cases := []struct {
		name        string
		forwardErr  error
		wantOutcome syncMatchOutcome
	}{
		{"Success", nil, syncMatchSuccess},
		{"Failure", serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "throttled"), syncMatchNoPoller},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				child := testMatcherTaskQueue.NormalPartition(1)
				client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
				var req *matchingservice.AddWorkflowTaskRequest
				client.EXPECT().AddWorkflowTask(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, r *matchingservice.AddWorkflowTaskRequest, _ ...any) (*matchingservice.AddWorkflowTaskResponse, error) {
						req = r
						return &matchingservice.AddWorkflowTaskResponse{}, tc.forwardErr
					})

				tm := s.newTestMatcher(ctx, testMatcherOpts{partition: child, client: client})
				tm.Start()
				defer tm.Stop()
				synctest.Wait() // let the task forwarder get in place

				task := newInternalTaskForSyncMatch(&persistencespb.TaskInfo{CreateTime: timestamppb.Now()}, nil, 0, nil)
				outcome, _, err := tm.Offer(ctx, task)
				require.NoError(t, err)
				require.Equal(t, tc.wantOutcome, outcome)
				require.NotNil(t, req)
				require.Equal(t, testMatcherTaskQueue.RootPartition().RpcName(), req.GetTaskQueue().GetName())
				require.Equal(t, child.RpcName(), req.GetForwardInfo().GetSourcePartition())
				require.Equal(t, enumsspb.TASK_SOURCE_HISTORY, req.GetForwardInfo().GetTaskSource())
			})
		})
	}
}

func (s *PriMatcherSuite) TestChildRefundsAndRetriesBacklogAfterRemoteSyncMatchFailure() {
	synctest.Test(s.T(), func(t *testing.T) {
		controller := gomock.NewController(t)
		client := matchingservicemock.NewMockMatchingServiceClient(controller)
		validator := NewMocktaskValidator(controller)
		validator.EXPECT().maybeValidate(gomock.Any(), enumspb.TASK_QUEUE_TYPE_WORKFLOW).Return(true).Times(2)
		child := testMatcherTaskQueue.NormalPartition(1)
		matcher := s.newTestMatcher(t.Context(), testMatcherOpts{partition: child, client: client, validator: validator})
		defer matcher.Stop()
		rate := matcher.data.fcManager.rateLimitManager
		rate.SetEffectiveRPSAndSourceForTesting(1, enumspb.RATE_LIMIT_SOURCE_API)
		rate.UpdateSimpleRateLimitWithBurstForTesting(0)

		gomock.InOrder(
			client.EXPECT().AddWorkflowTask(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errRemoteSyncMatchFailed),
			client.EXPECT().AddWorkflowTask(gomock.Any(), gomock.Any(), gomock.Any()).Return(&matchingservice.AddWorkflowTaskResponse{}, nil),
		)

		queue := NewMockphysicalTaskQueueManager(controller)
		reader := &priTaskReader{backlogMgr: &priBacklogManagerImpl{pqMgr: queue, metricsHandler: metrics.NoopMetricsHandler}}
		completed := make(chan taskResponse, 1)
		task := newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
			TaskId: 1, Data: &persistencespb.TaskInfo{CreateTime: timestamppb.Now()},
		}, func(task *internalTask, res taskResponse) {
			if res.err() != nil {
				reader.completeTask(task, res)
				return
			}
			completed <- res
		})
		task.resetMatcherState()
		queue.EXPECT().AddSpooledTask(task).DoAndReturn(matcher.AddTask).Times(1)
		require.NoError(t, matcher.AddTask(task))

		first := matcher.data.MatchPollerImmediately(&waitingPoller{taskForwarderType: parentTaskForwarder})
		require.NotNil(t, first)
		_, err := matcher.forwardTask(first.task)
		require.ErrorIs(t, err, errRemoteSyncMatchFailed)
		require.Empty(t, completed)

		// The retry can take the returned child token without advancing the child's clock.
		retry := matcher.data.MatchPollerImmediately(&waitingPoller{taskForwarderType: parentTaskForwarder})
		require.NotNil(t, retry)
		require.Same(t, task, retry.task)
		_, err = matcher.forwardTask(retry.task)
		require.NoError(t, err)
		require.Equal(t, taskResponse{forwarded: true}, await.Rcv(t, completed))
		require.Zero(t, matcher.data.fcManager.grantEagerTokens(nil, 1))
	})
}

// TestChildOfferQueryForwardsToParent checks that a query offered on a child partition with no
// local pollers is forwarded to the parent, and the parent's result is returned.
func (s *PriMatcherSuite) TestChildOfferQueryForwardsToParent() {
	someErr := serviceerror.NewInternal("query failed")
	cases := []struct {
		name       string
		forwardErr error
	}{
		{"Success", nil},
		{"Failure", someErr},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				child := testMatcherTaskQueue.NormalPartition(1)
				client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
				var resp *matchingservice.QueryWorkflowResponse
				if tc.forwardErr == nil {
					resp = &matchingservice.QueryWorkflowResponse{QueryResult: payloads.EncodeString("answer")}
				}
				var req *matchingservice.QueryWorkflowRequest
				client.EXPECT().QueryWorkflow(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, r *matchingservice.QueryWorkflowRequest, _ ...any) (*matchingservice.QueryWorkflowResponse, error) {
						req = r
						return resp, tc.forwardErr
					})

				tm := s.newTestMatcher(ctx, testMatcherOpts{partition: child, client: client})
				tm.Start()
				defer tm.Stop()
				synctest.Wait()

				queryCtx, queryCancel := context.WithTimeout(ctx, 10*time.Second)
				defer queryCancel()
				task := newInternalQueryTask("query-id", &matchingservice.QueryWorkflowRequest{})
				result, err := tm.OfferQuery(queryCtx, task)
				require.NotNil(t, req)
				require.Equal(t, testMatcherTaskQueue.RootPartition().RpcName(), req.GetTaskQueue().GetName())
				require.Equal(t, child.RpcName(), req.GetForwardInfo().GetSourcePartition())
				if tc.forwardErr != nil {
					require.ErrorIs(t, err, tc.forwardErr)
					return
				}
				require.NoError(t, err)
				var answer string
				require.NoError(t, payloads.Decode(result.GetQueryResult(), &answer))
				require.Equal(t, "answer", answer)
			})
		})
	}
}

// TestRootOfferBlocksOnlyForForwardedBacklogTasks checks that the root partition only waits for a
// poller when offered a task that was forwarded from a child's backlog (the child is waiting on
// the result); other sync match offers return immediately so the caller can spool the task. If
// the root has a non-negligible backlog of its own, it doesn't accept the forwarded task at all.
func (s *PriMatcherSuite) TestRootOfferBlocksOnlyForForwardedBacklogTasks() {
	childForwardInfo := func(source enumsspb.TaskSource) *taskqueuespb.TaskForwardInfo {
		return &taskqueuespb.TaskForwardInfo{
			SourcePartition: testMatcherTaskQueue.NormalPartition(1).RpcName(),
			TaskSource:      source,
		}
	}
	newSyncTask := func(fwdInfo *taskqueuespb.TaskForwardInfo) *internalTask {
		return newInternalTaskForSyncMatch(&persistencespb.TaskInfo{CreateTime: timestamppb.Now()}, fwdInfo, 0, nil)
	}

	s.Run("NotForwarded", func() {
		synctest.Test(s.T(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tm := s.newTestMatcher(ctx, testMatcherOpts{})
			tm.Start()
			defer tm.Stop()

			outcome, _, err := tm.Offer(ctx, newSyncTask(nil))
			require.NoError(t, err)
			require.Equal(t, syncMatchNoPoller, outcome)
		})
	})

	s.Run("ForwardedFromHistory", func() {
		synctest.Test(s.T(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tm := s.newTestMatcher(ctx, testMatcherOpts{})
			tm.Start()
			defer tm.Stop()

			outcome, _, err := tm.Offer(ctx, newSyncTask(childForwardInfo(enumsspb.TASK_SOURCE_HISTORY)))
			require.NoError(t, err)
			require.Equal(t, syncMatchNoPoller, outcome)
		})
	})

	s.Run("ForwardedFromBacklog", func() {
		synctest.Test(s.T(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tm := s.newTestMatcher(ctx, testMatcherOpts{})
			tm.Start()
			defer tm.Stop()

			task := newSyncTask(childForwardInfo(enumsspb.TASK_SOURCE_DB_BACKLOG))
			var offerDone atomic.Bool
			var outcome syncMatchOutcome
			var offerErr error
			go func() {
				outcome, _, offerErr = tm.Offer(ctx, task)
				offerDone.Store(true)
			}()
			time.Sleep(time.Minute) //nolint:forbidigo // virtual time
			synctest.Wait()
			require.False(t, offerDone.Load(), "offer of forwarded backlog task should wait for a poller")

			polled, err := tm.Poll(ctx, &pollMetadata{})
			require.NoError(t, err)
			require.Equal(t, task, polled)
			polled.finish(nil)
			synctest.Wait()
			require.True(t, offerDone.Load())
			require.NoError(t, offerErr)
			require.Equal(t, syncMatchSuccess, outcome)
		})
	})

	s.Run("ForwardedFromBacklogWithLocalBacklog", func() {
		synctest.Test(s.T(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tm := s.newTestMatcher(ctx, testMatcherOpts{})
			tm.Start()
			defer tm.Stop()

			// The root validator will periodically take the task and send it back for
			// reprocessing, so put it back when that happens.
			var backlogTask *internalTask
			backlogTask = newTestBacklogTask(time.Hour, func(*internalTask, taskResponse) {
				backlogTask.resetMatcherState()
				_ = tm.AddTask(backlogTask)
			})
			_ = tm.AddTask(backlogTask)
			synctest.Wait()

			outcome, _, err := tm.Offer(ctx, newSyncTask(childForwardInfo(enumsspb.TASK_SOURCE_DB_BACKLOG)))
			require.NoError(t, err)
			require.Equal(t, syncMatchBacklogPresent, outcome)
		})
	})
}

func pollSuccessCounts(c *metricstest.Capture) (pollSuccess, pollSuccessSync int) {
	snap := c.Snapshot()
	return len(snap[metrics.PollSuccessPerTaskQueueCounter.Name()]),
		len(snap[metrics.PollSuccessWithSyncPerTaskQueueCounter.Name()])
}

// TestPollSuccessRecordedOnSuccessfulDispatch checks that poll_success is recorded only when a
// polled backlog task's dispatch succeeds, so a task that is dropped or retried leaves the backlog
// once across poll_success and tasks_dropped.
func (s *PriMatcherSuite) TestPollSuccessRecordedOnSuccessfulDispatch() {
	synctest.Test(s.T(), func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tm := s.newTestMatcher(ctx, testMatcherOpts{})
		tm.Start()
		defer tm.Stop()
		capture := s.metricsHandler.StartCapture()
		defer s.metricsHandler.StopCapture(capture)

		// The root validator may take the task and send it back for reprocessing; put it back so
		// the poll still gets it.
		done := make(chan taskResponse, 1)
		var task *internalTask
		task = newTestBacklogTask(0, func(_ *internalTask, res taskResponse) {
			if errors.Is(res.err(), errReprocessTask) {
				task.resetMatcherState()
				_ = tm.AddTask(task)
				return
			}
			done <- res
		})
		dispatch := func(finishErr error) {
			task.resetMatcherState()
			_ = tm.AddTask(task)
			polled, err := tm.Poll(ctx, &pollMetadata{})
			require.NoError(t, err)
			polled.finish(finishErr)
			<-done
		}

		for _, err := range []error{
			dropReasonNotFound,                   // e.g. RecordTaskStarted: NotFound
			dropReasonExpiredMemory,              // found expired after the poll
			serviceerror.NewUnavailable("retry"), // transient start error
		} {
			dispatch(err)
			n, _ := pollSuccessCounts(capture)
			require.Zero(t, n, "poll_success recorded for unsuccessful dispatch: %v", err)
		}

		dispatch(nil)
		n, nSync := pollSuccessCounts(capture)
		require.Equal(t, 1, n)
		require.Zero(t, nSync)
	})
}

// TestOfferDispatchMetrics checks the metrics recorded for a task offered to a waiting poller:
// poll_success_sync counts only tasks from history (not backlog tasks forwarded to the root), and a
// task dropped at dispatch is recorded in tasks_dropped by Offer, since Offer still reports it as
// matched so that it isn't spooled.
func (s *PriMatcherSuite) TestOfferDispatchMetrics() {
	for _, tc := range []struct {
		name     string
		source   enumsspb.TaskSource
		drop     dropReason
		wantSync int
	}{
		{"HistoryTask", enumsspb.TASK_SOURCE_HISTORY, dropReasonUnspecified, 1},
		{"ForwardedBacklogTask", enumsspb.TASK_SOURCE_DB_BACKLOG, dropReasonUnspecified, 0},
		{"DroppedHistoryTask", enumsspb.TASK_SOURCE_HISTORY, dropReasonNotFound, 0},
		{"DroppedForwardedBacklogTask", enumsspb.TASK_SOURCE_DB_BACKLOG, dropReasonExpiredMemory, 0},
	} {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				tm := s.newTestMatcher(ctx, testMatcherOpts{})
				tm.Start()
				defer tm.Stop()
				capture := s.metricsHandler.StartCapture()
				defer s.metricsHandler.StopCapture(capture)

				var polled *internalTask
				var pollErr error
				pollDone := make(chan struct{})
				go func() {
					polled, pollErr = tm.Poll(ctx, &pollMetadata{})
					close(pollDone)
				}()
				synctest.Wait() // poller is waiting, so the offer matches immediately

				forwardInfo := &taskqueuespb.TaskForwardInfo{
					SourcePartition: testMatcherTaskQueue.NormalPartition(1).RpcName(),
					TaskSource:      tc.source,
				}
				task := newInternalTaskForSyncMatch(&persistencespb.TaskInfo{CreateTime: timestamppb.Now()}, forwardInfo, 0, nil)
				var outcome syncMatchOutcome
				var offerErr error
				offerDone := make(chan struct{})
				go func() {
					outcome, _, offerErr = tm.Offer(ctx, task)
					close(offerDone)
				}()
				<-pollDone
				require.NoError(t, pollErr)
				n, _ := pollSuccessCounts(capture)
				require.Zero(t, n, "poll_success recorded before the dispatch finished")

				if tc.drop == dropReasonUnspecified {
					polled.finish(nil)
				} else {
					polled.finish(tc.drop)
				}
				<-offerDone
				require.NoError(t, offerErr)
				require.Equal(t, syncMatchSuccess, outcome)
				n, nSync := pollSuccessCounts(capture)
				dropped := capture.Snapshot()[metrics.DroppedTasksCounter.Name()]
				if tc.drop == dropReasonUnspecified {
					require.Equal(t, 1, n)
					require.Empty(t, dropped)
				} else {
					require.Zero(t, n)
					require.Len(t, dropped, 1)
					require.Equal(t, tc.drop.tag().Value, dropped[0].Tags["reason"])
				}
				require.Equal(t, tc.wantSync, nSync)
			})
		})
	}
}

// TestRootOfferQueryNoRecentPoller checks that a query on the root partition fails fast with
// errNoRecentPoller when no poller has been seen within QueryPollerUnavailableWindow, and
// otherwise waits for the full deadline.
func (s *PriMatcherSuite) TestRootOfferQueryNoRecentPoller() {
	const queryTimeout = 10 * time.Second
	cases := []struct {
		name          string
		pollerAge     time.Duration // 0 means no poller at all
		wantErr       error
		wantQueryTime time.Duration
	}{
		{"NoPollerAtAll", 0, errNoRecentPoller, queryTimeout - returnEmptyTaskTimeBudget},
		{"RecentPoller", time.Second, context.DeadlineExceeded, queryTimeout},
		{"OldPoller", time.Minute, errNoRecentPoller, queryTimeout - returnEmptyTaskTimeBudget},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				tm := s.newTestMatcher(ctx, testMatcherOpts{})
				tm.Start()
				defer tm.Stop()

				if tc.pollerAge > 0 {
					pollCtx, pollCancel := context.WithTimeout(ctx, time.Millisecond)
					_, err := tm.PollForQuery(pollCtx, &pollMetadata{})
					pollCancel()
					require.ErrorIs(t, err, errNoTasks)
					time.Sleep(tc.pollerAge) //nolint:forbidigo // virtual time
				}

				queryCtx, queryCancel := context.WithTimeout(ctx, queryTimeout)
				defer queryCancel()
				start := time.Now()
				_, err := tm.OfferQuery(queryCtx, newInternalQueryTask("query-id", &matchingservice.QueryWorkflowRequest{}))
				require.ErrorIs(t, err, tc.wantErr)
				require.Equal(t, tc.wantQueryTime, time.Since(start))
			})
		})
	}
}

// TestChildBacklogForwarding checks when a child partition forwards backlog tasks to the parent.
// It holds back an old (non-negligible) backlog while it has recent pollers of its own, so that
// all partitions work through their backlogs at a similar rate, but forwards once there haven't
// been pollers for MaxWaitForPollerBeforeFwd.
func (s *PriMatcherSuite) TestChildBacklogForwarding() {
	cases := []struct {
		name         string
		taskAge      time.Duration
		recentPoller bool
		wantDelay    bool // true means delay by MaxWaitForPollerBeforeFwd
	}{
		{"YoungBacklogRecentPoller", time.Second, true, false},
		{"OldBacklogNoPoller", time.Hour, false, false},
		{"OldBacklogRecentPoller", time.Hour, true, true},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				child := testMatcherTaskQueue.NormalPartition(1)
				client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
				forwardedAt := make(chan time.Time, 1)
				client.EXPECT().AddWorkflowTask(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, r *matchingservice.AddWorkflowTaskRequest, _ ...any) (*matchingservice.AddWorkflowTaskResponse, error) {
						require.Equal(t, enumsspb.TASK_SOURCE_DB_BACKLOG, r.GetForwardInfo().GetTaskSource())
						forwardedAt <- time.Now()
						return &matchingservice.AddWorkflowTaskResponse{}, nil
					})
				validator := NewMocktaskValidator(s.controller)
				validator.EXPECT().maybeValidate(gomock.Any(), gomock.Any()).Return(true).AnyTimes()

				tm := s.newTestMatcher(ctx, testMatcherOpts{partition: child, client: client, validator: validator})
				tm.Start()
				defer tm.Stop()
				synctest.Wait()

				if tc.recentPoller {
					tm.data.lock.Lock()
					tm.data.lastPoller = time.Now()
					tm.data.lock.Unlock()
				}

				start := time.Now()
				completed := make(chan taskResponse, 1)
				require.NoError(t, tm.AddTask(newTestBacklogTask(tc.taskAge, func(task *internalTask, res taskResponse) {
					if res.err() == errReprocessTask {
						task.resetMatcherState()
						if err := tm.AddTask(task); err != nil {
							completed <- taskResponse{startErr: err}
						}
						return
					}
					completed <- res
				})))

				var wantDelay time.Duration
				if tc.wantDelay {
					wantDelay = tm.config.MaxWaitForPollerBeforeFwd()
				}
				res := await.Rcv(t, completed)
				require.NoError(t, res.err())
				require.True(t, res.forwarded)
				require.Equal(t, wantDelay, await.Rcv(t, forwardedAt).Sub(start))
			})
		})
	}
}

func (s *PriMatcherSuite) TestValidatorBatch_AllInvalidDropsAll() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockValidator := NewMocktaskValidator(s.controller)
	mockValidator.EXPECT().maybeValidate(gomock.Any(), gomock.Any()).Return(false).Times(3)

	tm := s.newTestMatcher(ctx, testMatcherOpts{
		validator: mockValidator,
		config: func(cfg *taskQueueConfig) {
			cfg.ValidatorBatchSize = func() int { return 3 }
		},
	})
	defer tm.Stop()

	done := make(chan taskResponse, 3)
	for id := int64(1); id <= 3; id++ {
		s.Require().NoError(tm.AddTask(s.newBacklogTask(id, done)))
	}
	tm.Start()

	for range 3 {
		res := await.Rcv(s.T(), done)
		s.Require().NoError(res.err())
		s.Equal(dropReasonInvalid, res.dropReason)
	}
}

func (s *PriMatcherSuite) TestValidatorBatch_AllValidReprocessesAll() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockValidator := NewMocktaskValidator(s.controller)
	mockValidator.EXPECT().maybeValidate(gomock.Any(), gomock.Any()).Return(true).Times(3)

	tm := s.newTestMatcher(ctx, testMatcherOpts{
		validator: mockValidator,
		config: func(cfg *taskQueueConfig) {
			cfg.ValidatorBatchSize = func() int { return 3 }
		},
	})
	defer tm.Stop()

	done := make(chan taskResponse, 3)
	for id := int64(1); id <= 3; id++ {
		s.Require().NoError(tm.AddTask(s.newBacklogTask(id, done)))
	}
	tm.Start()

	for range 3 {
		s.Require().ErrorIs(await.Rcv(s.T(), done).err(), errReprocessTask)
	}
}

// TODO: Add tests for verifying the validator doesn't consume rate limit tokens.

func (s *PriMatcherSuite) TestValidatorBatch_MixedInvalidContinuesImmediately() {
	// synctest: after a mixed batch the validator must not sleep before the next match.
	synctest.Test(s.T(), func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		mockValidator := NewMocktaskValidator(s.controller)
		mockValidator.EXPECT().maybeValidate(gomock.Any(), gomock.Any()).DoAndReturn(
			func(task *persistencespb.AllocatedTaskInfo, _ enumspb.TaskQueueType) bool {
				return task.TaskId != 1 // task 1 invalid; others valid
			},
		).AnyTimes()

		tm := s.newTestMatcher(ctx, testMatcherOpts{
			validator: mockValidator,
			config: func(cfg *taskQueueConfig) {
				cfg.ValidatorBatchSize = func() int { return 2 }
			},
		})
		defer tm.Stop()

		done := make(chan taskResponse, 4)
		for id := int64(1); id <= 2; id++ {
			require.NoError(t, tm.AddTask(s.newBacklogTask(id, done)))
		}
		tm.Start()
		// Drain first batch.
		for range 2 {
			await.Rcv(t, done)
		}

		require.NoError(t, tm.AddTask(s.newBacklogTask(3, done)))
		select {
		case <-done:
		case <-time.After(100 * time.Millisecond):
			t.Fatal("validator did not continue immediately after mixed batch")
		}
	})
}

func (s *PriMatcherSuite) TestValidatorBatch_ValidatesConcurrently() {
	for _, tc := range []struct {
		name      string
		batchSize int
		taskCount int
		wantBatch int
	}{
		{name: "within cache capacity", batchSize: 2, taskCount: 2, wantBatch: 2},
		{name: "above cache capacity", batchSize: taskValidatorCacheMaxSize + 1, taskCount: taskValidatorCacheMaxSize + 1, wantBatch: taskValidatorCacheMaxSize},
	} {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				started := make(chan int64, tc.taskCount)
				release := make(chan struct{})
				mockValidator := NewMocktaskValidator(gomock.NewController(t))
				mockValidator.EXPECT().maybeValidate(gomock.Any(), gomock.Any()).DoAndReturn(
					func(task *persistencespb.AllocatedTaskInfo, _ enumspb.TaskQueueType) bool {
						started <- task.TaskId
						select {
						case <-release:
						case <-ctx.Done():
						}
						return true
					},
				).AnyTimes()

				tm := s.newTestMatcher(ctx, testMatcherOpts{
					validator: mockValidator,
					config: func(cfg *taskQueueConfig) {
						cfg.ValidatorBatchSize = func() int { return tc.batchSize }
					},
				})
				defer tm.Stop()
				done := make(chan taskResponse, tc.taskCount)
				for id := int64(1); id <= int64(tc.taskCount); id++ {
					require.NoError(t, tm.AddTask(s.newBacklogTask(id, done)))
				}
				tm.Start()

				synctest.Wait()
				require.Len(t, started, tc.wantBatch)
				var wantIDs, startedIDs []int64
				for id := int64(1); id <= int64(tc.wantBatch); id++ {
					wantIDs = append(wantIDs, id)
					startedIDs = append(startedIDs, await.Rcv(t, started))
				}
				require.ElementsMatch(t, wantIDs, startedIDs)
				close(release)
				for range tc.wantBatch {
					require.ErrorIs(t, await.Rcv(t, done).err(), errReprocessTask)
				}
			})
		})
	}
}

func (s *PriMatcherSuite) TestValidatorRunsOnChildBehindForwardedHead() {
	synctest.Test(s.T(), func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		tq := tqid.UnsafeTaskQueueFamily("nsid", "tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		childPartition := tq.NormalPartition(1)
		cfg := newTaskQueueConfig(tq, NewConfig(dynamicconfig.NewNoopCollection()), "nsname")
		cfg.ValidatorBatchSize = func() int { return 2 }
		cfg.ForwarderMaxOutstandingTasks = func() int { return 1 }
		cfg.ForwarderMaxRatePerSecond = func() float64 { return 1000 }

		mockClient := matchingservicemock.NewMockMatchingServiceClient(s.controller)
		forwardStarted := make(chan struct{})
		forwardRelease := make(chan struct{})
		mockClient.EXPECT().
			AddWorkflowTask(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(context.Context, *matchingservice.AddWorkflowTaskRequest, ...any) (*matchingservice.AddWorkflowTaskResponse, error) {
				close(forwardStarted)
				<-forwardRelease
				return &matchingservice.AddWorkflowTaskResponse{}, nil
			}).AnyTimes()

		// Return true so the forwarder actually forwards the head (false would
		// drop it in forwardTask and never call AddWorkflowTask). The batch
		// validator then reprocesses the tasks behind the head.
		mockValidator := NewMocktaskValidator(s.controller)
		mockValidator.EXPECT().maybeValidate(gomock.Any(), gomock.Any()).Return(true).AnyTimes()

		queue := UnversionedQueueKey(childPartition)
		fwdr, err := newPriForwarder(&cfg.forwarderConfig, queue, mockClient, testhooks.TestHooks{})
		require.NoError(t, err)

		userDataManager := &mockUserDataManager{}
		ts := clock.NewRealTimeSource()
		rateLimitManager := newRateLimitManager(userDataManager, cfg, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		rateLimitManager.Start()
		tm := newPriTaskMatcher(
			ctx, cfg, childPartition, fwdr, mockClient, mockValidator,
			s.logger, metrics.NoopMetricsHandler,
			newFCManager(childPartition, userDataManager, rateLimitManager, fc.NewReadiness(ts, nil, fc.NewReadinessConfig(dynamicconfig.NewNoopCollection())), dynamicconfig.GetBoolPropertyFn(false)), func(syncMatchOutcome) {}, func() {},
			func() string { return "workflow" }, func(string) error { return nil },
		)
		tm.Start()
		defer tm.Stop()

		// Wait until both the parentTaskForwarder and validator pollers are queued
		// so poller-list order applies when the tasks are added.
		await.RequireTrue(t, func() bool {
			tm.data.lock.Lock()
			defer tm.data.lock.Unlock()
			return tm.data.pollers.Len() >= 2
		}, await.Timeout(time.Second), await.PollFixed(time.Millisecond))

		done := make(chan taskResponse, 3)
		for id := int64(1); id <= 3; id++ {
			require.NoError(t, tm.AddTask(s.newBacklogTask(id, done)))
		}

		await.Rcv(t, forwardStarted)

		for range 2 {
			require.ErrorIs(t, await.Rcv(t, done).err(), errReprocessTask)
		}

		close(forwardRelease)
	})
}

func (s *PriMatcherSuite) TestForwardTasksIndependentBackoff() {
	synctest.Test(s.T(), func(t *testing.T) {
		const workers = 16
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tq := tqid.UnsafeTaskQueueFamily("nsid", "tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		child := tq.NormalPartition(1)
		cfg := newTaskQueueConfig(tq, NewConfig(dynamicconfig.NewNoopCollection()), "nsname")
		cfg.ForwarderMaxOutstandingTasks = func() int { return workers }
		cfg.ForwarderMaxOutstandingPolls = func() int { return 0 }
		cfg.ForwarderMaxRatePerSecond = func() float64 { return 1000 }

		started := make(chan struct{}, workers)
		releaseErrors := make(chan struct{})
		releaseSuccesses := make(chan struct{})
		var calls atomic.Int32
		rateLimitErr := serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "rate limit exceeded")
		client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
		client.EXPECT().AddWorkflowTask(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(rpcCtx context.Context, _ *matchingservice.AddWorkflowTaskRequest, _ ...any) (*matchingservice.AddWorkflowTaskResponse, error) {
				call := calls.Add(1)
				started <- struct{}{}
				release := releaseSuccesses
				var forwardErr error
				if call <= workers {
					release = releaseErrors
					forwardErr = rateLimitErr
				}
				select {
				case <-release:
					return &matchingservice.AddWorkflowTaskResponse{}, forwardErr
				case <-rpcCtx.Done():
					return nil, rpcCtx.Err()
				}
			},
		).Times(workers * 2)
		fwdr, err := newPriForwarder(&cfg.forwarderConfig, UnversionedQueueKey(child), client, testhooks.TestHooks{})
		require.NoError(t, err)
		userDataManager := &mockUserDataManager{}
		ts := clock.NewRealTimeSource()
		manager := newRateLimitManager(userDataManager, cfg, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		manager.Start()
		tm := newPriTaskMatcher(ctx, cfg, child, fwdr, client, nil,
			s.logger, metrics.NoopMetricsHandler,
			newFCManager(child, userDataManager, manager, fc.NewReadiness(ts, nil, fc.NewReadinessConfig(dynamicconfig.NewNoopCollection())), dynamicconfig.GetBoolPropertyFn(false)), func(syncMatchOutcome) {}, func() {},
			func() string { return "workflow" }, func(string) error { return nil })
		defer tm.Stop()
		done := make(chan taskResponse, workers)
		addTasks := func(firstID int64) {
			for id := firstID; id < firstID+workers; id++ {
				task := s.newBacklogTask(id, done)
				task.forwardCtx = ctx
				require.NoError(t, tm.AddTask(task))
			}
		}
		addTasks(1)
		tm.Start()
		for range workers {
			await.Rcv(t, started)
		}
		close(releaseErrors)
		for range workers {
			require.ErrorIs(t, await.Rcv(t, done).forwardErr, rateLimitErr)
		}
		synctest.Wait()

		// Each worker's first retry is at most one second, including jitter.
		<-time.After(time.Second)
		synctest.Wait()
		tm.data.lock.Lock()
		waitingPollers := tm.data.pollers.Len()
		tm.data.lock.Unlock()
		require.Equal(t, workers+1, waitingPollers, "all forwarding workers and the validator should be waiting")

		addTasks(workers + 1)
		for range workers {
			await.Rcv(t, started)
		}
		close(releaseSuccesses)
		for range workers {
			require.NoError(t, await.Rcv(t, done).forwardErr)
		}
		synctest.Wait()
	})
}

/*
TestSingleSessionStickyPollSkipsPriorityForwarder checks an already-assigned sticky queue:
1. Advertise backlog on a normal partition so a priority forwarder is waiting.
2. Start a regular session poll and verify it waits locally without forwarding.
3. Add a local sticky task and verify that poll receives it without a normal-queue RPC.
*/
func (s *PriMatcherSuite) TestSingleSessionStickyPollSkipsPriorityForwarder() {
	synctest.Test(s.T(), func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
		var forwardCalls atomic.Int32
		client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, *matchingservice.PollWorkflowTaskQueueRequest, ...grpc.CallOption) (*matchingservice.PollWorkflowTaskQueueResponse, error) {
				forwardCalls.Add(1)
				return &matchingservice.PollWorkflowTaskQueueResponse{TaskToken: []byte("unexpected-forwarded-task")}, nil
			}).AnyTimes()
		tm := s.newTestMatcher(ctx, testMatcherOpts{client: client})
		tm.partition = testMatcherTaskQueue.StickyPartition("session")
		tm.exclusiveWorkerWorkflowID = func() string { return "workflow" }
		defer tm.Stop()
		tm.UpdateRemotePriorityBacklogs(remotePriorityBacklogSet{
			{partition: 2, priority: tm.config.DefaultPriorityKey}: {},
		})
		synctest.Wait()
		tm.data.lock.Lock()
		forwarders := tm.data.tasks.Len()
		tm.data.lock.Unlock()
		require.Equal(t, 1, forwarders, "the backlog advertisement must create a waiting forwarder")

		metadata := &pollMetadata{sessionOptions: &sessionpb.WorkerSessionOptions{
			Admission: &sessionpb.WorkerSessionOptions_SingleSession{SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "session"}},
		}}
		type result struct {
			task *internalTask
			err  error
		}
		completed := make(chan result, 1)
		go func() {
			task, err := tm.Poll(ctx, metadata)
			completed <- result{task: task, err: err}
		}()
		synctest.Wait()
		require.Zero(t, forwardCalls.Load(), "an assigned session must not poll the normal queue")
		select {
		case <-completed:
			t.Fatal("the assigned poll must wait for a local task")
		default:
		}
		tm.data.lock.Lock()
		waiting := tm.data.pollers.Len()
		tm.data.lock.Unlock()
		require.Equal(t, 1, waiting)

		local := s.newBacklogTask(1, make(chan taskResponse, 1))
		require.NoError(t, tm.AddTask(local))
		got := await.Rcv(t, completed)
		require.NoError(t, got.err)
		require.Same(t, local, got.task)
		require.Zero(t, forwardCalls.Load())
	})
}

/*
TestSingleSessionNoWaitSkipsForwarder checks polls that must return immediately:
1. Put a parent or sticky-backlog forwarder in the matcher.
2. Issue a session poll with NoWait set.
3. Verify it returns empty instead of starting asynchronous forwarding.
*/
func (s *PriMatcherSuite) TestSingleSessionNoWaitSkipsForwarder() {
	for _, sticky := range []bool{false, true} {
		name := "normal parent forwarding"
		if sticky {
			name = "sticky backlog forwarding"
		}
		s.Run(name, func() {
			ctx := s.T().Context()
			opts := testMatcherOpts{}
			if !sticky {
				opts.partition = testMatcherTaskQueue.NormalPartition(1)
			}
			tm := s.newTestMatcher(ctx, opts)
			defer tm.Stop()
			forwarder := parentPollForwarder
			if sticky {
				tm.partition = testMatcherTaskQueue.StickyPartition("session")
				forwarder = priorityBacklogPollForwarder
			}
			tm.data.tasks.Add(newPollForwarderTask(1, forwarder))
			task, err := tm.Poll(ctx, &pollMetadata{
				sessionOptions: &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
					SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "session"},
				}},
				singleSessionAcquisitionInProgress: true,
				conditions:                         &matchingservice.PollConditions{NoWait: true},
			})
			s.Require().ErrorIs(err, errNoTasks)
			s.Require().Nil(task)
		})
	}
}

/*
TestSingleSessionAcquisitionPoll checks the initial acquisition request:
 1. Forward an unassigned session's poll to the normal queue with its original metadata and deadline.
 2. Persist assignment only when the forwarded poll returns a workflow task.
 3. Verify success, empty response, NoWait, RPC failure, and assignment failure without mutating caller metadata. A failed
    assignment write drops the acquired task: the worker is only handed a persisted assignment.
*/
func (s *PriMatcherSuite) TestSingleSessionAcquisitionPoll() {
	for _, tc := range []struct {
		name          string
		empty         bool
		noWait        bool
		forwardErr    error
		assignmentErr error
	}{
		{name: "workflow task"},
		{name: "empty poll", empty: true},
		{name: "no wait", noWait: true},
		{name: "rpc failure", forwardErr: serviceerror.NewUnavailable("matching unavailable")},
		{name: "assignment failed", assignmentErr: serviceerror.NewUnavailable("assignment failed")},
	} {
		s.Run(tc.name, func() {
			t := s.T()
			tv := testvars.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			ctx = context.WithValue(ctx, identityKey, tv.WorkerIdentity())
			ctx = context.WithValue(ctx, pollerIDKey, tv.Any().String())
			client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
			tm := s.newTestMatcher(ctx, testMatcherOpts{client: client})
			tm.partition = testMatcherTaskQueue.StickyPartition("session")
			defer tm.Stop()
			var assigned atomic.Bool
			tm.exclusiveWorkerWorkflowID = assignedWorkflowID(&assigned)
			assignmentCalls := 0
			var assignedID string
			tm.assignExclusiveWorker = func(workflowID string) error {
				assignmentCalls++
				assignedID = workflowID
				if tc.assignmentErr != nil {
					return tc.assignmentErr
				}
				assigned.Store(true)
				return nil
			}
			metadata := &pollMetadata{
				sessionOptions: &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
					SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: tm.partition.RpcName()},
				}},
				deploymentOptions:      tv.WorkerDeploymentOptions(true),
				workerInstanceKey:      tv.WorkerInstanceKey(),
				workerControlTaskQueue: tv.Any().String(),
				conditions:             &matchingservice.PollConditions{NoWait: tc.noWait},
			}
			response := &matchingservice.PollWorkflowTaskQueueResponse{
				TaskToken:         []byte("token"),
				WorkflowExecution: tv.WorkflowExecution(),
			}
			if tc.empty {
				response.TaskToken = nil
			}
			client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any()).DoAndReturn(
				func(callCtx context.Context, request *matchingservice.PollWorkflowTaskQueueRequest, _ ...grpc.CallOption) (*matchingservice.PollWorkflowTaskQueueResponse, error) {
					require.Empty(t, request.GetForwardedSource(), "normal read partition selection must remain enabled")
					require.Equal(t, tm.partition.NamespaceId(), request.GetNamespaceId())
					require.Equal(t, tm.partition.TaskQueue().Name(), request.GetPollRequest().GetTaskQueue().GetName())
					require.Equal(t, enumspb.TASK_QUEUE_KIND_NORMAL, request.GetPollRequest().GetTaskQueue().GetKind())
					require.Equal(t, tv.WorkerIdentity(), request.GetPollRequest().GetIdentity())
					require.Equal(t, ctx.Value(pollerIDKey), request.GetPollerId())
					protorequire.ProtoEqual(t, metadata.sessionOptions, request.GetPollRequest().GetSessionOptions())
					protorequire.ProtoEqual(t, metadata.deploymentOptions, request.GetPollRequest().GetDeploymentOptions())
					require.Equal(t, metadata.workerInstanceKey, request.GetPollRequest().GetWorkerInstanceKey())
					require.Equal(t, metadata.workerControlTaskQueue, request.GetPollRequest().GetWorkerControlTaskQueue())
					protorequire.ProtoEqual(t, metadata.conditions, request.GetConditions())
					deadline, ok := callCtx.Deadline()
					require.True(t, ok)
					originalDeadline, _ := ctx.Deadline()
					require.Equal(t, originalDeadline, deadline)
					return response, tc.forwardErr
				})
			task, err := tm.Poll(ctx, metadata)
			switch {
			case tc.forwardErr != nil:
				require.ErrorIs(t, err, tc.forwardErr)
			case tc.empty:
				require.ErrorIs(t, err, errNoTasks)
			case tc.assignmentErr != nil:
				require.ErrorIs(t, err, tc.assignmentErr)
				require.Nil(t, task)
			default:
				require.NoError(t, err)
				require.Same(t, response, task.pollWorkflowTaskQueueResponse())
			}
			if tc.empty || tc.forwardErr != nil {
				require.Zero(t, assignmentCalls)
			} else {
				require.Equal(t, 1, assignmentCalls)
				require.Equal(t, tv.WorkflowID(), assignedID)
			}
			require.Equal(t, !tc.empty && tc.forwardErr == nil && tc.assignmentErr == nil, assigned.Load())
			require.False(t, metadata.isSingleSessionAcquisitionInProgress(), "acquisition must not mutate caller metadata")
			require.False(t, tm.singleSessionAcquisitionInProgress)
		})
	}
}

/*
TestSingleSessionConcurrentAcquisition tests the special poll forwarding mechanism for exclusive workers:
1. P1 forwards to the normal queue.
2. P2 and P3 arrive and must wait.
3. P1 receives a task and assignment succeeds.
4. P2 and P3 become local sticky-queue pollers.
5. The test adds two tasks locally and verifies those pollers receive them.

The empty and timeout cases also check acquisition handoff:
1. P1 ends without acquiring a workflow while P2 and P3 are waiting.
2. Either P2 or P3 forwards next; the other continues waiting.
3. The new acquisition succeeds and assigns the session.
4. The remaining poller receives a task only from the local sticky queue.
*/
func (s *PriMatcherSuite) TestSingleSessionConcurrentAcquisition() {
	for _, tc := range []struct {
		name           string
		persistBlocked bool
		empty          bool
		timeout        bool
	}{
		{name: "forwarding"},
		{name: "persisting assignment", persistBlocked: true},
		{name: "empty acquisition hands off", empty: true},
		{name: "timed out acquisition hands off", timeout: true},
	} {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				firstCtx := ctx
				if tc.timeout {
					var cancelFirst context.CancelFunc
					firstCtx, cancelFirst = context.WithTimeout(ctx, 10*time.Second)
					defer cancelFirst()
				}
				client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
				tm := s.newTestMatcher(ctx, testMatcherOpts{client: client})
				tm.partition = testMatcherTaskQueue.StickyPartition("session")
				defer tm.Stop()
				var assigned atomic.Bool
				tm.exclusiveWorkerWorkflowID = assignedWorkflowID(&assigned)
				metadata := &pollMetadata{sessionOptions: &sessionpb.WorkerSessionOptions{
					Admission: &sessionpb.WorkerSessionOptions_SingleSession{
						SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: tm.partition.RpcName()},
					},
				}}
				entered := make(chan struct{}, 1)
				release := make(chan struct{})
				block := func(callCtx context.Context) error {
					entered <- struct{}{}
					select {
					case <-release:
						return nil
					case <-callCtx.Done():
						return callCtx.Err()
					}
				}
				response := &matchingservice.PollWorkflowTaskQueueResponse{TaskToken: []byte("token")}
				sessionPoll := gomock.Cond(func(request *matchingservice.PollWorkflowTaskQueueRequest) bool {
					return request.GetPollRequest().GetSessionOptions().GetSingleSession().GetStableIdentity() == tm.partition.RpcName()
				})
				firstForward := client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), sessionPoll).DoAndReturn(
					func(callCtx context.Context, _ *matchingservice.PollWorkflowTaskQueueRequest, _ ...grpc.CallOption) (*matchingservice.PollWorkflowTaskQueueResponse, error) {
						if !tc.persistBlocked {
							if err := block(callCtx); err != nil {
								return nil, err
							}
						}
						if tc.empty {
							return &matchingservice.PollWorkflowTaskQueueResponse{}, nil
						}
						return response, nil
					})
				retryEntered := make(chan struct{})
				releaseRetry := make(chan struct{})
				if tc.empty || tc.timeout {
					client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), sessionPoll).After(firstForward).DoAndReturn(
						func(callCtx context.Context, _ *matchingservice.PollWorkflowTaskQueueRequest, _ ...grpc.CallOption) (*matchingservice.PollWorkflowTaskQueueResponse, error) {
							close(retryEntered)
							select {
							case <-releaseRetry:
								return response, nil
							case <-callCtx.Done():
								return nil, callCtx.Err()
							}
						})
				}
				var assignmentCalls atomic.Int32
				tm.assignExclusiveWorker = func(string) error {
					if tc.persistBlocked {
						if err := block(ctx); err != nil {
							return err
						}
					}
					assignmentCalls.Add(1)
					assigned.Store(true)
					return nil
				}
				type result struct {
					task *internalTask
					err  error
				}
				completed := make(chan result, 1)
				go func() {
					task, err := tm.Poll(firstCtx, metadata)
					completed <- result{task: task, err: err}
				}()
				await.Rcv(t, entered)
				competing := make(chan result, 2)
				for range 2 {
					go func() {
						task, err := tm.Poll(ctx, metadata)
						competing <- result{task: task, err: err}
					}()
				}
				synctest.Wait()
				select {
				case <-competing:
					t.Fatal("competing polls must wait for acquisition to finish")
				default:
				}
				select {
				case <-retryEntered:
					t.Fatal("a waiting poll must not forward before the first acquisition finishes")
				default:
				}
				task, err := tm.Poll(ctx, &pollMetadata{sessionOptions: metadata.sessionOptions, conditions: &matchingservice.PollConditions{NoWait: true}})
				require.ErrorIs(t, err, errNoTasks)
				require.Nil(t, task)
				_, err = tm.Poll(ctx, &pollMetadata{conditions: &matchingservice.PollConditions{NoWait: true}})
				require.ErrorIs(t, err, errNoTasks, "ordinary polls do not enter the acquisition guard")

				other := s.newTestMatcher(ctx, testMatcherOpts{client: client})
				other.partition = testMatcherTaskQueue.StickyPartition("other-session")
				defer other.Stop()
				other.exclusiveWorkerWorkflowID = func() string { return "" }
				other.assignExclusiveWorker = func(string) error { return nil }
				client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any()).Return(response, nil)
				task, err = other.Poll(ctx, &pollMetadata{sessionOptions: &sessionpb.WorkerSessionOptions{
					Admission: &sessionpb.WorkerSessionOptions_SingleSession{
						SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: other.partition.RpcName()},
					},
				}})
				require.NoError(t, err)
				require.NotNil(t, task, "a different session acquires independently")

				if !tc.timeout {
					close(release)
				}
				first := await.Rcv(t, completed)
				localPollers := 2
				if tc.empty || tc.timeout {
					if tc.timeout {
						require.ErrorIs(t, first.err, context.DeadlineExceeded)
					} else {
						require.ErrorIs(t, first.err, errNoTasks)
					}
					require.Nil(t, first.task)
					await.Rcv(t, retryEntered)
					synctest.Wait()
					require.False(t, assigned.Load())
					require.Zero(t, assignmentCalls.Load(), "an unsuccessful acquisition must not assign the session")
					require.NoError(t, ctx.Err(), "the first poll's deadline must not cancel waiting polls")
					select {
					case <-competing:
						t.Fatal("waiting polls must not finish before the replacement acquisition succeeds")
					default:
					}
					close(releaseRetry)
					next := await.Rcv(t, competing)
					require.NoError(t, next.err)
					require.Same(t, response, next.task.pollWorkflowTaskQueueResponse())
					localPollers = 1
				} else {
					require.NoError(t, first.err)
					require.Same(t, response, first.task.pollWorkflowTaskQueueResponse())
				}
				require.True(t, assigned.Load())
				require.Equal(t, int32(1), assignmentCalls.Load())
				synctest.Wait()
				tm.data.lock.Lock()
				waiting := tm.data.pollers.Len()
				tm.data.lock.Unlock()
				require.Equal(t, localPollers, waiting, "assigned pollers wait on the local matcher")
				for id := int64(1); id <= int64(localPollers); id++ {
					local := s.newBacklogTask(id, make(chan taskResponse, 1))
					require.NoError(t, tm.AddTask(local))
					got := await.Rcv(t, competing)
					require.NoError(t, got.err)
					require.Same(t, local, got.task)
				}
			})
		})
	}
}

/*
TestSingleSessionEmptyAcquisitionCanRetry checks sequential acquisition attempts:
1. Return an empty response to the first forwarded poll and leave the session unassigned.
2. Issue another poll and return a workflow task.
3. Verify the second poll acquires and assigns the session.
*/
func (s *PriMatcherSuite) TestSingleSessionEmptyAcquisitionCanRetry() {
	t := s.T()
	ctx := t.Context()
	client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
	tm := s.newTestMatcher(ctx, testMatcherOpts{client: client})
	tm.partition = testMatcherTaskQueue.StickyPartition("session")
	defer tm.Stop()
	var assigned atomic.Bool
	tm.exclusiveWorkerWorkflowID = assignedWorkflowID(&assigned)
	tm.assignExclusiveWorker = func(string) error {
		assigned.Store(true)
		return nil
	}
	metadata := &pollMetadata{sessionOptions: &sessionpb.WorkerSessionOptions{
		Admission: &sessionpb.WorkerSessionOptions_SingleSession{SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "session"}},
	}}
	response := &matchingservice.PollWorkflowTaskQueueResponse{TaskToken: []byte("token")}
	gomock.InOrder(
		client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any()).Return(&matchingservice.PollWorkflowTaskQueueResponse{}, nil),
		client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any()).Return(response, nil),
	)
	task, err := tm.Poll(ctx, metadata)
	require.ErrorIs(t, err, errNoTasks)
	require.Nil(t, task)
	require.False(t, assigned.Load())
	task, err = tm.Poll(ctx, metadata)
	require.NoError(t, err)
	require.Same(t, response, task.pollWorkflowTaskQueueResponse())
	require.True(t, assigned.Load())
}

/*
TestSingleSessionWaitingPollContext checks a competing poll's lifetime:
1. Keep the acquisition owner blocked and start a second poll waiting behind it.
2. Cancel or expire the waiting poll and verify the owner is unaffected.
3. Alternatively, complete assignment and verify local polling retains the waiting poll's original deadline.
*/
func (s *PriMatcherSuite) TestSingleSessionWaitingPollContext() {
	for _, tc := range []struct {
		name     string
		cancel   bool
		assigned bool
	}{
		{name: "cancelled while waiting", cancel: true},
		{name: "deadline while waiting"},
		{name: "deadline retained after assignment", assigned: true},
	} {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				client := matchingservicemock.NewMockMatchingServiceClient(s.controller)
				tm := s.newTestMatcher(ctx, testMatcherOpts{client: client})
				tm.partition = testMatcherTaskQueue.StickyPartition("session")
				defer tm.Stop()
				var assigned atomic.Bool
				tm.exclusiveWorkerWorkflowID = assignedWorkflowID(&assigned)
				tm.assignExclusiveWorker = func(string) error {
					assigned.Store(true)
					return nil
				}
				metadata := &pollMetadata{sessionOptions: &sessionpb.WorkerSessionOptions{
					Admission: &sessionpb.WorkerSessionOptions_SingleSession{SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: "session"}},
				}}
				entered := make(chan struct{})
				release := make(chan struct{})
				client.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any()).DoAndReturn(
					func(callCtx context.Context, _ *matchingservice.PollWorkflowTaskQueueRequest, _ ...grpc.CallOption) (*matchingservice.PollWorkflowTaskQueueResponse, error) {
						close(entered)
						select {
						case <-release:
							return &matchingservice.PollWorkflowTaskQueueResponse{TaskToken: []byte("token")}, nil
						case <-callCtx.Done():
							return nil, callCtx.Err()
						}
					})
				owner := make(chan error, 1)
				go func() {
					_, err := tm.Poll(ctx, metadata)
					owner <- err
				}()
				await.Rcv(t, entered)
				deadline := time.Now().Add(10 * time.Second)
				waiterCtx, cancelWaiter := context.WithDeadline(ctx, deadline)
				defer cancelWaiter()
				waiter := make(chan error, 1)
				go func() {
					_, err := tm.Poll(waiterCtx, metadata)
					waiter <- err
				}()
				synctest.Wait()
				select {
				case <-waiter:
					t.Fatal("competing poll must wait for acquisition or its context")
				default:
				}
				if tc.assigned {
					timer := time.NewTimer(3 * time.Second)
					defer timer.Stop()
					await.Rcv(t, timer.C)
					close(release)
					require.NoError(t, await.Rcv(t, owner))
					synctest.Wait()
					tm.data.lock.Lock()
					waiting := tm.data.pollers.Len()
					tm.data.lock.Unlock()
					require.Equal(t, 1, waiting)
					require.ErrorIs(t, await.Rcv(t, waiter), errNoTasks)
					require.Equal(t, deadline, time.Now(), "local polling must retain the original deadline")
					require.ErrorIs(t, waiterCtx.Err(), context.DeadlineExceeded)
					return
				}
				if tc.cancel {
					cancelWaiter()
				}
				require.ErrorIs(t, await.Rcv(t, waiter), errNoTasks)
				require.NoError(t, ctx.Err(), "a waiting poll must not cancel the acquisition owner")
				select {
				case <-owner:
					t.Fatal("acquisition must remain pending when a waiting poll ends")
				default:
				}
				close(release)
				require.NoError(t, await.Rcv(t, owner))
			})
		})
	}
}

func (s *PriMatcherSuite) TestSessionQueueDrainsAtZeroDispatchRate() {
	synctest.Test(s.T(), func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		matcher := s.newTestMatcher(ctx, testMatcherOpts{
			config: func(cfg *taskQueueConfig) {
				cfg.SessionWorkerQueueDrainMaxRatePerSecond = func() float64 { return 1 }
			},
		})
		defer matcher.Stop()
		rate := matcher.data.fcManager.rateLimitManager
		rate.SetEffectiveRPSAndSourceForTesting(0, enumspb.RATE_LIMIT_SOURCE_API)
		rate.UpdateSimpleRateLimitWithBurstForTesting(0)
		completed := make(chan taskResponse, 1)
		task := s.newBacklogTask(1, completed)
		require.NoError(t, matcher.AddTask(task))

		// An ordinary poll is blocked, but the drain can still hand the task to History.
		require.Nil(t, matcher.data.MatchPollerImmediately(&waitingPoller{}))
		var unbound []*persistencespb.AllocatedTaskInfo
		drained := false
		matcher.drainSessionWorkerQueue(
			func(_ context.Context, task *persistencespb.AllocatedTaskInfo) error {
				unbound = append(unbound, task)
				return nil
			},
			func() bool { return len(unbound) > 0 },
			func(done bool) { drained = done },
		)

		require.True(t, drained)
		require.Equal(t, []*persistencespb.AllocatedTaskInfo{task.event.AllocatedTaskInfo}, unbound)
		require.Equal(t, taskResponse{dropReason: dropReasonSessionWorkerQueueDraining}, await.Rcv(t, completed))
	})
}

func (s *PriMatcherSuite) TestValidatorBatchRunsAtZeroRate() {
	s.testValidatorBatchBypassesFlowControl(0, false)
}

func (s *PriMatcherSuite) TestValidatorBatchPreservesRateTokens() {
	s.testValidatorBatchBypassesFlowControl(1, true)
}

func (s *PriMatcherSuite) testValidatorBatchBypassesFlowControl(rate float64, valid bool) {
	s.T().Helper()
	mockValidator := NewMocktaskValidator(gomock.NewController(s.T()))
	mockValidator.EXPECT().maybeValidate(gomock.Any(), gomock.Any()).Return(valid).Times(2)
	tm := s.newTestMatcher(s.T().Context(), testMatcherOpts{
		validator: mockValidator,
		config:    func(cfg *taskQueueConfig) { cfg.ValidatorBatchSize = func() int { return 2 } },
	})
	defer tm.Stop()
	tm.data.fcManager.rateLimitManager.SetEffectiveRPSAndSourceForTesting(rate, enumspb.RATE_LIMIT_SOURCE_API)
	tm.data.fcManager.rateLimitManager.UpdateSimpleRateLimitWithBurstForTesting(0)

	done := make(chan taskResponse, 2)
	for id := int64(1); id <= 2; id++ {
		s.Require().NoError(tm.AddTask(s.newBacklogTask(id, done)))
	}
	tm.Start()

	for range 2 {
		res := await.Rcv(s.T(), done)
		if valid {
			s.Require().ErrorIs(res.err(), errReprocessTask)
		} else {
			s.Equal(dropReasonInvalid, res.dropReason)
		}
	}
	if valid {
		s.Equal(int32(1), tm.data.fcManager.grantEagerTokens(nil, 1))
	}
}

// assignedWorkflowID reports a test workflow as the acquired workflow once assigned is set.
func assignedWorkflowID(assigned *atomic.Bool) func() string {
	return func() string {
		if assigned.Load() {
			return "workflow"
		}
		return ""
	}
}

// A rejected add must not remain registered with the stopped matcher. The
// retry path of either reader reuses the task rather than constructing a new one.
func (s *PriMatcherSuite) TestBacklogReaderRetriesStoppedMatcher() {
	for _, tc := range []struct {
		name   string
		fair   bool
		cancel bool
	}{
		{name: "priority"},
		{name: "fair", fair: true},
		{name: "priority canceled", cancel: true},
		{name: "fair canceled", fair: true, cancel: true},
	} {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				stopped := s.newTestMatcher(ctx, testMatcherOpts{})
				replacement := s.newTestMatcher(ctx, testMatcherOpts{
					config: func(cfg *taskQueueConfig) {
						cfg.MaxTaskDeleteBatchSize = func() int { return 1000 }
						cfg.TaskDeleteInterval = func() time.Duration { return time.Hour }
					},
				})
				stopped.Stop()
				defer replacement.Stop()
				first, retry := make(chan error, 1), make(chan error, 1)
				pqMgr := NewMockphysicalTaskQueueManager(gomock.NewController(t))
				initial := pqMgr.EXPECT().AddSpooledTask(gomock.Any()).DoAndReturn(func(task *internalTask) error {
					err := stopped.AddTask(task)
					first <- err
					return err
				})
				if !tc.cancel {
					pqMgr.EXPECT().AddSpooledTask(gomock.Any()).After(initial).DoAndReturn(func(task *internalTask) error {
						err := replacement.AddTask(task)
						retry <- err
						return err
					})
				}

				info := &persistencespb.AllocatedTaskInfo{
					TaskId: 42, TaskPass: 1,
					Data: &persistencespb.TaskInfo{CreateTime: timestamppb.Now()},
				}
				db := &taskQueueDB{
					logger: s.logger,
					subqueues: []*dbSubqueue{{
						SubqueueInfo: persistencespb.SubqueueInfo{ApproximateBacklogCount: 1},
						maxReadLevel: info.TaskId,
					}},
				}
				var getLoadedTasks func() int
				var getAckLevel func() int64
				if tc.fair {
					blm := &fairBacklogManagerImpl{
						pqMgr: pqMgr, config: replacement.config, db: db,
						logger: s.logger, throttledLogger: s.logger, metricsHandler: metrics.NoopMetricsHandler,
						tqCtx: ctx,
					}
					reader := newFairTaskReader(blm, subqueueZero, fairLevel{})
					getLoadedTasks = reader.getLoadedTasks
					getAckLevel = func() int64 { _, ack := reader.getLevels(); return ack.id }
					reader.mergeTasks([]*persistencespb.AllocatedTaskInfo{info}, mergeReadToEnd)
				} else {
					blm := &priBacklogManagerImpl{
						pqMgr: pqMgr, config: replacement.config, db: db,
						logger: s.logger, throttledLogger: s.logger, metricsHandler: metrics.NoopMetricsHandler,
						tqCtx: ctx,
					}
					reader := newPriTaskReader(blm, subqueueZero, 0)
					getLoadedTasks = reader.getLoadedTasks
					getAckLevel = func() int64 { _, ack := reader.getLevels(); return ack }
					reader.signalNewTasks(subqueueCreateTasksResponse{
						tasks:             []*persistencespb.AllocatedTaskInfo{info},
						maxReadLevelAfter: info.TaskId,
					})
				}
				require.ErrorIs(t, await.Rcv(t, first), errMatcherStopped)
				require.Equal(t, 1, getLoadedTasks())
				require.Zero(t, getAckLevel())

				poll := func() (*internalTask, error) {
					return replacement.Poll(ctx, &pollMetadata{
						conditions: &matchingservice.PollConditions{NoWait: true},
					})
				}
				if tc.cancel {
					cancel()
					synctest.Wait()
					_, err := poll()
					require.ErrorIs(t, err, errNoTasks)
					require.Equal(t, 1, getLoadedTasks())
					require.Zero(t, getAckLevel())
					return
				}
				select {
				case err := <-retry:
					require.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("reader did not retry on replacement matcher")
				}
				got, err := poll()
				require.NoError(t, err)
				require.Equal(t, info.GetTaskId(), got.event.GetTaskId())
				got.finish(nil)
				require.Zero(t, getLoadedTasks())
				require.Equal(t, info.GetTaskId(), getAckLevel())
				require.Zero(t, db.getTotalApproximateBacklogCount())
				_, err = poll()
				require.ErrorIs(t, err, errNoTasks)
			})
		})
	}
}

func (s *PriMatcherSuite) TestRejectedMatcherAddPreservesConcurrentEviction() {
	t := s.T()
	ctx := t.Context()
	stopped := s.newTestMatcher(ctx, testMatcherOpts{})
	stopped.Stop()
	replacement := s.newTestMatcher(ctx, testMatcherOpts{})
	defer replacement.Stop()

	completed := make(chan taskResponse, 1)
	task := s.newBacklogTask(42, completed)
	// Force the add to install its removal function before discovering
	// that the matcher is stopped. Eviction swaps the sentinel before
	// waiting to remove from that same locked matcher.
	stopped.data.lock.Lock()
	locked := true
	defer func() {
		if locked {
			stopped.data.lock.Unlock()
		}
	}()
	added, evicted := make(chan error, 1), make(chan struct{}, 1)
	go func() { added <- stopped.AddTask(task) }()
	await.RequireTrue(t, func() bool {
		remove := task.removeFromMatcher.Load()
		return remove != &removeFuncNotAddedYet && remove != &removeFuncEvicted
	})
	go func() { task.setEvicted(); evicted <- struct{}{} }()
	await.RequireTrue(t, func() bool {
		return task.removeFromMatcher.Load() == &removeFuncEvicted
	})
	stopped.data.lock.Unlock()
	locked = false
	require.ErrorIs(t, await.Rcv(t, added), errMatcherStopped)
	await.Rcv(t, evicted)
	require.NoError(t, replacement.AddTask(task))
	got, err := replacement.Poll(ctx, &pollMetadata{
		conditions: &matchingservice.PollConditions{NoWait: true},
	})
	require.ErrorIs(t, err, errNoTasks)
	require.Nil(t, got)
	require.Empty(t, completed)
}

func (s *PriMatcherSuite) TestMatcherDuplicateAddPreservesOwner() {
	ctx := s.T().Context()
	first := s.newTestMatcher(ctx, testMatcherOpts{})
	defer first.Stop()
	second := s.newTestMatcher(ctx, testMatcherOpts{})
	defer second.Stop()
	done := make(chan taskResponse, 1)
	task := s.newBacklogTask(42, done)
	s.Require().NoError(first.AddTask(task))
	s.Require().NoError(second.AddTask(task))
	meta := &pollMetadata{conditions: &matchingservice.PollConditions{NoWait: true}}
	got, err := second.Poll(ctx, meta)
	s.Require().ErrorIs(err, errNoTasks)
	s.Require().Nil(got)
	got, err = first.Poll(ctx, meta)
	s.Require().NoError(err)
	s.Require().Same(task, got)
	got.finish(nil)
	s.Require().NoError(await.Rcv(s.T(), done).err())
	got, err = first.Poll(ctx, meta)
	s.Require().ErrorIs(err, errNoTasks)
	s.Require().Nil(got)
	s.Require().Empty(done)
}

func (s *PriMatcherSuite) TestMatcherRepeatedRejectedAdds() {
	ctx := s.T().Context()
	stopped := s.newTestMatcher(ctx, testMatcherOpts{})
	stopped.Stop()
	replacement := s.newTestMatcher(ctx, testMatcherOpts{})
	defer replacement.Stop()

	done := make(chan taskResponse, 1)
	task := s.newBacklogTask(42, done)
	for range 2 {
		s.Require().ErrorIs(stopped.AddTask(task), errMatcherStopped)
	}
	s.Require().NoError(replacement.AddTask(task))
	meta := &pollMetadata{conditions: &matchingservice.PollConditions{NoWait: true}}
	got, err := replacement.Poll(ctx, meta)
	s.Require().NoError(err)
	s.Require().Same(task, got)
	got.finish(nil)
	s.Require().NoError(await.Rcv(s.T(), done).err())
	_, err = replacement.Poll(ctx, meta)
	s.Require().ErrorIs(err, errNoTasks)
	s.Require().Empty(done)
}
