package history

import (
	"context"
	"errors"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	chasmtests "go.temporal.io/server/chasm/lib/tests"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/payload"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

func TestForceRescheduleActivities(t *testing.T) {
	t.Parallel()

	const namespaceID = "test-namespace-id"
	newTask := func(workflowID string, scheduledEventID int64) *tokenspb.Task {
		return &tokenspb.Task{
			NamespaceId:      namespaceID,
			WorkflowId:       workflowID,
			RunId:            "2292b82b-181a-41b8-b77f-257e75cf6077",
			ScheduledEventId: scheduledEventID,
			ActivityId:       "activity",
			Attempt:          1,
		}
	}
	marshal := func(token *tokenspb.Task) []byte {
		data, err := token.Marshal()
		require.NoError(t, err)
		return data
	}
	taskA, taskA2, taskB := newTask("workflow-a", 2), newTask("workflow-a", 4), newTask("workflow-b", 2)
	tokenA, tokenA2, tokenB := marshal(taskA), marshal(taskA2), marshal(taskB)
	standaloneRef, err := (&persistencespb.ChasmComponentRef{
		NamespaceId: namespaceID,
		BusinessId:  "standalone-activity",
		RunId:       "c0f0b2b6-0b5c-4e4a-9a59-2f3f1d6c8f11",
	}).Marshal()
	require.NoError(t, err)
	standaloneToken := marshal(&tokenspb.Task{NamespaceId: namespaceID, Attempt: 1, ComponentRef: standaloneRef})
	badRefToken := marshal(&tokenspb.Task{NamespaceId: namespaceID, Attempt: 1, ComponentRef: []byte{0xff}})
	foreignToken := marshal(&tokenspb.Task{NamespaceId: "other-namespace", WorkflowId: "workflow-a"})

	shardMoved := serviceerrors.NewShardOwnershipLost("owner", "host")
	type workflowCall struct {
		tokens []*tokenspb.Task
		err    error
	}
	for _, tc := range []struct {
		name          string
		tokens        [][]byte
		shardID       int32
		workflowCalls []workflowCall
		// standaloneErrs holds the result of each standalone activity, in request order.
		standaloneErrs []error
		failed         [][]byte
		err            error
	}{
		{
			name:          "valid",
			tokens:        [][]byte{tokenA},
			workflowCalls: []workflowCall{{tokens: []*tokenspb.Task{taskA}}},
		},
		{
			name:   "one update per workflow",
			tokens: [][]byte{tokenA, tokenB, tokenA2},
			workflowCalls: []workflowCall{
				{tokens: []*tokenspb.Task{taskA, taskA2}},
				{tokens: []*tokenspb.Task{taskB}},
			},
		},
		{
			name:   "workflow completed",
			tokens: [][]byte{tokenA, tokenB},
			workflowCalls: []workflowCall{
				{tokens: []*tokenspb.Task{taskA}, err: consts.ErrWorkflowCompleted},
				{tokens: []*tokenspb.Task{taskB}},
			},
		},
		{
			name:          "namespace not found",
			tokens:        [][]byte{tokenA},
			workflowCalls: []workflowCall{{tokens: []*tokenspb.Task{taskA}, err: serviceerror.NewNamespaceNotFound(namespaceID)}},
		},
		{
			name:   "transient error",
			tokens: [][]byte{tokenA, tokenB, tokenA2},
			workflowCalls: []workflowCall{
				{tokens: []*tokenspb.Task{taskA, taskA2}, err: consts.ErrStaleState},
				{tokens: []*tokenspb.Task{taskB}},
			},
			failed: [][]byte{tokenA, tokenA2},
		},
		{
			name:          "shard moved",
			tokens:        [][]byte{tokenA, tokenB},
			workflowCalls: []workflowCall{{tokens: []*tokenspb.Task{taskA}, err: shardMoved}},
			err:           shardMoved,
		},
		{
			name:           "standalone activity",
			tokens:         [][]byte{standaloneToken, tokenA},
			workflowCalls:  []workflowCall{{tokens: []*tokenspb.Task{taskA}}},
			standaloneErrs: []error{nil},
		},
		{
			name:           "standalone activity transient error",
			tokens:         [][]byte{standaloneToken},
			standaloneErrs: []error{serviceerror.NewUnavailable("busy")},
			failed:         [][]byte{standaloneToken},
		},
		{name: "empty"},
		{name: "malformed", tokens: [][]byte{tokenA, {0xff}}, err: serviceerror.NewInvalidArgument("Activity task token at index 1: cannot deserialize")},
		{name: "another namespace", tokens: [][]byte{tokenA, foreignToken}, err: serviceerror.NewInvalidArgument("Activity task token at index 1: does not match the request namespace")},
		{name: "invalid component reference", tokens: [][]byte{badRefToken}, err: serviceerror.NewInvalidArgument("Activity task token at index 0: has an invalid component reference")},
		{name: "another shard", tokens: [][]byte{tokenA}, shardID: 2, err: serviceerror.NewInvalidArgument("Activity task token at index 0 is for shard 1, not request shard 2")},
		{name: "oversized", tokens: make([][]byte, tasktoken.MaxForceRescheduleActivityTokens+1), err: serviceerror.NewInvalidArgumentf("At most %d activity task tokens are allowed", tasktoken.MaxForceRescheduleActivityTokens)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			controller := shard.NewMockController(ctrl)
			h := Handler{
				config:          &configs.Config{NumberOfShards: 1},
				controller:      controller,
				tokenSerializer: tasktoken.NewSerializer(),
				throttledLogger: log.NewNoopLogger(),
			}
			engine := historyi.NewMockEngine(ctrl)
			if len(tc.workflowCalls) > 0 || len(tc.standaloneErrs) > 0 {
				shardContext := historyi.NewMockShardContext(ctrl)
				controller.EXPECT().GetShardByID(int32(1)).Return(shardContext, nil)
				shardContext.EXPECT().GetEngine(gomock.Any()).Return(engine, nil)
			}
			var calls []any
			for _, call := range tc.workflowCalls {
				calls = append(calls, engine.EXPECT().RescheduleActivityTasks(gomock.Any(), namespace.ID(namespaceID), gomock.Any()).DoAndReturn(
					func(_ context.Context, _ namespace.ID, tokens []*tokenspb.Task) error {
						require.Len(t, tokens, len(call.tokens))
						for i := range tokens {
							protorequire.ProtoEqual(t, call.tokens[i], tokens[i])
						}
						return call.err
					}))
			}
			ctx := t.Context()
			if len(tc.standaloneErrs) > 0 {
				chasmEngine := chasm.NewMockEngine(ctrl)
				ctx = chasm.NewEngineContext(ctx, chasmEngine)
				for _, err := range tc.standaloneErrs {
					calls = append(calls, chasmEngine.EXPECT().UpdateComponent(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
						func(_ context.Context, ref chasm.ComponentRef, _ func(chasm.MutableContext, chasm.Component) error, _ ...chasm.TransitionOption) ([]byte, error) {
							require.Equal(t, "standalone-activity", ref.BusinessID)
							return nil, err
						}))
				}
			}
			// Each workflow's attempts are rescheduled first, then each standalone activity's.
			gomock.InOrder(calls...)

			shardID := tc.shardID
			if shardID == 0 {
				shardID = 1
			}
			response, err := h.ForceRescheduleActivities(ctx, &historyservice.ForceRescheduleActivitiesRequest{
				NamespaceId: namespaceID,
				TaskTokens:  tc.tokens,
				ShardId:     shardID,
			})
			if tc.err != nil {
				require.Equal(t, tc.err, err)
				return
			}
			require.NoError(t, err)
			protorequire.ProtoEqual(t, &historyservice.ForceRescheduleActivitiesResponse{FailedTaskTokens: tc.failed}, response)
		})
	}
}

func TestDescribeHistoryHost(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	controller := shard.NewMockController(ctrl)
	namespaceRegistry := namespace.NewMockRegistry(ctrl)
	hostInfoProvider := membership.NewMockHostInfoProvider(ctrl)
	h := Handler{
		config: &configs.Config{
			NumberOfShards: 10,
		},
		metricsHandler:    metrics.NoopMetricsHandler,
		logger:            log.NewNoopLogger(),
		controller:        controller,
		namespaceRegistry: namespaceRegistry,
		hostInfoProvider:  hostInfoProvider,
	}

	mockShard1 := shard.NewTestContext(
		ctrl,
		&persistencespb.ShardInfo{
			ShardId: 1,
			RangeId: 1,
		},
		tests.NewDynamicConfig(),
	)
	controller.EXPECT().GetShardByID(int32(1)).Return(mockShard1, serviceerrors.NewShardOwnershipLost("", ""))

	_, err := h.DescribeHistoryHost(context.Background(), &historyservice.DescribeHistoryHostRequest{
		ShardId: 1,
	})
	assert.Error(t, err)
	var sol *serviceerrors.ShardOwnershipLost
	assert.True(t, errors.As(err, &sol))

	mockShard2 := shard.NewTestContext(
		ctrl,
		&persistencespb.ShardInfo{
			ShardId: 2,
			RangeId: 1,
		},
		tests.NewDynamicConfig(),
	)
	controller.EXPECT().GetShardByID(int32(2)).Return(mockShard2, nil)
	controller.EXPECT().ShardIDs().Return([]int32{2})
	namespaceRegistry.EXPECT().GetRegistrySize().Return(int64(0), int64(0))
	hostInfoProvider.EXPECT().HostInfo().Return(membership.NewHostInfoFromAddress("0.0.0.0"))
	_, err = h.DescribeHistoryHost(context.Background(), &historyservice.DescribeHistoryHostRequest{
		ShardId: 2,
	})
	assert.NoError(t, err)
}

func TestIsActivityTaskValidStandaloneActivity(t *testing.T) {
	const (
		namespaceID = "test-namespace-id"
		businessID  = "test-activity-id"
		stamp       = int32(42)
	)

	controller := gomock.NewController(t)
	shardController := shard.NewMockController(controller)
	engine := chasm.NewMockEngine(controller)
	activityCtx := &chasm.MockMutableContext{}
	standaloneActivity := &activity.Activity{
		ActivityState: &activitypb.ActivityState{
			Status: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		},
		LastAttempt: chasm.NewDataField(activityCtx, &activitypb.ActivityAttemptState{
			Stamp: stamp,
		}),
	}
	engine.EXPECT().ReadComponent(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			componentRef chasm.ComponentRef,
			readFn func(chasm.Context, chasm.Component) error,
			_ ...chasm.TransitionOption,
		) error {
			require.Equal(t, namespaceID, componentRef.NamespaceID)
			require.Equal(t, businessID, componentRef.BusinessID)
			return readFn(activityCtx, standaloneActivity)
		},
	)

	componentRef, err := (&persistencespb.ChasmComponentRef{
		NamespaceId: namespaceID,
		BusinessId:  businessID,
		ArchetypeId: activity.ArchetypeID,
	}).Marshal()
	require.NoError(t, err)

	handler := &Handler{controller: shardController}
	response, err := handler.IsActivityTaskValid(
		chasm.NewEngineContext(context.Background(), engine),
		&historyservice.IsActivityTaskValidRequest{
			NamespaceId:  namespaceID,
			Execution:    &commonpb.WorkflowExecution{},
			Stamp:        stamp,
			ComponentRef: componentRef,
		},
	)

	require.NoError(t, err)
	require.True(t, response.GetIsValid())
}

// fakeNexusCompletionHandler is a CHASM component that records whether its completion
// handler ran and returns a canned error, used to drive the handler's run-fallback logic.
type fakeNexusCompletionHandler struct {
	chasm.UnimplementedComponent
	err error
}

func (fakeNexusCompletionHandler) LifecycleState(chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

func (f fakeNexusCompletionHandler) HandleNexusCompletion(chasm.MutableContext, *persistencespb.ChasmNexusCompletion) error {
	return f.err
}

func newCompleteNexusOperationChasmRequest(t *testing.T, archetypeID chasm.ArchetypeID, runID, requestID string) *historyservice.CompleteNexusOperationChasmRequest {
	t.Helper()
	pRef := &persistencespb.ChasmComponentRef{
		NamespaceId: "test-namespace-id",
		BusinessId:  "test-workflow-id",
		RunId:       runID,
		ArchetypeId: archetypeID,
	}
	refBytes, err := pRef.Marshal()
	require.NoError(t, err)
	return &historyservice.CompleteNexusOperationChasmRequest{
		Completion: &tokenspb.NexusOperationCompletion{
			RequestId:    requestID,
			ComponentRef: refBytes,
		},
		Outcome: &historyservice.CompleteNexusOperationChasmRequest_Success{
			Success: &commonpb.Payload{},
		},
	}
}

func TestCompleteNexusOperationChasm_RunFallback(t *testing.T) {
	t.Parallel()

	const (
		refRunID  = "original-run-id"
		requestID = "request-id"
	)

	// notFound is returned by run lookup / the closed-ancestor access check without ever
	// entering the completion handler; internalErr stands in for a non-NotFound failure.
	notFound := serviceerror.NewNotFound("operation not found")
	internalErr := serviceerror.NewInternal("boom")

	// A non-workflow archetype stands in for a standalone CHASM operation, which is never reset and
	// so must not trigger the current-run fallback.
	nonWorkflowArchetypeID := chasm.WorkflowArchetypeID + 1

	testCases := []struct {
		name string
		// archetypeID / runID / requestID populate the incoming ref and completion.
		archetypeID chasm.ArchetypeID
		runID       string
		requestID   string
		// setupEngine wires the mock's UpdateComponent behavior and asserts call count.
		setupEngine func(engine *chasm.MockEngine)
		// wantErrContains is the substring the returned error must contain; empty means no error.
		wantErrContains string
	}{
		{
			name:        "falls back to current run on NotFound",
			archetypeID: chasm.WorkflowArchetypeID,
			runID:       refRunID,
			requestID:   requestID,
			setupEngine: func(engine *chasm.MockEngine) {
				gomock.InOrder(
					// First lookup uses the ref's run ID and misses (run was reset).
					engine.EXPECT().UpdateComponent(gomock.Any(), matchRunID(refRunID), gomock.Any(), gomock.Any()).
						Return(nil, notFound),
					// Fallback drops the run ID and hits the current run.
					engine.EXPECT().UpdateComponent(gomock.Any(), matchRunID(""), gomock.Any(), gomock.Any()).
						Return(nil, nil),
				)
			},
			wantErrContains: "",
		},
		{
			name:        "no fallback for non-workflow archetype",
			archetypeID: nonWorkflowArchetypeID,
			runID:       refRunID,
			requestID:   requestID,
			setupEngine: func(engine *chasm.MockEngine) {
				// A standalone archetype is never reset, so the NotFound is definitive: only the
				// first lookup runs, with no current-run fallback.
				engine.EXPECT().UpdateComponent(gomock.Any(), matchRunID(refRunID), gomock.Any(), gomock.Any()).
					Return(nil, notFound)
			},
			wantErrContains: "operation not found",
		},
		{
			name:        "no fallback once the completion handler was invoked",
			archetypeID: chasm.WorkflowArchetypeID,
			runID:       refRunID,
			requestID:   requestID,
			setupEngine: func(engine *chasm.MockEngine) {
				// The ref resolved and access passed; the handler ran and rejected the
				// completion (e.g. request-ID mismatch) causes no retry.
				engine.EXPECT().UpdateComponent(gomock.Any(), matchRunID(refRunID), gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, _ chasm.ComponentRef, fn func(chasm.MutableContext, chasm.Component) error, _ ...chasm.TransitionOption) ([]byte, error) {
						err := fn(&chasm.MockMutableContext{}, fakeNexusCompletionHandler{err: notFound})
						return nil, err
					})
			},
			wantErrContains: "operation not found",
		},
		{
			name:        "no fallback on non-NotFound error",
			archetypeID: chasm.WorkflowArchetypeID,
			runID:       refRunID,
			requestID:   requestID,
			setupEngine: func(engine *chasm.MockEngine) {
				engine.EXPECT().UpdateComponent(gomock.Any(), matchRunID(refRunID), gomock.Any(), gomock.Any()).
					Return(nil, internalErr)
			},
			wantErrContains: "boom",
		},
		{
			name:        "no fallback when the completion has no request ID",
			archetypeID: chasm.WorkflowArchetypeID,
			runID:       refRunID,
			requestID:   "",
			setupEngine: func(engine *chasm.MockEngine) {
				engine.EXPECT().UpdateComponent(gomock.Any(), matchRunID(refRunID), gomock.Any(), gomock.Any()).
					Return(nil, notFound)
			},
			wantErrContains: "operation not found",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			engine := chasm.NewMockEngine(ctrl)
			tc.setupEngine(engine)

			h := &Handler{
				logger:         log.NewNoopLogger(),
				metricsHandler: metrics.NoopMetricsHandler,
			}
			ctx := chasm.NewEngineContext(context.Background(), engine)

			_, err := h.CompleteNexusOperationChasm(ctx, newCompleteNexusOperationChasmRequest(t, tc.archetypeID, tc.runID, tc.requestID))
			if tc.wantErrContains == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErrContains)
			}
		})
	}
}

// matchRunID matches a chasm.ComponentRef argument by its RunID.
func matchRunID(runID string) gomock.Matcher {
	return gomock.Cond(func(x any) bool {
		ref, ok := x.(chasm.ComponentRef)
		return ok && ref.RunID == runID
	})
}

// TestActivityMutationHandlers_MarkActivityIDInContextMetadata verifies that the activity mutation
// RPCs mark the targeted activity ID on the context, so that mutable state can resolve it to the
// activity's type and task queue during closeTransaction and the request is attributed to the
// activity rather than to its workflow. Requests that target activities by type (or match all
// pending activities) can fan out to several activities and are deliberately left unmarked.
func TestActivityMutationHandlers_MarkActivityIDInContextMetadata(t *testing.T) {
	t.Parallel()

	const (
		namespaceID = "test-namespace-id"
		workflowID  = "test-workflow-id"
		activityID  = "test-activity-id"
	)
	execution := &commonpb.WorkflowExecution{WorkflowId: workflowID}

	testCases := []struct {
		name   string
		invoke func(context.Context, *Handler) error
		want   []string
	}{
		{
			name: "PauseActivity by ID",
			invoke: func(ctx context.Context, h *Handler) error {
				_, err := h.PauseActivity(ctx, &historyservice.PauseActivityRequest{
					NamespaceId: namespaceID,
					FrontendRequest: &workflowservice.PauseActivityRequest{
						Execution: execution,
						Activity:  &workflowservice.PauseActivityRequest_Id{Id: activityID},
					},
				})
				return err
			},
			want: []string{activityID},
		},
		{
			name: "PauseActivity by type",
			invoke: func(ctx context.Context, h *Handler) error {
				_, err := h.PauseActivity(ctx, &historyservice.PauseActivityRequest{
					NamespaceId: namespaceID,
					FrontendRequest: &workflowservice.PauseActivityRequest{
						Execution: execution,
						Activity:  &workflowservice.PauseActivityRequest_Type{Type: "test-activity-type"},
					},
				})
				return err
			},
			want: nil,
		},
		{
			name: "UnpauseActivity by ID",
			invoke: func(ctx context.Context, h *Handler) error {
				_, err := h.UnpauseActivity(ctx, &historyservice.UnpauseActivityRequest{
					NamespaceId: namespaceID,
					FrontendRequest: &workflowservice.UnpauseActivityRequest{
						Execution: execution,
						Activity:  &workflowservice.UnpauseActivityRequest_Id{Id: activityID},
					},
				})
				return err
			},
			want: []string{activityID},
		},
		{
			name: "UnpauseActivity unpause all",
			invoke: func(ctx context.Context, h *Handler) error {
				_, err := h.UnpauseActivity(ctx, &historyservice.UnpauseActivityRequest{
					NamespaceId: namespaceID,
					FrontendRequest: &workflowservice.UnpauseActivityRequest{
						Execution: execution,
						Activity:  &workflowservice.UnpauseActivityRequest_UnpauseAll{UnpauseAll: true},
					},
				})
				return err
			},
			want: nil,
		},
		{
			name: "ResetActivity by ID",
			invoke: func(ctx context.Context, h *Handler) error {
				_, err := h.ResetActivity(ctx, &historyservice.ResetActivityRequest{
					NamespaceId: namespaceID,
					FrontendRequest: &workflowservice.ResetActivityRequest{
						Execution: execution,
						Activity:  &workflowservice.ResetActivityRequest_Id{Id: activityID},
					},
				})
				return err
			},
			want: []string{activityID},
		},
		{
			name: "ResetActivity match all",
			invoke: func(ctx context.Context, h *Handler) error {
				_, err := h.ResetActivity(ctx, &historyservice.ResetActivityRequest{
					NamespaceId: namespaceID,
					FrontendRequest: &workflowservice.ResetActivityRequest{
						Execution: execution,
						Activity:  &workflowservice.ResetActivityRequest_MatchAll{MatchAll: true},
					},
				})
				return err
			},
			want: nil,
		},
		{
			name: "UpdateActivityOptions by ID",
			invoke: func(ctx context.Context, h *Handler) error {
				_, err := h.UpdateActivityOptions(ctx, &historyservice.UpdateActivityOptionsRequest{
					NamespaceId: namespaceID,
					UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
						Execution: execution,
						Activity:  &workflowservice.UpdateActivityOptionsRequest_Id{Id: activityID},
					},
				})
				return err
			},
			want: []string{activityID},
		},
		{
			name: "UpdateActivityOptions match all",
			invoke: func(ctx context.Context, h *Handler) error {
				_, err := h.UpdateActivityOptions(ctx, &historyservice.UpdateActivityOptionsRequest{
					NamespaceId: namespaceID,
					UpdateRequest: &workflowservice.UpdateActivityOptionsRequest{
						Execution: execution,
						Activity:  &workflowservice.UpdateActivityOptionsRequest_MatchAll{MatchAll: true},
					},
				})
				return err
			},
			want: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			controller := shard.NewMockController(ctrl)

			// Marking happens before the shard lookup, so the mark is observable even though the
			// lookup fails and the request never reaches the engine.
			shardLookupErr := errors.New("shard lookup failed")
			controller.EXPECT().
				GetShardByNamespaceWorkflow(namespace.ID(namespaceID), workflowID).
				Return(nil, shardLookupErr)

			h := &Handler{
				logger:          log.NewNoopLogger(),
				throttledLogger: log.NewThrottledLogger(log.NewNoopLogger(), func() float64 { return 1 }),
				metricsHandler:  metrics.NoopMetricsHandler,
				controller:      controller,
			}

			ctx := contextutil.WithMetadataContext(context.Background())
			err := tc.invoke(ctx, h)
			require.ErrorIs(t, err, shardLookupErr)
			require.ElementsMatch(t, tc.want, contextutil.ContextMetadataGetMarkedActivityIDs(ctx))
		})
	}
}

func TestStartNexusOperation_SystemNexusEndpointPayloadMetadataFlag(t *testing.T) {
	registry := nexus.NewServiceRegistry()
	registry.MustRegister(chasmtests.NewTestServiceNexusService())
	nexusHandler, err := registry.NewHandler()
	require.NoError(t, err)

	h := Handler{
		logger:       log.NewNoopLogger(),
		nexusHandler: nexusHandler,
	}

	testCases := []struct {
		name      string
		operation string
	}{
		{name: "response with no nested payload", operation: "TestOperation"},
		{name: "response with nested payload", operation: "TestOperationWithPayload"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := h.StartNexusOperation(context.Background(), &historyservice.StartNexusOperationRequest{
				Request: &nexuspb.StartOperationRequest{
					Service:   "TestService",
					Operation: tc.operation,
					RequestId: "test-request-id",
					Payload:   payload.EncodeString("Temporal"),
				},
			})
			require.NoError(t, err)

			result := resp.GetResponse().GetSyncSuccess().GetPayload()
			require.NotNil(t, result)

			value, ok := result.GetMetadata()[commonnexus.SystemPayloadMetadataKey]
			require.True(t, ok, "expected %s metadata flag to be set", commonnexus.SystemPayloadMetadataKey)
			require.Equal(t, "true", string(value))
		})
	}
}

func TestStartNexusOperation_SystemNexusEndpointRejectsNonProtoResponse(t *testing.T) {
	registry := nexus.NewServiceRegistry()
	registry.MustRegister(chasmtests.NewTestServiceNexusService())
	nexusHandler, err := registry.NewHandler()
	require.NoError(t, err)

	h := Handler{
		logger:       log.NewNoopLogger(),
		nexusHandler: nexusHandler,
	}

	// TestOperationStringOutput returns a string, which the data converter encodes as JSON
	// instead of protobuf. The System Nexus Endpoint only accepts protobuf-encoded responses.
	resp, err := h.StartNexusOperation(context.Background(), &historyservice.StartNexusOperationRequest{
		Request: &nexuspb.StartOperationRequest{
			Service:   "TestService",
			Operation: "TestOperationStringOutput",
			RequestId: "test-request-id",
			Payload:   payload.EncodeString("Temporal"),
		},
	})
	require.Nil(t, resp)

	var failedPrecondition *serviceerror.FailedPrecondition
	require.ErrorAs(t, err, &failedPrecondition)
	require.ErrorContains(t, err, "system payload must be encoded as binary/protobuf but got json/plain")
}

func TestRecordWorkflowTaskStarted_Clock(t *testing.T) {
	request := &historyservice.RecordWorkflowTaskStartedRequest{
		NamespaceId:       tests.NamespaceID.String(),
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		PollRequest:       &workflowservice.PollWorkflowTaskQueueRequest{TaskQueue: &taskqueuepb.TaskQueue{Name: "test-task-queue"}},
	}
	for _, tc := range []struct {
		name        string
		engineClock *clockspb.VectorClock
	}{
		{name: "engine clock is kept", engineClock: &clockspb.VectorClock{ShardId: 1, Clock: 42, ClusterId: 1}},
		{name: "nil engine clock falls back to shard clock"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			controller := shard.NewMockController(ctrl)
			shardContext := shard.NewTestContext(ctrl, &persistencespb.ShardInfo{ShardId: 1, RangeId: 1}, tests.NewDynamicConfig())
			engine := historyi.NewMockEngine(ctrl)
			shardContext.SetEngineForTesting(engine)
			shardContext.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
			controller.EXPECT().GetShardByNamespaceWorkflow(tests.NamespaceID, tests.WorkflowID).Return(shardContext, nil)
			engine.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any()).Return(
				&historyservice.RecordWorkflowTaskStartedResponseWithRawHistory{Clock: tc.engineClock}, nil)
			h := Handler{
				metricsHandler: metrics.NoopMetricsHandler,
				logger:         log.NewNoopLogger(),
				controller:     controller,
			}

			resp, err := h.RecordWorkflowTaskStarted(context.Background(), request)
			require.NoError(t, err)
			if tc.engineClock != nil {
				require.Same(t, tc.engineClock, resp.GetClock())
				return
			}
			require.NotNil(t, resp.GetClock())
			require.Equal(t, shardContext.GetShardID(), resp.GetClock().GetShardId())
		})
	}

	t.Run("fallback clock error is returned", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		controller := shard.NewMockController(ctrl)
		shardContext := historyi.NewMockShardContext(ctrl)
		engine := historyi.NewMockEngine(ctrl)
		clockErr := serviceerror.NewUnavailable("clock unavailable")
		controller.EXPECT().GetShardByNamespaceWorkflow(tests.NamespaceID, tests.WorkflowID).Return(shardContext, nil)
		shardContext.EXPECT().GetEngine(gomock.Any()).Return(engine, nil)
		engine.EXPECT().RecordWorkflowTaskStarted(gomock.Any(), gomock.Any()).
			Return(&historyservice.RecordWorkflowTaskStartedResponseWithRawHistory{}, nil)
		shardContext.EXPECT().NewVectorClock().Return(nil, clockErr)
		h := Handler{metricsHandler: metrics.NoopMetricsHandler, logger: log.NewNoopLogger(), controller: controller}

		_, err := h.RecordWorkflowTaskStarted(context.Background(), request)
		require.ErrorIs(t, err, clockErr)
	})
}
