package tests

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	sdkactivity "go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	collectionpb "go.temporal.io/server/chasm/lib/activity/gen/activitycollectionpb/v1"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestActivityCollectionFanout(t *testing.T) {
	t.Parallel()
	env := testcore.NewEnv(t,
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(activity.Enabled, true),
		testcore.WithDynamicConfig(activity.EnableCollectionFanout, true),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(env.FrontendGRPCAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	client := collectionpb.NewActivityCollectionServiceClient(conn)
	sdk := env.SdkClient()
	dataConverter := converter.GetDefaultDataConverter()
	queue := env.Tv().TaskQueue().GetName()
	w := worker.New(sdk, queue, worker.Options{})
	staleToken := make(chan []byte, 1)
	retryStarted := make(chan struct{})
	retryCanFinish := make(chan struct{})
	releaseRetry := sync.OnceFunc(func() { close(retryCanFinish) })
	defer releaseRetry()
	w.RegisterActivityWithOptions(func(ctx context.Context, value string) (string, error) {
		info := sdkactivity.GetInfo(ctx)
		if value == "two" {
			if info.Attempt == 1 {
				staleToken <- info.TaskToken
				return "", errors.New("retry this item")
			}
			close(retryStarted)
			select {
			case <-retryCanFinish:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		if value == "bad" {
			return "", temporal.NewNonRetryableApplicationError("broken item", "test", nil)
		}
		return info.ActivityID + ":" + value, nil
	}, sdkactivity.RegisterOptions{Name: "echo"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	left, err := dataConverter.ToPayloads("one")
	require.NoError(t, err)
	right, err := dataConverter.ToPayloads("two")
	require.NoError(t, err)
	bad, err := dataConverter.ToPayloads("bad")
	require.NoError(t, err)
	req := &collectionpb.StartActivityCollectionRequest{
		Namespace:              env.Namespace().String(),
		CollectionId:           env.Tv().Any().String(),
		RequestId:              env.Tv().RequestID(),
		ActivityType:           "echo",
		TaskQueue:              queue,
		ScheduleToCloseTimeout: durationpb.New(10 * time.Second),
		StartToCloseTimeout:    durationpb.New(5 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{
			MaximumAttempts: 2,
			InitialInterval: durationpb.New(10 * time.Millisecond),
		},
		Items: []*collectionpb.ActivityCollectionItem{
			{ActivityId: "first", Input: left},
			{ActivityId: "second", Input: right},
			{ActivityId: "broken", Input: bad},
		},
	}
	started, err := client.StartActivityCollection(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, started.GetRunId())
	replay, err := client.StartActivityCollection(ctx, req)
	require.NoError(t, err)
	require.Equal(t, started.GetRunId(), replay.GetRunId())

	select {
	case <-retryStarted:
	case <-ctx.Done():
		require.NoError(t, ctx.Err(), "waiting for the retry to start")
	}
	_, err = env.FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: req.GetNamespace(),
		TaskToken: <-staleToken,
	})
	require.ErrorAs(t, err, new(*serviceerror.NotFound))

	env.OverrideDynamicConfig(activity.EnableCollectionFanout, false)
	newBatch := proto.CloneOf(req)
	newBatch.CollectionId = "disabled-batch"
	_, err = client.StartActivityCollection(ctx, newBatch)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	releaseRetry()

	closed, err := client.PollActivityCollection(ctx, &collectionpb.PollActivityCollectionRequest{
		Namespace:    req.GetNamespace(),
		CollectionId: req.GetCollectionId(),
		RunId:        started.GetRunId(),
	})
	require.NoError(t, err)
	require.True(t, closed.GetClosed())
	results := make(map[string]string)
	for _, outcome := range closed.GetOutcomes() {
		if outcome.GetActivityId() == "broken" {
			require.Equal(t, "broken item", outcome.GetFailure().GetMessage())
			continue
		}
		var output string
		require.Nil(t, outcome.GetFailure())
		require.NoError(t, dataConverter.FromPayloads(outcome.GetResult(), &output))
		results[outcome.GetActivityId()] = output
	}
	require.Len(t, closed.GetOutcomes(), 3)
	require.Equal(t, map[string]string{"first": "first:one", "second": "second:two"}, results)
}

func TestActivityServerBatching(t *testing.T) {
	t.Parallel()
	const prefix = "server-batch-test-"
	env := testcore.NewEnv(t,
		testcore.WithHistoryTaskRecorder(),
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(activity.Enabled, true),
		testcore.WithDynamicConfig(activity.ServerBatchActivityIDPrefix, prefix),
		testcore.WithDynamicConfig(activity.EnableServerBatching, true),
		testcore.WithDynamicConfig(activity.ServerBatchMaxSize, 2),
		testcore.WithDynamicConfig(activity.ServerBatchMaxWait, time.Second),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	queue := env.Tv().TaskQueue().GetName()
	w := worker.New(env.SdkClient(), queue, worker.Options{})
	releaseSecond := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseSecond) })
	defer release()
	w.RegisterActivityWithOptions(func(ctx context.Context, input string) (string, error) {
		if input == "slow" {
			select {
			case <-releaseSecond:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return sdkactivity.GetInfo(ctx).ActivityID + ":" + input, nil
	}, sdkactivity.RegisterOptions{Name: "echo"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	client := env.FrontendClient()
	dataConverter := converter.GetDefaultDataConverter()
	request := func(id string, arg string) *workflowservice.StartActivityExecutionRequest {
		payload, err := dataConverter.ToPayloads(arg)
		require.NoError(t, err)
		return &workflowservice.StartActivityExecutionRequest{
			Namespace:              env.Namespace().String(),
			RequestId:              env.Tv().Any().String(),
			ActivityId:             id,
			ActivityType:           &commonpb.ActivityType{Name: "echo"},
			TaskQueue:              &taskqueuepb.TaskQueue{Name: queue},
			ScheduleToCloseTimeout: durationpb.New(20 * time.Second),
			Input:                  payload,
		}
	}

	fastReq := request(prefix+"one", "fast")
	slowReq := request(prefix+"two", "slow")
	type startResult struct {
		response *workflowservice.StartActivityExecutionResponse
		err      error
	}
	start := func(req *workflowservice.StartActivityExecutionRequest) <-chan startResult {
		result := make(chan startResult, 1)
		go func() {
			response, err := client.StartActivityExecution(ctx, req)
			result <- startResult{response: response, err: err}
		}()
		return result
	}
	fast, slow := start(fastReq), start(slowReq)
	fastStarted, slowStarted := await.Rcv(t, fast), await.Rcv(t, slow)
	require.NoError(t, fastStarted.err)
	require.NoError(t, slowStarted.err)
	require.True(t, fastStarted.response.GetStarted())
	require.True(t, slowStarted.response.GetStarted())
	require.NotEmpty(t, fastStarted.response.GetRunId())
	require.Equal(t, fastStarted.response.GetRunId(), slowStarted.response.GetRunId())

	poll := func(req *workflowservice.StartActivityExecutionRequest, runID string) string {
		response, err := client.PollActivityExecution(ctx, &workflowservice.PollActivityExecutionRequest{
			Namespace:  req.GetNamespace(),
			ActivityId: req.GetActivityId(),
			RunId:      runID,
		})
		require.NoError(t, err)
		var output string
		require.NoError(t, dataConverter.FromPayloads(response.GetOutcome().GetResult(), &output))
		return output
	}
	failLocatorLookup := env.InjectRequestFault(func(req any) error {
		if lookup, ok := req.(*activitypb.GetActivityBatchLocationRequest); ok && lookup.GetActivityId() == fastReq.GetActivityId() {
			return serviceerror.NewInvalidArgument("result poll with a run ID should bypass the locator")
		}
		return nil
	})
	require.Equal(t, prefix+"one:fast", poll(fastReq, fastStarted.response.GetRunId()))
	_, err := client.PollActivityExecution(ctx, &workflowservice.PollActivityExecutionRequest{
		Namespace:  fastReq.GetNamespace(),
		ActivityId: fastReq.GetActivityId(),
	})
	require.ErrorContains(t, err, "result poll with a run ID should bypass the locator")
	failLocatorLookup()

	env.OverrideDynamicConfig(activity.ServerBatchMaxSize, 1)
	interruptedReq := request(prefix+"interrupted", "fast")
	removeFault := env.InjectRequestFault(func(req any) error {
		commit, ok := req.(*activitypb.CommitActivityBatchRequest)
		if ok && len(commit.GetItems()) == 1 && commit.GetItems()[0].GetActivityId() == interruptedReq.GetActivityId() {
			return serviceerror.NewInvalidArgument("test interrupted collection commit")
		}
		return nil
	})
	_, err = client.StartActivityExecution(ctx, interruptedReq)
	removeFault()
	require.ErrorContains(t, err, "test interrupted collection commit")

	env.OverrideDynamicConfig(activity.EnableServerBatching, false)
	var droppedCommitResponse atomic.Bool
	removeResponseFault := env.InjectResponseFault(func(req, _ any, err error) error {
		if _, ok := req.(*activitypb.CommitActivityBatchRequest); ok && err == nil && droppedCommitResponse.CompareAndSwap(false, true) {
			return serviceerror.NewUnavailable("test lost response after collection commit")
		}
		return nil
	})
	resumed, err := client.StartActivityExecution(ctx, interruptedReq)
	removeResponseFault()
	require.NoError(t, err)
	require.NotEmpty(t, resumed.GetRunId())
	require.Equal(t, prefix+"interrupted:fast", poll(interruptedReq, resumed.GetRunId()))
	replay, err := client.StartActivityExecution(ctx, fastReq)
	require.NoError(t, err)
	require.False(t, replay.GetStarted())
	require.Equal(t, fastStarted.response.GetRunId(), replay.GetRunId())
	_, err = client.StartActivityExecution(ctx, request(prefix+"disabled", "fast"))
	require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))

	release()
	require.Equal(t, prefix+"two:slow", poll(slowReq, ""))

	cluster := env.GetTestCluster()
	recorder := cluster.GetHistoryTaskRecorder()
	chasmCtx, err := cluster.Host().ChasmContext(ctx)
	require.NoError(t, err)
	nsID := env.NamespaceID().String()
	locators := make([]chasm.ComponentRef, 0, 2)
	for _, start := range []*workflowservice.StartActivityExecutionRequest{fastReq, slowReq} {
		key := chasm.ExecutionKey{NamespaceID: nsID, BusinessID: start.GetActivityId()}
		ref := chasm.NewComponentRef[*activity.ActivityBatchLocator](key)
		runID, err := chasm.ReadComponent(chasmCtx, ref, func(_ *activity.ActivityBatchLocator, ctx chasm.Context, _ chasm.NoValue) (string, error) {
			return ctx.ExecutionKey().RunID, nil
		}, nil)
		require.NoError(t, err)
		key.RunID = runID
		locators = append(locators, chasm.NewComponentRef[*activity.ActivityBatchLocator](key))
		require.Empty(t, recorder.GetRecordedTasksByCategoryFiltered(tasks.CategoryTimer, testcore.TaskFilter{
			NamespaceID: nsID,
			WorkflowID:  start.GetActivityId(),
		}), "the locator should have no timer of its own")
	}

	var retentionTask *tasks.DeleteHistoryEventTask
	var retentionShard int32
	await.Require(ctx, t, func(t *await.T) {
		for _, record := range recorder.GetRecordedTasksByCategoryFiltered(tasks.CategoryTimer, testcore.TaskFilter{
			NamespaceID: nsID,
			RunID:       fastStarted.response.GetRunId(),
		}) {
			if task, ok := record.Task.(*tasks.DeleteHistoryEventTask); ok {
				retentionTask = task
				retentionShard = record.ShardID
				break
			}
		}
		require.NotNil(t, retentionTask, "the Collection should have a retention task")
	}, 5*time.Second, 20*time.Millisecond)

	// Replay the real retention task with an elapsed deadline to avoid waiting for namespace retention.
	task := *retentionTask
	task.VisibilityTimestamp = time.Now()
	blob, err := serialization.NewSerializer().SerializeTask(&task)
	require.NoError(t, err)
	_, err = cluster.AdminClient().AddTasks(ctx, &adminservice.AddTasksRequest{
		ShardId: retentionShard,
		Tasks: []*adminservice.AddTasksRequest_Task{{
			CategoryId: int32(tasks.CategoryTimer.ID()),
			Blob:       blob,
		}},
	})
	require.NoError(t, err)

	collection := chasm.NewComponentRef[*activity.ActivityCollection](chasm.ExecutionKey{
		NamespaceID: nsID,
		BusinessID:  task.WorkflowID,
		RunID:       task.RunID,
	})
	await.Require(ctx, t, func(t *await.T) {
		_, err := chasm.ReadComponent(chasmCtx, collection, func(_ *activity.ActivityCollection, _ chasm.Context, _ chasm.NoValue) (chasm.NoValue, error) {
			return nil, nil
		}, nil)
		require.ErrorAs(t, err, new(*serviceerror.NotFound))
	}, 10*time.Second, 50*time.Millisecond)
	for _, locator := range locators {
		_, err := chasm.ReadComponent(chasmCtx, locator, func(_ *activity.ActivityBatchLocator, _ chasm.Context, _ chasm.NoValue) (chasm.NoValue, error) {
			return nil, nil
		}, nil)
		require.ErrorAs(t, err, new(*serviceerror.NotFound))
	}
}
