package tests

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	sdkactivity "go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/chasm/lib/activity"
	collectionpb "go.temporal.io/server/chasm/lib/activity/gen/activitycollectionpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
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
