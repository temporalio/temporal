package history

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	"go.temporal.io/server/common/cache"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/testing/await"
	pm "go.temporal.io/server/common/testing/protomock"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestWorkflowTaskLeaseLookupCache(t *testing.T) {
	t.Parallel()

	now := time.Unix(1000, 0).UTC()
	liveUntil := now.Add(15 * time.Second)
	shortLeaseUntil := now.Add(500 * time.Millisecond)
	recoveryUntil := now.Add(25 * time.Second)
	lookupErr := serviceerror.NewUnavailable("matching not ready")

	for _, tc := range []struct {
		name      string
		reply     *matchingservice.DescribeWorkerResponse
		err       error
		want      time.Time
		delay     time.Duration
		namespace string
		worker    string
		hit       bool
		disabled  bool
	}{
		{name: "live reply reused", want: liveUntil, hit: true},
		{name: "cache TTL elapsed", want: liveUntil, delay: time.Second + time.Millisecond},
		{
			name:  "server expiration elapsed before TTL",
			reply: &matchingservice.DescribeWorkerResponse{WorkerLeaseExpiration: timestamppb.New(shortLeaseUntil)},
			want:  shortLeaseUntil,
			delay: shortLeaseUntil.Sub(now),
		},
		{name: "different namespace", want: liveUntil, namespace: "another-namespace"},
		{name: "different worker instance", want: liveUntil, worker: "another-worker"},
		{
			name:  "expired",
			reply: &matchingservice.DescribeWorkerResponse{WorkerLeaseExpiration: timestamppb.New(now)},
		},
		{
			name:  "recovery",
			reply: &matchingservice.DescribeWorkerResponse{WorkerLeaseRecoveryDeadline: timestamppb.New(recoveryUntil)},
			want:  recoveryUntil,
		},
		{name: "worker missing", err: serviceerror.NewNotFound("worker missing")},
		{name: "namespace missing", err: serviceerror.NewNamespaceNotFound("namespace")},
		{name: "lookup failure", err: lookupErr},
		{name: "cache disabled", want: liveUntil, disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			matching := matchingservicemock.NewMockMatchingServiceClient(ctrl)
			timeSource := clock.NewEventTimeSource().Update(now)
			lookup := &workflowTaskLeaseLookup{matchingClient: matching, timeSource: timeSource}
			if !tc.disabled {
				entries := cache.New(10, &cache.Options{TTL: time.Second, TimeSource: timeSource})
				t.Cleanup(entries.Stop)
				lookup.cache = entries
			}
			expectLookup := func(namespace, worker string, reply *matchingservice.DescribeWorkerResponse, err error) {
				matching.EXPECT().DescribeWorker(gomock.Any(), pm.Eq(&matchingservice.DescribeWorkerRequest{
					NamespaceId:            namespace,
					Request:                &workflowservice.DescribeWorkerRequest{WorkerInstanceKey: worker},
					CheckWorkflowTaskLease: true,
				})).Return(reply, err)
			}
			namespace, worker := "namespace", "worker"
			reply := tc.reply
			if reply == nil && tc.err == nil {
				reply = &matchingservice.DescribeWorkerResponse{WorkerLeaseExpiration: timestamppb.New(liveUntil)}
			}
			expectLookup(namespace, worker, reply, tc.err)
			first, err := lookup.lookup(t.Context(), namespace, worker)
			if tc.err == lookupErr {
				require.ErrorIs(t, err, lookupErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, first)

			timeSource.Advance(tc.delay)
			if tc.namespace != "" {
				namespace = tc.namespace
			}
			if tc.worker != "" {
				worker = tc.worker
			}
			wantSecond := liveUntil
			if !tc.hit {
				wantSecond = liveUntil.Add(time.Second)
				expectLookup(namespace, worker, &matchingservice.DescribeWorkerResponse{WorkerLeaseExpiration: timestamppb.New(wantSecond)}, nil)
			}
			second, err := lookup.lookup(t.Context(), namespace, worker)
			require.NoError(t, err)
			require.Equal(t, wantSecond, second)
		})
	}
}

func TestWorkflowTaskLeaseLookupCoalescesUntilReply(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		matching := matchingservicemock.NewMockMatchingServiceClient(gomock.NewController(t))
		timeSource := clock.NewRealTimeSource()
		lookup := &workflowTaskLeaseLookup{matchingClient: matching, timeSource: timeSource}
		expiresAt := timeSource.Now().Add(15 * time.Second).UTC()
		rpcStarted := make(chan struct{})
		allowReply := make(chan struct{})
		expectLookup := func(namespace string) *gomock.Call {
			return matching.EXPECT().DescribeWorker(gomock.Any(), pm.Eq(&matchingservice.DescribeWorkerRequest{
				NamespaceId:            namespace,
				Request:                &workflowservice.DescribeWorkerRequest{WorkerInstanceKey: "worker"},
				CheckWorkflowTaskLease: true,
			}))
		}
		reply := &matchingservice.DescribeWorkerResponse{WorkerLeaseExpiration: timestamppb.New(expiresAt)}
		expectLookup("namespace").DoAndReturn(func(ctx context.Context, _ *matchingservice.DescribeWorkerRequest, _ ...grpc.CallOption) (*matchingservice.DescribeWorkerResponse, error) {
			close(rpcStarted)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-allowReply:
				return reply, nil
			}
		})
		expectLookup("other-namespace").Return(reply, nil)

		type result struct {
			expiration time.Time
			err        error
		}
		startLookup := func(ctx context.Context, namespace string) <-chan result {
			out := make(chan result, 1)
			go func() {
				expiration, err := lookup.lookup(ctx, namespace, "worker")
				out <- result{expiration, err}
			}()
			return out
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := startLookup(ctx, "namespace")
		await.Rcv(t, rpcStarted)
		second := startLookup(t.Context(), "namespace")
		other := startLookup(t.Context(), "other-namespace")
		synctest.Wait()
		require.Equal(t, result{expiration: expiresAt}, await.Rcv(t, other))

		cancel()
		require.Equal(t, result{err: context.Canceled}, await.Rcv(t, first))
		close(allowReply)
		require.Equal(t, result{expiration: expiresAt}, await.Rcv(t, second))

		// With caching disabled, a later lookup starts a new RPC.
		expectLookup("namespace").Return(reply, nil)
		require.Equal(t, result{expiration: expiresAt}, await.Rcv(t, startLookup(t.Context(), "namespace")))
	})
}
