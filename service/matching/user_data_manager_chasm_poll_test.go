package matching

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	clockspb "go.temporal.io/server/api/clock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/tqid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

func TestUserDataChasmPollingKeepsConcurrentUpsert(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		version int64
		err     error
	}{
		{name: "older snapshot", version: 2},
		{name: "newer snapshot", version: 4},
		{name: "missing child", err: serviceerror.NewNotFound("missing user data")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			controller := gomock.NewController(t)
			m := createUserDataManager(t, controller, defaultTqmTestOpts(controller))
			m.config.GetUserDataMinWaitTime = time.Millisecond
			m.config.WriteUserDataToChasm = func() bool { return true }
			m.chasmUserData = &chasmUserData{version: 2, lastPollToken: []byte("initial")}
			writeClient := NewMockTaskQueueUserDataServiceClient(controller)
			writeClient.EXPECT().UpsertTaskQueueUserData(gomock.Any(), gomock.Any()).Return(&taskqueuepb.UpsertTaskQueueUserDataResponse{Version: 3}, nil)
			client := &userDataChasmPollClient{
				TaskQueueUserDataServiceClient: writeClient,
				requests:                       make(chan *taskqueuepb.GetTaskQueueUserDataRequest),
				replies:                        make(chan userDataChasmPollReply),
			}
			m.chasmClient = client
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- m.pollUserDataFromChasm(ctx) }()
			defer func() {
				cancel()
				require.ErrorIs(t, await.Rcv(t, done), context.Canceled)
			}()
			await.Rcv(t, client.requests)
			m.lock.Lock()
			m.upsertUserDataToChasmLocked(ctx, &taskqueuepb.UpsertTaskQueueUserDataRequest{
				ExpectedVersion: 2,
				PerType:         map[int32]*persistencespb.TaskQueueTypeUserData{int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {FairnessState: enumsspb.FAIRNESS_STATE_V1}},
			}, userDataChasmWriteReasonUpdate)
			m.lock.Unlock()
			await.Snd(t, client.replies, userDataChasmPollReply{
				response: &taskqueuepb.GetTaskQueueUserDataResponse{Version: tc.version, LongPollToken: []byte("received")},
				err:      tc.err,
			})
			// Wait for the response to be processed and another poll to begin.
			next := await.Rcv(t, client.requests)
			require.Equal(t, []byte("initial"), next.LongPollToken)
			m.lock.Lock()
			cachedVersion := m.chasmUserData.version
			m.lock.Unlock()
			require.Equal(t, int64(3), cachedVersion)
			await.Snd(t, client.replies, userDataChasmPollReply{
				response: &taskqueuepb.GetTaskQueueUserDataResponse{Version: 4, LongPollToken: []byte("latest")},
			})
			next = await.Rcv(t, client.requests)
			require.Equal(t, []byte("latest"), next.LongPollToken)
			m.lock.Lock()
			cachedVersion = m.chasmUserData.version
			m.lock.Unlock()
			require.Equal(t, int64(4), cachedVersion)
		})
	}
}

func TestUserDataChasmPollingKeepsConcurrentSeed(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		reply userDataChasmPollReply
	}{
		{
			name:  "stale snapshot",
			reply: userDataChasmPollReply{response: &taskqueuepb.GetTaskQueueUserDataResponse{Version: 2, LongPollToken: []byte("stale")}},
		},
		{
			name:  "not found",
			reply: userDataChasmPollReply{err: serviceerror.NewNotFound("missing user data")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			controller := gomock.NewController(t)
			m := createUserDataManager(t, controller, defaultTqmTestOpts(controller))
			m.config.GetUserDataMinWaitTime = time.Millisecond
			m.config.GetUserDataRetryPolicy = backoff.NewExponentialRetryPolicy(time.Millisecond).WithMaximumInterval(time.Millisecond).WithExpirationInterval(backoff.NoInterval)
			m.config.WriteUserDataToChasm = func() bool { return true }
			m.chasmUserData = &chasmUserData{version: 2, lastPollToken: []byte("initial")}

			data := userDataChasmTestData(&clockspb.HybridLogicalClock{WallClock: 20})
			store := persistence.NewMockTaskManager(controller)
			store.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).Return(&persistence.GetTaskQueueUserDataResponse{
				UserData: &persistencespb.VersionedTaskQueueUserData{Version: 10, Data: data},
			}, nil)
			m.store = store

			poll := &userDataChasmPollClient{
				requests: make(chan *taskqueuepb.GetTaskQueueUserDataRequest),
				replies:  make(chan userDataChasmPollReply),
			}
			client := NewMockTaskQueueUserDataServiceClient(controller)
			client.EXPECT().GetTaskQueueUserData(gomock.Any(), protomock.Eq(&taskqueuepb.GetTaskQueueUserDataRequest{
				NamespaceId: m.partition.NamespaceId(), TaskQueue: m.partition.TaskQueue().Name(),
			})).Return(&taskqueuepb.GetTaskQueueUserDataResponse{Version: 3, Clock: data.Clock, PerType: data.PerType}, nil)
			client.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Cond(func(req *taskqueuepb.GetTaskQueueUserDataRequest) bool {
				return req.GetWaitNewData()
			})).DoAndReturn(poll.GetTaskQueueUserData).AnyTimes()
			m.chasmClient = client

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- m.pollUserDataFromChasm(ctx) }()
			defer func() {
				cancel()
				require.ErrorIs(t, await.Rcv(t, done), context.Canceled)
			}()
			require.Equal(t, []byte("initial"), await.Rcv(t, poll.requests).GetLongPollToken())
			// The seed's short read refreshes the cache while the long poll waits for its reply.
			require.NoError(t, m.loadUserDataFromDB(ctx))
			await.Snd(t, poll.replies, tc.reply)

			// The next request confirms that the poller has processed the old reply.
			next := await.Rcv(t, poll.requests)
			m.lock.Lock()
			cached := m.chasmUserData
			m.lock.Unlock()
			requireChasmUserData(t, &chasmUserData{version: 3, clock: data.Clock, perType: data.PerType}, cached)
			require.Equal(t, []byte("initial"), next.GetLongPollToken())
		})
	}
}

type userDataChasmPollReply struct {
	token    string
	response *taskqueuepb.GetTaskQueueUserDataResponse
	err      error
}

type userDataChasmPollClient struct {
	taskqueuepb.TaskQueueUserDataServiceClient
	requests chan *taskqueuepb.GetTaskQueueUserDataRequest
	replies  chan userDataChasmPollReply
}

func (c *userDataChasmPollClient) GetTaskQueueUserData(ctx context.Context, req *taskqueuepb.GetTaskQueueUserDataRequest, _ ...grpc.CallOption) (*taskqueuepb.GetTaskQueueUserDataResponse, error) {
	select {
	case c.requests <- req:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case reply := <-c.replies:
		return reply.response, reply.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestUserDataChasmLongPolling(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		initial *chasmUserData
		replies []userDataChasmPollReply
		want    *chasmUserData
	}{
		{
			name: "initial read and changed snapshot",
			replies: []userDataChasmPollReply{
				{response: &taskqueuepb.GetTaskQueueUserDataResponse{Version: 2, LongPollToken: []byte("first")}},
				{token: "first", response: &taskqueuepb.GetTaskQueueUserDataResponse{Version: 3, LongPollToken: []byte("second")}},
			},
			want: &chasmUserData{version: 3, lastPollToken: []byte("second")},
		},
		{
			name:    "timeout retains snapshot and token",
			initial: &chasmUserData{version: 2, lastPollToken: []byte("first")},
			replies: []userDataChasmPollReply{{token: "first", response: &taskqueuepb.GetTaskQueueUserDataResponse{}}},
			want:    &chasmUserData{version: 2, lastPollToken: []byte("first")},
		},
		{
			name:    "missing child clears cache and token",
			initial: &chasmUserData{version: 2, lastPollToken: []byte("first")},
			replies: []userDataChasmPollReply{{token: "first", err: serviceerror.NewNotFound("missing")}},
		},
		{
			name:    "transient failure retries with the same token",
			initial: &chasmUserData{version: 2, lastPollToken: []byte("first")},
			replies: []userDataChasmPollReply{
				{token: "first", err: serviceerror.NewUnavailable("unavailable")},
				{token: "first", response: &taskqueuepb.GetTaskQueueUserDataResponse{Version: 3, LongPollToken: []byte("second")}},
			},
			want: &chasmUserData{version: 3, lastPollToken: []byte("second")},
		},
		{
			name:    "recreated execution starts with a fresh token and version",
			initial: &chasmUserData{version: 10, lastPollToken: []byte("old-run")},
			replies: []userDataChasmPollReply{
				{token: "old-run", err: serviceerror.NewInvalidArgument("invalid token")},
				{response: &taskqueuepb.GetTaskQueueUserDataResponse{Version: 1, LongPollToken: []byte("new-run")}},
			},
			want: &chasmUserData{version: 1, lastPollToken: []byte("new-run")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			controller := gomock.NewController(t)
			m := createUserDataManager(t, controller, defaultTqmTestOpts(controller))
			m.config.GetUserDataMinWaitTime = time.Millisecond
			m.config.WriteUserDataToChasm = func() bool { return true }
			m.config.GetUserDataRetryPolicy = backoff.NewExponentialRetryPolicy(time.Millisecond).WithMaximumInterval(time.Millisecond).WithExpirationInterval(backoff.NoInterval)
			dbData := &persistencespb.VersionedTaskQueueUserData{Version: 900}
			m.userData, m.chasmUserData = dbData, tc.initial
			originalChanged := m.userDataChanged
			client := &userDataChasmPollClient{
				requests: make(chan *taskqueuepb.GetTaskQueueUserDataRequest),
				replies:  make(chan userDataChasmPollReply),
			}
			m.chasmClient = client
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- m.pollUserDataFromChasm(ctx) }()
			defer func() {
				cancel()
				require.ErrorIs(t, await.Rcv(t, done), context.Canceled)
			}()
			for _, reply := range tc.replies {
				request := await.Rcv(t, client.requests)
				protorequire.ProtoEqual(t, &taskqueuepb.GetTaskQueueUserDataRequest{
					NamespaceId: m.partition.NamespaceId(), TaskQueue: m.partition.TaskQueue().Name(), WaitNewData: true, LongPollToken: []byte(reply.token),
				}, request)
				await.Snd(t, client.replies, reply)
			}
			// The next long poll starts after the last snapshot has been processed.
			next := await.Rcv(t, client.requests)
			var wantToken []byte
			if tc.want != nil {
				wantToken = tc.want.lastPollToken
			}
			require.Equal(t, wantToken, next.LongPollToken)
			m.lock.Lock()
			got, unchangedDB, unchangedSignal := m.chasmUserData, m.userData, m.userDataChanged
			m.lock.Unlock()
			requireChasmUserData(t, tc.want, got)
			require.Same(t, dbData, unchangedDB)
			require.Equal(t, originalChanged, unchangedSignal)
		})
	}
}

func TestUserDataChasmPollingLifecycle(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		controller := gomock.NewController(t)
		m := createUserDataManager(t, controller, defaultTqmTestOpts(controller))
		m.config.WriteUserDataToChasm = func() bool { return true }
		started, release := make(chan struct{}), make(chan struct{})
		store := persistence.NewMockTaskManager(controller)
		store.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *persistence.GetTaskQueueUserDataRequest) (*persistence.GetTaskQueueUserDataResponse, error) {
				close(started)
				select {
				case <-release:
					return &persistence.GetTaskQueueUserDataResponse{}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})
		m.store = store
		client := &userDataChasmPollClient{requests: make(chan *taskqueuepb.GetTaskQueueUserDataRequest, 1), replies: make(chan userDataChasmPollReply)}
		m.chasmClient = client
		m.Start()
		defer func() { m.Stop(); m.goroGroup.Wait() }()
		await.Rcv(t, started)
		synctest.Wait()
		require.Len(t, client.requests, 1)
		require.True(t, await.Rcv(t, client.requests).WaitNewData)
		close(release)
		synctest.Wait()
		m.Stop()
		m.goroGroup.Wait()
	})
}

func TestUserDataChasmPollingDynamicGate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		controller := gomock.NewController(t)
		m := createUserDataManager(t, controller, defaultTqmTestOpts(controller))
		m.config.GetUserDataMinWaitTime = time.Millisecond
		var enabled atomic.Bool
		checked := make(chan struct{}, 1)
		m.config.WriteUserDataToChasm = func() bool {
			select {
			case checked <- struct{}{}:
			default:
			}
			return enabled.Load()
		}
		client := &userDataChasmPollClient{requests: make(chan *taskqueuepb.GetTaskQueueUserDataRequest, 1), replies: make(chan userDataChasmPollReply)}
		m.chasmClient = client
		m.Start()
		defer func() { m.Stop(); m.goroGroup.Wait() }()
		await.Rcv(t, checked)
		synctest.Wait()
		require.Empty(t, client.requests)
		enabled.Store(true)
		require.True(t, await.Rcv(t, client.requests).WaitNewData)
		await.Rcv(t, checked)
		enabled.Store(false)
		await.Snd(t, client.replies, userDataChasmPollReply{response: &taskqueuepb.GetTaskQueueUserDataResponse{}})
		await.Rcv(t, checked)
		synctest.Wait()
		require.Empty(t, client.requests)
	})
}

func TestUserDataChasmPollingAllPartitions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		queueType enumspb.TaskQueueType
		partition int
		sticky    bool
		unnamed   bool
		commands  bool
		noClient  bool
	}{
		{name: "root workflow", queueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		{name: "child workflow", queueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, partition: 1},
		{name: "root activity", queueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY},
		{name: "child activity", queueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, partition: 1},
		{name: "root Nexus", queueType: enumspb.TASK_QUEUE_TYPE_NEXUS},
		{name: "child Nexus", queueType: enumspb.TASK_QUEUE_TYPE_NEXUS, partition: 1},
		{name: "sticky", queueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, sticky: true},
		{name: "sticky without normal name", queueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, sticky: true, unnamed: true},
		{name: "worker commands", queueType: enumspb.TASK_QUEUE_TYPE_NEXUS, commands: true},
		{name: "missing client", queueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, noClient: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				controller := gomock.NewController(t)
				opts := defaultTqmTestOpts(controller)
				opts.dbq = newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, tc.queueType, tc.partition)
				if tc.sticky {
					name := defaultRootTqID
					if tc.unnamed {
						name = ""
					}
					family := tqid.UnsafeTaskQueueFamily(defaultNamespaceId, name)
					opts.dbq = UnversionedQueueKey(family.TaskQueue(tc.queueType).StickyPartition("sticky-queue"))
				} else if tc.commands {
					opts.dbq = UnversionedQueueKey(opts.dbq.Partition().TaskQueue().WorkerCommandsPartition())
				}
				m := createUserDataManager(t, controller, opts)
				m.config.WriteUserDataToChasm = func() bool { return true }
				if m.store == nil && !tc.unnamed {
					opts.matchingClientMock.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).DoAndReturn(
						func(ctx context.Context, _ *matchingservice.GetTaskQueueUserDataRequest, _ ...grpc.CallOption) (*matchingservice.GetTaskQueueUserDataResponse, error) {
							<-ctx.Done()
							return nil, ctx.Err()
						})
				}
				client := &userDataChasmPollClient{requests: make(chan *taskqueuepb.GetTaskQueueUserDataRequest, 1), replies: make(chan userDataChasmPollReply)}
				if !tc.noClient {
					m.chasmClient = client
				}
				m.Start()
				defer func() { m.Stop(); m.goroGroup.Wait() }()
				synctest.Wait()
				if tc.noClient || tc.unnamed {
					require.Empty(t, client.requests)
					return
				}
				require.Len(t, client.requests, 1)
				protorequire.ProtoEqual(t, &taskqueuepb.GetTaskQueueUserDataRequest{
					NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID, WaitNewData: true,
				}, await.Rcv(t, client.requests))
				m.lock.Lock()
				legacy := common.CloneProto(m.userData)
				legacyChanged := m.userDataChanged
				m.lock.Unlock()
				snapshot := &taskqueuepb.GetTaskQueueUserDataResponse{
					Version: 17, LongPollToken: []byte("chasm-state"),
					PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
						int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {FairnessState: enumsspb.FAIRNESS_STATE_V1},
					},
				}
				await.Snd(t, client.replies, userDataChasmPollReply{response: snapshot})
				synctest.Wait()
				m.lock.Lock()
				cached, legacyAfter, changedAfter := m.chasmUserData, m.userData, m.userDataChanged
				m.lock.Unlock()
				requireChasmUserData(t, &chasmUserData{
					perType: snapshot.PerType, version: 17, lastPollToken: []byte("chasm-state"),
				}, cached)
				require.NotSame(t, snapshot.PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)], cached.perType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)])
				protorequire.ProtoEqual(t, legacy, legacyAfter)
				require.Equal(t, legacyChanged, changedAfter)
			})
		})
	}
}

func TestUserDataChasmMissingChildCanBeCreated(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	m := createUserDataManager(t, controller, defaultTqmTestOpts(controller))
	m.config.GetUserDataMinWaitTime = time.Millisecond
	m.config.GetUserDataRetryPolicy = backoff.NewExponentialRetryPolicy(time.Millisecond).WithExpirationInterval(backoff.NoInterval)
	m.config.WriteUserDataToChasm = func() bool { return true }
	m.chasmUserData = &chasmUserData{version: 2, lastPollToken: []byte("previous")}
	writeClient := NewMockTaskQueueUserDataServiceClient(controller)
	writeClient.EXPECT().UpsertTaskQueueUserData(gomock.Any(), gomock.Any()).Return(&taskqueuepb.UpsertTaskQueueUserDataResponse{Version: 1}, nil)
	client := &userDataChasmPollClient{
		TaskQueueUserDataServiceClient: writeClient,
		requests:                       make(chan *taskqueuepb.GetTaskQueueUserDataRequest), replies: make(chan userDataChasmPollReply),
	}
	m.chasmClient = client
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- m.pollUserDataFromChasm(ctx) }()
	defer func() {
		cancel()
		require.ErrorIs(t, await.Rcv(t, done), context.Canceled)
	}()
	await.Rcv(t, client.requests)
	await.Snd(t, client.replies, userDataChasmPollReply{err: serviceerror.NewNotFound("missing user data")})
	request := await.Rcv(t, client.requests)
	require.Empty(t, request.LongPollToken)
	m.lock.Lock()
	chasmRequest := m.prepareUserDataChasmWriteLocked(userDataChasmTestData(nil))
	m.upsertUserDataToChasmLocked(ctx, chasmRequest, userDataChasmWriteReasonUpdate)
	cachedVersion := m.chasmUserData.version
	m.lock.Unlock()
	require.NotNil(t, chasmRequest)
	require.Zero(t, chasmRequest.ExpectedVersion)
	require.Equal(t, int64(1), cachedVersion)
}
