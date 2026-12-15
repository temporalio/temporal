//go:generate mockgen -package matching -destination user_data_manager_chasm_mock_test.go go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1 TaskQueueUserDataServiceClient

package matching

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	chasmtaskqueuepb "go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testlogger"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

func requireChasmUserData(t *testing.T, want, got *chasmUserData) {
	t.Helper()
	if want == nil {
		require.Nil(t, got)
		return
	}
	require.NotNil(t, got)
	protorequire.ProtoEqual(t, want.clock, got.clock)
	require.Len(t, got.perType, len(want.perType))
	for taskType, wantData := range want.perType {
		gotData, ok := got.perType[taskType]
		require.True(t, ok, "missing user data for task queue type %d", taskType)
		protorequire.ProtoEqual(t, wantData, gotData)
	}
	require.Equal(t, want.version, got.version)
	require.Equal(t, want.lastPollToken, got.lastPollToken)
}

func chasmUserDataWithFairnessWeight(weight float32) *persistencespb.TaskQueueTypeUserData {
	return &persistencespb.TaskQueueTypeUserData{
		Config: &taskqueuepb.TaskQueueConfig{FairnessWeightOverrides: map[string]float32{"tenant": weight}},
	}
}

func TestChasmUserDataCopiesResponse(t *testing.T) {
	t.Parallel()
	response := &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
		Version: 7, Clock: &clockspb.HybridLogicalClock{WallClock: 10}, LongPollToken: []byte("token"),
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): chasmUserDataWithFairnessWeight(1),
		},
	}
	snapshot := newChasmUserData(response)
	want := &chasmUserData{
		version: 7, lastPollToken: []byte("token"),
		clock: &clockspb.HybridLogicalClock{WallClock: 10},
		perType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): chasmUserDataWithFairnessWeight(1),
		},
	}
	requireChasmUserData(t, want, snapshot)
	response.Clock.WallClock = 20
	response.GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetConfig().GetFairnessWeightOverrides()["tenant"] = 2
	response.GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY)] = chasmUserDataWithFairnessWeight(1)
	response.LongPollToken[0] = 'x'
	requireChasmUserData(t, want, snapshot)
}

func TestUserDataCHASMUpsertClock(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		clock *clockspb.HybridLogicalClock
		want  *clockspb.HybridLogicalClock
	}{
		// The synctest clock starts at 2000-01-01 00:00:00 UTC.
		{name: "missing clock uses current time", want: &clockspb.HybridLogicalClock{WallClock: 946684800000}},
		{name: "provided clock is preserved", clock: &clockspb.HybridLogicalClock{WallClock: 20, Version: 3, ClusterId: 7}, want: &clockspb.HybridLogicalClock{WallClock: 20, Version: 3, ClusterId: 7}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client := NewMockTaskQueueUserDataServiceClient(gomock.NewController(t))
				manager := &userDataManagerImpl{chasmClient: client, metricsHandler: metrics.NoopMetricsHandler}
				perType := map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): chasmUserDataWithFairnessWeight(1),
				}
				request := &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{Clock: tc.clock, ExpectedVersion: 3, PerType: perType}
				originalRequest := common.CloneProto(request)
				var sentRequest *chasmtaskqueuepb.UpsertTaskQueueUserDataRequest
				client.EXPECT().UpsertTaskQueueUserData(gomock.Any(), protomock.Eq(&chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
					Clock: tc.want, ExpectedVersion: 3, PerType: perType,
				})).Do(func(_ context.Context, req *chasmtaskqueuepb.UpsertTaskQueueUserDataRequest, _ ...grpc.CallOption) {
					sentRequest = req
				}).Return(&chasmtaskqueuepb.UpsertTaskQueueUserDataResponse{Version: 4}, nil)

				manager.upsertUserDataToChasmLocked(t.Context(), request, userDataChasmWriteReasonUpdate)

				requireChasmUserData(t, &chasmUserData{clock: tc.want, perType: perType, version: 4}, manager.chasmUserData)
				protorequire.ProtoEqual(t, originalRequest, request)
				require.NotSame(t, sentRequest.GetClock(), manager.chasmUserData.clock)
			})
		})
	}
}

func TestUserDataCHASMUpsertUpdatesCache(t *testing.T) {
	t.Parallel()
	initial := &chasmUserData{
		version: 3, lastPollToken: []byte("previous-state"),
		clock: &clockspb.HybridLogicalClock{WallClock: 10},
		perType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): chasmUserDataWithFairnessWeight(1),
			int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): chasmUserDataWithFairnessWeight(1),
			int32(enumspb.TASK_QUEUE_TYPE_NEXUS):    chasmUserDataWithFairnessWeight(1),
		},
	}
	client := NewMockTaskQueueUserDataServiceClient(gomock.NewController(t))
	manager := &userDataManagerImpl{
		chasmClient: client, chasmUserData: initial, metricsHandler: metrics.NoopMetricsHandler,
		partition: newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 0).Partition(),
		config:    &taskQueueConfig{WriteUserDataToChasm: func() bool { return true }},
	}
	request := &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
		ExpectedVersion: 3, Clock: &clockspb.HybridLogicalClock{WallClock: 20},
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): nil,
			int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): chasmUserDataWithFairnessWeight(2),
			int32(enumspb.TASK_QUEUE_TYPE_NEXUS):    {},
		},
	}
	client.EXPECT().UpsertTaskQueueUserData(gomock.Any(), protomock.Eq(request)).Return(&chasmtaskqueuepb.UpsertTaskQueueUserDataResponse{Version: 4}, nil)
	manager.upsertUserDataToChasmLocked(t.Context(), request, userDataChasmWriteReasonUpdate)
	want := &chasmUserData{
		version: 4, lastPollToken: []byte("previous-state"),
		clock: &clockspb.HybridLogicalClock{WallClock: 20},
		perType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): chasmUserDataWithFairnessWeight(1),
			int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): chasmUserDataWithFairnessWeight(2),
			int32(enumspb.TASK_QUEUE_TYPE_NEXUS):    chasmUserDataWithFairnessWeight(1),
		},
	}
	requireChasmUserData(t, want, manager.chasmUserData)
	require.NotSame(t, initial, manager.chasmUserData)
	request.Clock.WallClock = 30
	request.GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY)].GetConfig().GetFairnessWeightOverrides()["tenant"] = 1
	requireChasmUserData(t, want, manager.chasmUserData)
	require.Equal(t, int64(10), initial.clock.WallClock)
	protorequire.ProtoEqual(t, chasmUserDataWithFairnessWeight(1), initial.perType[int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY)])

	client.EXPECT().UpsertTaskQueueUserData(gomock.Any(), protomock.Eq(&chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
		NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID, ExpectedVersion: 4, Clock: request.Clock, PerType: request.PerType,
	})).Return(&chasmtaskqueuepb.UpsertTaskQueueUserDataResponse{Version: 5}, nil)
	next := manager.prepareUserDataChasmWriteLocked(&persistencespb.TaskQueueUserData{Clock: request.Clock, PerType: request.PerType})
	manager.upsertUserDataToChasmLocked(t.Context(), next, userDataChasmWriteReasonUpdate)
	require.Equal(t, int64(5), manager.chasmUserData.version)
}

func TestUserDataCHASMCreateInitializesCache(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"missing", "recreated"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client := NewMockTaskQueueUserDataServiceClient(gomock.NewController(t))
			manager := &userDataManagerImpl{chasmClient: client, metricsHandler: metrics.NoopMetricsHandler}
			if name == "recreated" {
				manager.chasmUserData = &chasmUserData{
					version: 9, lastPollToken: []byte("old-execution"),
					perType: map[int32]*persistencespb.TaskQueueTypeUserData{int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): chasmUserDataWithFairnessWeight(1)},
				}
			}
			request := &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
				Clock: &clockspb.HybridLogicalClock{WallClock: 20},
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): chasmUserDataWithFairnessWeight(2),
					int32(enumspb.TASK_QUEUE_TYPE_NEXUS):    {},
				},
			}
			client.EXPECT().UpsertTaskQueueUserData(gomock.Any(), protomock.Eq(request)).Return(&chasmtaskqueuepb.UpsertTaskQueueUserDataResponse{Version: 1}, nil)
			manager.upsertUserDataToChasmLocked(t.Context(), request, userDataChasmWriteReasonMissing)
			requireChasmUserData(t, &chasmUserData{
				version: 1,
				clock:   &clockspb.HybridLogicalClock{WallClock: 20},
				perType: map[int32]*persistencespb.TaskQueueTypeUserData{int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): chasmUserDataWithFairnessWeight(2)},
			}, manager.chasmUserData)
		})
	}
}

func TestUserDataCHASMFailedUpsertKeepsCache(t *testing.T) {
	t.Parallel()
	for _, writeErr := range []error{serviceerror.NewFailedPrecondition("conflict"), serviceerror.NewUnavailable("unavailable")} {
		t.Run(writeErr.Error(), func(t *testing.T) {
			t.Parallel()
			client := NewMockTaskQueueUserDataServiceClient(gomock.NewController(t))
			initial := &chasmUserData{clock: &clockspb.HybridLogicalClock{WallClock: 10}, version: 3}
			manager := &userDataManagerImpl{chasmClient: client, chasmUserData: initial, metricsHandler: metrics.NoopMetricsHandler, logger: log.NewTestLogger()}
			request := &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
				ExpectedVersion: 3, Clock: &clockspb.HybridLogicalClock{WallClock: 20},
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): chasmUserDataWithFairnessWeight(2)},
			}
			client.EXPECT().UpsertTaskQueueUserData(gomock.Any(), protomock.Eq(request)).Return(nil, writeErr)
			manager.upsertUserDataToChasmLocked(t.Context(), request, userDataChasmWriteReasonUpdate)
			require.Same(t, initial, manager.chasmUserData)
			requireChasmUserData(t, &chasmUserData{clock: &clockspb.HybridLogicalClock{WallClock: 10}, version: 3}, manager.chasmUserData)
		})
	}
}

func TestUserDataCHASMWriteConflictDoesNotFailDBUpdate(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	client := NewMockTaskQueueUserDataServiceClient(controller)
	matchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
	initial := &chasmUserData{clock: &clockspb.HybridLogicalClock{WallClock: 10}, version: 3}
	updatedData := userDataChasmTestData(&clockspb.HybridLogicalClock{WallClock: 20})
	manager := &userDataManagerImpl{
		matchingClient: matchingClient, chasmClient: client, chasmUserData: initial,
		metricsHandler: metrics.NoopMetricsHandler,
		partition:      newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 0).Partition(),
		config:         &taskQueueConfig{WriteUserDataToChasm: func() bool { return true }},
		logger:         log.NewTestLogger(), userDataChanged: make(chan struct{}),
		userData: &persistencespb.VersionedTaskQueueUserData{Version: 874, Data: &persistencespb.TaskQueueUserData{Clock: &clockspb.HybridLogicalClock{WallClock: 10}}},
	}
	gomock.InOrder(
		matchingClient.EXPECT().UpdateTaskQueueUserData(gomock.Any(), protomock.Eq(&matchingservice.UpdateTaskQueueUserDataRequest{
			NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID,
			UserData: &persistencespb.VersionedTaskQueueUserData{Version: 874, Data: updatedData},
		})).Return(&matchingservice.UpdateTaskQueueUserDataResponse{}, nil),
		client.EXPECT().UpsertTaskQueueUserData(gomock.Any(), protomock.Eq(&chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
			NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID, ExpectedVersion: 3, Clock: updatedData.Clock, PerType: updatedData.PerType,
		})).Return(nil, serviceerror.NewFailedPrecondition("version changed")),
	)
	updated, _, err := manager.updateUserData(t.Context(), func(*persistencespb.TaskQueueUserData) (*persistencespb.TaskQueueUserData, bool, error) {
		return updatedData, false, nil
	}, UserDataUpdateOptions{})
	require.NoError(t, err)
	protorequire.ProtoEqual(t, &persistencespb.VersionedTaskQueueUserData{Version: 875, Data: updatedData}, updated)
	protorequire.ProtoEqual(t, updated, manager.userData)
	require.Same(t, initial, manager.chasmUserData)
}

func TestUserDataCHASMUpdateUsesCachedCHASMVersion(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		chasmClock   *clockspb.HybridLogicalClock
		writeErr     error
		expectWrite  bool
		expectCreate bool
	}{
		{name: "existing", chasmClock: &clockspb.HybridLogicalClock{WallClock: 10}, expectWrite: true},
		{name: "same clock", chasmClock: &clockspb.HybridLogicalClock{WallClock: 20}, expectWrite: true},
		{name: "missing cache", expectWrite: true, expectCreate: true},
		{name: "CHASM newer", chasmClock: &clockspb.HybridLogicalClock{WallClock: 30}},
		{name: "CAS failed", chasmClock: &clockspb.HybridLogicalClock{WallClock: 10}, writeErr: serviceerror.NewFailedPrecondition("conflict"), expectWrite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := NewMockTaskQueueUserDataServiceClient(gomock.NewController(t))
			var cachedUserData *chasmUserData
			expectedVersion := int64(3)
			if tc.expectCreate {
				expectedVersion = 0
			} else {
				cachedUserData = &chasmUserData{clock: tc.chasmClock, version: 3}
			}
			manager := &userDataManagerImpl{
				chasmClient: client, chasmUserData: cachedUserData, metricsHandler: metrics.NoopMetricsHandler,
				partition: newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 0).Partition(),
				config:    &taskQueueConfig{WriteUserDataToChasm: func() bool { return true }}, logger: log.NewTestLogger(),
			}
			data := userDataChasmTestData(&clockspb.HybridLogicalClock{WallClock: 20})
			if tc.expectWrite {
				call := client.EXPECT().UpsertTaskQueueUserData(gomock.Any(), protomock.Eq(&chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
					NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID, PerType: data.PerType, Clock: data.Clock, ExpectedVersion: expectedVersion,
				}))
				if tc.writeErr != nil {
					call.Return(nil, tc.writeErr)
				} else if tc.expectCreate {
					call.Return(&chasmtaskqueuepb.UpsertTaskQueueUserDataResponse{Version: 1}, nil)
				} else {
					call.Return(&chasmtaskqueuepb.UpsertTaskQueueUserDataResponse{Version: 4}, nil)
				}
			}
			manager.upsertUserDataToChasmLocked(t.Context(), manager.prepareUserDataChasmWriteLocked(data), userDataChasmWriteReasonUpdate)
		})
	}
}

func TestUserDataCHASMSeedUsesVersionCAS(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		dbClock     *clockspb.HybridLogicalClock
		chasmClock  *clockspb.HybridLogicalClock
		missing     bool
		expectWrite bool
	}{
		{name: "DB newer", dbClock: &clockspb.HybridLogicalClock{WallClock: 20}, chasmClock: &clockspb.HybridLogicalClock{WallClock: 10}, expectWrite: true},
		{name: "CHASM clock missing", dbClock: &clockspb.HybridLogicalClock{WallClock: 20}, expectWrite: true},
		{name: "equal clocks", dbClock: &clockspb.HybridLogicalClock{WallClock: 20}, chasmClock: &clockspb.HybridLogicalClock{WallClock: 20}},
		{name: "DB older", dbClock: &clockspb.HybridLogicalClock{WallClock: 10}, chasmClock: &clockspb.HybridLogicalClock{WallClock: 20}},
		{name: "DB clock missing", chasmClock: &clockspb.HybridLogicalClock{WallClock: 20}},
		{name: "CHASM missing", dbClock: &clockspb.HybridLogicalClock{WallClock: 20}, missing: true, expectWrite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := NewMockTaskQueueUserDataServiceClient(gomock.NewController(t))
			response := &chasmtaskqueuepb.GetTaskQueueUserDataResponse{Version: 3, Clock: tc.chasmClock, PerType: userDataChasmTestData(tc.chasmClock).PerType}
			readCall := client.EXPECT().GetTaskQueueUserData(gomock.Any(), protomock.Eq(&chasmtaskqueuepb.GetTaskQueueUserDataRequest{NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID}))
			expectedVersion, returnedVersion := int64(3), int64(4)
			if tc.missing {
				readCall.Return(nil, serviceerror.NewNotFound("missing"))
				expectedVersion, returnedVersion = 0, 1
			} else {
				readCall.Return(response, nil)
			}
			manager := &userDataManagerImpl{
				chasmClient: client, metricsHandler: metrics.NoopMetricsHandler,
				partition: newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 0).Partition(),
				config:    &taskQueueConfig{WriteUserDataToChasm: func() bool { return true }}, logger: log.NewTestLogger(),
			}
			data := userDataChasmTestData(tc.dbClock)
			want := &chasmUserData{version: 3, clock: tc.chasmClock, perType: response.PerType}
			if tc.expectWrite {
				client.EXPECT().UpsertTaskQueueUserData(gomock.Any(), protomock.Eq(&chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
					NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID, ExpectedVersion: expectedVersion, PerType: data.PerType, Clock: data.Clock,
				})).After(readCall).Return(&chasmtaskqueuepb.UpsertTaskQueueUserDataResponse{Version: returnedVersion}, nil)
				want = &chasmUserData{clock: data.Clock, perType: data.PerType, version: returnedVersion}
			}
			manager.seedUserDataToChasmLocked(t.Context(), &persistencespb.VersionedTaskQueueUserData{Version: 875, Data: data})
			requireChasmUserData(t, want, manager.chasmUserData)
		})
	}
}

func userDataChasmTestData(clock *clockspb.HybridLogicalClock) *persistencespb.TaskQueueUserData {
	return &persistencespb.TaskQueueUserData{
		Clock: clock,
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {DeploymentData: &persistencespb.DeploymentData{}},
		},
	}
}

func TestUserDataCHASMLoadBootstrap(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name         string
		emptyDB      bool
		missingDB    bool
		disabled     bool
		missingChasm bool
		emptyChasm   bool
		chasmClock   *clockspb.HybridLogicalClock
		readErr      error
		writeErr     error
		wantRead     bool
		wantWrite    bool
		warnings     []string
	}{
		{name: "missing DB", missingDB: true},
		{name: "empty DB", emptyDB: true},
		{name: "disabled", disabled: true},
		{name: "missing CHASM", missingChasm: true, wantRead: true, wantWrite: true},
		{name: "NotFound with response", readErr: serviceerror.NewNotFound("missing"), wantRead: true, wantWrite: true},
		{name: "empty CHASM", emptyChasm: true, chasmClock: &clockspb.HybridLogicalClock{WallClock: 30}, wantRead: true, wantWrite: true, warnings: []string{"task queue user data in CHASM is missing clock or per-type data"}},
		{name: "empty CHASM with older clock", emptyChasm: true, chasmClock: &clockspb.HybridLogicalClock{WallClock: 10}, wantRead: true, wantWrite: true, warnings: []string{"task queue user data in CHASM is missing clock or per-type data", "task queue user data clock in db is newer than CHASM"}},
		{name: "DB newer", chasmClock: &clockspb.HybridLogicalClock{WallClock: 10}, wantRead: true, wantWrite: true, warnings: []string{"task queue user data clock in db is newer than CHASM"}},
		{name: "equal clocks", chasmClock: &clockspb.HybridLogicalClock{WallClock: 20}, wantRead: true},
		{name: "CHASM newer", chasmClock: &clockspb.HybridLogicalClock{WallClock: 30}, wantRead: true, warnings: []string{"task queue user data clock in db is older than CHASM, skipping update"}},
		{name: "CHASM clock missing", wantRead: true, wantWrite: true, warnings: []string{"task queue user data in CHASM is missing clock or per-type data", "task queue user data clock in db is newer than CHASM"}},
		{name: "read fails", readErr: serviceerror.NewUnavailable("unavailable"), wantRead: true},
		{name: "write fails", missingChasm: true, writeErr: serviceerror.NewUnavailable("unavailable"), wantRead: true, wantWrite: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			db := &persistencespb.VersionedTaskQueueUserData{Version: 875, Data: userDataChasmTestData(&clockspb.HybridLogicalClock{WallClock: 20})}
			if testCase.emptyDB {
				db.Data = &persistencespb.TaskQueueUserData{}
			}
			store := persistence.NewMockTaskManager(gomock.NewController(t))
			if testCase.missingDB {
				db = nil
				store.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("missing"))
			} else {
				store.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).Return(&persistence.GetTaskQueueUserDataResponse{UserData: db}, nil)
			}
			client := NewMockTaskQueueUserDataServiceClient(gomock.NewController(t))
			chasmResponse := &chasmtaskqueuepb.GetTaskQueueUserDataResponse{Version: 3, Clock: testCase.chasmClock, PerType: userDataChasmTestData(testCase.chasmClock).PerType}
			readErr := testCase.readErr
			if testCase.emptyChasm {
				chasmResponse.PerType = map[int32]*persistencespb.TaskQueueTypeUserData{}
			}
			if testCase.missingChasm {
				chasmResponse = nil
				readErr = serviceerror.NewNotFound("missing")
			}
			if testCase.wantRead {
				client.EXPECT().GetTaskQueueUserData(gomock.Any(), protomock.Eq(&chasmtaskqueuepb.GetTaskQueueUserDataRequest{
					NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID,
				})).Return(chasmResponse, readErr)
			}
			if testCase.wantWrite {
				expectedVersion, returnedVersion := int64(3), int64(4)
				if common.IsNotFoundError(readErr) {
					expectedVersion, returnedVersion = 0, 1
				}
				call := client.EXPECT().UpsertTaskQueueUserData(gomock.Any(), protomock.Eq(&chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
					NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID, ExpectedVersion: expectedVersion, PerType: db.Data.PerType, Clock: db.Data.Clock,
				}))
				if testCase.writeErr != nil {
					call.Return(nil, testCase.writeErr)
				} else {
					call.Return(&chasmtaskqueuepb.UpsertTaskQueueUserDataResponse{Version: returnedVersion}, nil)
				}
			}
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			t.Cleanup(func() { metricsHandler.StopCapture(capture) })
			logger := testlogger.NewTestLogger(t, testlogger.FailOnExpectedErrorOnly)
			logs := logger.StartCapture()
			manager := &userDataManagerImpl{
				store:          store,
				chasmClient:    client,
				metricsHandler: metricsHandler,
				partition:      newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 0).Partition(),
				config:         &taskQueueConfig{WriteUserDataToChasm: func() bool { return !testCase.disabled }},
				logger:         logger, userDataChanged: make(chan struct{}),
			}
			require.NoError(t, manager.loadUserDataFromDB(t.Context()))
			protorequire.ProtoEqual(t, db, manager.userData)
			readings := capture.SnapshotMetric("task_queue_user_data_chasm_read_outcomes")
			writes := capture.SnapshotMetric("task_queue_user_data_chasm_write_outcomes")
			if testCase.wantRead {
				require.Len(t, readings, 1)
				outcome := "success"
				if common.IsNotFoundError(readErr) {
					outcome = "not_found"
				} else if testCase.readErr != nil {
					outcome = "error"
				}
				require.Equal(t, outcome, readings[0].Tags["outcome"])
			} else {
				require.Empty(t, readings)
			}
			if testCase.wantWrite {
				require.Len(t, writes, 1)
				reason := "db_clock_newer"
				if common.IsNotFoundError(readErr) || testCase.emptyChasm {
					reason = "missing_user_data"
				}
				outcome := "success"
				if testCase.writeErr != nil {
					outcome = "error"
				}
				require.Equal(t, reason, writes[0].Tags["reason"])
				require.Equal(t, outcome, writes[0].Tags["outcome"])
			} else {
				require.Empty(t, writes)
			}
			warningCount := 0
			for _, record := range logs.Snapshot() {
				if record.Level == testlogger.Warn {
					warningCount++
				}
			}
			require.Equal(t, len(testCase.warnings), warningCount)
			for _, warning := range testCase.warnings {
				logs.RequireContains(t, testlogger.CapturedLogPattern{
					Level: testlogger.Warn, Message: warning,
					Tags: map[string]any{
						"userdata.clock":             testCase.chasmClock,
						"db.clock":                   db.GetData().GetClock(),
						"userdata.version":           int64(3),
						"db.version":                 int64(875),
						"db-task-queue-user-data":    db.GetData(),
						"chasm-task-queue-user-data": chasmResponse,
					},
				})
			}
		})
	}
}
