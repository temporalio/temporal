package matching

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	clockspb "go.temporal.io/server/api/clock/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	chasmtaskqueuepb "go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testlogger"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

// userDataChasmTestClient returns a canned CHASM read and records the writes the mirror sends. It does
// not model History: it keeps no state and applies no version check, so tests built on it can only
// check what the mirror decides and sends. The functional tests cover History's side.
type userDataChasmTestClient struct {
	chasmtaskqueuepb.TaskQueueUserDataServiceClient

	mu            sync.Mutex
	response      *chasmtaskqueuepb.GetTaskQueueUserDataResponse // nil reads as NotFound
	readErr       error
	writeErrs     []error // returned by successive writes
	writeRequests []*chasmtaskqueuepb.UpsertTaskQueueUserDataRequest
	writeTimes    []time.Time
	readCalls     int
	// When a release channel is set, each call of that kind reports on its entered channel and
	// waits until the release channel is closed.
	readEntered, readRelease   chan struct{}
	writeEntered, writeRelease chan struct{}
	// afterRead, when set, runs after a read returns and before the matching write.
	afterRead func(*userDataChasmTestClient)
}

func holdCall(ctx context.Context, entered, release chan struct{}) error {
	if release == nil {
		return nil
	}
	entered <- struct{}{}
	select {
	case <-release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *userDataChasmTestClient) GetTaskQueueUserData(ctx context.Context, _ *chasmtaskqueuepb.GetTaskQueueUserDataRequest, _ ...grpc.CallOption) (*chasmtaskqueuepb.GetTaskQueueUserDataResponse, error) {
	if err := holdCall(ctx, c.readEntered, c.readRelease); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readCalls++
	if c.readErr != nil {
		return nil, c.readErr
	}
	if c.response == nil {
		return nil, serviceerror.NewNotFound("missing")
	}
	response := common.CloneProto(c.response)
	if c.afterRead != nil {
		c.afterRead(c)
	}
	return response, nil
}

func (c *userDataChasmTestClient) UpsertTaskQueueUserData(ctx context.Context, req *chasmtaskqueuepb.UpsertTaskQueueUserDataRequest, _ ...grpc.CallOption) (*chasmtaskqueuepb.UpsertTaskQueueUserDataResponse, error) {
	if err := holdCall(ctx, c.writeEntered, c.writeRelease); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writeRequests = append(c.writeRequests, req)
	c.writeTimes = append(c.writeTimes, time.Now())
	if len(c.writeErrs) > 0 {
		err := c.writeErrs[0]
		c.writeErrs = c.writeErrs[1:]
		if err != nil {
			return nil, err
		}
	}
	return &chasmtaskqueuepb.UpsertTaskQueueUserDataResponse{}, nil
}

// calls returns the number of reads and the writes sent so far.
func (c *userDataChasmTestClient) calls() (readCalls int, writes []*chasmtaskqueuepb.UpsertTaskQueueUserDataRequest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readCalls, slices.Clone(c.writeRequests)
}

func userDataChasmTestData(clock *clockspb.HybridLogicalClock) *persistencespb.TaskQueueUserData {
	return &persistencespb.TaskQueueUserData{
		Clock: clock,
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {DeploymentData: &persistencespb.DeploymentData{}},
		},
	}
}

// userDataChasmTestDataWithVersion differs from userDataChasmTestData by one deployment version.
func userDataChasmTestDataWithVersion(clock *clockspb.HybridLogicalClock) *persistencespb.TaskQueueUserData {
	data := userDataChasmTestData(clock)
	data.PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].DeploymentData.DeploymentsData = map[string]*persistencespb.WorkerDeploymentData{
		"deployment": {Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{"build-1": {RevisionNumber: 1}}},
	}
	return data
}

func userDataChasmTestClock(wallClock int64) *clockspb.HybridLogicalClock {
	return &clockspb.HybridLogicalClock{WallClock: wallClock}
}

const userDataChasmTestCluster = "active"

// newUserDataChasmTestRegistry returns a global namespace whose active cluster is activeCluster().
func newUserDataChasmTestRegistry(t *testing.T, activeCluster func() string) namespace.Registry {
	t.Helper()
	registry := namespace.NewMockRegistry(gomock.NewController(t))
	registry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("test-namespace"), nil).AnyTimes()
	registry.EXPECT().GetNamespaceByID(gomock.Any()).DoAndReturn(func(namespace.ID) (*namespace.Namespace, error) {
		return namespace.NewGlobalNamespaceForTest(
			&persistencespb.NamespaceInfo{Id: defaultNamespaceId, Name: "test-namespace"},
			nil,
			&persistencespb.NamespaceReplicationConfig{ActiveClusterName: activeCluster(), Clusters: []string{userDataChasmTestCluster, "standby"}},
			1,
		), nil
	}).AnyTimes()
	return registry
}

func newUserDataChasmTestManager(t *testing.T, client *userDataChasmTestClient) *userDataManagerImpl {
	t.Helper()
	return &userDataManagerImpl{
		namespaceRegistry: newUserDataChasmTestRegistry(t, func() string { return userDataChasmTestCluster }),
		currentCluster:    userDataChasmTestCluster,
		chasmClient:       client,
		metricsHandler:    metrics.NoopMetricsHandler,
		partition:         newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 0).Partition(),
		config: &taskQueueConfig{
			WriteUserDataToChasm: func() bool { return true },
			GetUserDataRefresh:   func() time.Duration { return time.Minute },
		},
		logger:             log.NewTestLogger(),
		userDataChanged:    make(chan struct{}),
		chasmMirrorPending: make(chan struct{}, 1),
	}
}

func TestUserDataCHASMMirror(t *testing.T) {
	t.Parallel()
	clock := userDataChasmTestClock
	changed := func(clock *clockspb.HybridLogicalClock) *persistencespb.TaskQueueUserData {
		return userDataChasmTestDataWithVersion(clock)
	}
	for _, testCase := range []struct {
		name   string
		legacy *persistencespb.TaskQueueUserData
		chasm  *persistencespb.TaskQueueUserData // nil when CHASM has no user data
		// dbVersion is the legacy version in the DB when the pass checks it; zero means unchecked.
		dbVersion int64
		// confirmed means this owner already mirrored the legacy version.
		confirmed   bool
		readErr     error
		writeErr    error
		wantOutcome string // empty when no pass is recorded
		wantWrite   bool
		wantErr     bool
		warning     string
	}{
		{name: "nothing to migrate", legacy: &persistencespb.TaskQueueUserData{Clock: clock(20)}},
		{name: "CHASM missing", legacy: userDataChasmTestData(clock(20)), wantOutcome: "wrote_missing", wantWrite: true},
		{name: "CHASM empty with older clock", legacy: userDataChasmTestData(clock(20)), chasm: &persistencespb.TaskQueueUserData{Clock: clock(10)}, wantOutcome: "wrote_missing", wantWrite: true},
		{
			name: "CHASM empty with newer clock", legacy: userDataChasmTestData(clock(20)), chasm: &persistencespb.TaskQueueUserData{Clock: clock(30)},
			wantOutcome: "chasm_newer", warning: "task queue user data clock in db is older than CHASM",
		},
		{name: "DB newer", legacy: userDataChasmTestData(clock(20)), chasm: userDataChasmTestData(clock(10)), wantOutcome: "wrote_db_newer", wantWrite: true},
		{name: "CHASM clock missing", legacy: userDataChasmTestData(clock(20)), chasm: userDataChasmTestData(nil), wantOutcome: "wrote_db_newer", wantWrite: true},
		{name: "same data already confirmed", legacy: userDataChasmTestData(clock(20)), chasm: userDataChasmTestData(clock(20)), confirmed: true, wantOutcome: "in_sync"},
		{name: "same data not yet confirmed", legacy: userDataChasmTestData(clock(20)), chasm: userDataChasmTestData(clock(20)), wantOutcome: "wrote_fence", wantWrite: true},
		{
			name: "CHASM empty with the same clock", legacy: userDataChasmTestData(clock(20)), chasm: &persistencespb.TaskQueueUserData{Clock: clock(20)}, dbVersion: 875,
			wantOutcome: "wrote_same_clock", wantWrite: true, warning: "task queue user data in db differs from CHASM with the same clock",
		},
		{
			name: "CHASM empty with the same clock from a stale owner", legacy: userDataChasmTestData(clock(20)), chasm: &persistencespb.TaskQueueUserData{Clock: clock(20)}, dbVersion: 876,
			wantOutcome: "legacy_stale",
		},
		{
			name: "same clock with a data change", legacy: changed(clock(20)), chasm: userDataChasmTestData(clock(20)), dbVersion: 875,
			wantOutcome: "wrote_same_clock", wantWrite: true, warning: "task queue user data in db differs from CHASM with the same clock",
		},
		{
			// A newer owner has written the DB, so this owner's same-clock data may be stale.
			name: "same clock from a stale owner", legacy: changed(clock(20)), chasm: userDataChasmTestData(clock(20)), dbVersion: 876,
			wantOutcome: "legacy_stale",
		},
		{
			name: "CHASM newer", legacy: userDataChasmTestData(clock(10)), chasm: userDataChasmTestData(clock(20)),
			wantOutcome: "chasm_newer", warning: "task queue user data clock in db is older than CHASM",
		},
		{
			name: "DB clock missing", legacy: userDataChasmTestData(nil), chasm: userDataChasmTestData(clock(20)),
			wantOutcome: "chasm_newer", warning: "task queue user data clock in db is older than CHASM",
		},
		{name: "read fails", legacy: userDataChasmTestData(clock(20)), readErr: serviceerror.NewUnavailable("unavailable"), wantOutcome: "error", wantErr: true},
		{name: "write fails", legacy: userDataChasmTestData(clock(20)), writeErr: serviceerror.NewUnavailable("unavailable"), wantOutcome: "error", wantWrite: true, wantErr: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			client := &userDataChasmTestClient{readErr: testCase.readErr, writeErrs: []error{testCase.writeErr}}
			if testCase.chasm != nil {
				client.response = &chasmtaskqueuepb.GetTaskQueueUserDataResponse{Version: 3, PerType: testCase.chasm.PerType, Clock: testCase.chasm.Clock}
			}
			manager := newUserDataChasmTestManager(t, client)
			if testCase.confirmed {
				manager.chasmMirroredVersion.Store(875)
			}
			store := persistence.NewMockTaskManager(gomock.NewController(t))
			if testCase.dbVersion != 0 {
				store.EXPECT().GetTaskQueueUserData(gomock.Any(), gomock.Any()).Return(&persistence.GetTaskQueueUserDataResponse{
					UserData: &persistencespb.VersionedTaskQueueUserData{Version: testCase.dbVersion},
				}, nil)
			}
			manager.store = store
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			t.Cleanup(func() { metricsHandler.StopCapture(capture) })
			manager.metricsHandler = metricsHandler
			logger := testlogger.NewTestLogger(t, testlogger.FailOnExpectedErrorOnly)
			logs := logger.StartCapture()
			manager.logger = logger

			err := manager.mirrorUserDataToChasm(context.Background(), &persistencespb.VersionedTaskQueueUserData{Version: 875, Data: testCase.legacy})

			if testCase.wantErr {
				require.Error(t, err)
				require.Zero(t, manager.chasmMirroredVersion.Load())
			} else {
				require.NoError(t, err)
				require.Equal(t, int64(875), manager.chasmMirroredVersion.Load())
			}
			passes := capture.SnapshotMetric("task_queue_user_data_chasm_mirror_outcomes")
			if testCase.wantOutcome == "" {
				require.Empty(t, passes)
			} else {
				require.Len(t, passes, 1)
				require.Equal(t, testCase.wantOutcome, passes[0].Tags["outcome"])
			}
			_, writes := client.calls()
			if !testCase.wantWrite {
				require.Empty(t, writes)
			} else {
				require.Len(t, writes, 1)
				expectedVersion := int64(0)
				if testCase.chasm != nil {
					expectedVersion = 3
				}
				protorequire.ProtoEqual(t, &chasmtaskqueuepb.UpsertTaskQueueUserDataRequest{
					NamespaceId: defaultNamespaceId, TaskQueue: defaultRootTqID, ExpectedVersion: expectedVersion,
					PerType: testCase.legacy.PerType, Clock: testCase.legacy.Clock,
				}, writes[0])
				require.NotSame(t, testCase.legacy.Clock, writes[0].Clock)
			}
			if testCase.warning != "" {
				logs.RequireContains(t, testlogger.CapturedLogPattern{
					Level: testlogger.Warn, Message: testCase.warning,
					Tags: map[string]any{"db-task-queue-user-data": testlogger.AnyTagValue, "chasm-task-queue-user-data": testlogger.AnyTagValue},
				})
			}
		})
	}
}

// A slow CHASM must not delay queue readiness, legacy writes or cached reads, and the mirror must
// catch up to the latest legacy data once CHASM responds. This runs the production start path.
func TestUserDataCHASMMirrorRunsOffLegacyPath(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	opts := defaultTqmTestOpts(controller)
	opts.dbq = newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 0)
	opts.matchingClientMock.EXPECT().UpdateTaskQueueUserData(gomock.Any(), gomock.Any()).Return(&matchingservice.UpdateTaskQueueUserDataResponse{}, nil).Times(2)
	manager := createUserDataManager(t, controller, opts)
	require.NoError(t, manager.store.UpdateTaskQueueUserData(context.Background(), &persistence.UpdateTaskQueueUserDataRequest{
		NamespaceID: defaultNamespaceId,
		Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
			defaultRootTqID: {UserData: &persistencespb.VersionedTaskQueueUserData{Data: userDataChasmTestData(userDataChasmTestClock(20))}},
		},
	}))
	client := &userDataChasmTestClient{
		readEntered: make(chan struct{}, 10), readRelease: make(chan struct{}),
		writeEntered: make(chan struct{}, 10), writeRelease: make(chan struct{}),
	}
	manager.chasmClient = client
	manager.namespaceRegistry = newUserDataChasmTestRegistry(t, func() string { return userDataChasmTestCluster })
	manager.currentCluster = userDataChasmTestCluster
	manager.config.WriteUserDataToChasm = func() bool { return true }
	manager.config.GetUserDataInitialRefresh = time.Hour

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	waitFor := func(entered chan struct{}, what string) {
		select {
		case <-entered:
		case <-ctx.Done():
			require.FailNow(t, "mirror did not "+what)
		}
	}
	// A deadline shorter than any held CHASM call shows the legacy path does not wait for CHASM.
	legacyCtx, legacyCancel := context.WithTimeout(ctx, time.Second)
	defer legacyCancel()
	update := func(wallClock int64) *persistencespb.VersionedTaskQueueUserData {
		_, err := manager.UpdateUserData(legacyCtx, UserDataUpdateOptions{}, func(*persistencespb.TaskQueueUserData) (*persistencespb.TaskQueueUserData, bool, error) {
			return userDataChasmTestData(userDataChasmTestClock(wallClock)), false, nil
		})
		require.NoError(t, err)
		cached, _, err := manager.GetUserData()
		require.NoError(t, err)
		require.Equal(t, wallClock, cached.GetData().GetClock().GetWallClock())
		return cached
	}

	manager.Start()
	defer func() {
		manager.Stop()
		manager.goroGroup.Wait()
	}()
	waitFor(client.readEntered, "read CHASM after the load")
	// The queue is ready and accepts writes while the CHASM read is held.
	require.NoError(t, manager.WaitUntilInitialized(legacyCtx))
	update(30)

	// The load's pass reaches its write, which is also held. Writes and cached reads still proceed.
	close(client.readRelease)
	waitFor(client.writeEntered, "write CHASM after the load")
	latest := update(40)
	require.NoError(t, legacyCtx.Err())

	// The load's pass writes the loaded data, then one more pass covers both updates.
	close(client.writeRelease)
	await.RequireTrue(t, func() bool { return manager.chasmMirroredVersion.Load() == latest.GetVersion() }, 5*time.Second, 10*time.Millisecond)
	readCalls, writes := client.calls()
	require.Equal(t, 2, readCalls)
	require.Len(t, writes, 2)
	protorequire.ProtoEqual(t, latest.Data.PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)], writes[1].PerType[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)])
	protorequire.ProtoEqual(t, latest.Data.Clock, writes[1].Clock)
}

func TestUserDataCHASMMirrorRetriesFailedPass(t *testing.T) {
	t.Parallel()
	client := &userDataChasmTestClient{writeErrs: []error{serviceerror.NewUnavailable("unavailable")}}
	manager := newUserDataChasmTestManager(t, client)
	manager.store = persistence.NewMockTaskManager(gomock.NewController(t))
	legacy := &persistencespb.VersionedTaskQueueUserData{Version: 7, Data: userDataChasmTestData(userDataChasmTestClock(20))}

	ctx, cancel := context.WithCancel(context.Background())
	mirrorDone := make(chan error, 1)
	go func() { mirrorDone <- manager.mirrorUserDataToChasmLoop(ctx) }()
	manager.lock.Lock()
	manager.setUserDataLocked(legacy)
	manager.lock.Unlock()

	// The first write fails, and the loop retries without another change to the legacy data.
	await.RequireTrue(t, func() bool { return manager.chasmMirroredVersion.Load() == legacy.Version }, 10*time.Second, 10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-mirrorDone, context.Canceled)
	_, writes := client.calls()
	require.Len(t, writes, 2)
	protorequire.ProtoEqual(t, writes[0], writes[1])
}

// Changes during a retry's backoff wait for it, so an outage is not retried on every change.
func TestUserDataCHASMMirrorBackoffWaitsForChanges(t *testing.T) {
	t.Parallel()
	client := &userDataChasmTestClient{writeErrs: []error{serviceerror.NewUnavailable("unavailable")}}
	manager := newUserDataChasmTestManager(t, client)
	manager.store = persistence.NewMockTaskManager(gomock.NewController(t))
	set := func(version int64) {
		manager.lock.Lock()
		manager.setUserDataLocked(&persistencespb.VersionedTaskQueueUserData{Version: version, Data: userDataChasmTestData(userDataChasmTestClock(version))})
		manager.lock.Unlock()
	}

	ctx, cancel := context.WithCancel(context.Background())
	mirrorDone := make(chan error, 1)
	go func() { mirrorDone <- manager.mirrorUserDataToChasmLoop(ctx) }()
	set(7)
	await.RequireTrue(t, func() bool {
		_, writes := client.calls()
		return len(writes) == 1
	}, 5*time.Second, time.Millisecond)
	set(8)
	set(9)

	// The retry after the backoff mirrors the latest change in one write.
	await.RequireTrue(t, func() bool { return manager.chasmMirroredVersion.Load() == 9 }, 10*time.Second, 10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-mirrorDone, context.Canceled)
	client.mu.Lock()
	writeTimes := slices.Clone(client.writeTimes)
	client.mu.Unlock()
	require.Len(t, writeTimes, 2)
	require.GreaterOrEqual(t, writeTimes[1].Sub(writeTimes[0]), userDataChasmMirrorMinRetry*8/10)
	_, writes := client.calls()
	require.Equal(t, int64(9), writes[1].GetClock().GetWallClock())
}

func TestUserDataCHASMMirrorFlag(t *testing.T) {
	t.Parallel()
	client := &userDataChasmTestClient{}
	manager := newUserDataChasmTestManager(t, client)
	var enabled atomic.Bool
	manager.config.WriteUserDataToChasm = enabled.Load
	manager.store = persistence.NewMockTaskManager(gomock.NewController(t))
	legacy := &persistencespb.VersionedTaskQueueUserData{Version: 7, Data: userDataChasmTestData(userDataChasmTestClock(20))}

	// A change while the flag is off is dropped by the loop and not marked as mirrored.
	manager.lock.Lock()
	manager.setUserDataLocked(legacy)
	manager.lock.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	mirrorDone := make(chan error, 1)
	go func() { mirrorDone <- manager.mirrorUserDataToChasmLoop(ctx) }()
	await.RequireTrue(t, func() bool { return len(manager.chasmMirrorPending) == 0 }, 5*time.Second, 10*time.Millisecond)
	manager.requestChasmMirrorIfBehind()
	require.Empty(t, manager.chasmMirrorPending)

	// Once the flag is on, the next refresh finds the version behind and mirrors it.
	enabled.Store(true)
	manager.requestChasmMirrorIfBehind()
	await.RequireTrue(t, func() bool { return manager.chasmMirroredVersion.Load() == legacy.Version }, 5*time.Second, 10*time.Millisecond)
	manager.requestChasmMirrorIfBehind()
	require.Empty(t, manager.chasmMirrorPending)
	cancel()
	require.ErrorIs(t, <-mirrorDone, context.Canceled)

	// A pass that finds the flag turned off before its write does not write or mark the version.
	client = &userDataChasmTestClient{
		response:  &chasmtaskqueuepb.GetTaskQueueUserDataResponse{Version: 1, PerType: legacy.Data.PerType, Clock: userDataChasmTestClock(10)},
		afterRead: func(*userDataChasmTestClient) { enabled.Store(false) },
	}
	manager.chasmClient = client
	manager.chasmMirroredVersion.Store(0)
	enabled.Store(true)
	require.NoError(t, manager.mirrorUserDataToChasm(context.Background(), legacy))
	readCalls, writes := client.calls()
	require.Equal(t, 1, readCalls)
	require.Empty(t, writes)
	require.Zero(t, manager.chasmMirroredVersion.Load())
}

// A standby cluster neither reads nor writes CHASM, and leaves the version unconfirmed so that a refresh
// after a failover to this cluster mirrors it.
func TestUserDataCHASMMirrorStandby(t *testing.T) {
	t.Parallel()
	client := &userDataChasmTestClient{}
	manager := newUserDataChasmTestManager(t, client)
	var activeCluster atomic.Value
	activeCluster.Store("standby")
	manager.namespaceRegistry = newUserDataChasmTestRegistry(t, func() string { return activeCluster.Load().(string) })
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	t.Cleanup(func() { metricsHandler.StopCapture(capture) })
	manager.metricsHandler = metricsHandler
	legacy := &persistencespb.VersionedTaskQueueUserData{Version: 7, Data: userDataChasmTestData(userDataChasmTestClock(20))}
	manager.lock.Lock()
	manager.setUserDataLocked(legacy)
	manager.lock.Unlock()
	select {
	case <-manager.chasmMirrorPending:
	default:
	}

	require.NoError(t, manager.mirrorUserDataToChasm(context.Background(), legacy))
	readCalls, writes := client.calls()
	require.Zero(t, readCalls)
	require.Empty(t, writes)
	require.Zero(t, manager.chasmMirroredVersion.Load())
	passes := capture.SnapshotMetric("task_queue_user_data_chasm_mirror_outcomes")
	require.Len(t, passes, 1)
	require.Equal(t, "standby", passes[0].Tags["outcome"])
	manager.requestChasmMirrorIfBehind()
	require.Len(t, manager.chasmMirrorPending, 1)

	activeCluster.Store(userDataChasmTestCluster)
	require.NoError(t, manager.mirrorUserDataToChasm(context.Background(), legacy))
	_, writes = client.calls()
	require.Len(t, writes, 1)
	require.Equal(t, legacy.Version, manager.chasmMirroredVersion.Load())
}

// A pass cut short by the queue unloading is not a failure: it records no outcome and logs nothing.
func TestUserDataCHASMMirrorUnloadDuringPass(t *testing.T) {
	t.Parallel()
	client := &userDataChasmTestClient{readEntered: make(chan struct{}, 1), readRelease: make(chan struct{})}
	manager := newUserDataChasmTestManager(t, client)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	t.Cleanup(func() { metricsHandler.StopCapture(capture) })
	manager.metricsHandler = metricsHandler
	logger := testlogger.NewTestLogger(t, testlogger.FailOnAnyUnexpectedError)
	logs := logger.StartCapture()
	manager.logger = logger
	legacy := &persistencespb.VersionedTaskQueueUserData{Version: 7, Data: userDataChasmTestData(userDataChasmTestClock(20))}

	ctx, cancel := context.WithCancel(context.Background())
	passDone := make(chan error, 1)
	go func() { passDone <- manager.mirrorUserDataToChasm(ctx, legacy) }()
	<-client.readEntered
	cancel()
	require.ErrorIs(t, <-passDone, context.Canceled)
	require.Empty(t, capture.SnapshotMetric("task_queue_user_data_chasm_mirror_outcomes"))
	require.Zero(t, manager.chasmMirroredVersion.Load())
	for _, entry := range logs.Snapshot() {
		require.NotEqual(t, testlogger.Warn, entry.Level, entry.Message)
	}
}

// Turning the flag on for a loaded queue mirrors it at the next refresh, without another load or
// update. This runs the production start path.
func TestUserDataCHASMMirrorRefreshAfterFlagOn(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	opts := defaultTqmTestOpts(controller)
	opts.dbq = newTestUnversionedPhysicalQueueKey(defaultNamespaceId, defaultRootTqID, enumspb.TASK_QUEUE_TYPE_WORKFLOW, 0)
	manager := createUserDataManager(t, controller, opts)
	data := userDataChasmTestData(userDataChasmTestClock(20))
	require.NoError(t, manager.store.UpdateTaskQueueUserData(context.Background(), &persistence.UpdateTaskQueueUserDataRequest{
		NamespaceID: defaultNamespaceId,
		Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{
			defaultRootTqID: {UserData: &persistencespb.VersionedTaskQueueUserData{Data: data}},
		},
	}))
	client := &userDataChasmTestClient{}
	manager.chasmClient = client
	manager.namespaceRegistry = newUserDataChasmTestRegistry(t, func() string { return userDataChasmTestCluster })
	manager.currentCluster = userDataChasmTestCluster
	var enabled atomic.Bool
	manager.config.WriteUserDataToChasm = enabled.Load
	manager.config.GetUserDataInitialRefresh = 10 * time.Millisecond
	manager.config.GetUserDataRefresh = func() time.Duration { return 10 * time.Millisecond }

	manager.Start()
	defer func() {
		manager.Stop()
		manager.goroGroup.Wait()
	}()
	require.NoError(t, manager.WaitUntilInitialized(context.Background()))
	// Let the load and a few refreshes pass with the flag off.
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo // waits out refreshes that must not mirror
	readCalls, writes := client.calls()
	require.Zero(t, readCalls)
	require.Empty(t, writes)

	enabled.Store(true)
	await.RequireTrue(t, func() bool {
		_, writes := client.calls()
		return len(writes) == 1
	}, 5*time.Second, 10*time.Millisecond)
	_, writes = client.calls()
	protorequire.ProtoEqual(t, data.Clock, writes[0].Clock)
}
