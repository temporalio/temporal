package history

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/sony/gobreaker"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/convert"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/service/history/circuitbreakerpool"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.temporal.io/testx/softassert"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type chasmEngineSuite struct {
	suite.Suite
	*require.Assertions
	protorequire.ProtoAssertions

	controller            *gomock.Controller
	mockShard             *shard.ContextTest
	mockEngine            *historyi.MockEngine
	mockShardController   *shard.MockController
	mockExecutionManager  *persistence.MockExecutionManager
	mockNamespaceRegistry *namespace.MockRegistry
	mockClusterMetadata   *cluster.MockMetadata

	namespaceEntry *namespace.Namespace
	executionCache wcache.Cache
	registry       *chasm.Registry
	config         *configs.Config
	archetypeID    chasm.ArchetypeID

	engine             *ChasmEngine
	circuitBreakerPool *circuitbreakerpool.OutboundQueueCircuitBreakerPool

	timeSource *clock.EventTimeSource
	// sentMemoryTimers records every CHASM memory timer sent to the shard.
	sentMemoryTimers []*tasks.ChasmMemoryTimerTask

	sideEffectTaskHandler *testSideEffectTaskHandler
	childTaskHandler      *testChildTaskHandler
}

func TestChasmEngineSuite(t *testing.T) {
	suite.Run(t, new(chasmEngineSuite))
}

func (s *chasmEngineSuite) SetupTest() {
	s.initAssertions()

	s.controller = gomock.NewController(s.T())
	s.mockShardController = shard.NewMockController(s.controller)
	s.mockEngine = historyi.NewMockEngine(s.controller)

	s.config = tests.NewDynamicConfig()
	s.config.EnableChasm = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.config.EnableChasmRequestIDDataNode = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

	s.timeSource = clock.NewEventTimeSource().Update(time.Now())
	s.mockShard = shard.NewTestContextWithTimeSource(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 1,
			RangeId: 1,
		},
		s.config,
		s.timeSource,
	)
	s.executionCache = wcache.NewHostLevelCache(
		s.mockShard.GetConfig(),
		s.mockShard.GetLogger(),
		metrics.NoopMetricsHandler,
		testhooks.TestHooks{},
	)
	s.namespaceEntry = tests.GlobalNamespaceEntry

	s.mockExecutionManager = s.mockShard.Resource.ExecutionMgr
	s.mockClusterMetadata = s.mockShard.Resource.ClusterMetadata
	s.mockNamespaceRegistry = s.mockShard.Resource.NamespaceCache
	s.mockShardController.EXPECT().GetShardByID(gomock.Any()).Return(s.mockShard, nil).AnyTimes()
	s.mockClusterMetadata.EXPECT().IsVersionFromSameCluster(cluster.TestCurrentClusterInitialFailoverVersion, tests.Version).Return(true).AnyTimes()
	s.mockClusterMetadata.EXPECT().IsGlobalNamespaceEnabled().Return(true).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetClusterID().Return(cluster.TestCurrentClusterInitialFailoverVersion).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, tests.Version).Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(s.namespaceEntry.ID()).Return(s.namespaceEntry, nil).AnyTimes()
	s.mockNamespaceRegistry.EXPECT().GetNamespace(s.namespaceEntry.Name()).Return(s.namespaceEntry, nil).AnyTimes()

	s.mockNamespaceRegistry.EXPECT().GetNamespaceName(s.namespaceEntry.ID()).Return(s.namespaceEntry.Name(), nil).AnyTimes()
	s.circuitBreakerPool = circuitbreakerpool.OutboundQueueCircuitBreakerPoolProvider(s.mockNamespaceRegistry, s.config, s.mockShard.GetLogger())

	reg := hsm.NewRegistry()
	err := workflow.RegisterStateMachine(reg)
	s.NoError(err)
	s.mockShard.SetStateMachineRegistry(reg)

	s.mockShard.SetEngineForTesting(s.mockEngine)
	s.sentMemoryTimers = nil
	s.mockEngine.EXPECT().NotifyNewTasks(gomock.Any()).Do(func(byCategory map[tasks.Category][]tasks.Task) {
		for _, task := range byCategory[tasks.CategoryMemoryTimer] {
			if wakeup, ok := task.(*tasks.ChasmMemoryTimerTask); ok {
				s.sentMemoryTimers = append(s.sentMemoryTimers, wakeup)
			}
		}
	}).AnyTimes()
	s.mockEngine.EXPECT().NotifyNewHistoryEvent(gomock.Any()).AnyTimes()

	s.sideEffectTaskHandler = &testSideEffectTaskHandler{}
	s.childTaskHandler = &testChildTaskHandler{}
	s.registerLibrary(&testChasmLibrary{})
}

// registerLibrary replaces the registry with one holding lib and creates a new engine on it.
func (s *chasmEngineSuite) registerLibrary(lib *testChasmLibrary) {
	lib.sideEffectTaskHandler = s.sideEffectTaskHandler
	lib.childTaskHandler = s.childTaskHandler
	s.registry = chasm.NewRegistry(s.mockShard.GetLogger())
	s.NoError(s.registry.Register(lib))
	s.mockShard.SetChasmRegistry(s.registry)

	var ok bool
	s.archetypeID, ok = s.registry.ComponentIDFor(&testComponent{})
	s.True(ok)

	s.engine = newChasmEngine(
		s.executionCache,
		s.registry,
		s.config,
		NewChasmNotifier(),
		s.mockShard.GetLogger(),
		s.mockShard.Resource.HistoryServiceResolver,
		s.mockShard.Resource.HostInfoProvider,
	)
	s.engine.SetShardController(s.mockShardController)
}

func (s *chasmEngineSuite) SetupSubTest() {
	s.initAssertions()
}

func (s *chasmEngineSuite) initAssertions() {
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())
}

func (s *chasmEngineSuite) TestStartExecutionNamespaceNotActive() {
	tv := testvars.New(s.T())
	nsEntry := s.namespaceEntry.Clone(
		namespace.WithID(tv.NamespaceID().String()),
		namespace.WithActiveCluster(cluster.TestAlternativeClusterName),
	)
	s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(nsEntry.ID()).Return(nsEntry, nil).AnyTimes()

	result, err := s.engine.StartExecution(
		s.T().Context(),
		chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
			NamespaceID: nsEntry.ID().String(),
			BusinessID:  tv.WorkflowID(),
		}),
		func(chasm.MutableContext) (chasm.RootComponent, error) {
			s.FailNow("startFn must not run on the passive cluster")
			return nil, nil
		},
		chasm.WithRequestID(tv.Any().String()),
	)

	s.Equal(serviceerror.NewNamespaceNotActive(
		nsEntry.Name().String(), cluster.TestCurrentClusterName, cluster.TestAlternativeClusterName,
	), err)
	s.Equal(chasm.StartExecutionResult{}, result)
}

func (s *chasmEngineSuite) TestUpdateWithStartExecutionNamespaceNotActive() {
	for _, assumeNew := range []bool{false, true} {
		s.Run(fmt.Sprintf("AssumeNew=%t", assumeNew), func() {
			tv := testvars.New(s.T())
			nsEntry := s.namespaceEntry.Clone(
				namespace.WithID(tv.NamespaceID().String()),
				namespace.WithActiveCluster(cluster.TestAlternativeClusterName),
			)
			s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(nsEntry.ID()).Return(nsEntry, nil).AnyTimes()
			opts := []chasm.TransitionOption{chasm.WithRequestID(tv.Any().String())}
			if assumeNew {
				opts = append(opts, chasm.WithAssumeNew())
			}

			result, err := s.engine.UpdateWithStartExecution(
				s.T().Context(),
				chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
					NamespaceID: nsEntry.ID().String(),
					BusinessID:  tv.WorkflowID(),
				}),
				func(chasm.MutableContext) (chasm.RootComponent, error) {
					s.FailNow("startFn must not run on the passive cluster")
					return nil, nil
				},
				func(chasm.MutableContext, chasm.Component) error {
					s.FailNow("updateFn must not run on the passive cluster")
					return nil
				},
				opts...,
			)

			s.Equal(serviceerror.NewNamespaceNotActive(
				nsEntry.Name().String(), cluster.TestCurrentClusterName, cluster.TestAlternativeClusterName,
			), err)
			s.Equal(chasm.EngineUpdateWithStartExecutionResult{}, result)
		})
	}
}

func (s *chasmEngineSuite) TestChasmNamespaceErrors() {
	for _, tc := range []struct {
		name        string
		namespaceID string
		lookupErr   error
		wantErr     error
	}{
		{name: "missing ID", wantErr: serviceerror.NewInvalidArgument("Missing namespace UUID.")},
		{name: "invalid ID", namespaceID: "invalid", wantErr: serviceerror.NewInvalidArgument("Invalid namespace UUID.")},
		{name: "namespace not found", lookupErr: serviceerror.NewNamespaceNotFound("unknown")},
		{name: "registry unavailable", lookupErr: serviceerror.NewUnavailable("registry unavailable")},
	} {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
				NamespaceID: tc.namespaceID, BusinessID: tv.WorkflowID(),
			})
			wantErr := tc.wantErr
			if tc.lookupErr != nil {
				ref.NamespaceID = tv.NamespaceID().String()
				wantErr = tc.lookupErr
				s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(tv.NamespaceID()).Return(nil, tc.lookupErr).Times(3)
			}
			for _, operation := range []string{"start", "update", "update-with-start"} {
				s.Run(operation, func() {
					createFn := func(chasm.MutableContext) (chasm.RootComponent, error) {
						s.FailNow("namespace validation must precede creation")
						return nil, nil
					}
					updateFn := func(chasm.MutableContext, chasm.Component) error {
						s.FailNow("namespace validation must precede updates")
						return nil
					}
					var err error
					switch operation {
					case "start":
						_, err = s.engine.StartExecution(s.T().Context(), ref, createFn)
					case "update":
						_, err = s.engine.UpdateComponent(s.T().Context(), ref, updateFn)
					case "update-with-start":
						_, err = s.engine.UpdateWithStartExecution(s.T().Context(), ref, createFn, updateFn)
					default:
						s.FailNow("unknown operation: " + operation)
					}
					s.Equal(wantErr, err)
				})
			}
		})
	}
}

func (s *chasmEngineSuite) TestUpdateComponentNamespaceRefreshAtLease() {
	tv := testvars.New(s.T())
	const remoteVersion int64 = 2002
	initialNamespace := s.namespaceEntry.Clone(namespace.WithID(tv.NamespaceID().String()))
	refreshedNamespace := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: tv.NamespaceID().String(), Name: initialNamespace.Name().String()}, nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
			Clusters:          []string{cluster.TestCurrentClusterName, cluster.TestAlternativeClusterName},
		}, remoteVersion)
	lookups := 0
	s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(tv.NamespaceID()).DoAndReturn(
		func(namespace.ID) (*namespace.Namespace, error) {
			lookups++
			if lookups == 1 {
				return initialNamespace, nil
			}
			return refreshedNamespace, nil
		}).AnyTimes()
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, remoteVersion).
		Return(cluster.TestAlternativeClusterName).AnyTimes()
	ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
		NamespaceID: tv.NamespaceID().String(), BusinessID: tv.WorkflowID(), RunID: tv.Any().RunID(),
	})
	state := s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil)
	_, err := s.engine.UpdateComponent(s.T().Context(), ref,
		func(chasm.MutableContext, chasm.Component) error {
			s.FailNow("the update must observe the namespace refreshed while acquiring the lease")
			return nil
		})
	s.Equal(serviceerror.NewNamespaceNotActive(initialNamespace.Name().String(),
		cluster.TestCurrentClusterName, cluster.TestAlternativeClusterName), err)
}

func (s *chasmEngineSuite) TestUpdateComponentNamespaceValidation() {
	const (
		localVersion      int64 = 1001
		remoteVersion     int64 = 1002
		newerLocalVersion int64 = 2001
	)
	for _, version := range []int64{localVersion, newerLocalVersion, common.EmptyVersion} {
		s.mockClusterMetadata.EXPECT().IsVersionFromSameCluster(cluster.TestCurrentClusterInitialFailoverVersion, version).
			Return(true).AnyTimes()
	}
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, localVersion).
		Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, remoteVersion).
		Return(cluster.TestAlternativeClusterName).AnyTimes()
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, newerLocalVersion).
		Return(cluster.TestCurrentClusterName).AnyTimes()
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(false, common.EmptyVersion).
		Return(cluster.TestCurrentClusterName).AnyTimes()

	for _, tc := range []struct {
		name             string
		namespaceVersion int64
		stateVersion     int64
		activeCluster    string
		local            bool
		reject           bool
	}{
		{name: "active", namespaceVersion: localVersion, stateVersion: localVersion, activeCluster: cluster.TestCurrentClusterName},
		{name: "passive", namespaceVersion: remoteVersion, stateVersion: remoteVersion, activeCluster: cluster.TestAlternativeClusterName, reject: true},
		{name: "stale namespace cache", namespaceVersion: localVersion, stateVersion: remoteVersion, activeCluster: cluster.TestCurrentClusterName, reject: true},
		{name: "newer local state", namespaceVersion: localVersion, stateVersion: newerLocalVersion, activeCluster: cluster.TestCurrentClusterName},
		{name: "newly active", namespaceVersion: newerLocalVersion, stateVersion: remoteVersion, activeCluster: cluster.TestCurrentClusterName},
		{name: "local namespace", namespaceVersion: common.EmptyVersion, stateVersion: common.EmptyVersion, activeCluster: cluster.TestCurrentClusterName, local: true},
	} {
		s.Run(tc.name, func() {
			for _, mode := range []string{"durable", "speculative", "duplicate"} {
				s.Run(mode, func() {
					tv := testvars.New(s.T())
					nsInfo := &persistencespb.NamespaceInfo{Id: tv.NamespaceID().String(), Name: tv.NamespaceName().String()}
					if tc.local {
						s.namespaceEntry = namespace.NewLocalNamespaceForTest(nsInfo, nil, tc.activeCluster)
					} else {
						s.namespaceEntry = namespace.NewGlobalNamespaceForTest(nsInfo, nil,
							&persistencespb.NamespaceReplicationConfig{
								ActiveClusterName: tc.activeCluster,
								Clusters:          []string{cluster.TestCurrentClusterName, cluster.TestAlternativeClusterName},
							}, tc.namespaceVersion)
					}
					s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(s.namespaceEntry.ID()).Return(s.namespaceEntry, nil).AnyTimes()
					ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
						NamespaceID: tv.NamespaceID().String(), BusinessID: tv.WorkflowID(), RunID: tv.Any().RunID(),
					})
					state := s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
						enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil)
					state.ExecutionInfo.TransitionHistory[0].NamespaceFailoverVersion = tc.stateVersion
					s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
						Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil)

					var opts []chasm.TransitionOption
					switch mode {
					case "speculative":
						opts = append(opts, chasm.WithSpeculative())
					case "duplicate":
						requestID := tv.Any().String()
						opts = append(opts, chasm.WithRequestID(requestID))
						state.ExecutionState.RequestIds = map[string]*persistencespb.RequestIDInfo{
							requestID: {AttachTime: timestamppb.New(s.mockShard.GetTimeSource().Now())},
						}
					case "durable":
						if !tc.reject {
							s.expectPersistedActivityInfo(ref, &persistencespb.ActivityInfo{})
						}
					default:
						s.FailNow("unknown update mode: " + mode)
					}

					called := false
					serializedRef, err := s.engine.UpdateComponent(s.T().Context(), ref,
						func(_ chasm.MutableContext, component chasm.Component) error {
							called = true
							component.(*testComponent).ActivityInfo.ActivityId = tv.ActivityID()
							return nil
						}, opts...)
					switch {
					case tc.reject:
						s.Equal(serviceerror.NewNamespaceNotActive(tv.NamespaceName().String(),
							cluster.TestCurrentClusterName, cluster.TestAlternativeClusterName), err)
						s.Nil(serializedRef)
						s.False(called)
					case mode == "duplicate":
						s.ErrorIs(err, chasm.ErrRequestIDAlreadyUsed)
						s.Nil(serializedRef)
						s.False(called)
					default:
						s.NoError(err)
						s.NotEmpty(serializedRef)
						s.True(called)
					}
				})
			}
		})
	}
}

func (s *chasmEngineSuite) TestPassiveNamespaceReadsAndDelete() {
	tv := testvars.New(s.T())
	const remoteVersion int64 = 1002
	s.namespaceEntry = namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: tv.NamespaceID().String(), Name: tv.NamespaceName().String()}, nil,
		&persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: cluster.TestAlternativeClusterName,
			Clusters:          []string{cluster.TestCurrentClusterName, cluster.TestAlternativeClusterName},
		}, remoteVersion)
	s.mockNamespaceRegistry.EXPECT().GetNamespaceByID(s.namespaceEntry.ID()).Return(s.namespaceEntry, nil).AnyTimes()
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, remoteVersion).
		Return(cluster.TestAlternativeClusterName).AnyTimes()
	ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
		NamespaceID: tv.NamespaceID().String(), BusinessID: tv.WorkflowID(), RunID: tv.Any().RunID(),
	})
	state := s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{ActivityId: tv.ActivityID()},
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil)

	s.Equal(tv.ActivityID(), s.readActivityInfo(ref).ActivityId)
	serializedRef, err := s.engine.PollComponent(s.T().Context(), ref,
		func(_ chasm.Context, component chasm.Component) (bool, error) {
			return component.(*testComponent).ActivityInfo.ActivityId == tv.ActivityID(), nil
		})
	s.NoError(err)
	s.NotEmpty(serializedRef)

	s.mockExecutionManager.EXPECT().AddHistoryTasks(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.AddHistoryTasksRequest) error {
			transferTasks := request.Tasks[tasks.CategoryTransfer]
			s.Len(transferTasks, 1)
			deleteTask, ok := transferTasks[0].(*tasks.DeleteExecutionTask)
			s.True(ok)
			s.Equal(ref.BusinessID, deleteTask.WorkflowID)
			return nil
		})
	s.NoError(s.engine.DeleteExecution(s.T().Context(), ref, chasm.DeleteExecutionRequest{}))
}

func (s *chasmEngineSuite) TestStartExecution_BrandNew() {
	tv := testvars.New(s.T())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	newActivityID := tv.ActivityID()

	var runID string
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			s.validateCreateRequest(request, s.archetypeID, newActivityID, "", 0, 0)
			runID = request.NewWorkflowSnapshot.ExecutionState.RunId
			return tests.CreateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	result, err := s.engine.StartExecution(
		context.Background(),
		ref,
		s.newTestExecutionFn(newActivityID),
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyRejectDuplicate,
			chasm.BusinessIDConflictPolicyFail,
		),
	)
	s.NoError(err)
	expectedExecutionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       runID,
	}
	s.Equal(expectedExecutionKey, result.ExecutionKey)
	s.validateNewExecutionResponseRef(result.ExecutionRef, expectedExecutionKey)
	s.True(result.Created)
}

func (s *chasmEngineSuite) TestStartExecution_SpeculativeRejected() {
	tv := testvars.New(s.T())
	// No persistence call is expected.
	_, err := s.engine.StartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
		}),
		func(chasm.MutableContext) (chasm.RootComponent, error) {
			return &testComponent{ActivityInfo: &persistencespb.ActivityInfo{}}, nil
		},
		chasm.WithSpeculative(),
	)
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
}

func (s *chasmEngineSuite) TestStartExecution_WaitsForShardEngine() {
	tv := testvars.New(s.T())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)

	// Use a mock shard context here which is easier to assert that GetEngine method is called.
	mockShardContext := historyi.NewMockShardContext(s.controller)
	mockShardController := shard.NewMockController(s.controller)
	s.engine.SetShardController(mockShardController)

	expectedErr := serviceerror.NewUnavailable("shard not ready")
	mockShardController.EXPECT().GetShardByID(gomock.Any()).Return(mockShardContext, nil).Times(1)
	mockShardContext.EXPECT().GetEngine(gomock.Any()).Return(nil, expectedErr).Times(1)

	startFnCalled := false
	result, err := s.engine.StartExecution(
		context.Background(),
		ref,
		func(chasm.MutableContext) (chasm.RootComponent, error) {
			startFnCalled = true
			return &testComponent{}, nil
		},
	)

	s.ErrorIs(err, expectedErr)
	s.False(startFnCalled)
	s.False(result.Created)
}

func (s *chasmEngineSuite) TestStartExecution_RecordsStartedByPrincipal() {
	tv := testvars.New(s.T())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	principal := &commonpb.Principal{Type: "jwt", Name: "alice"}

	var rootAttributes *persistencespb.ChasmComponentAttributes
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			rootAttributes = request.NewWorkflowSnapshot.ChasmNodes[""].GetMetadata().GetComponentAttributes()
			return tests.CreateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	_, err := s.engine.StartExecution(
		headers.SetPrincipal(context.Background(), principal),
		ref,
		s.newTestExecutionFn(tv.ActivityID()),
	)
	s.NoError(err)
	s.Require().NotNil(rootAttributes)
	s.ProtoEqual(principal, rootAttributes.GetStartedByPrincipal())
	s.Nil(rootAttributes.GetClosedByPrincipal())
}

func (s *chasmEngineSuite) TestStartExecution_SetsContextMetadata() {
	tv := testvars.New(s.T())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	newActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		tests.CreateWorkflowExecutionResponse,
		nil,
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	requestCtx := newTestMetadataContext("start-request")

	_, err := s.engine.StartExecution(
		requestCtx,
		ref,
		s.newTestExecutionFn(newActivityID),
	)
	s.NoError(err)
	s.assertTestContextMetadata(requestCtx, newActivityID, "start-request")
}

func (s *chasmEngineSuite) TestStartExecution_RequestIDDedup() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	newActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil,
		s.currentRunConditionFailedErr(
			tv,
			enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		),
	).Times(1)

	result, err := s.engine.StartExecution(
		context.Background(),
		ref,
		s.newTestExecutionFn(newActivityID),
		chasm.WithRequestID(tv.RequestID()),
	)
	s.NoError(err)

	expectedExecutionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	}
	s.Equal(expectedExecutionKey, result.ExecutionKey)
	s.validateNewExecutionResponseRef(result.ExecutionRef, expectedExecutionKey)
	s.False(result.Created)
}

func (s *chasmEngineSuite) TestStartExecution_ReusePolicy_AllowDuplicate() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	newActivityID := tv.ActivityID()
	currentRunConditionFailedErr := s.currentRunConditionFailedErr(
		tv,
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	)

	var currentExecutionLastRunningClock int64
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			// Test the case where current execution is closed after new execution's mutable state
			// snapshot is prepared in memory.
			var err error
			currentExecutionLastRunningClock, err = s.mockShard.GenerateTaskID()
			if err != nil {
				return nil, err
			}
			return nil, currentRunConditionFailedErr
		},
	).Times(1)

	var runID string
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			s.validateCreateRequest(
				request,
				s.archetypeID,
				newActivityID,
				tv.RunID(),
				currentRunConditionFailedErr.LastWriteVersion,
				currentExecutionLastRunningClock,
			)
			runID = request.NewWorkflowSnapshot.ExecutionState.RunId
			return tests.CreateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	result, err := s.engine.StartExecution(
		context.Background(),
		ref,
		s.newTestExecutionFn(newActivityID),
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyAllowDuplicate,
			chasm.BusinessIDConflictPolicyFail,
		),
	)
	s.NoError(err)

	expectedExecutionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       runID,
	}
	s.Equal(expectedExecutionKey, result.ExecutionKey)
	s.validateNewExecutionResponseRef(result.ExecutionRef, expectedExecutionKey)
	s.True(result.Created)
}

func (s *chasmEngineSuite) TestStartExecution_ReusePolicy_FailedOnly_Success() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	newActivityID := tv.ActivityID()
	currentRunConditionFailedErr := s.currentRunConditionFailedErr(
		tv,
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
	)

	var currentExecutionLastRunningClock int64
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			// Test the case where current execution is closed after new execution's mutable state
			// snapshot is prepared in memory.
			var err error
			currentExecutionLastRunningClock, err = s.mockShard.GenerateTaskID()
			if err != nil {
				return nil, err
			}
			return nil, currentRunConditionFailedErr
		},
	).Times(1)

	var runID string
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			s.validateCreateRequest(
				request,
				s.archetypeID,
				newActivityID,
				tv.RunID(),
				currentRunConditionFailedErr.LastWriteVersion,
				currentExecutionLastRunningClock,
			)
			runID = request.NewWorkflowSnapshot.ExecutionState.RunId
			return tests.CreateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	result, err := s.engine.StartExecution(
		context.Background(),
		ref,
		s.newTestExecutionFn(newActivityID),
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyAllowDuplicateFailedOnly,
			chasm.BusinessIDConflictPolicyFail,
		),
	)
	s.NoError(err)

	expectedExecutionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       runID,
	}
	s.Equal(expectedExecutionKey, result.ExecutionKey)
	s.validateNewExecutionResponseRef(result.ExecutionRef, expectedExecutionKey)
	s.True(result.Created)
}

func (s *chasmEngineSuite) TestStartExecution_ReusePolicy_FailedOnly_Fail() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	newActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil,
		s.currentRunConditionFailedErr(
			tv,
			enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		),
	).Times(1)

	result, err := s.engine.StartExecution(
		context.Background(),
		ref,
		s.newTestExecutionFn(newActivityID),
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyAllowDuplicateFailedOnly,
			chasm.BusinessIDConflictPolicyFail,
		),
	)
	s.ErrorAs(err, new(*chasm.ExecutionAlreadyStartedError))
	s.False(result.Created)
}

func (s *chasmEngineSuite) TestStartExecution_ReusePolicy_RejectDuplicate() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	newActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil,
		s.currentRunConditionFailedErr(
			tv,
			enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		),
	).Times(1)

	result, err := s.engine.StartExecution(
		context.Background(),
		ref,
		s.newTestExecutionFn(newActivityID),
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyRejectDuplicate,
			chasm.BusinessIDConflictPolicyFail,
		),
	)
	s.ErrorAs(err, new(*chasm.ExecutionAlreadyStartedError))
	s.False(result.Created)
}

func (s *chasmEngineSuite) TestStartExecution_ConflictPolicy_UseExisting() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	newActivityID := tv.ActivityID()
	// Current run is still running, conflict policy will be used.
	currentRunConditionFailedErr := s.currentRunConditionFailedErr(
		tv,
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	)

	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil,
		currentRunConditionFailedErr,
	).Times(1)

	result, err := s.engine.StartExecution(
		context.Background(),
		ref,
		s.newTestExecutionFn(newActivityID),
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyAllowDuplicate,
			chasm.BusinessIDConflictPolicyUseExisting,
		),
	)
	s.NoError(err)

	expectedExecutionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	}
	s.Equal(expectedExecutionKey, result.ExecutionKey)
	s.validateNewExecutionResponseRef(result.ExecutionRef, expectedExecutionKey)
	s.False(result.Created)
}

func (s *chasmEngineSuite) TestStartExecution_ConflictPolicy_TerminateExisting() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       "",
		},
	)
	newActivityID := tv.ActivityID()
	// Current run is still running, conflict policy will be used.
	currentRunConditionFailedErr := s.currentRunConditionFailedErr(
		tv,
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	)

	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		nil,
		currentRunConditionFailedErr,
	).Times(1)

	result, err := s.engine.StartExecution(
		context.Background(),
		ref,
		s.newTestExecutionFn(newActivityID),
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyAllowDuplicate,
			chasm.BusinessIDConflictPolicyTerminateExisting,
		),
	)
	s.ErrorAs(err, new(*serviceerror.Unimplemented))
	s.False(result.Created)
}

func (s *chasmEngineSuite) newTestExecutionFn(
	activityID string,
) func(chasm.MutableContext) (chasm.RootComponent, error) {
	return func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
		return &testComponent{
			ActivityInfo: &persistencespb.ActivityInfo{
				ActivityId: activityID,
			},
		}, nil
	}
}

func (s *chasmEngineSuite) TestSetContextMetadata_StateAndRequestScopedValues() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	activityID := tv.ActivityID()
	mutableState := s.newTestMutableState(
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
		&testComponent{
			ActivityInfo: &persistencespb.ActivityInfo{
				ActivityId: activityID,
			},
		},
	)

	chasmTree, err := chasmTreeFromMutableState(s.mockShard.GetLogger(), mutableState)
	s.NoError(err)

	requestCtx := newTestMetadataContext("helper-request")
	chasmContext := s.engine.setContextMetadata(requestCtx, chasmTree)
	s.Equal("helper-request", chasmContext.Value(testRequestContextKey{}))
	s.assertTestContextMetadata(requestCtx, activityID, "helper-request")
}

func (s *chasmEngineSuite) TestSetContextMetadata_NoProvider() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	mutableState := s.newTestMutableState(
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
		&testComponentNoMetadata{
			ActivityInfo: &persistencespb.ActivityInfo{
				ActivityId: tv.ActivityID(),
			},
		},
	)

	chasmTree, err := chasmTreeFromMutableState(s.mockShard.GetLogger(), mutableState)
	s.NoError(err)

	requestCtx := contextutil.WithMetadataContext(context.Background())
	s.engine.setContextMetadata(requestCtx, chasmTree)

	_, ok := contextutil.ContextMetadataGet(requestCtx, testContextMetadataActivityKey)
	s.False(ok)
}

func (s *chasmEngineSuite) validateCreateRequest(
	request *persistence.CreateWorkflowExecutionRequest,
	expectedArchetypeID chasm.ArchetypeID,
	expectedActivityID string,
	expectedPreviousRunID string,
	expectedPreviousLastWriteVersion int64,
	previousLastRunningClock int64,
) {
	s.Equal(expectedArchetypeID, request.ArchetypeID)

	if expectedPreviousRunID == "" && expectedPreviousLastWriteVersion == 0 && previousLastRunningClock == 0 {
		s.Equal(persistence.CreateWorkflowModeBrandNew, request.Mode)
	} else {
		s.Equal(persistence.CreateWorkflowModeUpdateCurrent, request.Mode)
		s.Equal(expectedPreviousRunID, request.PreviousRunID)
		s.Equal(expectedPreviousLastWriteVersion, request.PreviousLastWriteVersion)
		s.Less(previousLastRunningClock, request.NewWorkflowSnapshot.ExecutionInfo.LastRunningClock)
	}

	s.Len(request.NewWorkflowSnapshot.ChasmNodes, 1)
	updatedNode, ok := request.NewWorkflowSnapshot.ChasmNodes[""]
	s.True(ok)

	activityInfo := &persistencespb.ActivityInfo{}
	err := serialization.Decode(updatedNode.Data, activityInfo)
	s.NoError(err)
	s.Equal(expectedActivityID, activityInfo.ActivityId)
}

func (s *chasmEngineSuite) validateNewExecutionResponseRef(
	serializedRef []byte,
	expectedExecutionKey chasm.ExecutionKey,
) {
	deserializedRef, err := chasm.DeserializeComponentRef(serializedRef)
	s.NoError(err)
	s.Equal(expectedExecutionKey, deserializedRef.ExecutionKey)

	archetypeID, err := deserializedRef.ArchetypeID(s.registry)
	s.NoError(err)
	fqn, ok := s.registry.ComponentFqnByID(archetypeID)
	s.True(ok)
	s.Equal("TestLibrary.test_component", fqn)
}

func (s *chasmEngineSuite) currentRunConditionFailedErr(
	tv *testvars.TestVars,
	state enumsspb.WorkflowExecutionState,
	status enumspb.WorkflowExecutionStatus,
) *persistence.CurrentWorkflowConditionFailedError {
	return &persistence.CurrentWorkflowConditionFailedError{
		RequestIDs: map[string]*persistencespb.RequestIDInfo{
			tv.RequestID(): {
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				EventId:   0,
			},
		},
		RunID:            tv.RunID(),
		State:            state,
		Status:           status,
		LastWriteVersion: s.namespaceEntry.FailoverVersion(tv.WorkflowID()) - 1,
	}
}

func (s *chasmEngineSuite) TestDeleteExecution_RunningExecution() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: tv.ActivityID(),
			}, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.UpdateWorkflowExecutionRequest,
		) (*persistence.UpdateWorkflowExecutionResponse, error) {
			s.Equal(
				enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
				request.UpdateWorkflowMutation.ExecutionState.State,
			)
			s.Equal(
				enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
				request.UpdateWorkflowMutation.ExecutionState.Status,
			)

			transferTasks := request.UpdateWorkflowMutation.Tasks[tasks.CategoryTransfer]
			var foundDeleteTask bool
			for _, t := range transferTasks {
				if _, ok := t.(*tasks.DeleteExecutionTask); ok {
					foundDeleteTask = true
					break
				}
			}
			s.True(foundDeleteTask, "expected DeleteExecutionTask in transfer tasks")

			return tests.UpdateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(1)

	err := s.engine.DeleteExecution(
		context.Background(),
		ref,
		chasm.DeleteExecutionRequest{
			TerminateComponentRequest: chasm.TerminateComponentRequest{
				Reason:    "test deletion",
				Identity:  "test-identity",
				RequestID: tv.Any().String(),
			},
		},
	)
	s.NoError(err)
}

func (s *chasmEngineSuite) TestDeleteExecution_ClosedExecution() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: tv.ActivityID(),
			}, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, nil),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().AddHistoryTasks(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.AddHistoryTasksRequest,
		) error {
			transferTasks := request.Tasks[tasks.CategoryTransfer]
			s.Len(transferTasks, 1)
			deleteTask, ok := transferTasks[0].(*tasks.DeleteExecutionTask)
			s.True(ok)
			s.Equal(s.archetypeID, deleteTask.ArchetypeID)
			return nil
		},
	).Times(1)

	err := s.engine.DeleteExecution(
		context.Background(),
		ref,
		chasm.DeleteExecutionRequest{
			TerminateComponentRequest: chasm.TerminateComponentRequest{
				Reason:    "test deletion",
				Identity:  "test-identity",
				RequestID: tv.Any().String(),
			},
		},
	)
	s.NoError(err)
}

func (s *chasmEngineSuite) TestDeleteExecution_RunningExecution_SetsContextMetadata() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: tv.ActivityID(),
			}, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.UpdateWorkflowExecutionResponse, nil).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(1)

	requestCtx := newTestMetadataContext("delete-running-request")

	err := s.engine.DeleteExecution(
		requestCtx,
		ref,
		chasm.DeleteExecutionRequest{
			TerminateComponentRequest: chasm.TerminateComponentRequest{
				Reason:    "test deletion",
				Identity:  "test-identity",
				RequestID: tv.Any().String(),
			},
		},
	)
	s.NoError(err)
	s.assertTestContextMetadata(requestCtx, tv.ActivityID(), "delete-running-request")
}

func (s *chasmEngineSuite) TestDeleteExecution_ClosedExecution_SetsContextMetadata() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: tv.ActivityID(),
			}, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, nil),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().AddHistoryTasks(gomock.Any(), gomock.Any()).Return(nil).Times(1)

	requestCtx := newTestMetadataContext("delete-closed-request")

	err := s.engine.DeleteExecution(
		requestCtx,
		ref,
		chasm.DeleteExecutionRequest{
			TerminateComponentRequest: chasm.TerminateComponentRequest{
				Reason:    "test deletion",
				Identity:  "test-identity",
				RequestID: tv.Any().String(),
			},
		},
	)
	s.NoError(err)
	s.assertTestContextMetadata(requestCtx, tv.ActivityID(), "delete-closed-request")
}

func (s *chasmEngineSuite) TestUpdateComponent_Success() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)
	newActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: "",
			}, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.UpdateWorkflowExecutionRequest,
		) (*persistence.UpdateWorkflowExecutionResponse, error) {
			s.Len(request.UpdateWorkflowMutation.UpsertChasmNodes, 1)
			updatedNode, ok := request.UpdateWorkflowMutation.UpsertChasmNodes[""]
			s.True(ok)

			activityInfo := &persistencespb.ActivityInfo{}
			err := serialization.Decode(updatedNode.Data, activityInfo)
			s.NoError(err)
			s.Equal(newActivityID, activityInfo.ActivityId)
			return tests.UpdateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(1)

	// TODO: validate returned component once Ref() method of chasm tree is implememented.
	_, err := s.engine.UpdateComponent(
		context.Background(),
		ref,
		func(
			ctx chasm.MutableContext,
			component chasm.Component,
		) error {
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = newActivityID
			return nil
		},
	)
	s.NoError(err)
}

func (s *chasmEngineSuite) TestUpdateComponent_SkipCleanUpdates() {
	s.config.EnableCHASMSkipCleanUpdates = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	})

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{ActivityId: "initial"},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)

	notified, unsubscribe := s.engine.notifier.Subscribe(ref.ExecutionKey)
	defer unsubscribe()

	// An update without changes isn't persisted, and pollers aren't notified.
	_, err := s.engine.UpdateComponent(
		context.Background(),
		ref,
		func(ctx chasm.MutableContext, component chasm.Component) error {
			s.Equal("initial", component.(*testComponent).ActivityInfo.ActivityId)
			return nil
		},
	)
	s.NoError(err)
	select {
	case <-notified:
		s.Fail("skipped update notified pollers")
	default:
	}

	// An update with changes is.
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.UpdateWorkflowExecutionResponse, nil).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(1)
	_, err = s.engine.UpdateComponent(
		context.Background(),
		ref,
		func(ctx chasm.MutableContext, component chasm.Component) error {
			component.(*testComponent).ActivityInfo.ActivityId = "updated"
			return nil
		},
	)
	s.NoError(err)
}

func (s *chasmEngineSuite) TestUpdateComponent_SkipCleanUpdates_RequestIDIsPersisted() {
	s.config.EnableCHASMSkipCleanUpdates = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

	for _, dataNode := range []bool{false, true} {
		s.Run(fmt.Sprintf("request ID data node %t", dataNode), func() {
			// The request ID is recorded in mutable state, or in a CHASM data node, and must be persisted either way.
			s.config.EnableChasmRequestIDDataNode = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(dataNode)
			ref := s.loadRunningTestExecution(1)
			request := s.expectPersistedActivityInfo(ref, &persistencespb.ActivityInfo{})

			_, err := s.engine.UpdateComponent(context.Background(), ref,
				func(chasm.MutableContext, chasm.Component) error { return nil },
				chasm.WithRequestID("request-id"))
			s.NoError(err)
			if !dataNode {
				s.Contains((*request).UpdateWorkflowMutation.ExecutionState.RequestIds, "request-id")
			}
		})
	}
}

func (s *chasmEngineSuite) TestUpdateComponent_SkipCleanUpdatesDisabled() {
	s.config.EnableCHASMSkipPersistence = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	ref := s.loadRunningTestExecution(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.UpdateWorkflowExecutionResponse, nil).
		Times(1)

	_, err := s.engine.UpdateComponent(context.Background(), ref,
		func(chasm.MutableContext, chasm.Component) error { return nil })
	s.NoError(err)
}

func (s *chasmEngineSuite) TestUpdateComponent_VerifyCHASMSkipCleanUpdates() {
	// Verify mode takes precedence over skipping.
	s.config.EnableCHASMSkipCleanUpdates = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.config.VerifyCHASMSkipCleanUpdates = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	// The execution's mutable state logs through the shard's logger, so a failed assertion in the close shows up here.
	logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
	failedAssertion := logger.Expect(testlogger.Error, ".*", softassert.FailedAssertion)
	s.mockShard.SetLoggers(logger)
	ref := s.loadRunningTestExecution(1)

	// The clean update is persisted, but without the CHASM nodes skipping it would have dropped, so pollers aren't
	// notified. The strict mock engine fails the test on NotifyChasmExecution.
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			s.Empty(request.UpdateWorkflowMutation.UpsertChasmNodes)
			s.Empty(request.UpdateWorkflowMutation.DeleteChasmNodes)
			return tests.UpdateWorkflowExecutionResponse, nil
		}).Times(1)

	_, err := s.engine.UpdateComponent(context.Background(), ref,
		func(chasm.MutableContext, chasm.Component) error { return nil })
	s.NoError(err)
	// The close persisted nothing that skipping the update would have dropped.
	s.False(failedAssertion.Matched())
}

func (s *chasmEngineSuite) TestUpdateComponent_SetsContextMetadata() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)
	newActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: "",
			}, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.UpdateWorkflowExecutionResponse, nil).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(1)

	requestCtx := newTestMetadataContext("update-request")

	_, err := s.engine.UpdateComponent(
		requestCtx,
		ref,
		func(
			ctx chasm.MutableContext,
			component chasm.Component,
		) error {
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = newActivityID
			return nil
		},
	)
	s.NoError(err)
	s.assertTestContextMetadata(requestCtx, newActivityID, "update-request")
}

// requestIDsNodePath is the encoded path of the CHASM framework's request IDs data node.
const requestIDsNodePath = "__chasm_requestIDs"

// TestUpdateComponent_NoRequestID verifies that without WithRequestID (or with an empty request ID)
// updates are not deduplicated - updateFn runs every time and no request ID is recorded. This guards
// the deliberate choice not to auto-generate a request ID on the update path.
func (s *chasmEngineSuite) TestUpdateComponent_NoRequestID() {
	testCases := []struct {
		name string
		opts []chasm.TransitionOption
	}{
		{"no option", nil},
		{"empty request ID", []chasm.TransitionOption{chasm.WithRequestID("")}},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
				NamespaceID: string(tests.NamespaceID),
				BusinessID:  tv.WorkflowID(),
				RunID:       tv.RunID(),
			})

			s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
				Return(&persistence.GetWorkflowExecutionResponse{
					State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
						enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
				}, nil).Times(1)
			s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
					s.Empty(request.UpdateWorkflowMutation.ExecutionState.RequestIds,
						"no request ID should be recorded when none is supplied")
					s.NotContains(request.UpdateWorkflowMutation.UpsertChasmNodes, requestIDsNodePath,
						"no request ID should be recorded when none is supplied")
					return tests.UpdateWorkflowExecutionResponse, nil
				}).Times(2)
			s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(2)

			updateCount := 0
			for range 2 {
				_, err := s.engine.UpdateComponent(
					context.Background(),
					ref,
					func(ctx chasm.MutableContext, component chasm.Component) error {
						updateCount++
						component.(*testComponent).ActivityInfo.ActivityId = fmt.Sprintf("act-%d", updateCount)
						return nil
					},
					tc.opts...,
				)
				s.NoError(err)
			}
			s.Equal(2, updateCount, "updateFn must run on every call when not deduplicated")
		})
	}
}

// TestUpdateComponent_DifferentRequestIDsWithEviction verifies that, while history.enableChasmRequestIDDataNode
// is off, distinct update request IDs each run and are recorded in the execution state, and that the lazy
// sweep fires end-to-end through the transaction: with a limit of 1, the older request ID is evicted from
// the persisted map when the second is recorded.
func (s *chasmEngineSuite) TestUpdateComponent_DifferentRequestIDsWithEviction() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	})
	s.config.EnableChasmRequestIDDataNode = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
	s.config.MaximumRequestIDsPerExecution = func(string) int { return 1 }
	requestID1 := "request-id-1"
	requestID2 := "request-id-2"

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)
	var persisted []map[string]struct{}
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			snap := map[string]struct{}{}
			for id := range request.UpdateWorkflowMutation.ExecutionState.RequestIds {
				snap[id] = struct{}{}
			}
			persisted = append(persisted, snap)
			return tests.UpdateWorkflowExecutionResponse, nil
		}).Times(2)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(2)

	updateCount := 0
	for _, id := range []string{requestID1, requestID2} {
		_, err := s.engine.UpdateComponent(
			context.Background(),
			ref,
			func(ctx chasm.MutableContext, component chasm.Component) error {
				updateCount++
				component.(*testComponent).ActivityInfo.ActivityId = fmt.Sprintf("act-%d", updateCount)
				return nil
			},
			chasm.WithRequestID(id),
		)
		s.NoError(err)
	}

	s.Equal(2, updateCount, "distinct request IDs must each run updateFn")
	s.Contains(persisted[0], requestID1)
	// With a limit of 1, recording the second request ID sweeps the first.
	s.Contains(persisted[1], requestID2)
	s.NotContains(persisted[1], requestID1, "the older request ID must be swept when over the limit")
}

// TestUpdateComponent_FailedUpdateNotRecorded verifies that when updateFn returns an error the request
// ID is not recorded, so a retry with the same request ID is not deduplicated and runs again.
func (s *chasmEngineSuite) TestUpdateComponent_FailedUpdateNotRecorded() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	})
	requestID := tv.RequestID()

	// The failed update releases the lease with an error, clearing the cache, so the retry reloads.
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			return &persistence.GetWorkflowExecutionResponse{
				State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
					enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
			}, nil
		}).Times(2)
	// Only the successful retry persists, and it records the request ID.
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			s.Contains(request.UpdateWorkflowMutation.UpsertChasmNodes, requestIDsNodePath)
			return tests.UpdateWorkflowExecutionResponse, nil
		}).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(1)

	updateErr := errors.New("update failed")
	updateCount := 0
	update := func(fail bool) error {
		_, err := s.engine.UpdateComponent(
			context.Background(),
			ref,
			func(ctx chasm.MutableContext, component chasm.Component) error {
				updateCount++
				if fail {
					return updateErr
				}
				component.(*testComponent).ActivityInfo.ActivityId = tv.ActivityID()
				return nil
			},
			chasm.WithRequestID(requestID),
		)
		return err
	}

	// The update fails inside updateFn: nothing is persisted and the request ID is not recorded.
	s.ErrorIs(update(true), updateErr)
	s.Equal(1, updateCount)

	// Retrying with the same request ID is not deduplicated (the failure recorded nothing), so
	// updateFn runs again and the update succeeds.
	s.NoError(update(false))
	s.Equal(2, updateCount)
}

// TestUpdateComponent_UpdateRequestID verifies that an update request ID (chasm.WithRequestID) is recorded
// in the request IDs data node when history.enableChasmRequestIDDataNode is on and in the execution state
// when it is off, that its reuse is rejected across flag changes, and that an update
// without a request ID does not rewrite the node.
func (s *chasmEngineSuite) TestUpdateComponent_UpdateRequestID() {
	testCases := []struct {
		name            string
		enabledOnRecord bool
		enabledOnReuse  bool
	}{
		{name: "DataNodeEnabled", enabledOnRecord: true, enabledOnReuse: true},
		{name: "DataNodeDisabled", enabledOnRecord: false, enabledOnReuse: false},
		{name: "DataNodeDisabledAfterRecord", enabledOnRecord: true, enabledOnReuse: false},
		{name: "DataNodeEnabledAfterRecord", enabledOnRecord: false, enabledOnReuse: true},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
				NamespaceID: string(tests.NamespaceID),
				BusinessID:  tv.WorkflowID(),
				RunID:       tv.RunID(),
			})
			requestID := tv.RequestID()

			s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
				Return(&persistence.GetWorkflowExecutionResponse{
					State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
						enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
				}, nil).Times(1)
			var mutations []*persistence.WorkflowMutation
			s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
					mutations = append(mutations, &request.UpdateWorkflowMutation)
					return tests.UpdateWorkflowExecutionResponse, nil
				}).Times(2)
			s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(2)

			updateCount := 0
			update := func(opts ...chasm.TransitionOption) error {
				_, err := s.engine.UpdateComponent(
					context.Background(),
					ref,
					func(ctx chasm.MutableContext, component chasm.Component) error {
						updateCount++
						component.(*testComponent).ActivityInfo.ActivityId = fmt.Sprintf("act-%d", updateCount)
						return nil
					},
					opts...,
				)
				return err
			}

			s.config.EnableChasmRequestIDDataNode = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.enabledOnRecord)
			s.NoError(update(chasm.WithRequestID(requestID)))
			s.Require().Len(mutations, 1)
			if tc.enabledOnRecord {
				s.Contains(mutations[0].UpsertChasmNodes, requestIDsNodePath)
				s.NotContains(mutations[0].ExecutionState.RequestIds, requestID)
				persisted := &persistencespb.ChasmRequestIDs{}
				s.NoError(serialization.Decode(mutations[0].UpsertChasmNodes[requestIDsNodePath].GetData(), persisted))
				s.Len(persisted.GetRequestIds(), 1)
				s.NotNil(persisted.GetRequestIds()[requestID], "the request ID must be recorded with its record time")
			} else {
				s.Contains(mutations[0].ExecutionState.RequestIds, requestID)
				s.NotContains(mutations[0].UpsertChasmNodes, requestIDsNodePath)
			}

			// Reusing the request ID is rejected without running updateFn or persisting.
			s.config.EnableChasmRequestIDDataNode = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.enabledOnReuse)
			s.ErrorIs(update(chasm.WithRequestID(requestID)), chasm.ErrRequestIDAlreadyUsed)
			s.Equal(1, updateCount)

			// An update without a request ID doesn't rewrite the data node.
			s.NoError(update())
			s.Require().Len(mutations, 2)
			s.NotContains(mutations[1].UpsertChasmNodes, requestIDsNodePath)
			s.Equal(2, updateCount)
		})
	}
}

// TestUpdateComponent_RequestIDDataNode_DifferentRequestIDsWithEviction verifies that distinct update
// request IDs each run and are recorded in the data node, and that once history.maximumRequestIDsInChasmDataNode IDs are recorded the oldest is dropped,
// regardless of history.maximumRequestIDsPerExecution (which only caps the execution state).
func (s *chasmEngineSuite) TestUpdateComponent_RequestIDDataNode_DifferentRequestIDsWithEviction() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	})
	s.config.MaximumRequestIDsPerExecution = func(string) int { return 1 }
	const limit = 3
	s.config.MaximumRequestIDsInChasmDataNode = func(string) int { return limit }
	requestIDs := make([]string, limit+1)
	for i := range requestIDs {
		requestIDs[i] = fmt.Sprintf("request-id-%d", i)
	}

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)
	var persisted [][]string
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			s.Empty(request.UpdateWorkflowMutation.ExecutionState.RequestIds)
			node, ok := request.UpdateWorkflowMutation.UpsertChasmNodes[requestIDsNodePath]
			s.True(ok, "each accepted request ID must rewrite the data node")
			requestIDs := &persistencespb.ChasmRequestIDs{}
			s.NoError(serialization.Decode(node.GetData(), requestIDs))
			persisted = append(persisted, slices.Sorted(maps.Keys(requestIDs.GetRequestIds())))
			return tests.UpdateWorkflowExecutionResponse, nil
		}).Times(len(requestIDs))
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(len(requestIDs))

	updateCount := 0
	for _, id := range requestIDs {
		_, err := s.engine.UpdateComponent(
			context.Background(),
			ref,
			func(ctx chasm.MutableContext, component chasm.Component) error {
				updateCount++
				component.(*testComponent).ActivityInfo.ActivityId = fmt.Sprintf("act-%d", updateCount)
				return nil
			},
			chasm.WithRequestID(id),
		)
		s.NoError(err)
	}

	s.Equal(len(requestIDs), updateCount, "distinct request IDs must each run updateFn")
	s.Require().Len(persisted, len(requestIDs))
	s.Equal(requestIDs[:limit], persisted[limit-1],
		"the node keeps up to history.maximumRequestIDsInChasmDataNode IDs, ignoring history.maximumRequestIDsPerExecution")
	s.Equal(requestIDs[limit:], persisted[limit],
		"going over the limit drops the oldest until half the limit remain (here only the new request ID)")
}

// TestUpdateComponent_RequestIDDataNode_ExpiredRequestIDAccepted verifies that the engine applies
// history.requestIDMaxAge to the request IDs data node: a reused request ID older than it is not a duplicate,
// so the update runs again.
func (s *chasmEngineSuite) TestUpdateComponent_RequestIDDataNode_ExpiredRequestIDAccepted() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	})
	// Record times are truncated to whole seconds, so with a 1ns max age a recorded ID is already expired
	// by the next call.
	s.config.RequestIDMaxAge = func(string) time.Duration { return time.Nanosecond }
	requestID := tv.RequestID()

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.UpdateWorkflowExecutionResponse, nil).Times(2)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(2)

	updateCount := 0
	for range 2 {
		_, err := s.engine.UpdateComponent(
			context.Background(),
			ref,
			func(ctx chasm.MutableContext, component chasm.Component) error {
				updateCount++
				component.(*testComponent).ActivityInfo.ActivityId = fmt.Sprintf("act-%d", updateCount)
				return nil
			},
			chasm.WithRequestID(requestID),
		)
		s.NoError(err)
	}
	s.Equal(2, updateCount, "an expired request ID must not be treated as a duplicate")
}

// TestUpdateComponent_StartRequestIDNotDuplicate verifies that start and update request IDs are
// deduplicated independently, as StartWorkflow and SignalWorkflow request IDs are: a start request ID
// recorded in the execution state doesn't block an update with the same ID, which is then recorded in
// the data node only, and a reuse of that update request ID is rejected.
func (s *chasmEngineSuite) TestUpdateComponent_StartRequestIDNotDuplicate() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	})
	requestID := tv.RequestID()

	state := s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil)
	state.ExecutionState.RequestIds = map[string]*persistencespb.RequestIDInfo{
		requestID: {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED},
	}
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil).Times(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			s.Contains(request.UpdateWorkflowMutation.UpsertChasmNodes, requestIDsNodePath)
			return tests.UpdateWorkflowExecutionResponse, nil
		}).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(1)

	updateCount := 0
	update := func() error {
		_, err := s.engine.UpdateComponent(
			context.Background(),
			ref,
			func(ctx chasm.MutableContext, component chasm.Component) error {
				updateCount++
				component.(*testComponent).ActivityInfo.ActivityId = fmt.Sprintf("act-%d", updateCount)
				return nil
			},
			chasm.WithRequestID(requestID),
		)
		return err
	}

	s.NoError(update())
	s.Equal(1, updateCount)

	s.ErrorIs(update(), chasm.ErrRequestIDAlreadyUsed)
	s.Equal(1, updateCount)
}

// loadRunningTestExecution mocks loads of a running test execution from the DB and returns its ref.
func (s *chasmEngineSuite) loadRunningTestExecution(loads int) chasm.ComponentRef {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	})
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			return &persistence.GetWorkflowExecutionResponse{
				State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
					enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
			}, nil
		}).Times(loads)
	return ref
}

// expectPersistedActivityInfo expects one UpdateWorkflowExecution and stores the persisted root state in
// *persisted. It returns the request so callers can inspect tasks.
func (s *chasmEngineSuite) expectPersistedActivityInfo(
	ref chasm.ComponentRef,
	persisted *persistencespb.ActivityInfo,
) **persistence.UpdateWorkflowExecutionRequest {
	var captured *persistence.UpdateWorkflowExecutionRequest
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			captured = request
			if rootNode, ok := request.UpdateWorkflowMutation.UpsertChasmNodes[""]; ok {
				s.NoError(serialization.Decode(rootNode.Data, persisted))
			}
			return tests.UpdateWorkflowExecutionResponse, nil
		}).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(1)
	return &captured
}

func (s *chasmEngineSuite) setActivityField(field func(*persistencespb.ActivityInfo)) func(chasm.MutableContext, chasm.Component) error {
	return func(_ chasm.MutableContext, component chasm.Component) error {
		field(component.(*testComponent).ActivityInfo)
		return nil
	}
}

func (s *chasmEngineSuite) readActivityInfo(ref chasm.ComponentRef) *persistencespb.ActivityInfo {
	var info *persistencespb.ActivityInfo
	s.NoError(s.engine.ReadComponent(context.Background(), ref, func(_ chasm.Context, component chasm.Component) error {
		info = common.CloneProto(component.(*testComponent).ActivityInfo)
		return nil
	}))
	return info
}

const testMaxUnpersistedDuration = 5 * time.Second

func testAutoPersist(*namespace.Namespace) chasm.SpeculativeOptions {
	return chasm.SpeculativeOptions{
		AutoPersist: chasm.AutoPersistOptions{MaxUnpersistedDuration: testMaxUnpersistedDuration},
	}
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_AutoPersistOnTransition() {
	s.registerLibrary(&testChasmLibrary{speculativeOptions: testAutoPersist})
	ref := s.loadRunningTestExecution(1)

	start := s.timeSource.Now()
	_, err := s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = "a" }), chasm.WithSpeculative())
	s.NoError(err)
	s.Require().Len(s.sentMemoryTimers, 1)
	s.Equal(start.Add(testMaxUnpersistedDuration+200*time.Millisecond), s.sentMemoryTimers[0].VisibilityTimestamp)

	// The first speculative transition after the deadline persists everything pending.
	s.timeSource.Update(start.Add(testMaxUnpersistedDuration))
	persisted := &persistencespb.ActivityInfo{}
	s.expectPersistedActivityInfo(ref, persisted)
	_, err = s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.TaskQueue = "b" }), chasm.WithSpeculative())
	s.NoError(err)

	s.Equal("a", persisted.ActivityId)
	s.Equal("b", persisted.TaskQueue)
	s.Equal(ctasks.TaskStateCancelled, s.sentMemoryTimers[0].State())
	s.Len(s.sentMemoryTimers, 1)
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_AutoPersistByWakeup() {
	s.registerLibrary(&testChasmLibrary{speculativeOptions: testAutoPersist})
	executor := newTimerQueueActiveTaskExecutor(
		s.mockShard, s.executionCache, nil, s.mockShard.GetLogger(), metrics.NoopMetricsHandler, s.config, nil, nil,
	)
	ref := s.loadRunningTestExecution(1)

	for _, id := range []string{"a", "b"} {
		_, err := s.engine.UpdateComponent(context.Background(), ref,
			s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = id }), chasm.WithSpeculative())
		s.NoError(err)
	}
	// The first speculative transition sets the deadline; the second joins it.
	s.Require().Len(s.sentMemoryTimers, 1)

	// Fired early: nothing is persisted and the timer is scheduled again for the same time.
	s.NoError(executor.executeChasmMemoryTimerTask(context.Background(), s.sentMemoryTimers[0]))
	s.Require().Len(s.sentMemoryTimers, 2)
	s.Equal(s.sentMemoryTimers[0].VisibilityTimestamp, s.sentMemoryTimers[1].VisibilityTimestamp)

	s.timeSource.Update(s.sentMemoryTimers[1].VisibilityTimestamp)
	persisted := &persistencespb.ActivityInfo{}
	s.expectPersistedActivityInfo(ref, persisted)
	s.NoError(executor.executeChasmMemoryTimerTask(context.Background(), s.sentMemoryTimers[1]))
	s.Equal("b", persisted.ActivityId)

	// A stale timer after the write finds nothing pending and arms no new timer.
	s.NoError(executor.executeChasmMemoryTimerTask(context.Background(), s.sentMemoryTimers[0]))
	s.Len(s.sentMemoryTimers, 2)
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_NoPersistence() {
	// No UpdateWorkflowExecution or NotifyChasmExecution is expected, so either call fails the test.
	ref := s.loadRunningTestExecution(1)

	_, err := s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = "a" }), chasm.WithSpeculative())
	s.NoError(err)
	_, err = s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.TaskQueue = "b" }), chasm.WithSpeculative())
	s.NoError(err)

	info := s.readActivityInfo(ref)
	s.Equal("a", info.ActivityId)
	s.Equal("b", info.TaskQueue)
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_NotifiesPollers() {
	ref := s.loadRunningTestExecution(1)
	notified, unsubscribe := s.engine.notifier.Subscribe(ref.ExecutionKey)
	defer unsubscribe()

	_, err := s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = "a" }), chasm.WithSpeculative())
	s.NoError(err)

	select {
	case <-notified:
	default:
		s.Fail("speculative update didn't notify pollers")
	}
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_FlushedByNextDurableUpdate() {
	ref := s.loadRunningTestExecution(1)
	persisted := &persistencespb.ActivityInfo{}
	s.expectPersistedActivityInfo(ref, persisted)

	_, err := s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = "a" }), chasm.WithSpeculative())
	s.NoError(err)
	_, err = s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.TaskQueue = "b" }))
	s.NoError(err)

	s.Equal("a", persisted.ActivityId)
	s.Equal("b", persisted.TaskQueue)
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_ErrorDropsPendingChanges() {
	ref := s.loadRunningTestExecution(2)

	_, err := s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = "a" }), chasm.WithSpeculative())
	s.NoError(err)
	_, err = s.engine.UpdateComponent(context.Background(), ref,
		func(chasm.MutableContext, chasm.Component) error { return errors.New("rejected") }, chasm.WithSpeculative())
	s.Error(err)

	// The error clears the cached execution, including the earlier speculative change.
	s.Empty(s.readActivityInfo(ref).ActivityId)
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_TasksDeferredToNextWrite() {
	ref := s.loadRunningTestExecution(1)

	_, err := s.engine.UpdateComponent(context.Background(), ref,
		func(ctx chasm.MutableContext, component chasm.Component) error {
			ctx.AddTask(component, chasm.TaskAttributes{}, &commonpb.Payload{Data: []byte("deferred")})
			return nil
		}, chasm.WithSpeculative())
	s.NoError(err)

	request := s.expectPersistedActivityInfo(ref, &persistencespb.ActivityInfo{})
	_, err = s.engine.UpdateComponent(context.Background(), ref,
		func(chasm.MutableContext, chasm.Component) error { return nil })
	s.NoError(err)

	var chasmTasks []tasks.Task
	for _, categoryTasks := range (*request).UpdateWorkflowMutation.Tasks {
		for _, task := range categoryTasks {
			if _, ok := task.(*tasks.ChasmTask); ok {
				chasmTasks = append(chasmTasks, task)
			}
		}
	}
	s.Len(chasmTasks, 1)
}

func (s *chasmEngineSuite) enableSpeculativeTasks() {
	s.registerLibrary(&testChasmLibrary{
		speculativeOptions: func(*namespace.Namespace) chasm.SpeculativeOptions {
			return chasm.SpeculativeOptions{EnableTasks: true}
		},
	})
}

func (s *chasmEngineSuite) addSideEffectTaskSpeculatively(ref chasm.ComponentRef, data string) {
	_, err := s.engine.UpdateComponent(context.Background(), ref,
		func(ctx chasm.MutableContext, component chasm.Component) error {
			ctx.AddTask(component, chasm.TaskAttributes{}, &commonpb.Payload{Data: []byte(data)})
			return nil
		}, chasm.WithSpeculative())
	s.NoError(err)
}

func (s *chasmEngineSuite) runSpeculativeWakeup(wakeup *tasks.ChasmMemoryTimerTask) {
	executor := newTimerQueueActiveTaskExecutor(
		s.mockShard,
		s.executionCache,
		nil,
		s.mockShard.GetLogger(),
		metrics.NoopMetricsHandler,
		s.config,
		nil,
		s.engine,
	)
	executor.circuitBreakerPool = s.circuitBreakerPool
	runHandlers := captureChasmSideEffects(executor)
	s.NoError(executor.executeChasmMemoryTimerTask(context.Background(), wakeup))
	runHandlers()
}

func (s *chasmEngineSuite) TestSpeculativeUpdate_ArmsWakeupForOptedInComponent() {
	s.enableSpeculativeTasks()
	ref := s.loadRunningTestExecution(1)

	s.addSideEffectTaskSpeculatively(ref, "speculative")

	s.Require().Len(s.sentMemoryTimers, 1)
	wakeup := s.sentMemoryTimers[0]
	s.Equal(ref.BusinessID, wakeup.WorkflowID)
	s.Equal(ref.RunID, wakeup.RunID)
	s.Equal(s.archetypeID, chasm.ArchetypeID(wakeup.ArchetypeID))
	s.NotZero(wakeup.TaskID)
}

func (s *chasmEngineSuite) TestSpeculativeUpdate_NoWakeupWithoutOptIn() {
	s.enableSpeculativeTasks()
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	ref := chasm.NewComponentRef[*testComponentNoMetadata](chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	})
	noOptInTypeID, ok := s.registry.ComponentIDFor(&testComponentNoMetadata{})
	s.True(ok)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
			state := s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil)
			state.ChasmNodes[""].Metadata.GetComponentAttributes().TypeId = noOptInTypeID
			return &persistence.GetWorkflowExecutionResponse{State: state}, nil
		}).Times(1)

	s.addSideEffectTaskSpeculatively(ref, "speculative")

	s.Empty(s.sentMemoryTimers)
}

func (s *chasmEngineSuite) TestSpeculativeUpdate_WakeupRunsSideEffect() {
	s.enableSpeculativeTasks()
	ref := s.loadRunningTestExecution(1)
	s.addSideEffectTaskSpeculatively(ref, "speculative")
	s.Require().Len(s.sentMemoryTimers, 1)

	var executed []string
	s.sideEffectTaskHandler.executeFn = func(ctx context.Context, taskRef chasm.ComponentRef, payload *commonpb.Payload) error {
		executed = append(executed, string(payload.Data))
		// The in-memory ref resolves through the engine without the execution lock held.
		return s.engine.ReadComponent(ctx, taskRef, func(chasm.Context, chasm.Component) error { return nil })
	}

	s.runSpeculativeWakeup(s.sentMemoryTimers[0])
	s.Equal([]string{"speculative"}, executed)

	// The task was taken; firing the same wake-up again runs nothing.
	s.runSpeculativeWakeup(s.sentMemoryTimers[0])
	s.Equal([]string{"speculative"}, executed)
}

func (s *chasmEngineSuite) TestSpeculativeUpdate_DestinationTaskGetsOutboundTimeout() {
	s.enableSpeculativeTasks()
	ref := s.loadRunningTestExecution(1)
	_, err := s.engine.UpdateComponent(context.Background(), ref,
		func(ctx chasm.MutableContext, component chasm.Component) error {
			ctx.AddTask(component, chasm.TaskAttributes{Destination: "destination"}, &commonpb.Payload{})
			return nil
		}, chasm.WithSpeculative())
	s.NoError(err)
	s.Require().Len(s.sentMemoryTimers, 1)

	var remaining time.Duration
	s.sideEffectTaskHandler.executeFn = func(ctx context.Context, _ chasm.ComponentRef, _ *commonpb.Payload) error {
		deadline, ok := ctx.Deadline()
		s.True(ok)
		remaining = time.Until(deadline)
		return nil
	}
	s.runSpeculativeWakeup(s.sentMemoryTimers[0])
	s.Greater(remaining, taskTimeout)
}

func (s *chasmEngineSuite) TestSpeculativeOutboundSharesCircuitBreaker() {
	s.enableSpeculativeTasks()
	ref := s.loadRunningTestExecution(1)
	taskID, ok := s.registry.TaskIDFor(&commonpb.Payload{})
	s.Require().True(ok)
	rt, ok := s.registry.TaskByID(taskID)
	s.Require().True(ok)
	breaker := s.circuitBreakerPool.Get(tasks.TaskGroupNamespaceIDAndDestination{
		TaskGroup: rt.TaskGroup(), NamespaceID: ref.NamespaceID, Destination: "destination",
	})
	addTask := func() {
		_, err := s.engine.UpdateComponent(context.Background(), ref,
			func(ctx chasm.MutableContext, component chasm.Component) error {
				ctx.AddTask(component, chasm.TaskAttributes{Destination: "destination"}, &commonpb.Payload{})
				return nil
			}, chasm.WithSpeculative())
		s.Require().NoError(err)
	}
	var calls int
	var handlerErr error
	s.sideEffectTaskHandler.executeFn = func(context.Context, chasm.ComponentRef, *commonpb.Payload) error {
		calls++
		return queueserrors.NewDestinationDownError("unavailable", handlerErr)
	}

	// The handler recorded the failure itself. The breaker sees it and the task is complete.
	addTask()
	s.runSpeculativeWakeup(s.sentMemoryTimers[0])
	s.Equal(uint32(1), breaker.Counts().TotalFailures)
	s.Len(s.sentMemoryTimers, 1)

	// An underlying handler error needs its one retry.
	handlerErr = errors.New("failed to record the result")
	addTask()
	s.Require().Len(s.sentMemoryTimers, 2)
	s.runSpeculativeWakeup(s.sentMemoryTimers[1])
	s.Require().Len(s.sentMemoryTimers, 3)
	s.Equal(2, calls)

	// Other outbound traffic opens the same breaker before the last attempt runs.
	for range 6 {
		if breaker.State() == gobreaker.StateOpen {
			break
		}
		done, err := breaker.Allow()
		s.Require().NoError(err)
		done(false)
	}
	s.Require().Equal(gobreaker.StateOpen, breaker.State())
	// The shared policy jitters each delay between 80% and 100% of its nominal interval.
	for rejection, nominalDelay := range []time.Duration{3 * time.Second, 4500 * time.Millisecond, 6750 * time.Millisecond} {
		i := rejection + 2
		wakeup := s.sentMemoryTimers[i]
		s.timeSource.Update(wakeup.VisibilityTimestamp)
		s.runSpeculativeWakeup(wakeup)
		s.Require().Len(s.sentMemoryTimers, i+2)
		delay := s.sentMemoryTimers[i+1].VisibilityTimestamp.Sub(wakeup.VisibilityTimestamp)
		s.GreaterOrEqual(delay, nominalDelay*8/10)
		s.LessOrEqual(delay, nominalDelay)
		s.Equal(2, calls)
	}
}

func (s *chasmEngineSuite) TestSpeculativeUpdate_NormalWriteThenStaleWakeup() {
	s.enableSpeculativeTasks()
	ref := s.loadRunningTestExecution(1)
	s.addSideEffectTaskSpeculatively(ref, "speculative")
	s.Require().Len(s.sentMemoryTimers, 1)

	// A normal write persists the speculative task as a regular CHASM task.
	s.expectPersistedActivityInfo(ref, &persistencespb.ActivityInfo{})
	_, err := s.engine.UpdateComponent(context.Background(), ref,
		func(chasm.MutableContext, chasm.Component) error { return nil })
	s.NoError(err)

	s.sideEffectTaskHandler.executeFn = func(context.Context, chasm.ComponentRef, *commonpb.Payload) error {
		s.Fail("persisted task must not also run from memory")
		return nil
	}
	s.runSpeculativeWakeup(s.sentMemoryTimers[0])
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_RefUsable() {
	ref := s.loadRunningTestExecution(1)

	serializedRef, err := s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = "a" }), chasm.WithSpeculative())
	s.NoError(err)
	speculativeRef, err := chasm.DeserializeComponentRef(serializedRef)
	s.NoError(err)

	s.Equal("a", s.readActivityInfo(speculativeRef).ActivityId)

	persisted := &persistencespb.ActivityInfo{}
	s.expectPersistedActivityInfo(ref, persisted)
	_, err = s.engine.UpdateComponent(context.Background(), speculativeRef,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.TaskQueue = "b" }))
	s.NoError(err)
	s.Equal("a", persisted.ActivityId)
	s.Equal("b", persisted.TaskQueue)
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_UnsavedChildNilRef() {
	s.enableSpeculativeTasks()
	ref := s.loadRunningTestExecution(1)

	// A speculative transition creates a child with a side-effect task.
	_, err := s.engine.UpdateComponent(context.Background(), ref,
		func(ctx chasm.MutableContext, component chasm.Component) error {
			child := &testChildComponent{ActivityInfo: &persistencespb.ActivityInfo{}}
			component.(*testComponent).Child = chasm.NewComponentField(ctx, child)
			ctx.AddTask(child, chasm.TaskAttributes{}, &commonpb.Memo{})
			return nil
		}, chasm.WithSpeculative())
	s.NoError(err)
	s.Require().Len(s.sentMemoryTimers, 1)

	// The task updates its own unsaved child through the in-memory ref.
	var executed int
	var childRef []byte
	var updateErr error
	s.childTaskHandler.executeFn = func(ctx context.Context, taskRef chasm.ComponentRef) error {
		executed++
		childRef, updateErr = s.engine.UpdateComponent(ctx, taskRef,
			func(_ chasm.MutableContext, component chasm.Component) error {
				component.(*testChildComponent).ActivityInfo.ActivityId = "updated"
				return nil
			}, chasm.WithSpeculative())
		return updateErr
	}
	s.runSpeculativeWakeup(s.sentMemoryTimers[0])

	s.NoError(updateErr)
	s.Nil(childRef)
	s.Equal(1, executed)
	s.NoError(s.engine.ReadComponent(context.Background(), ref, func(ctx chasm.Context, component chasm.Component) error {
		child := component.(*testComponent).Child.Get(ctx)
		s.Equal("updated", child.ActivityInfo.GetActivityId())
		return nil
	}))
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_CloseIsPersisted() {
	ref := s.loadRunningTestExecution(1)
	worker := &commonpb.Principal{Type: "jwt", Name: "worker"}

	_, err := s.engine.UpdateComponent(context.Background(), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = "a" }), chasm.WithSpeculative())
	s.NoError(err)

	persisted := &persistencespb.ActivityInfo{}
	request := s.expectPersistedActivityInfo(ref, persisted)
	_, err = s.engine.UpdateComponent(headers.SetPrincipal(context.Background(), worker), ref,
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.CancelRequested = true }), chasm.WithSpeculative())
	s.NoError(err)

	mutation := (*request).UpdateWorkflowMutation
	s.Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, mutation.ExecutionState.State)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, mutation.ExecutionState.Status)
	s.ProtoEqual(worker, mutation.UpsertChasmNodes[""].GetMetadata().GetComponentAttributes().GetClosedByPrincipal())
	// The earlier pending speculative change is persisted in the same write.
	s.Equal("a", persisted.ActivityId)
	s.True(persisted.CancelRequested)
}

func (s *chasmEngineSuite) TestUpdateComponent_Speculative_RequestIDDedup() {
	ref := s.loadRunningTestExecution(1)

	calls := 0
	updateFn := func(chasm.MutableContext, chasm.Component) error {
		calls++
		return nil
	}
	_, err := s.engine.UpdateComponent(context.Background(), ref, updateFn,
		chasm.WithSpeculative(), chasm.WithRequestID("r1"))
	s.NoError(err)
	_, err = s.engine.UpdateComponent(context.Background(), ref, updateFn,
		chasm.WithSpeculative(), chasm.WithRequestID("r1"))
	s.ErrorIs(err, chasm.ErrRequestIDAlreadyUsed)
	s.Equal(1, calls)
}

func (s *chasmEngineSuite) TestReadComponent_Success() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)
	expectedActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: expectedActivityID,
			}, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)

	err := s.engine.ReadComponent(
		context.Background(),
		ref,
		func(
			ctx chasm.Context,
			component chasm.Component,
		) error {
			tc, ok := component.(*testComponent)
			s.True(ok)
			s.Equal(expectedActivityID, tc.ActivityInfo.ActivityId)

			closeTime := ctx.ExecutionInfo().CloseTime
			s.True(closeTime.IsZero(), "CloseTime should be zero when component is still running")
			return nil
		},
	)
	s.NoError(err)
}

func (s *chasmEngineSuite) TestReadComponent_SetsContextMetadata() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)
	expectedActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: expectedActivityID,
			}, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)

	requestCtx := newTestMetadataContext("read-request")

	err := s.engine.ReadComponent(
		requestCtx,
		ref,
		func(
			ctx chasm.Context,
			component chasm.Component,
		) error {
			s.assertTestContextMetadata(requestCtx, expectedActivityID, "read-request")
			return nil
		},
	)
	s.NoError(err)
}

// TestPollComponent_Success_NoWait tests the behavior of PollComponent when the predicate is
// satisfied at the outset.
func (s *chasmEngineSuite) TestPollComponent_Success_NoWait() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)
	expectedActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: expectedActivityID,
			}, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)

	newSerializedRef, err := s.engine.PollComponent(
		context.Background(),
		ref,
		func(ctx chasm.Context, component chasm.Component) (bool, error) {
			return true, nil
		},
	)
	s.NoError(err)

	newRef, err := chasm.DeserializeComponentRef(newSerializedRef)
	s.NoError(err)
	s.Equal(ref.BusinessID, newRef.BusinessID)
}

func (s *chasmEngineSuite) TestPollComponent_SetsContextMetadata() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)
	expectedActivityID := tv.ActivityID()

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(ref.ExecutionKey, &persistencespb.ActivityInfo{
				ActivityId: expectedActivityID,
			}, enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil),
		}, nil).Times(1)

	requestCtx := newTestMetadataContext("poll-request")

	_, err := s.engine.PollComponent(
		requestCtx,
		ref,
		func(ctx chasm.Context, component chasm.Component) (bool, error) {
			s.assertTestContextMetadata(requestCtx, expectedActivityID, "poll-request")
			return true, nil
		},
	)
	s.NoError(err)
}

// TestPollComponent_Success_Wait tests the waiting behavior of PollComponent.
func (s *chasmEngineSuite) TestPollComponent_Success_Wait() {
	s.config.EnableCHASMSkipPersistence = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

	testCases := []struct {
		name          string
		useEmptyRunID bool
	}{
		{"NonEmptyRunID", false},
		{"EmptyRunID", true},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.testPollComponentWait(tc.useEmptyRunID)
		})
	}
}

func (s *chasmEngineSuite) testPollComponentWait(useEmptyRunID bool) {
	// The predicate is not satisfied at the outset, so the call blocks waiting for notifications.
	// UpdateComponent is used twice to update the execution in a way which does not satisfy the
	// predicate, and a final third time in a way that does satisfy the predicate, causing the
	// long-poll to return.
	//
	// All three UpdateComponent calls result in a workflow execution mutation (UpdateWorkflowExecution
	// is always called). However, only the third call actually mutates CHASM node data, so
	// NotifyChasmExecution fires exactly once - for that satisfying update - which is sufficient
	// to wake the poll.
	const numUpdatesTotal = 3
	const numChasmNodeUpdates = 1 // only the satisfying update changes CHASM node bytes

	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	activityID := tv.ActivityID()

	// The poll ref may have empty RunID
	pollRunID := tv.RunID()
	if useEmptyRunID {
		pollRunID = ""
	}
	pollRef := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       pollRunID,
		},
	)

	// The resolved execution key always has the actual RunID.
	resolvedKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	}

	// The update ref always uses the resolved key.
	updateRef := chasm.NewComponentRef[*testComponent](resolvedKey)

	// For empty RunID, GetCurrentExecution is called to resolve it.
	if useEmptyRunID {
		s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
			Return(&persistence.GetCurrentExecutionResponse{
				RunID: tv.RunID(),
			}, nil).AnyTimes()
	}

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				resolvedKey,
				&persistencespb.ActivityInfo{},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				nil),
		}, nil).
		Times(1) // subsequent reads during UpdateComponent and PollComponent are from cache
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.UpdateWorkflowExecutionResponse, nil).
		Times(numUpdatesTotal)
	s.mockEngine.EXPECT().NotifyChasmExecution(resolvedKey, gomock.Any()).DoAndReturn(
		func(key chasm.ExecutionKey, ref []byte) {
			s.engine.notifier.Notify(key)
		},
	).Times(numChasmNodeUpdates)

	pollErr := make(chan error)
	pollResult := make(chan []byte)
	pollComponent := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		newSerializedRef, err := s.engine.PollComponent(
			ctx,
			pollRef,
			func(ctx chasm.Context, component chasm.Component) (bool, error) {
				tc, ok := component.(*testComponent)
				s.True(ok)
				satisfied := tc.ActivityInfo.ActivityId == activityID
				return satisfied, nil
			},
		)
		pollErr <- err
		pollResult <- newSerializedRef
	}
	updateComponent := func(satisfyPredicate bool) {
		_, err := s.engine.UpdateComponent(
			context.Background(),
			updateRef,
			func(ctx chasm.MutableContext, component chasm.Component) error {
				tc, ok := component.(*testComponent)
				s.True(ok)
				if satisfyPredicate {
					tc.ActivityInfo.ActivityId = activityID
				}
				return nil
			},
		)
		s.NoError(err)
	}
	assertEmptyChan := func(ch chan []byte) {
		select {
		case <-ch:
			s.FailNow("expected channel to be empty")
		default:
		}
	}

	// Start a PollComponent call. It will not return until the third execution update.
	go pollComponent()

	// Perform two execution updates that do not satisfy the predicate followed by one that does.
	for range 2 {
		updateComponent(false)
		time.Sleep(100 * time.Millisecond) //nolint:forbidigo
		assertEmptyChan(pollResult)
	}
	updateComponent(true)
	// The poll call has returned.
	s.NoError(<-pollErr)
	newSerializedRef := <-pollResult
	s.NotNil(newSerializedRef)

	newRef, err := chasm.DeserializeComponentRef(newSerializedRef)
	s.NoError(err)
	s.Equal(tests.NamespaceID.String(), newRef.NamespaceID)
	s.Equal(tv.WorkflowID(), newRef.BusinessID)
	s.Equal(tv.RunID(), newRef.RunID)

	newActivityID := make(chan string, 1)
	err = s.engine.ReadComponent(
		context.Background(),
		newRef,
		func(
			ctx chasm.Context,
			component chasm.Component,
		) error {
			tc, ok := component.(*testComponent)
			s.True(ok)
			newActivityID <- tc.ActivityInfo.ActivityId
			return nil
		},
	)
	s.NoError(err)
	s.Equal(activityID, <-newActivityID)
}

// TestPollComponent_ShardClosed verifies that a poll blocked waiting for notifications returns a
// ShardOwnershipLost service error as soon as the shard moves off this host, rather than blocking
// until the context deadline.
func (s *chasmEngineSuite) TestPollComponent_ShardClosed() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	resolvedKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	}
	pollRef := chasm.NewComponentRef[*testComponent](resolvedKey)

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				resolvedKey,
				&persistencespb.ActivityInfo{},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				nil),
		}, nil).
		AnyTimes()

	s.mockShard.Resource.HistoryServiceResolver.EXPECT().
		Lookup(convert.Int32ToString(s.mockShard.GetShardID())).
		Return(membership.NewHostInfoFromAddress("owner-host:1234"), nil).
		Times(1)
	s.mockShard.Resource.HostInfoProvider.EXPECT().
		HostInfo().
		Return(membership.NewHostInfoFromAddress("current-host:5678")).
		Times(1)

	pollErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// Predicate is never satisfied, so the poll subscribes and blocks.
		_, err := s.engine.PollComponent(
			ctx,
			pollRef,
			func(chasm.Context, chasm.Component) (bool, error) {
				return false, nil
			},
		)
		pollErr <- err
	}()

	// Let the poll park in its select, then move the shard off this host.
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo
	s.mockShard.UnloadForOwnershipLost()

	select {
	case err := <-pollErr:
		var solErr *serviceerrors.ShardOwnershipLost
		s.ErrorAs(err, &solErr)
		s.Equal("owner-host:1234", solErr.OwnerHost)
		s.Equal("current-host:5678", solErr.CurrentHost)
	case <-time.After(5 * time.Second):
		s.FailNow("poll did not return after shard close")
	}
}

// TestPollComponent_StaleState tests that PollComponent returns a user-friendly Unavailable error
// when the submitted component reference is ahead of persisted state (e.g. due to namespace
// failover).
func (s *chasmEngineSuite) TestPollComponent_StaleState() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	}

	testComponentTypeID, ok := s.mockShard.ChasmRegistry().ComponentIDFor(&testComponent{})
	s.True(ok)

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				executionKey,
				&persistencespb.ActivityInfo{},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				nil),
		}, nil).AnyTimes()

	pRef := &persistencespb.ChasmComponentRef{
		NamespaceId: executionKey.NamespaceID,
		BusinessId:  executionKey.BusinessID,
		RunId:       executionKey.RunID,
		ArchetypeId: uint32(testComponentTypeID),
		ExecutionVersionedTransition: &persistencespb.VersionedTransition{
			NamespaceFailoverVersion: s.namespaceEntry.FailoverVersion(executionKey.BusinessID) + 1, // ahead of persisted state
			TransitionCount:          testTransitionCount,
		},
	}
	staleToken, err := pRef.Marshal()
	s.NoError(err)
	staleRef, err := chasm.DeserializeComponentRef(staleToken)
	s.NoError(err)

	_, err = s.engine.PollComponent(
		context.Background(),
		staleRef,
		func(ctx chasm.Context, component chasm.Component) (bool, error) {
			s.Fail("predicate should not be called with stale ref")
			return false, nil
		},
	)
	s.Error(err)
	var unavailable *serviceerror.Unavailable
	s.ErrorAs(err, &unavailable)
	s.Equal("stale state, please retry", unavailable.Message)
}

func (s *chasmEngineSuite) TestCloseTime_ReturnsNonZeroWhenCompleted() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)

	expectedCloseTime := s.mockShard.GetTimeSource().Now()

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				ref.ExecutionKey,
				&persistencespb.ActivityInfo{
					ActivityId: tv.ActivityID(),
				},
				enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
				enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				timestamppb.New(expectedCloseTime),
			),
		}, nil).Times(1)

	err := s.engine.ReadComponent(
		context.Background(),
		ref,
		func(
			ctx chasm.Context,
			component chasm.Component,
		) error {
			// Verify CloseTime returns non-zero time when component is completed
			closeTime := ctx.ExecutionInfo().CloseTime
			s.False(closeTime.IsZero(), "CloseTime should be non-zero when component is completed")
			s.Equal(expectedCloseTime.Unix(), closeTime.Unix(), "CloseTime should match the expected close time")
			return nil
		},
	)
	s.NoError(err)
}

func (s *chasmEngineSuite) TestStateTransitionCount() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  tv.WorkflowID(),
			RunID:       tv.RunID(),
		},
	)

	initialCount := int64(5)
	state := s.buildPersistenceMutableState(
		ref.ExecutionKey,
		&persistencespb.ActivityInfo{ActivityId: ""},
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		nil,
	)
	state.ExecutionInfo.StateTransitionCount = initialCount

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil).Times(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.UpdateWorkflowExecutionResponse, nil).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(ref.ExecutionKey, gomock.Any()).Return().Times(1)

	_, err := s.engine.UpdateComponent(
		context.Background(),
		ref,
		func(ctx chasm.MutableContext, component chasm.Component) error {
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = tv.ActivityID()
			return nil
		},
	)
	s.NoError(err)

	err = s.engine.ReadComponent(
		context.Background(),
		ref,
		func(ctx chasm.Context, component chasm.Component) error {
			s.Equal(initialCount+1, ctx.ExecutionInfo().StateTransitionCount)
			return nil
		},
	)
	s.NoError(err)
}

// useExistingPolicy lets UpdateWithStartExecution update a running execution, which the default
// BusinessIDConflictPolicyFail rejects.
var useExistingPolicy = chasm.WithBusinessIDPolicy(
	chasm.BusinessIDReusePolicyAllowDuplicate,
	chasm.BusinessIDConflictPolicyUseExisting,
)

func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingRunning() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	existingActivityID := tv.ActivityID()

	// Mock GetCurrentExecution to return the current run.
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{
			RunID: tv.RunID(),
		}, nil).Times(1)

	// Mock GetWorkflowExecution for the running execution.
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				chasm.ExecutionKey{
					NamespaceID: executionKey.NamespaceID,
					BusinessID:  executionKey.BusinessID,
					RunID:       tv.RunID(),
				},
				&persistencespb.ActivityInfo{
					ActivityId: existingActivityID,
				},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				nil,
			),
		}, nil).Times(1)

	// Only existing execution is updated, no new execution.
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.UpdateWorkflowExecutionRequest,
		) (*persistence.UpdateWorkflowExecutionResponse, error) {
			// Verify existing execution was updated.
			s.NotNil(request.UpdateWorkflowMutation)
			s.Len(request.UpdateWorkflowMutation.UpsertChasmNodes, 1)
			updatedNode, ok := request.UpdateWorkflowMutation.UpsertChasmNodes[""]
			s.True(ok)

			activityInfo := &persistencespb.ActivityInfo{}
			err := serialization.Decode(updatedNode.Data, activityInfo)
			s.NoError(err)
			s.Equal("updated-"+existingActivityID, activityInfo.ActivityId)

			s.Nil(request.NewWorkflowSnapshot)

			return tests.UpdateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	result, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("newFn should not be called when execution exists and is running")
			return nil, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = "updated-" + tc.ActivityInfo.ActivityId
			return nil
		},
		useExistingPolicy,
	)
	s.NoError(err)

	// Verify returned key is for the existing execution.
	s.Equal(string(tests.NamespaceID), result.ExecutionKey.NamespaceID)
	s.Equal(tv.WorkflowID(), result.ExecutionKey.BusinessID)
	s.Equal(tv.RunID(), result.ExecutionKey.RunID)

	deserializedRef, err := chasm.DeserializeComponentRef(result.ExecutionRef)
	s.NoError(err)
	s.Equal(result.ExecutionKey, deserializedRef.ExecutionKey)
}

// TestUpdateWithStartExecution_ExistingRunning_RequestIDDedup verifies that UpdateWithStart on a running
// execution records its request ID as a start request ID (in the execution state, not the request IDs
// data node), and that a retry with the same request ID returns the existing run without running updateFn
// again.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingRunning_RequestIDDedup() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	requestID := tv.RequestID()

	// The current run is resolved on each call; the mutable state is loaded once and cached.
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{RunID: tv.RunID()}, nil).Times(2)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				chasm.ExecutionKey{NamespaceID: executionKey.NamespaceID, BusinessID: executionKey.BusinessID, RunID: tv.RunID()},
				&persistencespb.ActivityInfo{ActivityId: tv.ActivityID()},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				nil,
			),
		}, nil).Times(1)
	// Only the first call persists.
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			s.Contains(request.UpdateWorkflowMutation.ExecutionState.RequestIds, requestID,
				"an UpdateWithStart request ID is a start request ID, recorded in the execution state")
			s.NotContains(request.UpdateWorkflowMutation.UpsertChasmNodes, requestIDsNodePath)
			return tests.UpdateWorkflowExecutionResponse, nil
		}).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	updateCount := 0
	updateWithStart := func() (chasm.EngineUpdateWithStartExecutionResult, error) {
		return s.engine.UpdateWithStartExecution(
			context.Background(),
			chasm.NewComponentRef[*testComponent](executionKey),
			func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
				s.Fail("newFn should not be called when execution exists and is running")
				return nil, nil
			},
			func(ctx chasm.MutableContext, component chasm.Component) error {
				updateCount++
				component.(*testComponent).ActivityInfo.ActivityId = fmt.Sprintf("act-%d", updateCount)
				return nil
			},
			chasm.WithRequestID(requestID),
			useExistingPolicy,
		)
	}

	result, err := updateWithStart()
	s.NoError(err)
	s.False(result.Created)
	s.False(result.Deduplicated)
	s.Equal(tv.RunID(), result.ExecutionKey.RunID)
	s.Equal(1, updateCount)

	// The retry returns the existing run, like a retried StartExecution, without running updateFn.
	retryResult, err := updateWithStart()
	s.NoError(err)
	s.False(retryResult.Created)
	s.True(retryResult.Deduplicated)
	s.Equal(tv.RunID(), retryResult.ExecutionKey.RunID)
	retryRef, err := chasm.DeserializeComponentRef(retryResult.ExecutionRef)
	s.NoError(err)
	s.Equal(retryResult.ExecutionKey, retryRef.ExecutionKey)
	s.Equal(1, updateCount, "updateFn must not run again for a reused request ID")
}

// TestUpdateWithStartExecution_ExistingRunning_RequestIDDedup_ConflictPolicyFail verifies that a retried
// UpdateWithStart returns the existing run even under BusinessIDConflictPolicyFail, since the dedup check
// runs before the conflict policy, as for a retried StartExecution.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingRunning_RequestIDDedup_ConflictPolicyFail() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	requestID := tv.RequestID()

	state := s.buildPersistenceMutableState(
		chasm.ExecutionKey{NamespaceID: executionKey.NamespaceID, BusinessID: executionKey.BusinessID, RunID: tv.RunID()},
		&persistencespb.ActivityInfo{ActivityId: tv.ActivityID()},
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		nil,
	)
	// The execution was created by this request ID.
	state.ExecutionState.CreateRequestId = requestID
	state.ExecutionState.RequestIds = map[string]*persistencespb.RequestIDInfo{
		requestID: {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED},
	}
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{RunID: tv.RunID()}, nil).Times(1)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil).Times(1)
	// No UpdateWorkflowExecution or CreateWorkflowExecution.

	result, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("startFn should not be called when execution is running")
			return nil, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			s.Fail("updateFn should not run for a reused request ID")
			return nil
		},
		chasm.WithRequestID(requestID),
	)
	s.NoError(err)
	s.False(result.Created)
	s.Equal(tv.RunID(), result.ExecutionKey.RunID)
}

// TestUpdateWithStartExecution_ExistingRunning_NoRequestID verifies that without a caller-supplied request
// ID, UpdateWithStart updates are not deduplicated and the generated (tracing) request ID is not recorded.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingRunning_NoRequestID() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}

	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{RunID: tv.RunID()}, nil).Times(2)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				chasm.ExecutionKey{NamespaceID: executionKey.NamespaceID, BusinessID: executionKey.BusinessID, RunID: tv.RunID()},
				&persistencespb.ActivityInfo{ActivityId: tv.ActivityID()},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				nil,
			),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
			s.Empty(request.UpdateWorkflowMutation.ExecutionState.RequestIds,
				"no request ID should be recorded when none is supplied")
			return tests.UpdateWorkflowExecutionResponse, nil
		}).Times(2)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(2)

	updateCount := 0
	for range 2 {
		_, err := s.engine.UpdateWithStartExecution(
			context.Background(),
			chasm.NewComponentRef[*testComponent](executionKey),
			func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
				s.Fail("newFn should not be called when execution exists and is running")
				return nil, nil
			},
			func(ctx chasm.MutableContext, component chasm.Component) error {
				updateCount++
				component.(*testComponent).ActivityInfo.ActivityId = fmt.Sprintf("act-%d", updateCount)
				return nil
			},
			useExistingPolicy,
		)
		s.NoError(err)
	}
	s.Equal(2, updateCount, "updateFn must run on every call when not deduplicated")
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingRunning_SetsContextMetadata() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	existingActivityID := tv.ActivityID()
	updatedActivityID := "updated-" + existingActivityID

	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{
			RunID: tv.RunID(),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				chasm.ExecutionKey{
					NamespaceID: executionKey.NamespaceID,
					BusinessID:  executionKey.BusinessID,
					RunID:       tv.RunID(),
				},
				&persistencespb.ActivityInfo{
					ActivityId: existingActivityID,
				},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				nil,
			),
		}, nil).Times(1)
	s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.UpdateWorkflowExecutionResponse, nil).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	requestCtx := newTestMetadataContext("update-with-start-existing")

	_, err := s.engine.UpdateWithStartExecution(
		requestCtx,
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("newFn should not be called when execution exists and is running")
			return nil, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = updatedActivityID
			return nil
		},
		useExistingPolicy,
	)
	s.NoError(err)
	s.assertTestContextMetadata(requestCtx, updatedActivityID, "update-with-start-existing")
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_NotFound() {
	tv := testvars.New(s.T())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	newActivityID := tv.Any().String()

	// Mock GetCurrentExecution to return NotFound.
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("execution not found")).Times(1)

	// Mock CreateWorkflowExecution for brand new execution.
	var createdRunID string
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			s.Equal(persistence.CreateWorkflowModeBrandNew, request.Mode)

			s.NotNil(request.NewWorkflowSnapshot)
			createdRunID = request.NewWorkflowSnapshot.ExecutionState.RunId
			s.NotEmpty(createdRunID)

			s.Len(request.NewWorkflowSnapshot.ChasmNodes, 1)
			newNode, ok := request.NewWorkflowSnapshot.ChasmNodes[""]
			s.True(ok)

			newActivityInfo := &persistencespb.ActivityInfo{}
			err := serialization.Decode(newNode.Data, newActivityInfo)
			s.NoError(err)
			// Verify both newFn and updateFn effects are present
			s.Equal("updated-"+newActivityID, newActivityInfo.ActivityId)

			return tests.CreateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	newFnCalled := false
	updateFnCalled := false
	result, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			newFnCalled = true
			return &testComponent{
				ActivityInfo: &persistencespb.ActivityInfo{
					ActivityId: newActivityID,
				},
			}, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			updateFnCalled = true
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = "updated-" + tc.ActivityInfo.ActivityId
			return nil
		},
	)
	s.NoError(err)
	s.True(newFnCalled, "newFn should be called")
	s.True(updateFnCalled, "updateFn should be called after newFn")

	// Verify returned key is for the new execution.
	s.Equal(string(tests.NamespaceID), result.ExecutionKey.NamespaceID)
	s.Equal(tv.WorkflowID(), result.ExecutionKey.BusinessID)
	s.Equal(createdRunID, result.ExecutionKey.RunID)

	deserializedRef, err := chasm.DeserializeComponentRef(result.ExecutionRef)
	s.NoError(err)
	s.Equal(result.ExecutionKey, deserializedRef.ExecutionKey)
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_Speculative_ExistingRunning() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}

	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{RunID: tv.RunID()}, nil).Times(1)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				chasm.ExecutionKey{NamespaceID: executionKey.NamespaceID, BusinessID: executionKey.BusinessID, RunID: tv.RunID()},
				&persistencespb.ActivityInfo{},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				nil,
			),
		}, nil).Times(1)
	// No UpdateWorkflowExecution is expected.

	result, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("startFn must not run for an existing execution")
			return nil, nil
		},
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = "a" }),
		useExistingPolicy,
		chasm.WithSpeculative(),
	)
	s.NoError(err)
	s.False(result.Created)
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_Speculative_CreatesNormally() {
	tv := testvars.New(s.T())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}

	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("execution not found")).Times(1)
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.CreateWorkflowExecutionResponse, nil).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	result, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(chasm.MutableContext) (chasm.RootComponent, error) {
			return &testComponent{ActivityInfo: &persistencespb.ActivityInfo{}}, nil
		},
		s.setActivityField(func(info *persistencespb.ActivityInfo) { info.ActivityId = "a" }),
		chasm.WithSpeculative(),
	)
	s.NoError(err)
	s.True(result.Created)
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_NotFound_SetsContextMetadata() {
	tv := testvars.New(s.T())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	newActivityID := "updated-" + tv.Any().String()

	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("execution not found")).Times(1)
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(tests.CreateWorkflowExecutionResponse, nil).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	requestCtx := newTestMetadataContext("update-with-start-create")

	_, err := s.engine.UpdateWithStartExecution(
		requestCtx,
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			return &testComponent{
				ActivityInfo: &persistencespb.ActivityInfo{
					ActivityId: tv.Any().String(),
				},
			}, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = newActivityID
			return nil
		},
	)
	s.NoError(err)
	s.assertTestContextMetadata(requestCtx, newActivityID, "update-with-start-create")
}

// TestUpdateWithStartExecution_AssumeNew_NotFound verifies that with WithAssumeNew the execution is
// created without looking up the current run first.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_AssumeNew_NotFound() {
	tv := testvars.New(s.T())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	newActivityID := tv.Any().String()

	// No GetCurrentExecution or GetWorkflowExecution: the create goes first.
	var createdRunID string
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			s.Equal(persistence.CreateWorkflowModeBrandNew, request.Mode)
			createdRunID = request.NewWorkflowSnapshot.ExecutionState.RunId

			newNode, ok := request.NewWorkflowSnapshot.ChasmNodes[""]
			s.True(ok)
			newActivityInfo := &persistencespb.ActivityInfo{}
			s.NoError(serialization.Decode(newNode.Data, newActivityInfo))
			s.Equal("updated-"+newActivityID, newActivityInfo.ActivityId)

			return tests.CreateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	result, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			return &testComponent{
				ActivityInfo: &persistencespb.ActivityInfo{
					ActivityId: newActivityID,
				},
			}, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = "updated-" + tc.ActivityInfo.ActivityId
			return nil
		},
		chasm.WithAssumeNew(),
	)
	s.NoError(err)
	s.True(result.Created)
	s.Equal(createdRunID, result.ExecutionKey.RunID)

	deserializedRef, err := chasm.DeserializeComponentRef(result.ExecutionRef)
	s.NoError(err)
	s.Equal(result.ExecutionKey, deserializedRef.ExecutionKey)
}

// TestUpdateWithStartExecution_AssumeNew_ExistingRunning verifies that with WithAssumeNew a create that
// conflicts with a running execution falls back to updating that execution.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_AssumeNew_ExistingRunning() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	existingActivityID := tv.ActivityID()

	gomock.InOrder(
		s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).
			Return(nil, &persistence.CurrentWorkflowConditionFailedError{
				Msg:    "current workflow condition failed",
				RunID:  tv.RunID(),
				State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			}).Times(1),
		s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
			Return(&persistence.GetCurrentExecutionResponse{
				RunID: tv.RunID(),
			}, nil).Times(1),
		s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
			Return(&persistence.GetWorkflowExecutionResponse{
				State: s.buildPersistenceMutableState(
					chasm.ExecutionKey{
						NamespaceID: executionKey.NamespaceID,
						BusinessID:  executionKey.BusinessID,
						RunID:       tv.RunID(),
					},
					&persistencespb.ActivityInfo{
						ActivityId: existingActivityID,
					},
					enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
					enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
					nil,
				),
			}, nil).Times(1),
		s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
			func(
				_ context.Context,
				request *persistence.UpdateWorkflowExecutionRequest,
			) (*persistence.UpdateWorkflowExecutionResponse, error) {
				updatedNode, ok := request.UpdateWorkflowMutation.UpsertChasmNodes[""]
				s.True(ok)
				activityInfo := &persistencespb.ActivityInfo{}
				s.NoError(serialization.Decode(updatedNode.Data, activityInfo))
				s.Equal("updated-"+existingActivityID, activityInfo.ActivityId)
				s.Nil(request.NewWorkflowSnapshot)
				return tests.UpdateWorkflowExecutionResponse, nil
			},
		).Times(1),
	)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	startFnCalls := 0
	updateFnCalls := 0
	result, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			startFnCalls++
			return &testComponent{
				ActivityInfo: &persistencespb.ActivityInfo{
					ActivityId: tv.Any().String(),
				},
			}, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			updateFnCalls++
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = "updated-" + tc.ActivityInfo.ActivityId
			return nil
		},
		chasm.WithAssumeNew(),
		useExistingPolicy,
	)
	s.NoError(err)
	s.False(result.Created)
	s.False(result.Deduplicated)
	s.Equal(tv.RunID(), result.ExecutionKey.RunID)
	// startFn and updateFn ran once on the discarded new execution; updateFn ran again on the existing one.
	s.Equal(1, startFnCalls)
	s.Equal(2, updateFnCalls)
}

// TestUpdateWithStartExecution_AssumeNew_CreateError verifies that with WithAssumeNew a create error other
// than a current-run conflict is returned without falling back to the lookup.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_AssumeNew_CreateError() {
	tv := testvars.New(s.T())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}

	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(nil, &persistence.TransactionSizeLimitError{Msg: "too large"}).Times(1)

	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			return &testComponent{
				ActivityInfo: &persistencespb.ActivityInfo{
					ActivityId: tv.Any().String(),
				},
			}, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			return nil
		},
		chasm.WithAssumeNew(),
	)
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)
}

// expectRunningExecutionLookup mocks the current-run lookup and load of a running execution created by
// createRequestID.
func (s *chasmEngineSuite) expectRunningExecutionLookup(
	key chasm.ExecutionKey,
	createRequestID string,
) {
	state := s.buildPersistenceMutableState(
		key,
		&persistencespb.ActivityInfo{ActivityId: "existing"},
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		nil,
	)
	state.ExecutionState.CreateRequestId = createRequestID
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{RunID: key.RunID}, nil).Times(1)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil).Times(1)
}

// TestUpdateWithStartExecution_ExistingRunning_ConflictPolicyFail verifies that under the default
// BusinessIDConflictPolicyFail a running execution is not updated and ExecutionAlreadyStartedError is
// returned, as StartExecution does.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingRunning_ConflictPolicyFail() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	createRequestID := tv.Any().String()
	s.expectRunningExecutionLookup(chasm.ExecutionKey{
		NamespaceID: executionKey.NamespaceID,
		BusinessID:  executionKey.BusinessID,
		RunID:       tv.RunID(),
	}, createRequestID)
	// No UpdateWorkflowExecution or CreateWorkflowExecution.

	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("startFn should not be called when execution is running")
			return nil, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			s.Fail("updateFn should not be called under BusinessIDConflictPolicyFail")
			return nil
		},
	)
	alreadyStarted, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err)
	s.True(ok, "expected ExecutionAlreadyStartedError, got %v", err)
	s.Equal(tv.RunID(), alreadyStarted.CurrentRunID)
	s.Equal(createRequestID, alreadyStarted.CurrentRequestID)
}

// TestUpdateWithStartExecution_AssumeNew_ConflictPolicyFail verifies that with WithAssumeNew a create
// that conflicts with a running execution still honors BusinessIDConflictPolicyFail after the fallback.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_AssumeNew_ConflictPolicyFail() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	createRequestID := tv.Any().String()

	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(nil, &persistence.CurrentWorkflowConditionFailedError{
			Msg:    "current workflow condition failed",
			RunID:  tv.RunID(),
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		}).Times(1)
	s.expectRunningExecutionLookup(chasm.ExecutionKey{
		NamespaceID: executionKey.NamespaceID,
		BusinessID:  executionKey.BusinessID,
		RunID:       tv.RunID(),
	}, createRequestID)

	updateFnCalls := 0
	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			return &testComponent{
				ActivityInfo: &persistencespb.ActivityInfo{ActivityId: tv.Any().String()},
			}, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			updateFnCalls++
			return nil
		},
		chasm.WithAssumeNew(),
	)
	alreadyStarted, ok := errors.AsType[*chasm.ExecutionAlreadyStartedError](err)
	s.True(ok, "expected ExecutionAlreadyStartedError, got %v", err)
	s.Equal(tv.RunID(), alreadyStarted.CurrentRunID)
	// Only the discarded create ran updateFn; the running execution was not updated.
	s.Equal(1, updateFnCalls)
}

// TestUpdateWithStartExecution_ExistingRunning_ConflictPolicyTerminateExisting verifies that
// BusinessIDConflictPolicyTerminateExisting is rejected as unimplemented, as StartExecution does.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingRunning_ConflictPolicyTerminateExisting() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	s.expectRunningExecutionLookup(chasm.ExecutionKey{
		NamespaceID: executionKey.NamespaceID,
		BusinessID:  executionKey.BusinessID,
		RunID:       tv.RunID(),
	}, tv.Any().String())

	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("startFn should not be called when execution is running")
			return nil, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			s.Fail("updateFn should not be called under BusinessIDConflictPolicyTerminateExisting")
			return nil
		},
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyAllowDuplicate,
			chasm.BusinessIDConflictPolicyTerminateExisting,
		),
	)
	var unimplemented *serviceerror.Unimplemented
	s.ErrorAs(err, &unimplemented)
}

// TestUpdateWithStartExecution_ExistingRunning_UnknownConflictPolicy verifies that a conflict policy
// outside the enum is rejected as Internal instead of updating the running execution.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingRunning_UnknownConflictPolicy() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	s.expectRunningExecutionLookup(chasm.ExecutionKey{
		NamespaceID: executionKey.NamespaceID,
		BusinessID:  executionKey.BusinessID,
		RunID:       tv.RunID(),
	}, tv.Any().String())
	// No UpdateWorkflowExecution or CreateWorkflowExecution.

	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("startFn should not be called when execution is running")
			return nil, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			s.Fail("updateFn should not be called for an unknown conflict policy")
			return nil
		},
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyAllowDuplicate,
			chasm.BusinessIDConflictPolicy(99),
		),
	)
	var internal *serviceerror.Internal
	s.ErrorAs(err, &internal)
	s.ErrorContains(err, "unknown business ID conflict policy")
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingClosed() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	newActivityID := tv.Any().String()

	// getCurrentWorkflowLease calls GetCurrentExecution twice for a closed execution:
	// once to get the run ID, and once to verify it hasn't changed (race check).
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{
			RunID: tv.RunID(),
		}, nil).Times(2)

	// Mock GetWorkflowExecution for the closed execution.
	var currentExecutionLastRunningClock int64
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.GetWorkflowExecutionRequest,
		) (*persistence.GetWorkflowExecutionResponse, error) {
			// Test the case where current execution is closed after new execution's mutable state
			// snapshot is prepared in memory.
			var err error
			currentExecutionLastRunningClock, err = s.mockShard.GenerateTaskID()
			if err != nil {
				return nil, err
			}
			return &persistence.GetWorkflowExecutionResponse{
				State: s.buildPersistenceMutableState(
					chasm.ExecutionKey{
						NamespaceID: executionKey.NamespaceID,
						BusinessID:  executionKey.BusinessID,
						RunID:       tv.RunID(),
					},
					&persistencespb.ActivityInfo{
						ActivityId: tv.ActivityID(),
					},
					enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
					enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
					nil,
				),
			}, nil
		},
	).Times(1)

	// Mock CreateWorkflowExecution for new execution with UpdateCurrent mode
	// (since we already have a lease on the closed execution).
	var createdRunID string
	s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context,
			request *persistence.CreateWorkflowExecutionRequest,
		) (*persistence.CreateWorkflowExecutionResponse, error) {
			s.NotNil(request.NewWorkflowSnapshot)
			s.Equal(persistence.CreateWorkflowModeUpdateCurrent, request.Mode)
			s.Equal(tv.RunID(), request.PreviousRunID)
			createdRunID = request.NewWorkflowSnapshot.ExecutionState.RunId
			s.NotEmpty(createdRunID)
			s.NotEqual(tv.RunID(), createdRunID) // New run should have different RunID.
			s.Less(currentExecutionLastRunningClock, request.NewWorkflowSnapshot.ExecutionInfo.LastRunningClock)

			return tests.CreateWorkflowExecutionResponse, nil
		},
	).Times(1)
	s.mockEngine.EXPECT().NotifyChasmExecution(gomock.Any(), gomock.Any()).Return().Times(1)

	newFnCalled := false
	updateFnCalled := false
	result, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			newFnCalled = true
			return &testComponent{
				ActivityInfo: &persistencespb.ActivityInfo{
					ActivityId: newActivityID,
				},
			}, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			updateFnCalled = true
			// Apply the "update" to the newly created component
			tc, ok := component.(*testComponent)
			s.True(ok)
			tc.ActivityInfo.ActivityId = "updated-" + tc.ActivityInfo.ActivityId
			return nil
		},
	)
	s.NoError(err)
	s.True(newFnCalled, "newFn should be called")
	s.True(updateFnCalled, "updateFn should be called after newFn")

	// Verify returned key is for the new execution.
	s.Equal(string(tests.NamespaceID), result.ExecutionKey.NamespaceID)
	s.Equal(tv.WorkflowID(), result.ExecutionKey.BusinessID)
	s.Equal(createdRunID, result.ExecutionKey.RunID)

	deserializedRef, err := chasm.DeserializeComponentRef(result.ExecutionRef)
	s.NoError(err)
	s.Equal(result.ExecutionKey, deserializedRef.ExecutionKey)
}

// TestUpdateWithStartExecution_AssumeNew_ExistingRunning_RequestIDDedup verifies that when the create
// conflicts with a running execution that already used the request ID, the result is deduplicated and
// UpdateOutput is not the output updateFn returned for the discarded new execution.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_AssumeNew_ExistingRunning_RequestIDDedup() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	requestID := tv.RequestID()

	state := s.buildPersistenceMutableState(
		chasm.ExecutionKey{NamespaceID: executionKey.NamespaceID, BusinessID: executionKey.BusinessID, RunID: tv.RunID()},
		&persistencespb.ActivityInfo{ActivityId: tv.ActivityID()},
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		nil,
	)
	state.ExecutionState.RequestIds = map[string]*persistencespb.RequestIDInfo{
		requestID: {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED},
	}
	gomock.InOrder(
		s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).
			Return(nil, &persistence.CurrentWorkflowConditionFailedError{
				Msg:    "current workflow condition failed",
				RunID:  tv.RunID(),
				State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			}).Times(1),
		s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
			Return(&persistence.GetCurrentExecutionResponse{RunID: tv.RunID()}, nil).Times(1),
		s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
			Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil).Times(1),
	)
	// No UpdateWorkflowExecution.

	updateFnCalls := 0
	result, err := chasm.UpdateWithStartExecution(
		chasm.NewEngineContext(context.Background(), s.engine),
		executionKey,
		func(ctx chasm.MutableContext, _ any) (*testComponent, error) {
			return &testComponent{ActivityInfo: &persistencespb.ActivityInfo{ActivityId: tv.Any().String()}}, nil
		},
		func(tc *testComponent, ctx chasm.MutableContext, _ any) (string, error) {
			updateFnCalls++
			return "output-of-" + tc.ActivityInfo.ActivityId, nil
		},
		nil,
		chasm.WithAssumeNew(),
		chasm.WithRequestID(requestID),
		useExistingPolicy,
	)
	s.NoError(err)
	s.False(result.Created)
	s.True(result.Deduplicated)
	s.Equal(tv.RunID(), result.ExecutionKey.RunID)
	s.Equal(1, updateFnCalls, "updateFn ran only on the discarded new execution")
	s.Empty(result.UpdateOutput)
}

// TestUpdateWithStartExecution_ExistingClosed_RequestIDDedup verifies that a retried request ID on a closed
// execution returns that execution as deduplicated, without creating a new run or returning the output
// updateFn returned for the discarded new execution.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingClosed_RequestIDDedup() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}
	requestID := tv.RequestID()

	state := s.buildPersistenceMutableState(
		chasm.ExecutionKey{NamespaceID: executionKey.NamespaceID, BusinessID: executionKey.BusinessID, RunID: tv.RunID()},
		&persistencespb.ActivityInfo{ActivityId: tv.ActivityID()},
		enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		nil,
	)
	state.ExecutionState.RequestIds = map[string]*persistencespb.RequestIDInfo{
		requestID: {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED},
	}
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{RunID: tv.RunID()}, nil).Times(2)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil).Times(1)
	// No CreateWorkflowExecution.

	updateFnCalls := 0
	result, err := chasm.UpdateWithStartExecution(
		chasm.NewEngineContext(context.Background(), s.engine),
		executionKey,
		func(ctx chasm.MutableContext, _ any) (*testComponent, error) {
			return &testComponent{ActivityInfo: &persistencespb.ActivityInfo{ActivityId: tv.Any().String()}}, nil
		},
		func(tc *testComponent, ctx chasm.MutableContext, _ any) (string, error) {
			updateFnCalls++
			return "output-of-" + tc.ActivityInfo.ActivityId, nil
		},
		nil,
		chasm.WithRequestID(requestID),
	)
	s.NoError(err)
	s.False(result.Created)
	s.True(result.Deduplicated)
	s.Equal(tv.RunID(), result.ExecutionKey.RunID)
	s.Equal(1, updateFnCalls, "updateFn ran only on the discarded new execution")
	s.Empty(result.UpdateOutput)
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_UpdateFnError() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}

	// Mock GetCurrentExecution to return the current run.
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{
			RunID: tv.RunID(),
		}, nil).Times(1)

	// Mock GetWorkflowExecution for the running execution.
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: s.buildPersistenceMutableState(
				chasm.ExecutionKey{
					NamespaceID: executionKey.NamespaceID,
					BusinessID:  executionKey.BusinessID,
					RunID:       tv.RunID(),
				},
				&persistencespb.ActivityInfo{
					ActivityId: tv.ActivityID(),
				},
				enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				nil,
			),
		}, nil).Times(1)

	expectedErr := serviceerror.NewInvalidArgument("update failed")
	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("newFn should not be called")
			return nil, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			return expectedErr
		},
		useExistingPolicy,
	)
	s.ErrorIs(err, expectedErr)
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_NewFnError() {
	tv := testvars.New(s.T())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}

	// Mock GetCurrentExecution to return NotFound.
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("execution not found")).Times(1)

	expectedErr := serviceerror.NewInvalidArgument("new execution failed")
	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			return nil, expectedErr
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			s.Fail("updateFn should not be called when newFn fails")
			return nil
		},
	)
	s.ErrorIs(err, expectedErr)
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_UpdateFnErrorOnCreate() {
	tv := testvars.New(s.T())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}

	// Mock GetCurrentExecution to return NotFound.
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("execution not found")).Times(1)

	newFnCalled := false
	expectedErr := serviceerror.NewInvalidArgument("updateFn failed on create")
	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			newFnCalled = true
			return &testComponent{
				ActivityInfo: &persistencespb.ActivityInfo{
					ActivityId: tv.ActivityID(),
				},
			}, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			return expectedErr
		},
	)
	s.True(newFnCalled, "newFn should be called before updateFn")
	s.ErrorIs(err, expectedErr)
}

func (s *chasmEngineSuite) TestUpdateWithStartExecution_UpdatePathVersionConflict() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())

	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}

	// Mock GetCurrentExecution to return the current run.
	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{
			RunID: tv.RunID(),
		}, nil).Times(1)

	// Build mutable state with a higher last write version to simulate failover scenario.
	state := s.buildPersistenceMutableState(
		chasm.ExecutionKey{
			NamespaceID: executionKey.NamespaceID,
			BusinessID:  executionKey.BusinessID,
			RunID:       tv.RunID(),
		},
		&persistencespb.ActivityInfo{
			ActivityId: tv.ActivityID(),
		},
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		nil,
	)

	higherVersion := s.namespaceEntry.FailoverVersion(executionKey.BusinessID) + 100
	state.ExecutionInfo.TransitionHistory = []*persistencespb.VersionedTransition{
		{
			NamespaceFailoverVersion: higherVersion,
			TransitionCount:          testTransitionCount,
		},
	}

	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{
			State: state,
		}, nil).Times(1)

	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, higherVersion).
		Return("remote-cluster").AnyTimes()

	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("newFn should not be called when execution exists")
			return nil, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			s.Fail("updateFn should not be called when the namespace is not active on this cluster")
			return nil
		},
		useExistingPolicy,
	)
	var namespaceNotActive *serviceerror.NamespaceNotActive
	s.ErrorAs(err, &namespaceNotActive)
}

// TestUpdateWithStartExecution_ExistingClosed_NamespaceNotActive verifies that when the closed current run
// was last written at a newer failover version, UpdateWithStart neither creates a new run nor applies the
// reuse policy on this stale cluster.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingClosed_NamespaceNotActive() {
	for name, reusePolicy := range map[string]chasm.BusinessIDReusePolicy{
		"AllowDuplicate":  chasm.BusinessIDReusePolicyAllowDuplicate,
		"RejectDuplicate": chasm.BusinessIDReusePolicyRejectDuplicate,
	} {
		s.Run(name, func() {
			tv := testvars.New(s.T())
			tv = tv.WithRunID(tv.Any().RunID())
			executionKey := chasm.ExecutionKey{
				NamespaceID: string(tests.NamespaceID),
				BusinessID:  tv.WorkflowID(),
			}

			state := s.buildPersistenceMutableState(
				chasm.ExecutionKey{
					NamespaceID: executionKey.NamespaceID,
					BusinessID:  executionKey.BusinessID,
					RunID:       tv.RunID(),
				},
				&persistencespb.ActivityInfo{ActivityId: tv.ActivityID()},
				enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
				enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				nil,
			)
			higherVersion := s.namespaceEntry.FailoverVersion(executionKey.BusinessID) + 100
			state.ExecutionInfo.TransitionHistory = []*persistencespb.VersionedTransition{{
				NamespaceFailoverVersion: higherVersion,
				TransitionCount:          testTransitionCount,
			}}

			s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
				Return(&persistence.GetCurrentExecutionResponse{RunID: tv.RunID()}, nil).Times(2)
			s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
				Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil).Times(1)
			s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, higherVersion).
				Return("remote-cluster").AnyTimes()

			_, err := s.engine.UpdateWithStartExecution(
				context.Background(),
				chasm.NewComponentRef[*testComponent](executionKey),
				func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
					return &testComponent{ActivityInfo: &persistencespb.ActivityInfo{ActivityId: tv.Any().String()}}, nil
				},
				func(ctx chasm.MutableContext, component chasm.Component) error {
					return nil
				},
				chasm.WithBusinessIDPolicy(reusePolicy, chasm.BusinessIDConflictPolicyFail),
			)
			var namespaceNotActive *serviceerror.NamespaceNotActive
			s.ErrorAs(err, &namespaceNotActive)
		})
	}
}

// TestUpdateWithStartExecution_ExistingRunning_ConflictPolicyFail_NamespaceNotActive verifies that
// conflict-policy rejection does not hide that the request is being processed on a stale cluster.
func (s *chasmEngineSuite) TestUpdateWithStartExecution_ExistingRunning_ConflictPolicyFail_NamespaceNotActive() {
	tv := testvars.New(s.T())
	tv = tv.WithRunID(tv.Any().RunID())
	executionKey := chasm.ExecutionKey{
		NamespaceID: string(tests.NamespaceID),
		BusinessID:  tv.WorkflowID(),
	}

	state := s.buildPersistenceMutableState(
		chasm.ExecutionKey{
			NamespaceID: executionKey.NamespaceID,
			BusinessID:  executionKey.BusinessID,
			RunID:       tv.RunID(),
		},
		&persistencespb.ActivityInfo{ActivityId: tv.ActivityID()},
		enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		nil,
	)
	higherVersion := s.namespaceEntry.FailoverVersion(executionKey.BusinessID) + 100
	state.ExecutionInfo.TransitionHistory = []*persistencespb.VersionedTransition{{
		NamespaceFailoverVersion: higherVersion,
		TransitionCount:          testTransitionCount,
	}}

	s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetCurrentExecutionResponse{RunID: tv.RunID()}, nil).Times(1)
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil).Times(1)
	s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, higherVersion).
		Return("remote-cluster").AnyTimes()

	_, err := s.engine.UpdateWithStartExecution(
		context.Background(),
		chasm.NewComponentRef[*testComponent](executionKey),
		func(ctx chasm.MutableContext) (chasm.RootComponent, error) {
			s.Fail("startFn should not be called when execution is running")
			return nil, nil
		},
		func(ctx chasm.MutableContext, component chasm.Component) error {
			s.Fail("updateFn should not be called under BusinessIDConflictPolicyFail")
			return nil
		},
	)
	var namespaceNotActive *serviceerror.NamespaceNotActive
	s.ErrorAs(err, &namespaceNotActive)
}

// TestReadComponent_NotFound tests that ReadComponent returns an appropriate NotFound error message.
func (s *chasmEngineSuite) TestReadComponent_NotFound() {
	s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("this error message will not be returned by ReadComponent")).Times(1)

	err := s.engine.ReadComponent(
		context.Background(),
		chasm.NewComponentRef[*testComponent](
			chasm.ExecutionKey{
				NamespaceID: string(tests.NamespaceID),
				BusinessID:  "non-existent-execution",
				RunID:       "11111111-2222-3333-4444-555555555555",
			},
		),
		func(ctx chasm.Context, component chasm.Component) error {
			s.Fail("readFn should not be called")
			return nil
		},
	)
	s.Error(err)
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
	s.Equal("test_component not found for ID: non-existent-execution", notFound.Message)
}

func (s *chasmEngineSuite) buildPersistenceMutableState(
	key chasm.ExecutionKey,
	componentState proto.Message,
	state enumsspb.WorkflowExecutionState,
	status enumspb.WorkflowExecutionStatus,
	closeTime *timestamppb.Timestamp,
) *persistencespb.WorkflowMutableState {
	testComponentTypeID, ok := s.mockShard.ChasmRegistry().ComponentIDFor(&testComponent{})
	s.True(ok)

	return &persistencespb.WorkflowMutableState{
		ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
			NamespaceId: key.NamespaceID,
			WorkflowId:  key.BusinessID,
			VersionHistories: &historyspb.VersionHistories{
				CurrentVersionHistoryIndex: 0,
				Histories: []*historyspb.VersionHistory{
					{},
				},
			},
			TransitionHistory: []*persistencespb.VersionedTransition{
				{
					NamespaceFailoverVersion: s.namespaceEntry.FailoverVersion(key.BusinessID),
					TransitionCount:          testTransitionCount,
				},
			},
			ExecutionStats: &persistencespb.ExecutionStats{},
			CloseTime:      closeTime,
		},
		ExecutionState: &persistencespb.WorkflowExecutionState{
			RunId:     key.RunID,
			State:     state,
			Status:    status,
			StartTime: timestamppb.New(s.mockShard.GetTimeSource().Now().Add(-1 * time.Minute)),
		},
		ChasmNodes: map[string]*persistencespb.ChasmNode{
			"": {
				Metadata: &persistencespb.ChasmNodeMetadata{
					InitialVersionedTransition: &persistencespb.VersionedTransition{
						NamespaceFailoverVersion: s.namespaceEntry.FailoverVersion(key.BusinessID),
						TransitionCount:          1,
					},
					LastUpdateVersionedTransition: &persistencespb.VersionedTransition{
						NamespaceFailoverVersion: s.namespaceEntry.FailoverVersion(key.BusinessID),
						TransitionCount:          testTransitionCount,
					},
					Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
						ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId: testComponentTypeID,
						},
					},
				},
				Data: s.serializeComponentState(componentState),
			},
		},
	}
}

func (s *chasmEngineSuite) serializeComponentState(
	state proto.Message,
) *commonpb.DataBlob {
	blob, err := serialization.Encode(state, serialization.WithDeterministicProto3)
	s.NoError(err)
	return blob
}

func (s *chasmEngineSuite) newTestMutableState(
	key chasm.ExecutionKey,
	rootComponent chasm.RootComponent,
) historyi.MutableState {
	mutableState := workflow.NewMutableState(
		s.mockShard,
		s.mockShard.GetEventsCache(),
		s.mockShard.GetLogger(),
		s.namespaceEntry,
		key.BusinessID,
		key.RunID,
		s.mockShard.GetTimeSource().Now(),
	)

	chasmTree, err := chasmTreeFromMutableState(s.mockShard.GetLogger(), mutableState)
	s.NoError(err)
	s.NoError(chasmTree.SetRootComponent(rootComponent))

	return mutableState
}

func newTestMetadataContext(
	requestValue string,
) context.Context {
	return contextutil.WithMetadataContext(
		context.WithValue(context.Background(), testRequestContextKey{}, requestValue),
	)
}

func (s *chasmEngineSuite) assertTestContextMetadata(
	ctx context.Context,
	expectedActivityID string,
	expectedRequestValue string,
) {
	activityID, ok := contextutil.ContextMetadataGet(ctx, testContextMetadataActivityKey)
	s.True(ok)
	s.Equal(expectedActivityID, activityID)

	requestValue, ok := contextutil.ContextMetadataGet(ctx, testContextMetadataRequestKey)
	s.True(ok)
	s.Equal(expectedRequestValue, requestValue)
}

const (
	testComponentPausedSAName      = "PausedSA"
	testTransitionCount            = 10
	testContextMetadataActivityKey = "test.activity-id"
	testContextMetadataRequestKey  = "test.request-value"
)

var (
	testComponentPausedSearchAttribute = chasm.NewSearchAttributeBool(testComponentPausedSAName, chasm.SearchAttributeFieldBool01)

	_ chasm.VisibilitySearchAttributesProvider = (*testComponent)(nil)
	_ chasm.VisibilityMemoProvider             = (*testComponent)(nil)
	_ chasm.RootComponent                      = (*testComponent)(nil)
	_ chasm.RootComponent                      = (*testComponentNoMetadata)(nil)
)

type testRequestContextKey struct{}

type testComponent struct {
	chasm.UnimplementedComponent

	ActivityInfo *persistencespb.ActivityInfo
	Child        chasm.Field[*testChildComponent]
}

type testChildComponent struct {
	chasm.UnimplementedComponent

	ActivityInfo *persistencespb.ActivityInfo
}

func (c *testChildComponent) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

func (l *testComponent) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	if l.ActivityInfo.GetCancelRequested() {
		return chasm.LifecycleStateCompleted
	}
	return chasm.LifecycleStateRunning
}

func (l *testComponent) Terminate(
	_ chasm.MutableContext,
	_ chasm.TerminateComponentRequest,
) (chasm.TerminateComponentResponse, error) {
	return chasm.TerminateComponentResponse{}, nil
}

func (l *testComponent) SearchAttributes(_ chasm.Context) []chasm.SearchAttributeKeyValue {
	return []chasm.SearchAttributeKeyValue{
		testComponentPausedSearchAttribute.Value(l.ActivityInfo.Paused),
	}
}

func (l *testComponent) Memo(_ chasm.Context) proto.Message {
	return &persistencespb.WorkflowExecutionState{
		RunId: l.ActivityInfo.ActivityId,
	}
}

func (l *testComponent) ContextMetadata(ctx chasm.Context) map[string]string {
	metadata := map[string]string{
		testContextMetadataActivityKey: l.ActivityInfo.GetActivityId(),
	}

	if requestValue, ok := ctx.Value(testRequestContextKey{}).(string); ok && requestValue != "" {
		metadata[testContextMetadataRequestKey] = requestValue
	}

	return metadata
}

type testComponentNoMetadata struct {
	chasm.UnimplementedComponent

	ActivityInfo *persistencespb.ActivityInfo
}

func (l *testComponentNoMetadata) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

func (l *testComponentNoMetadata) ContextMetadata(_ chasm.Context) map[string]string {
	// TODO: Export context metadata from this root.
	return nil
}

func (l *testComponentNoMetadata) Terminate(
	_ chasm.MutableContext,
	_ chasm.TerminateComponentRequest,
) (chasm.TerminateComponentResponse, error) {
	return chasm.TerminateComponentResponse{}, nil
}

func newTestComponentStateBlob(info *persistencespb.ActivityInfo) *commonpb.DataBlob {
	data, _ := info.Marshal()
	return &commonpb.DataBlob{
		EncodingType: enumspb.ENCODING_TYPE_PROTO3,
		Data:         data,
	}
}

type testChasmLibrary struct {
	chasm.UnimplementedLibrary

	speculativeOptions func(*namespace.Namespace) chasm.SpeculativeOptions

	sideEffectTaskHandler *testSideEffectTaskHandler
	childTaskHandler      *testChildTaskHandler
}

func (l *testChasmLibrary) Name() string {
	return "TestLibrary"
}

func (l *testChasmLibrary) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*testComponent]("test_component",
			chasm.WithSearchAttributes(testComponentPausedSearchAttribute),
			chasm.WithRecordPrincipals(func(*namespace.Namespace) bool { return true }),
			chasm.WithSpeculativeOptions(l.speculativeOptions)),
		chasm.NewRegistrableComponent[*testComponentNoMetadata]("test_component_no_metadata"),
		chasm.NewRegistrableComponent[*testChildComponent]("test_child_component"),
	}
}

func (l *testChasmLibrary) Tasks() []*chasm.RegistrableTask {
	sideEffectTaskHandler := l.sideEffectTaskHandler
	if sideEffectTaskHandler == nil {
		sideEffectTaskHandler = &testSideEffectTaskHandler{}
	}
	childTaskHandler := l.childTaskHandler
	if childTaskHandler == nil {
		childTaskHandler = &testChildTaskHandler{}
	}
	return []*chasm.RegistrableTask{
		chasm.NewRegistrableSideEffectTask("test_side_effect", sideEffectTaskHandler),
		chasm.NewRegistrableSideEffectTask("test_child_side_effect", childTaskHandler),
	}
}

type testSideEffectTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*commonpb.Payload]

	// executeFn, when set, runs in Execute.
	executeFn func(context.Context, chasm.ComponentRef, *commonpb.Payload) error
}

func (h *testSideEffectTaskHandler) Validate(chasm.Context, *testComponent, chasm.TaskInvocation, *commonpb.Payload) (bool, error) {
	return true, nil
}

func (h *testSideEffectTaskHandler) Execute(
	ctx context.Context,
	ref chasm.ComponentRef,
	_ chasm.TaskAttributes,
	payload *commonpb.Payload,
) error {
	if h.executeFn != nil {
		return h.executeFn(ctx, ref, payload)
	}
	return nil
}

type testChildTaskHandler struct {
	chasm.SideEffectTaskHandlerBase[*commonpb.Memo]

	// executeFn, when set, runs in Execute.
	executeFn func(context.Context, chasm.ComponentRef) error
}

func (h *testChildTaskHandler) Validate(chasm.Context, *testChildComponent, chasm.TaskInvocation, *commonpb.Memo) (bool, error) {
	return true, nil
}

func (h *testChildTaskHandler) Execute(
	ctx context.Context,
	ref chasm.ComponentRef,
	_ chasm.TaskAttributes,
	_ *commonpb.Memo,
) error {
	if h.executeFn != nil {
		return h.executeFn(ctx, ref)
	}
	return nil
}

func (s *chasmEngineSuite) TestConvertError() {
	t := s.T()
	tv := testvars.New(t)
	tv = tv.WithRunID(tv.Any().RunID())
	businessID := tv.WorkflowID()

	ref := chasm.NewComponentRef[*testComponent](
		chasm.ExecutionKey{
			NamespaceID: string(tests.NamespaceID),
			BusinessID:  businessID,
			RunID:       tv.RunID(),
		},
	)

	t.Run("NotFound", func(t *testing.T) {
		err := serviceerror.NewNotFound("original not found")
		convertedErr := s.engine.convertError(err, ref, tv.RequestID())
		require.Error(t, convertedErr)
		var notFoundErr *serviceerror.NotFound
		require.ErrorAs(t, convertedErr, &notFoundErr)
		require.Equal(t, fmt.Sprintf("%s not found for ID: %s", "test_component", businessID), convertedErr.Error())
	})

	t.Run("NotFound_WithoutBusinessID", func(t *testing.T) {
		refWithoutBusinessID := chasm.NewComponentRef[*testComponent](
			chasm.ExecutionKey{
				NamespaceID: string(tests.NamespaceID),
				BusinessID:  "",
				RunID:       tv.RunID(),
			},
		)
		err := serviceerror.NewNotFound("original not found")
		convertedErr := s.engine.convertError(err, refWithoutBusinessID, tv.RequestID())
		require.Error(t, convertedErr)
		var notFoundErr *serviceerror.NotFound
		require.ErrorAs(t, convertedErr, &notFoundErr)
		require.Equal(t, err, convertedErr)
	})

	t.Run("UnconvertedServiceErrors", func(t *testing.T) {
		testErrors := []error{
			chasm.NewExecutionAlreadyStartedErr("already started", "request-123", "run-456"),
			serviceerror.NewInvalidArgument("invalid argument"),
			serviceerror.NewAlreadyExists("already exists"),
			serviceerror.NewFailedPrecondition("failed precondition"),
			serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT, "resource exhausted"),
			serviceerror.NewCanceled("canceled"),
			serviceerror.NewDeadlineExceeded("deadline exceeded"),
			serviceerror.NewInternal("internal error"),
			serviceerror.NewUnavailable("unavailable"),
			serviceerror.NewDataLoss("data loss"),
			serviceerror.NewPermissionDenied("permission denied", ""),
			serviceerror.NewUnimplemented("unimplemented"),
			serviceerror.NewNamespaceNotActive("test-namespace", "cluster1", "cluster2"),
		}

		for _, err := range testErrors {
			convertedErr := s.engine.convertError(err, ref, tv.RequestID())
			require.Equal(t, err, convertedErr)
		}
	})

	t.Run("PersistenceErrors", func(t *testing.T) {
		persistenceErrorCases := []struct {
			name           string
			err            error
			setupMocks     func()
			assertErrType  func(t *testing.T, err error)
			expectedErrMsg []string
		}{
			{
				name: "ShardOwnershipLostError",
				err: &persistence.ShardOwnershipLostError{
					ShardID: 123,
					Msg:     "shard ownership lost",
				},
				setupMocks: func() {
					ownerHost := membership.NewHostInfoFromAddress("owner-host:1234")
					currentHost := membership.NewHostInfoFromAddress("current-host:5678")
					s.mockShard.Resource.HistoryServiceResolver.EXPECT().
						Lookup("123").
						Return(ownerHost, nil).
						Times(1)
					s.mockShard.Resource.HostInfoProvider.EXPECT().
						HostInfo().
						Return(currentHost).
						Times(1)
				},
				assertErrType: func(t *testing.T, err error) {
					var solErr *serviceerrors.ShardOwnershipLost
					require.ErrorAs(t, err, &solErr)
					require.Equal(t, "owner-host:1234", solErr.OwnerHost)
					require.Equal(t, "current-host:5678", solErr.CurrentHost)
				},
				expectedErrMsg: []string{"Shard is owned by:owner-host:1234 but not by current-host:5678"},
			},
			{
				name: "ShardOwnershipLostError_LookupFails",
				err: &persistence.ShardOwnershipLostError{
					ShardID: 456,
					Msg:     "shard ownership lost",
				},
				setupMocks: func() {
					currentHost := membership.NewHostInfoFromAddress("current-host:5678")
					s.mockShard.Resource.HistoryServiceResolver.EXPECT().
						Lookup("456").
						Return(nil, errors.New("lookup failed")).
						Times(1)
					s.mockShard.Resource.HostInfoProvider.EXPECT().
						HostInfo().
						Return(currentHost).
						Times(1)
				},
				assertErrType: func(t *testing.T, err error) {
					var solErr *serviceerrors.ShardOwnershipLost
					require.ErrorAs(t, err, &solErr)
					require.Empty(t, solErr.OwnerHost)
					require.Equal(t, "current-host:5678", solErr.CurrentHost)
				},
				expectedErrMsg: []string{"Shard is owned by: but not by current-host:5678"},
			},
			{
				name: "AppendHistoryTimeoutError",
				err: &persistence.AppendHistoryTimeoutError{
					Msg: "append history timeout",
				},
				assertErrType: func(t *testing.T, err error) {
					var unavailable *serviceerror.Unavailable
					require.ErrorAs(t, err, &unavailable)
				},
				expectedErrMsg: []string{"append history timed out"},
			},
			{
				name: "WorkflowConditionFailedError",
				err: &persistence.WorkflowConditionFailedError{
					Msg:             "workflow condition failed",
					DBRecordVersion: 10,
					NextEventID:     20,
				},
				assertErrType: func(t *testing.T, err error) {
					var unavailable *serviceerror.Unavailable
					require.ErrorAs(t, err, &unavailable)
				},
				expectedErrMsg: []string{"workflow condition failed"},
			},
			{
				name: "CurrentWorkflowConditionFailedError",
				err: &persistence.CurrentWorkflowConditionFailedError{
					Msg:    "current workflow condition failed",
					RunID:  tv.RunID(),
					Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
					State:  enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
				},
				assertErrType: func(t *testing.T, err error) {
					var unavailable *serviceerror.Unavailable
					require.ErrorAs(t, err, &unavailable)
				},
				expectedErrMsg: []string{"current workflow condition failed", tv.RunID()},
			},
			{
				name: "ConditionFailedError",
				err: &persistence.ConditionFailedError{
					Msg: "condition failed",
				},
				assertErrType: func(t *testing.T, err error) {
					var unavailable *serviceerror.Unavailable
					require.ErrorAs(t, err, &unavailable)
				},
				expectedErrMsg: []string{"condition failed"},
			},
			{
				name: "TransactionSizeLimitError",
				err: &persistence.TransactionSizeLimitError{
					Msg: "transaction too large",
				},
				assertErrType: func(t *testing.T, err error) {
					var invalidArgument *serviceerror.InvalidArgument
					require.ErrorAs(t, err, &invalidArgument)
				},
				expectedErrMsg: []string{"transaction size limit exceeded"},
			},
			{
				name: "TimeoutError",
				err: &persistence.TimeoutError{
					Msg: "persistence timeout",
				},
				assertErrType: func(t *testing.T, err error) {
					var deadlineExceeded *serviceerror.DeadlineExceeded
					require.ErrorAs(t, err, &deadlineExceeded)
				},
				expectedErrMsg: []string{"persistence operation timed out"},
			},
		}

		for _, tc := range persistenceErrorCases {
			t.Run(tc.name, func(t *testing.T) {
				if tc.setupMocks != nil {
					tc.setupMocks()
				}
				convertedErr := s.engine.convertError(tc.err, ref, tv.RequestID())
				require.Error(t, convertedErr)
				tc.assertErrType(t, convertedErr)
				for _, msg := range tc.expectedErrMsg {
					require.Contains(t, convertedErr.Error(), msg)
				}
			})
		}
	})

	t.Run("UncategorizedError", func(t *testing.T) {
		err := errors.New("some unknown error")
		convertedErr := s.engine.convertError(err, ref, tv.RequestID())
		require.Error(t, convertedErr)
		// Should pass through
		require.Equal(t, err, convertedErr)
	})

	t.Run("WrappedErrors", func(t *testing.T) {
		// Test that wrapped errors are properly detected using errors.AsType()
		t.Run("WrappedServiceError", func(t *testing.T) {
			baseErr := serviceerror.NewInvalidArgument("invalid input")
			wrappedErr := fmt.Errorf("context: %w", baseErr)
			convertedErr := s.engine.convertError(wrappedErr, ref, tv.RequestID())
			require.ErrorAs(t, convertedErr, new(*serviceerror.InvalidArgument))
		})

		t.Run("WrappedPersistenceError", func(t *testing.T) {
			baseErr := &persistence.TimeoutError{Msg: "timeout"}
			wrappedErr := fmt.Errorf("operation failed: %w", baseErr)
			convertedErr := s.engine.convertError(wrappedErr, ref, tv.RequestID())
			require.ErrorAs(t, convertedErr, new(*serviceerror.DeadlineExceeded))
			require.Contains(t, convertedErr.Error(), "persistence operation timed out")
		})

		t.Run("WrappedChasmError", func(t *testing.T) {
			baseErr := chasm.NewExecutionAlreadyStartedErr("already started", tv.RequestID(), tv.RunID())
			wrappedErr := fmt.Errorf("wrapped: %w", baseErr)
			convertedErr := s.engine.convertError(wrappedErr, ref, tv.RequestID())
			var chasmErr *chasm.ExecutionAlreadyStartedError
			require.ErrorAs(t, convertedErr, &chasmErr)
		})
	})

	t.Run("ContextErrors", func(t *testing.T) {
		t.Run("ContextCanceled", func(t *testing.T) {
			convertedErr := s.engine.convertError(context.Canceled, ref, tv.RequestID())
			require.ErrorIs(t, convertedErr, context.Canceled)
		})

		t.Run("ContextDeadlineExceeded", func(t *testing.T) {
			convertedErr := s.engine.convertError(context.DeadlineExceeded, ref, tv.RequestID())
			require.ErrorIs(t, convertedErr, context.DeadlineExceeded)
		})

		t.Run("WrappedContextCanceled", func(t *testing.T) {
			wrappedErr := fmt.Errorf("operation canceled: %w", context.Canceled)
			convertedErr := s.engine.convertError(wrappedErr, ref, tv.RequestID())
			require.ErrorIs(t, convertedErr, context.Canceled)
		})

		t.Run("WrappedContextDeadlineExceeded", func(t *testing.T) {
			wrappedErr := fmt.Errorf("operation timed out: %w", context.DeadlineExceeded)
			convertedErr := s.engine.convertError(wrappedErr, ref, tv.RequestID())
			require.ErrorIs(t, convertedErr, context.DeadlineExceeded)
		})
	})
}

func (s *chasmEngineSuite) TestNamespaceValidationNewerExecution() {
	caseVersion := tests.Version + 100
	for _, operation := range []string{"start", "update-with-start", "update-with-start assume new"} {
		for _, closed := range []bool{false, true} {
			for _, remote := range []bool{false, true} {
				for _, duplicate := range []bool{false, true} {
					s.Run(fmt.Sprintf("%s/closed=%t/remote=%t/duplicate=%t", operation, closed, remote, duplicate), func() {
						caseVersion++
						executionVersion := caseVersion
						tv := testvars.New(s.T()).WithRunID("11111111-2222-3333-4444-555555555555")
						ref := chasm.NewComponentRef[*testComponent](chasm.ExecutionKey{
							NamespaceID: tests.NamespaceID.String(), BusinessID: tv.WorkflowID(),
						})
						owner := cluster.TestCurrentClusterName
						if remote {
							owner = cluster.TestAlternativeClusterName
						}
						s.mockClusterMetadata.EXPECT().ClusterNameForFailoverVersion(true, executionVersion).Return(owner).AnyTimes()
						if !remote {
							s.mockClusterMetadata.EXPECT().IsVersionFromSameCluster(cluster.TestCurrentClusterInitialFailoverVersion, executionVersion).Return(true).AnyTimes()
						}
						executionState := enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING
						executionStatus := enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
						if closed {
							executionState = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
							executionStatus = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
						}
						requestIDs := map[string]*persistencespb.RequestIDInfo{}
						if duplicate {
							requestIDs[tv.RequestID()] = &persistencespb.RequestIDInfo{}
						}
						conflict := &persistence.CurrentWorkflowConditionFailedError{
							RunID: tv.RunID(), State: executionState, Status: executionStatus,
							LastWriteVersion: executionVersion, RequestIDs: requestIDs,
						}
						if operation != "update-with-start" {
							s.mockExecutionManager.EXPECT().CreateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, conflict)
						}
						if operation != "start" {
							loads := 1
							if closed {
								loads = 2
							}
							s.mockExecutionManager.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).
								Return(&persistence.GetCurrentExecutionResponse{RunID: tv.RunID()}, nil).Times(loads)
							existingKey := ref.ExecutionKey
							existingKey.RunID = tv.RunID()
							state := s.buildPersistenceMutableState(existingKey, &persistencespb.ActivityInfo{}, executionState, executionStatus, nil)
							state.ExecutionInfo.TransitionHistory[0].NamespaceFailoverVersion = executionVersion
							state.ExecutionState.RequestIds = requestIDs
							s.mockExecutionManager.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).
								Return(&persistence.GetWorkflowExecutionResponse{State: state}, nil)
							if !remote && !closed && !duplicate {
								s.mockExecutionManager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(
									func(_ context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
										history := request.UpdateWorkflowMutation.ExecutionInfo.TransitionHistory
										s.Equal(executionVersion, history[len(history)-1].NamespaceFailoverVersion)
										return tests.UpdateWorkflowExecutionResponse, nil
									})
								s.mockEngine.EXPECT().NotifyChasmExecution(existingKey, gomock.Any())
							}
						}

						createFn := s.newTestExecutionFn(tv.ActivityID())
						opts := []chasm.TransitionOption{
							chasm.WithRequestID(tv.RequestID()),
							chasm.WithBusinessIDPolicy(chasm.BusinessIDReusePolicyAllowDuplicate, chasm.BusinessIDConflictPolicyUseExisting),
						}
						var err error
						var resultKey chasm.ExecutionKey
						var deduplicated bool
						loadedUpdateCalled := false
						if operation == "start" {
							result, startErr := s.engine.StartExecution(s.T().Context(), ref, createFn, opts...)
							err, resultKey = startErr, result.ExecutionKey
							s.False(result.Created)
						} else {
							if operation == "update-with-start assume new" {
								opts = append(opts, chasm.WithAssumeNew())
							}
							result, updateErr := s.engine.UpdateWithStartExecution(s.T().Context(), ref, createFn,
								func(ctx chasm.MutableContext, component chasm.Component) error {
									if ctx.ExecutionKey().RunID == tv.RunID() {
										loadedUpdateCalled = true
										component.(*testComponent).ActivityInfo.ActivityId = tv.ActivityID()
									}
									return nil
								}, opts...)
							err, resultKey, deduplicated = updateErr, result.ExecutionKey, result.Deduplicated
							s.False(result.Created)
						}
						switch {
						case remote:
							s.Equal(serviceerror.NewNamespaceNotActive(s.namespaceEntry.Name().String(), cluster.TestCurrentClusterName, owner), err)
							s.Empty(resultKey)
						case closed && !duplicate:
							s.Equal(serviceerror.NewUnavailablef("namespace %s information on this host is out of date, retry later", s.namespaceEntry.Name().String()), err)
							s.Empty(resultKey)
						default:
							s.NoError(err)
							s.Equal(tv.RunID(), resultKey.RunID)
							if operation != "start" {
								s.Equal(duplicate, deduplicated)
							}
						}
						s.Equal(operation != "start" && !remote && !closed && !duplicate, loadedUpdateCalled)
					})
				}
			}
		}
	}
}
