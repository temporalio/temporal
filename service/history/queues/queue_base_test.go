package queues

import (
	"context"
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/predicates"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	queueBaseSuite struct {
		suite.Suite
		*require.Assertions
		protorequire.ProtoAssertions

		controller      *gomock.Controller
		mockScheduler   *MockScheduler
		mockRescheduler *MockRescheduler

		config         *configs.Config
		options        Options
		rateLimiter    quotas.RequestRateLimiter
		logger         log.Logger
		metricsHandler metrics.Handler
	}
)

var testQueueOptions = Options{
	ReaderOptions: ReaderOptions{
		BatchSize:            dynamicconfig.GetIntPropertyFn(10),
		MaxPendingTasksCount: dynamicconfig.GetIntPropertyFn(100),
		PollBackoffInterval:  dynamicconfig.GetDurationPropertyFn(200 * time.Millisecond),
		MaxPredicateSize:     dynamicconfig.GetIntPropertyFn(0),
	},
	MonitorOptions: MonitorOptions{
		PendingTasksCriticalCount:   dynamicconfig.GetIntPropertyFn(1000),
		ReaderStuckCriticalAttempts: dynamicconfig.GetIntPropertyFn(5),
		ReaderStuckShadowMode:       dynamicconfig.GetBoolPropertyFn(false),
		SliceCountCriticalThreshold: dynamicconfig.GetIntPropertyFn(50),
	},
	MaxPollRPS:                          dynamicconfig.GetIntPropertyFn(20),
	MaxPollInterval:                     dynamicconfig.GetDurationPropertyFn(time.Minute * 5),
	MaxPollIntervalJitterCoefficient:    dynamicconfig.GetFloatPropertyFn(0.15),
	CheckpointInterval:                  dynamicconfig.GetDurationPropertyFn(100 * time.Millisecond),
	CheckpointIntervalJitterCoefficient: dynamicconfig.GetFloatPropertyFn(0.15),
	MaxReaderCount:                      dynamicconfig.GetIntPropertyFn(5),
	MoveGroupTaskCountBase:              dynamicconfig.GetIntPropertyFn(0),
	MoveGroupTaskCountMultiplier:        dynamicconfig.GetFloatPropertyFn(3.0),
	ShrinkPredicateMaxPendingKeys:       dynamicconfig.GetIntPropertyFn(10),
	RangeCompleteBatchSize:              dynamicconfig.GetIntPropertyFn(0),
	RangeCompleteTimeout:                dynamicconfig.GetDurationPropertyFn(5 * time.Second),
	RangeCompleteBelowPersistedState:    dynamicconfig.GetBoolPropertyFn(false),
	CompactQueueState:                   dynamicconfig.GetBoolPropertyFn(false),
}

func TestQueueBaseSuite(t *testing.T) {
	s := new(queueBaseSuite)
	suite.Run(t, s)
}

func (s *queueBaseSuite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.ProtoAssertions = protorequire.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockScheduler = NewMockScheduler(s.controller)
	s.mockRescheduler = NewMockRescheduler(s.controller)

	s.mockScheduler.EXPECT().TaskChannelKeyFn().Return(
		func(_ Executable) TaskChannelKey { return TaskChannelKey{} },
	).AnyTimes()

	s.config = tests.NewDynamicConfig()
	s.options = testQueueOptions
	s.rateLimiter = NewReaderPriorityRateLimiter(func() float64 { return 20 }, int64(s.options.MaxReaderCount()))
	s.logger = log.NewTestLogger()
	s.metricsHandler = metrics.NoopMetricsHandler
}

func (s *queueBaseSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *queueBaseSuite) TestNewProcessBase_NoPreviousState() {
	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: int64(10),
		},
		s.config,
	)

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

	s.Len(base.readerGroup.Readers(), 0)
	s.Equal(int64(1), base.nonReadableScope.Range.InclusiveMin.TaskID)
}

func (s *queueBaseSuite) TestNewQueueBase_RequiresCompactQueueState() {
	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: int64(10),
		},
		s.config,
	)
	s.options.CompactQueueState = nil

	s.Require().PanicsWithValue(
		"queues.Options.CompactQueueState must be set, usually from the history config's EnableQueueStateCompaction",
		func() { s.newQueueBase(mockShard, tasks.CategoryTransfer, nil) },
	)
}

func (s *queueBaseSuite) TestNewProcessBase_WithPreviousState_RestoreSucceed() {
	persistenceState := &persistencespb.QueueState{
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			DefaultReaderId: {
				Scopes: []*persistencespb.QueueSliceScope{
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 1000},
							ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 2000},
						},
						Predicate: &persistencespb.Predicate{
							PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
							Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
						},
					},
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 2000},
							ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 3000},
						},
						Predicate: &persistencespb.Predicate{
							PredicateType: enumsspb.PREDICATE_TYPE_OUTBOUND_TASK,
							Attributes: &persistencespb.Predicate_OutboundTaskPredicateAttributes{
								OutboundTaskPredicateAttributes: &persistencespb.OutboundTaskPredicateAttributes{
									Groups: []*persistencespb.OutboundTaskPredicateAttributes_Group{
										{TaskGroup: "g1", NamespaceId: "n1", Destination: "d1"},
									},
								},
							},
						},
					},
				},
			},
			DefaultReaderId + 1: {
				Scopes: []*persistencespb.QueueSliceScope{
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 2000},
							ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 3000},
						},
						Predicate: &persistencespb.Predicate{
							PredicateType: enumsspb.PREDICATE_TYPE_NAMESPACE_ID,
							Attributes: &persistencespb.Predicate_NamespaceIdPredicateAttributes{
								NamespaceIdPredicateAttributes: &persistencespb.NamespaceIdPredicateAttributes{
									NamespaceIds: []string{uuid.NewString()},
								},
							},
						},
					},
				},
			},
		},
		ExclusiveReaderHighWatermark: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 4000},
	}

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTransfer): persistenceState,
			},
		},
		s.config,
	)
	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)
	readerScopes := make(map[int64][]Scope)
	for id, reader := range base.readerGroup.Readers() {
		readerScopes[id] = reader.Scopes()
	}
	queueState := &queueState{
		readerScopes:                 readerScopes,
		exclusiveReaderHighWatermark: base.nonReadableScope.Range.InclusiveMin,
	}

	s.ProtoEqual(persistenceState, ToPersistenceQueueState(queueState, false))
}

func (s *queueBaseSuite) TestStartStop() {
	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	paginationFnProvider := func(paginationRange Range) collection.PaginationFn[tasks.Task] {
		return func(paginationToken []byte) ([]tasks.Task, []byte, error) {
			mockTask := tasks.NewMockTask(s.controller)
			key := NewRandomKeyInRange(paginationRange)
			mockTask.EXPECT().GetKey().Return(key).AnyTimes()
			mockTask.EXPECT().GetNamespaceID().Return(uuid.NewString()).AnyTimes()
			mockTask.EXPECT().GetWorkflowID().Return(uuid.NewString()).AnyTimes()
			mockTask.EXPECT().GetVisibilityTime().Return(time.Now()).AnyTimes()
			return []tasks.Task{mockTask}, nil, nil
		}
	}

	doneCh := make(chan struct{})
	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(_ Executable) bool {
		close(doneCh)
		return true
	}).Times(1)
	s.mockRescheduler.EXPECT().Len().Return(0).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, paginationFnProvider)
	s.mockRescheduler.EXPECT().Start().Times(1)
	base.Start()
	base.processNewRange()

	<-doneCh
	<-base.checkpointTimer.C

	s.mockRescheduler.EXPECT().Stop().Times(1)
	base.Stop()
	s.False(base.checkpointTimer.Stop())
}

func (s *queueBaseSuite) TestProcessNewRange() {
	queueState := &queueState{
		readerScopes: map[int64][]Scope{
			DefaultReaderId: {},
		},
		exclusiveReaderHighWatermark: tasks.MinimumKey,
	}

	persistenceState := ToPersistenceQueueState(queueState, false)

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTimer): persistenceState,
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
	s.True(base.nonReadableScope.Range.Equals(NewRange(tasks.MinimumKey, tasks.MaximumKey)))

	base.processNewRange()
	defaultReader, ok := base.readerGroup.ReaderByID(DefaultReaderId)
	s.True(ok)
	scopes := defaultReader.Scopes()
	s.Len(scopes, 1)
	s.True(scopes[0].Range.InclusiveMin.CompareTo(tasks.MinimumKey) == 0)
	s.True(scopes[0].Predicate.Equals(predicates.Universal[tasks.Task]()))
	s.True(time.Since(scopes[0].Range.ExclusiveMax.FireTime) <= time.Second)
	s.True(base.nonReadableScope.Range.Equals(NewRange(scopes[0].Range.ExclusiveMax, tasks.MaximumKey)))
}

func (s *queueBaseSuite) TestCheckPoint_WithPendingTasks_PerformRangeCompletion() {
	scopeMinKey := tasks.MaximumKey
	readerScopes := map[int64][]Scope{}
	readerIDs := []int64{DefaultReaderId, 2, 3}
	for _, readerID := range readerIDs {
		scopes := NewRandomScopes(10)
		readerScopes[readerID] = scopes
		if len(scopes) != 0 {
			scopeMinKey = tasks.MinKey(scopeMinKey, scopes[0].Range.InclusiveMin)
		}
	}
	queueState := &queueState{
		readerScopes:                 readerScopes,
		exclusiveReaderHighWatermark: tasks.MaximumKey,
	}
	persistenceState := ToPersistenceQueueState(queueState, false)

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTimer): persistenceState,
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
	base.checkpointTimer = time.NewTimer(s.options.CheckpointInterval())

	s.True(scopeMinKey.CompareTo(base.exclusiveDeletionHighWatermark) == 0)

	// set to a smaller value so that delete will be triggered
	currentLowWatermark := tasks.MinimumKey
	base.exclusiveDeletionHighWatermark = currentLowWatermark

	gomock.InOrder(
		mockShard.Resource.ExecutionMgr.EXPECT().RangeCompleteHistoryTasks(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, request *persistence.RangeCompleteHistoryTasksRequest) error {
				s.Equal(mockShard.GetShardID(), request.ShardID)
				s.Equal(base.category, request.TaskCategory)
				if base.category.Type() == tasks.CategoryTypeScheduled {
					s.True(request.InclusiveMinTaskKey.FireTime.Equal(currentLowWatermark.FireTime))
					s.True(request.ExclusiveMaxTaskKey.FireTime.Equal(scopeMinKey.FireTime))
				} else {
					s.True(request.InclusiveMinTaskKey.CompareTo(currentLowWatermark) == 0)
					s.True(request.ExclusiveMaxTaskKey.CompareTo(scopeMinKey) == 0)
				}

				return nil
			},
		).Times(1),
		mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, request *persistence.UpdateShardRequest) error {
				s.QueueStateEqual(persistenceState, request.ShardInfo.QueueStates[int32(tasks.CategoryIDTimer)])
				return nil
			},
		).Times(1),
	)

	base.checkpoint()

	s.True(scopeMinKey.CompareTo(base.exclusiveDeletionHighWatermark) == 0)
}

func (s *queueBaseSuite) TestCheckPoint_WithPendingTasks_SkipRangeCompletion() {
	// task range completion should be skipped when there's no task to delete
	scopeMinKey := tasks.MinimumKey
	readerScopes := map[int64][]Scope{
		DefaultReaderId: {
			{
				Range:     NewRange(scopeMinKey, tasks.NewKey(time.Now(), rand.Int63())),
				Predicate: predicates.Universal[tasks.Task](),
			},
		},
	}
	queueState := &queueState{
		readerScopes:                 readerScopes,
		exclusiveReaderHighWatermark: tasks.MaximumKey,
	}
	persistenceState := ToPersistenceQueueState(queueState, false)

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTimer): persistenceState,
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
	base.checkpointTimer = time.NewTimer(s.options.CheckpointInterval())

	s.True(scopeMinKey.CompareTo(base.exclusiveDeletionHighWatermark) == 0)

	// set to a smaller value so that delete will be triggered
	currentLowWatermark := tasks.MinimumKey
	base.exclusiveDeletionHighWatermark = currentLowWatermark

	mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request *persistence.UpdateShardRequest) error {
			s.QueueStateEqual(persistenceState, request.ShardInfo.QueueStates[int32(tasks.CategoryIDTimer)])
			return nil
		},
	).Times(1)

	base.checkpoint()

	s.True(scopeMinKey.CompareTo(base.exclusiveDeletionHighWatermark) == 0)
}

func (s *queueBaseSuite) TestCheckPoint_NoPendingTasks() {
	exclusiveReaderHighWatermark := NewRandomKey()
	queueState := &queueState{
		readerScopes:                 map[int64][]Scope{},
		exclusiveReaderHighWatermark: exclusiveReaderHighWatermark,
	}
	persistenceState := ToPersistenceQueueState(queueState, false)

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTimer): persistenceState,
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
	base.checkpointTimer = time.NewTimer(s.options.CheckpointInterval())

	s.True(exclusiveReaderHighWatermark.CompareTo(base.exclusiveDeletionHighWatermark) == 0)

	// set to a smaller value so that delete will be triggered
	currentLowWatermark := tasks.MinimumKey
	base.exclusiveDeletionHighWatermark = currentLowWatermark

	gomock.InOrder(
		mockShard.Resource.ExecutionMgr.EXPECT().RangeCompleteHistoryTasks(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, request *persistence.RangeCompleteHistoryTasksRequest) error {
				s.Equal(mockShard.GetShardID(), request.ShardID)
				s.Equal(base.category, request.TaskCategory)
				s.True(request.InclusiveMinTaskKey.CompareTo(currentLowWatermark) == 0)
				if base.category.Type() == tasks.CategoryTypeScheduled {
					s.True(request.InclusiveMinTaskKey.FireTime.Equal(currentLowWatermark.FireTime))
					s.True(request.ExclusiveMaxTaskKey.FireTime.Equal(exclusiveReaderHighWatermark.FireTime))
				} else {
					s.True(request.InclusiveMinTaskKey.CompareTo(currentLowWatermark) == 0)
					s.True(request.ExclusiveMaxTaskKey.CompareTo(exclusiveReaderHighWatermark) == 0)
				}

				return nil
			},
		).Times(1),
		mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, request *persistence.UpdateShardRequest) error {
				s.QueueStateEqual(persistenceState, request.ShardInfo.QueueStates[int32(tasks.CategoryIDTimer)])
				return nil
			},
		).Times(1),
	)

	base.checkpoint()

	s.True(exclusiveReaderHighWatermark.CompareTo(base.exclusiveDeletionHighWatermark) == 0)
}

func (s *queueBaseSuite) TestNewQueueBase_RangeCompleteBelowPersistedState() {
	testCases := []struct {
		name                 string
		category             tasks.Category
		enabled              bool
		expectFromMinimumKey bool
	}{
		{name: "timer enabled", category: tasks.CategoryTimer, enabled: true, expectFromMinimumKey: true},
		{name: "archival enabled", category: tasks.CategoryArchival, enabled: true, expectFromMinimumKey: true},
		{name: "timer disabled", category: tasks.CategoryTimer, enabled: false, expectFromMinimumKey: false},
		{name: "transfer enabled", category: tasks.CategoryTransfer, enabled: true, expectFromMinimumKey: false},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			exclusiveReaderHighWatermark := NewRandomKey()
			if tc.category.Type() == tasks.CategoryTypeImmediate {
				exclusiveReaderHighWatermark = tasks.NewImmediateKey(exclusiveReaderHighWatermark.TaskID)
			}
			persistenceState := ToPersistenceQueueState(&queueState{
				readerScopes:                 map[int64][]Scope{},
				exclusiveReaderHighWatermark: exclusiveReaderHighWatermark,
			}, false)
			mockShard := shard.NewTestContext(
				s.controller,
				&persistencespb.ShardInfo{
					ShardId: 0,
					RangeId: 10,
					QueueStates: map[int32]*persistencespb.QueueState{
						int32(tc.category.ID()): persistenceState,
					},
				},
				s.config,
			)
			s.options.RangeCompleteBelowPersistedState = dynamicconfig.GetBoolPropertyFn(tc.enabled)

			base := s.newQueueBase(mockShard, tc.category, nil)

			if tc.expectFromMinimumKey {
				s.Equal(tasks.MinimumKey, base.exclusiveDeletionHighWatermark)
			} else {
				s.Equal(exclusiveReaderHighWatermark, base.exclusiveDeletionHighWatermark)
			}
		})
	}
}

func (s *queueBaseSuite) TestCheckPoint_RangeCompleteBelowPersistedState() {
	testCases := []struct {
		name    string
		enabled bool
	}{
		{name: "enabled", enabled: true},
		{name: "disabled", enabled: false},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			persistedWatermark := tasks.NewKey(time.Now().UTC().Truncate(time.Millisecond), 0)
			inMemoryWatermark := tasks.NewKey(persistedWatermark.FireTime.Add(time.Minute), 0)
			mockShard := shard.NewTestContext(
				s.controller,
				&persistencespb.ShardInfo{
					ShardId: 0,
					RangeId: 10,
					QueueStates: map[int32]*persistencespb.QueueState{
						int32(tasks.CategoryIDTimer): ToPersistenceQueueState(&queueState{
							readerScopes:                 map[int64][]Scope{},
							exclusiveReaderHighWatermark: persistedWatermark,
						}, false),
					},
				},
				s.config,
			)
			mockShard.Resource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
			s.options.RangeCompleteBelowPersistedState = dynamicconfig.GetBoolPropertyFn(tc.enabled)

			base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
			base.checkpointTimer = time.NewTimer(s.options.CheckpointInterval())
			// The queue has read past the persisted state, as it does between shard info writes.
			base.nonReadableScope = NewScope(NewRange(inMemoryWatermark, tasks.MaximumKey), predicates.Universal[tasks.Task]())

			expectedWatermark := inMemoryWatermark
			if tc.enabled {
				expectedWatermark = persistedWatermark
			}
			mockShard.Resource.ExecutionMgr.EXPECT().RangeCompleteHistoryTasks(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request *persistence.RangeCompleteHistoryTasksRequest) error {
					s.True(request.ExclusiveMaxTaskKey.FireTime.Equal(expectedWatermark.FireTime))
					return nil
				},
			).Times(1)
			mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).Return(nil).Times(1)

			base.checkpoint()

			s.Equal(expectedWatermark, base.exclusiveDeletionHighWatermark)
		})
	}
}

func (s *queueBaseSuite) TestPersistedQueueStateMinKey() {
	readerWatermark := tasks.NewKey(time.Unix(0, 3000).UTC(), 0)
	scopeMin := tasks.NewKey(time.Unix(0, 2000).UTC(), 0)
	groupRangeMin := tasks.NewKey(time.Unix(0, 1000).UTC(), 0)
	rangeFrom := func(minKey tasks.Key) *persistencespb.QueueSliceRange {
		return &persistencespb.QueueSliceRange{
			InclusiveMin: ToPersistenceTaskKey(minKey),
			ExclusiveMax: ToPersistenceTaskKey(readerWatermark),
		}
	}

	testCases := []struct {
		name     string
		state    *persistencespb.QueueState
		expected tasks.Key
	}{
		{
			name:     "no persisted state",
			state:    nil,
			expected: tasks.MinimumKey,
		},
		{
			name: "reader watermark only",
			state: &persistencespb.QueueState{
				ExclusiveReaderHighWatermark: ToPersistenceTaskKey(readerWatermark),
			},
			expected: readerWatermark,
		},
		{
			name: "scope below reader watermark",
			state: &persistencespb.QueueState{
				ExclusiveReaderHighWatermark: ToPersistenceTaskKey(readerWatermark),
				ReaderStates: map[int64]*persistencespb.QueueReaderState{
					DefaultReaderId: {Scopes: []*persistencespb.QueueSliceScope{{Range: rangeFrom(scopeMin)}}},
				},
			},
			expected: scopeMin,
		},
		{
			name: "predicate group range below scopes",
			state: &persistencespb.QueueState{
				ExclusiveReaderHighWatermark: ToPersistenceTaskKey(readerWatermark),
				ReaderStates: map[int64]*persistencespb.QueueReaderState{
					DefaultReaderId: {Scopes: []*persistencespb.QueueSliceScope{{Range: rangeFrom(scopeMin)}}},
					DefaultReaderId + 1: {PredicateGroups: []*persistencespb.QueueSlicePredicateGroup{
						{Ranges: []*persistencespb.QueueSliceRange{rangeFrom(groupRangeMin)}},
					}},
				},
			},
			expected: groupRangeMin,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			queueStates := map[int32]*persistencespb.QueueState{}
			if tc.state != nil {
				queueStates[int32(tasks.CategoryIDTimer)] = tc.state
			}
			mockShard := shard.NewTestContext(
				s.controller,
				&persistencespb.ShardInfo{ShardId: 0, RangeId: 10, QueueStates: queueStates},
				s.config,
			)
			base := &queueBase{shard: mockShard, category: tasks.CategoryTimer}

			s.Equal(tc.expected, base.persistedQueueStateMinKey())
		})
	}
}

func (s *queueBaseSuite) TestNewQueueBase_RecordsPredicateResolutionLossOnRead() {
	scopeWith := func(predicate *persistencespb.Predicate, minTaskID, maxTaskID int64) *persistencespb.QueueSliceScope {
		return &persistencespb.QueueSliceScope{
			Range: &persistencespb.QueueSliceRange{
				InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: minTaskID},
				ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: maxTaskID},
			},
			Predicate: predicate,
		}
	}
	unresolvable := namespaceIDPredicateProto(&persistencespb.NamespaceIdPredicateAttributes{NamespaceIdIndexes: []uint32{5}})
	resolvable := namespaceIDPredicateProto(&persistencespb.NamespaceIdPredicateAttributes{NamespaceIds: []string{uuid.NewString()}})

	testCases := []struct {
		name       string
		scopes     []*persistencespb.QueueSliceScope
		wantLosses int64
	}{
		{
			name:       "no scope lost resolution",
			scopes:     []*persistencespb.QueueSliceScope{scopeWith(resolvable, 1000, 2000)},
			wantLosses: 0,
		},
		{
			name: "one of two scopes lost resolution",
			scopes: []*persistencespb.QueueSliceScope{
				scopeWith(resolvable, 1000, 2000),
				scopeWith(unresolvable, 2000, 3000),
			},
			wantLosses: 1,
		},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			mockShard := shard.NewTestContext(
				s.controller,
				&persistencespb.ShardInfo{
					ShardId: 0,
					RangeId: 10,
					QueueStates: map[int32]*persistencespb.QueueState{
						int32(tasks.CategoryIDTransfer): {
							ReaderStates: map[int64]*persistencespb.QueueReaderState{
								DefaultReaderId: {Scopes: tc.scopes},
							},
							ExclusiveReaderHighWatermark: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 4000},
						},
					},
				},
				s.config,
			)

			captureHandler := metricstest.NewCaptureHandler()
			capture := captureHandler.StartCapture()
			defer captureHandler.StopCapture(capture)
			s.metricsHandler = captureHandler
			// the test logger panics on DPanic, which the lossy case triggers on purpose
			s.logger = log.NewNoopLogger()

			s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

			recordings := capture.Snapshot()[metrics.QueuePredicateResolutionLoss.Name()]
			if tc.wantLosses == 0 {
				s.Require().Empty(recordings)
				return
			}
			s.Require().Len(recordings, 1)
			s.Require().Equal(tc.wantLosses, recordings[0].Value)
			s.Require().Equal(string(predicateResolutionLossUnresolvedNamespaceIndex), recordings[0].Tags["reason"])
		})
	}
}

func (s *queueBaseSuite) TestNewQueueBase_DeletionWatermarkIsLowestRangeAcrossPredicateGroups() {
	rangeOf := func(minTaskID, maxTaskID int64) *persistencespb.QueueSliceRange {
		return ToPersistenceRange(NewRange(tasks.NewImmediateKey(minTaskID), tasks.NewImmediateKey(maxTaskID)))
	}
	predicate := namespaceIDPredicateProto(&persistencespb.NamespaceIdPredicateAttributes{
		NamespaceIds: []string{uuid.NewString()},
	})

	testCases := []struct {
		name   string
		reader *persistencespb.QueueReaderState
	}{
		{
			name: "group ranges listed out of order",
			reader: &persistencespb.QueueReaderState{
				PredicateGroups: []*persistencespb.QueueSlicePredicateGroup{
					{Predicate: predicate, Ranges: []*persistencespb.QueueSliceRange{rangeOf(3000, 4000), rangeOf(1000, 2000)}},
				},
			},
		},
		{
			name: "group range lower than a plain scope",
			reader: &persistencespb.QueueReaderState{
				Scopes: []*persistencespb.QueueSliceScope{
					{Range: rangeOf(2000, 3000), Predicate: predicate},
				},
				PredicateGroups: []*persistencespb.QueueSlicePredicateGroup{
					{Predicate: predicate, Ranges: []*persistencespb.QueueSliceRange{rangeOf(1000, 2000)}},
				},
			},
		},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			mockShard := shard.NewTestContext(
				s.controller,
				&persistencespb.ShardInfo{
					ShardId: 0,
					RangeId: 10,
					QueueStates: map[int32]*persistencespb.QueueState{
						int32(tasks.CategoryIDTransfer): {
							ReaderStates:                 map[int64]*persistencespb.QueueReaderState{DefaultReaderId: tc.reader},
							ExclusiveReaderHighWatermark: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 5000},
						},
					},
				},
				s.config,
			)

			base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

			s.Require().Equal(tasks.NewImmediateKey(1000), base.exclusiveDeletionHighWatermark)
		})
	}
}

func (s *queueBaseSuite) TestCheckPoint_WritesCompactStateOnlyWhenTheOptionIsOn() {
	namespaces := tasks.NewNamespacePredicate([]string{
		"00000000-0000-0000-0000-00000000000a",
		"00000000-0000-0000-0000-00000000000b",
	})
	// The first scope starts at the minimum key, so a checkpoint has nothing to delete.
	middle := tasks.NewKey(time.Unix(0, 1_000_000).UTC(), 0)
	end := tasks.NewKey(time.Unix(0, 2_000_000).UTC(), 0)
	testCases := []struct {
		name             string
		compact          bool
		wantTableEntries int
		wantGroups       int
		wantPlainScopes  int
	}{
		{name: "option off writes the old form", compact: false, wantTableEntries: 0, wantGroups: 0, wantPlainScopes: 2},
		{name: "option on writes the table and a group", compact: true, wantTableEntries: 2, wantGroups: 1, wantPlainScopes: 0},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			persistenceState := ToPersistenceQueueState(&queueState{
				readerScopes: map[int64][]Scope{
					DefaultReaderId: {
						NewScope(NewRange(tasks.MinimumKey, middle), namespaces),
						NewScope(NewRange(middle, end), namespaces),
					},
				},
				exclusiveReaderHighWatermark: tasks.MaximumKey,
			}, false)
			mockShard := shard.NewTestContext(
				s.controller,
				&persistencespb.ShardInfo{
					ShardId: 0,
					RangeId: 10,
					QueueStates: map[int32]*persistencespb.QueueState{
						int32(tasks.CategoryIDTimer): persistenceState,
					},
				},
				s.config,
			)
			mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
			mockShard.Resource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()
			s.options.CompactQueueState = dynamicconfig.GetBoolPropertyFn(tc.compact)
			base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
			base.checkpointTimer = time.NewTimer(s.options.CheckpointInterval())

			var written *persistencespb.QueueState
			mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request *persistence.UpdateShardRequest) error {
					written = request.ShardInfo.QueueStates[int32(tasks.CategoryIDTimer)]
					return nil
				},
			).Times(1)

			base.checkpoint()

			s.Require().NotNil(written, "the checkpoint wrote the queue state")
			reader := written.ReaderStates[DefaultReaderId]
			s.Require().Len(written.NamespaceIdTable, tc.wantTableEntries, "namespace ID table entries")
			s.Require().Len(reader.PredicateGroups, tc.wantGroups, "predicate groups")
			s.Require().Len(reader.Scopes, tc.wantPlainScopes, "plain scopes")
		})
	}
}

func (s *queueBaseSuite) TestCheckPoint_RecordsSliceCountWithTaskCategoryTag() {
	numSlices := 3
	scopes := NewRandomScopes(numSlices)
	queueState := &queueState{
		readerScopes: map[int64][]Scope{
			DefaultReaderId: scopes,
		},
		exclusiveReaderHighWatermark: tasks.MaximumKey,
	}
	persistenceState := ToPersistenceQueueState(queueState, false)

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTimer): persistenceState,
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	captureHandler := metricstest.NewCaptureHandler()
	capture := captureHandler.StartCapture()
	defer captureHandler.StopCapture(capture)
	s.metricsHandler = captureHandler

	base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
	base.checkpointTimer = time.NewTimer(s.options.CheckpointInterval())

	// set to a smaller value so that delete will be triggered, matching TestCheckPoint_SlicePredicateAction
	base.exclusiveDeletionHighWatermark = tasks.MinimumKey

	mockShard.Resource.ExecutionMgr.EXPECT().RangeCompleteHistoryTasks(gomock.Any(), gomock.Any()).Return(nil).Times(1)
	mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).Return(nil).Times(1)

	base.checkpoint()

	snapshot := capture.Snapshot()
	recordings := snapshot[metrics.QueueSliceCountHistogram.Name()]
	s.Require().Len(recordings, 1)
	s.Equal(int64(numSlices), recordings[0].Value)
	s.Equal(tasks.CategoryTimer.Name(), recordings[0].Tags["task_category"])
}

func (s *queueBaseSuite) TestCheckPoint_RecordsSliceCountTotal() {
	numSlices := 3
	scopes := NewRandomScopes(numSlices)
	queueState := &queueState{
		readerScopes: map[int64][]Scope{
			DefaultReaderId: scopes,
		},
		exclusiveReaderHighWatermark: tasks.MaximumKey,
	}
	persistenceState := ToPersistenceQueueState(queueState, false)

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTimer): persistenceState,
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	captureHandler := metricstest.NewCaptureHandler()
	capture := captureHandler.StartCapture()
	defer captureHandler.StopCapture(capture)
	s.metricsHandler = captureHandler

	base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
	base.checkpointTimer = time.NewTimer(s.options.CheckpointInterval())

	// set to a smaller value so that delete will be triggered, matching TestCheckPoint_SlicePredicateAction
	base.exclusiveDeletionHighWatermark = tasks.MinimumKey

	mockShard.Resource.ExecutionMgr.EXPECT().RangeCompleteHistoryTasks(gomock.Any(), gomock.Any()).Return(nil).Times(1)
	mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).Return(nil).Times(1)

	base.checkpoint()

	snapshot := capture.Snapshot()
	recordings := snapshot[metrics.QueueSliceCountTotal.Name()]
	s.Require().Len(recordings, 1)
	s.Equal(int64(numSlices), recordings[0].Value)
	s.Equal(tasks.CategoryTimer.Name(), recordings[0].Tags["task_category"])
}

func (s *queueBaseSuite) TestCheckPoint_SlicePredicateAction() {
	exclusiveReaderHighWatermark := tasks.MaximumKey
	scopes := NewRandomScopes(3)
	scopes[0].Predicate = tasks.NewNamespacePredicate([]string{uuid.NewString()})
	scopes[2].Predicate = tasks.NewOutboundTaskPredicate([]tasks.TaskGroupNamespaceIDAndDestination{{TaskGroup: "g1", NamespaceID: "n1", Destination: "d1"}})
	initialQueueState := &queueState{
		readerScopes: map[int64][]Scope{
			DefaultReaderId: scopes,
		},
		exclusiveReaderHighWatermark: exclusiveReaderHighWatermark,
	}
	initialPersistenceState := ToPersistenceQueueState(initialQueueState, false)

	expectedQueueState := &queueState{
		readerScopes: map[int64][]Scope{
			DefaultReaderId:     {scopes[1]},
			DefaultReaderId + 1: {scopes[0], scopes[2]},
		},
		exclusiveReaderHighWatermark: exclusiveReaderHighWatermark,
	}
	expectedPersistenceState := ToPersistenceQueueState(expectedQueueState, false)

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTimer): initialPersistenceState,
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
	base.checkpointTimer = time.NewTimer(s.options.CheckpointInterval())
	s.True(scopes[0].Range.InclusiveMin.CompareTo(base.exclusiveDeletionHighWatermark) == 0)

	// set to a smaller value so that delete will be triggered
	base.exclusiveDeletionHighWatermark = tasks.MinimumKey

	// manually set pending task count to trigger slice predicate action
	base.monitor.SetSlicePendingTaskCount(&SliceImpl{}, 2*moveSliceDefaultReaderMinPendingTaskCount)

	gomock.InOrder(
		mockShard.Resource.ExecutionMgr.EXPECT().RangeCompleteHistoryTasks(gomock.Any(), gomock.Any()).Return(nil).Times(1),
		mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, request *persistence.UpdateShardRequest) error {
				s.QueueStateEqual(expectedPersistenceState, request.ShardInfo.QueueStates[int32(tasks.CategoryIDTimer)])
				return nil
			},
		).Times(1),
	)

	base.checkpoint()

	s.True(scopes[0].Range.InclusiveMin.CompareTo(base.exclusiveDeletionHighWatermark) == 0)
}

func (s *queueBaseSuite) TestCheckPoint_MoveTaskGroupAction() {
	// With this configuration:
	// - task groups with more than 50 pending tasks on reader 0 will be moved to reader 1
	// - task groups with more than 150 pending tasks on reader 1 will be moved to reader 2
	s.options.MaxReaderCount = dynamicconfig.GetIntPropertyFn(3)
	s.options.MoveGroupTaskCountBase = dynamicconfig.GetIntPropertyFn(50)

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTimer): ToPersistenceQueueState(&queueState{
					readerScopes:                 map[int64][]Scope{},
					exclusiveReaderHighWatermark: tasks.MaximumKey,
				}, false),
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetAllClusterInfo().Return(cluster.TestAllClusterInfo).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)
	base.checkpointTimer = time.NewTimer(s.options.CheckpointInterval())

	// set to a smaller value so that delete will be triggered
	base.exclusiveDeletionHighWatermark = tasks.MinimumKey

	// manually set pending task count to trigger slice predicate action
	base.monitor.SetSlicePendingTaskCount(&SliceImpl{}, 2*moveSliceDefaultReaderMinPendingTaskCount)

	addExecutableToSlice := func(readerID int64, slice Slice, namespaceID string, count int) {
		sliceRange := slice.Scope().Range
		for range count {
			mockTask := tasks.NewMockTask(s.controller)
			mockTask.EXPECT().GetKey().Return(NewRandomKeyInRange(sliceRange)).AnyTimes()
			mockTask.EXPECT().GetNamespaceID().Return(namespaceID).AnyTimes()
			mockTask.EXPECT().GetWorkflowID().Return(uuid.NewString()).AnyTimes()
			mockTask.EXPECT().GetVisibilityTime().Return(time.Now()).AnyTimes()
			slice.(*SliceImpl).add(base.executableFactory.NewExecutable(mockTask, readerID))
		}
	}

	scopes := NewRandomScopes(4)

	// construct state for reader 0
	// 3 slices:
	//   slice 1: 20 tasks for namespace1, 50 tasks for namespace2
	//   slice 2: 50 tasks for namespace2, 100 tasks for namespace3
	//   slice 3: 100 tasks for namespace3
	reader0Scopes := scopes[:3]
	reader0Slices := make([]Slice, 0, len(reader0Scopes))
	for _, scope := range reader0Scopes {
		slice := NewSlice(base.paginationFnProvider, base.executableFactory, base.monitor, scope, GrouperNamespaceID{}, noPredicateSizeLimit, defaultMaxPendingKeys, metrics.NoopMetricsHandler)
		// manually set iterators to nil as we will be adding tasks directly to the slice
		slice.iterators = nil
		reader0Slices = append(reader0Slices, slice)
	}
	addExecutableToSlice(DefaultReaderId, reader0Slices[0], "namespace1", 20)
	addExecutableToSlice(DefaultReaderId, reader0Slices[0], "namespace2", 50)
	addExecutableToSlice(DefaultReaderId, reader0Slices[1], "namespace2", 50)
	addExecutableToSlice(DefaultReaderId, reader0Slices[1], "namespace3", 100)
	addExecutableToSlice(DefaultReaderId, reader0Slices[2], "namespace3", 100)

	// construct state for reader 1
	// 1 slice:
	//  slice 1: 100 tasks for namespace3
	reader1Scopes := scopes[3:4]
	reader1Slices := make([]Slice, 0, len(reader1Scopes))
	for _, scope := range reader1Scopes {
		slice := NewSlice(base.paginationFnProvider, base.executableFactory, base.monitor, scope, GrouperNamespaceID{}, noPredicateSizeLimit, defaultMaxPendingKeys, metrics.NoopMetricsHandler)
		// manually set iterators to nil as we will be adding tasks directly to the slice
		slice.iterators = nil
		reader1Slices = append(reader1Slices, slice)
	}
	addExecutableToSlice(DefaultReaderId+1, reader1Slices[0], "namespace3", 100)

	// add slices to readers
	base.readerGroup.NewReader(DefaultReaderId, reader0Slices...)
	base.readerGroup.NewReader(DefaultReaderId+1, reader1Slices...)

	// Given the configuration and pending tasks above, what should happen after move group action is executed is:
	// - namespace1 should remain on reader0, with 20 tasks
	// - namespace2 should be moved to reader1, with 100 tasks
	// - namespace3 should be moved to reader2, with 300 tasks

	gomock.InOrder(
		mockShard.Resource.ExecutionMgr.EXPECT().RangeCompleteHistoryTasks(gomock.Any(), gomock.Any()).Return(nil).Times(1),
		mockShard.Resource.ShardMgr.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, request *persistence.UpdateShardRequest) error {
				readerScopes := FromPersistenceQueueState(request.ShardInfo.QueueStates[int32(tasks.CategoryIDTimer)]).readerScopes
				s.Len(readerScopes, 3)

				reader0Scopes := readerScopes[DefaultReaderId]
				s.Len(readerScopes[DefaultReaderId], 1)
				reader0Scopes[0].Predicate.Equals(tasks.NewNamespacePredicate([]string{"namespace1"}))

				reader1Scopes := readerScopes[DefaultReaderId+1]
				s.Len(reader1Scopes, 2)
				for _, scope := range reader1Scopes {
					scope.Predicate.Equals(tasks.NewNamespacePredicate([]string{"namespace2"}))
				}

				reader2Scopes := readerScopes[DefaultReaderId+2]
				s.Len(reader2Scopes, 3)
				for _, scope := range reader2Scopes {
					scope.Predicate.Equals(tasks.NewNamespacePredicate([]string{"namespace3"}))
				}

				return nil
			},
		).Times(1),
	)

	base.checkpoint()
}

func (s *queueBaseSuite) QueueStateEqual(
	this *persistencespb.QueueState,
	that *persistencespb.QueueState,
) {
	// ser/de so to equal will not take timezone into consideration
	serializer := serialization.NewSerializer()
	thisBlob, err := serializer.QueueStateToBlob(this)
	s.NoError(err)
	this, err = serializer.QueueStateFromBlob(thisBlob)
	s.NoError(err)

	thatBlob, err := serializer.QueueStateToBlob(that)
	s.NoError(err)
	that, err = serializer.QueueStateFromBlob(thatBlob)
	s.NoError(err)

	s.Equal(this, that)
}

func (s *queueBaseSuite) newQueueBase(
	mockShard *shard.ContextTest,
	category tasks.Category,
	paginationFnProvider PaginationFnProvider,
) *queueBase {
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.LocalNamespaceEntry, nil).AnyTimes()

	factory := NewExecutableFactory(
		nil,
		s.mockScheduler,
		s.mockRescheduler,
		NewNoopPriorityAssigner(),
		mockShard.GetTimeSource(),
		mockShard.GetNamespaceRegistry(),
		mockShard.GetClusterMetadata(),
		mockShard.ChasmRegistry(),
		testTaskTagValueProvider,
		s.logger,
		s.metricsHandler,
		telemetry.NoopTracer,
		nil,
		func() bool {
			return false
		},
		func() int {
			return math.MaxInt
		},
		func() bool {
			return false
		},
		func() string {
			return ""
		},
		nil,
	)
	return newQueueBase(
		mockShard,
		category,
		paginationFnProvider,
		s.mockScheduler,
		s.mockRescheduler,
		factory,
		&s.options,
		s.rateLimiter,
		NoopReaderCompletionFn,
		GrouperNamespaceID{},
		s.logger,
		s.metricsHandler,
	)
}
