package queues

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// queueTransferTaskLostSuite tests that transfer tasks are not lost during shard reload
// when DB interruption occurs after task key assignment but before checkpoint.
type queueTransferTaskLostSuite struct {
	suite.Suite
	*require.Assertions

	controller      *gomock.Controller
	config          *configs.Config
	options         Options
	rateLimiter     quotas.RequestRateLimiter
	logger          log.Logger
	metricsHandler  metrics.Handler
	mockScheduler   *MockScheduler
	mockRescheduler *MockRescheduler
}

func TestQueueTransferTaskLostSuite(t *testing.T) {
	suite.Run(t, new(queueTransferTaskLostSuite))
}

func (s *queueTransferTaskLostSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockScheduler = NewMockScheduler(s.controller)
	s.mockRescheduler = NewMockRescheduler(s.controller)

	s.mockScheduler.EXPECT().TaskChannelKeyFn().Return(
		func(_ Executable) TaskChannelKey { return TaskChannelKey{} },
	).AnyTimes()

	s.config = tests.NewDynamicConfig()
	s.options = testQueueOptions
	s.options.CompactQueueState = dynamicconfig.GetBoolPropertyFn(false)
	s.rateLimiter = NewReaderPriorityRateLimiter(func() float64 { return 20 }, int64(s.options.MaxReaderCount()))
	s.logger = log.NewTestLogger()
	s.metricsHandler = metrics.NoopMetricsHandler
}

func (s *queueTransferTaskLostSuite) TearDownTest() {
	s.controller.Finish()
}

// newQueueBaseWithState creates a queueBase with pre-populated shard state
// containing the specified persistence state for the given category.
func (s *queueTransferTaskLostSuite) newQueueBaseWithState(
	shardInfo *persistencespb.ShardInfo,
	category tasks.Category,
	paginationFnProvider PaginationFnProvider,
) *queueBase {
	mockShard := shard.NewTestContext(s.controller, shardInfo, s.config)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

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
		func() bool { return false },
		func() int { return math.MaxInt },
		func() bool { return false },
		func() string { return "" },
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

// TestMinKeyWatermarkRestoration_DescendingPersisted tests the critical bug scenario:
// When a DB interruption occurs after task key assignment but before checkpoint,
// the persisted exclusiveReaderHighWatermark may be higher than what the calculated
// watermark says. Without the fix, tasks would be incorrectly marked as acked.
//
// This test uses RangeId=0 which produces a very low calculated watermark
// (MinimumKey = TaskID 0), while persisted watermark is set to 2000.
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_DescendingPersisted() {
	// Scenario: DB writes persisted watermark = 2000, but actual pending tasks
	// are at TaskID 0 (or just starting). The calculated watermark from
	// taskKeyManager will be MinimumKey due to RangeId=0.
	persistedWatermark := int64(2000)

	persistenceState := &persistencespb.QueueState{
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			DefaultReaderId: {
				Scopes: []*persistencespb.QueueSliceScope{
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 1},
							ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: persistedWatermark},
						},
						Predicate: &persistencespb.Predicate{
							PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
							Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
						},
					},
				},
			},
		},
		ExclusiveReaderHighWatermark: &persistencespb.TaskKey{
			FireTime: timestamppb.New(tasks.DefaultFireTime),
			TaskId:   persistedWatermark,
		},
	}

	// Use RangeId=0 to make calculated watermark = MinimumKey (TaskID=0)
	// nextTaskID = 0 << 20 = 0
	// peekTaskKey for immediate tasks = NewImmediateKey(0) = MinimumKey
	// With no pending tasks tracked, minTaskKey = MaximumKey
	// MinKey(MaximumKey, MinimumKey) = MinimumKey
	shardInfo := &persistencespb.ShardInfo{
		ShardId: 0,
		RangeId: 0,
		QueueStates: map[int32]*persistencespb.QueueState{
			int32(tasks.CategoryIDTransfer): persistenceState,
		},
	}

	base := s.newQueueBaseWithState(shardInfo, tasks.CategoryTransfer, nil)

	// The fix ensures: restoredWatermark = MinKey(persisted=2000, calculated=MinimumKey) = MinimumKey
	// Without the fix, restoredWatermark would be 2000, and tasks 0-1999 would be lost.
	expectedWatermark := tasks.MinimumKey
	s.Equal(expectedWatermark, base.nonReadableScope.Range.InclusiveMin,
		"Restored watermark should be MinKey(persisted=2000, calculated=MinimumKey) = MinimumKey")

	base.Stop()
}

// TestMinKeyWatermarkRestoration_AscendingPersisted tests the normal case:
// When persisted watermark is correctly behind the calculated watermark,
// the persisted watermark should be preserved.
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_AscendingPersisted() {
	persistedWatermark := int64(1000)

	persistenceState := &persistencespb.QueueState{
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			DefaultReaderId: {
				Scopes: []*persistencespb.QueueSliceScope{
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 1},
							ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: persistedWatermark},
						},
						Predicate: &persistencespb.Predicate{
							PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
							Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
						},
					},
				},
			},
		},
		ExclusiveReaderHighWatermark: &persistencespb.TaskKey{
			FireTime: timestamppb.New(tasks.DefaultFireTime),
			TaskId:   persistedWatermark,
		},
	}

	// Use RangeId=1 to get a higher calculated watermark.
	// nextTaskID = 1 << 20 = 1,048,576
	// MinKey(MaximumKey, 1048576) = 1048576
	// MinKey(persisted=1000, calculated=1048576) = 1000
	shardInfo := &persistencespb.ShardInfo{
		ShardId: 0,
		RangeId: 1,
		QueueStates: map[int32]*persistencespb.QueueState{
			int32(tasks.CategoryIDTransfer): persistenceState,
		},
	}

	base := s.newQueueBaseWithState(shardInfo, tasks.CategoryTransfer, nil)

	// MinKey should pick the lower persisted watermark
	s.Equal(persistedWatermark, base.nonReadableScope.Range.InclusiveMin.TaskID,
		"Restored watermark should be MinKey(persisted=1000, calculated=1048576) = 1000")

	base.Stop()
}

// TestMinKeyWatermarkRestoration_ImmediateCategories tests that both transfer
// and visibility categories (both immediate types) properly apply the MinKey fix.
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_ImmediateCategories() {
	testCases := []struct {
		name        string
		category    tasks.Category
		categoryID  int32
		persisted   int64
		expectedMin tasks.Key
	}{
		{
			name:        "Transfer Category with Persisted > Calculated",
			category:    tasks.CategoryTransfer,
			categoryID:  tasks.CategoryIDTransfer,
			persisted:   3000,
			expectedMin: tasks.MinimumKey, // MinKey(3000, MinimumKey) = MinimumKey
		},
		{
			name:           "Visibility Category with Persisted > Calculated",
			category:       tasks.CategoryVisibility,
			categoryID:     tasks.CategoryIDVisibility,
			persisted:      4000,
			expectedMin:    tasks.MinimumKey, // MinKey(4000, MinimumKey) = MinimumKey
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			persistenceState := &persistencespb.QueueState{
				ReaderStates: map[int64]*persistencespb.QueueReaderState{
					DefaultReaderId: {
						Scopes: []*persistencespb.QueueSliceScope{
							{
								Range: &persistencespb.QueueSliceRange{
									InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 1},
									ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: tc.persisted},
								},
								Predicate: &persistencespb.Predicate{
									PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
									Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
								},
							},
						},
					},
				},
				ExclusiveReaderHighWatermark: &persistencespb.TaskKey{
					FireTime: timestamppb.New(tasks.DefaultFireTime),
					TaskId:   tc.persisted,
				},
			}

			shardInfo := &persistencespb.ShardInfo{
				ShardId: 0,
				RangeId: 0, // Triggers calculated = MinimumKey
				QueueStates: map[int32]*persistencespb.QueueState{
					tc.categoryID: persistenceState,
				},
			}

			base := s.newQueueBaseWithState(shardInfo, tc.category, nil)

			s.Equal(tc.expectedMin, base.nonReadableScope.Range.InclusiveMin,
				"Immediate category %s should apply MinKey fix", tc.category.Name())

			base.Stop()
		})
	}
}

// TestMinKeyWatermarkRestoration_ScheduledCategory tests that scheduled (timer) tasks
// use the persisted watermark directly without MinKey comparison, since timer
// watermarks are time-based comparisons.
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_ScheduledCategory() {
	persistedTaskID := int64(5000)
	persistedFireTime := tasks.DefaultFireTime.Add(-1 * time.Hour)

	persistenceState := &persistencespb.QueueState{
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			DefaultReaderId: {
				Scopes: []*persistencespb.QueueSliceScope{
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{
								FireTime: timestamppb.New(tasks.DefaultFireTime.Add(-2 * time.Hour)),
								TaskId:   1,
							},
							ExclusiveMax: &persistencespb.TaskKey{
								FireTime: timestamppb.New(tasks.DefaultFireTime.Add(-1 * time.Hour)),
								TaskId:   10000,
							},
						},
						Predicate: &persistencespb.Predicate{
							PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
							Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
						},
					},
				},
			},
		},
		ExclusiveReaderHighWatermark: &persistencespb.TaskKey{
			FireTime: timestamppb.New(persistedFireTime),
			TaskId:   persistedTaskID,
		},
	}

	shardInfo := &persistencespb.ShardInfo{
		ShardId: 0,
		RangeId: 10,
		QueueStates: map[int32]*persistencespb.QueueState{
			int32(tasks.CategoryIDTimer): persistenceState,
		},
	}

	base := s.newQueueBaseWithState(shardInfo, tasks.CategoryTimer, nil)

	// For scheduled categories, the persisted watermark should be preserved directly
	// (not compared with calculated watermark which uses time-based comparison)
	s.Equal(persistenceState.ExclusiveReaderHighWatermark.TaskId, base.nonReadableScope.Range.InclusiveMin.TaskID,
		"Scheduled category should preserve persisted watermark task ID")
	s.True(persistenceState.ExclusiveReaderHighWatermark.FireTime.AsTime().Equal(base.nonReadableScope.Range.InclusiveMin.FireTime),
		"Scheduled category should preserve persisted watermark fire time")

	base.Stop()
}

// TestMinKeyWatermarkRestoration_NoQueueState verifies correct behavior when
// no queue state exists (freshly created queue).
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_NoQueueState() {
	shardInfo := &persistencespb.ShardInfo{
		ShardId:   0,
		RangeId:   1,
		QueueStates: map[int32]*persistencespb.QueueState{},
	}

	base := s.newQueueBaseWithState(shardInfo, tasks.CategoryTransfer, nil)

	// When no queue state, should start from DefaultFireTime with TaskID=0 (or 1 for exclusive)
	// For immediate tasks, ackLevel = NewKey(DefaultFireTime, 0).Next() = TaskID=1
	s.Equal(int64(1), base.nonReadableScope.Range.InclusiveMin.TaskID,
		"New queue should start from task ID 1 (exclusive ack level)")
	s.Equal(tasks.DefaultFireTime, base.nonReadableScope.Range.InclusiveMin.FireTime,
		"New queue should use default fire time")

	base.Stop()
}

// TestMinKeyWatermarkRestoration_EqualPersistedAndCalculated tests edge case
// when persisted and calculated watermarks are equal.
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_EqualPersistedAndCalculated() {
	// Even though RangeId=1 gives calculated = 1048576, we want to test the edge case
	// Let's use RangeId where nextTaskID equals our persisted value

	persistedWatermark := int64(2097152) // 2 << 20 = RangeId=2

	persistenceState := &persistencespb.QueueState{
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			DefaultReaderId: {
				Scopes: []*persistencespb.QueueSliceScope{
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 1},
							ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: persistedWatermark},
						},
						Predicate: &persistencespb.Predicate{
							PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
							Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
						},
					},
				},
			},
		},
		ExclusiveReaderHighWatermark: &persistencespb.TaskKey{
			FireTime: timestamppb.New(tasks.DefaultFireTime),
			TaskId:   persistedWatermark,
		},
	}

	// RangeId=2: nextTaskID = 2 << 20 = 2097152 (same as persisted)
	shardInfo := &persistencespb.ShardInfo{
		ShardId: 0,
		RangeId: 2,
		QueueStates: map[int32]*persistencespb.QueueState{
			int32(tasks.CategoryIDTransfer): persistenceState,
		},
	}

	base := s.newQueueBaseWithState(shardInfo, tasks.CategoryTransfer, nil)

	// MinKey(equal, equal) = either one
	s.Equal(persistedWatermark, base.nonReadableScope.Range.InclusiveMin.TaskID,
		"When persisted equals calculated, watermark should match")

	base.Stop()
}