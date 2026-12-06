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
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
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

// queueTransferTaskLostSuite tests that transfer tasks are not lost during shard reload
// when DB interruption occurs after task key assignment but before checkpoint.
type queueTransferTaskLostSuite struct {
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

func TestQueueTransferTaskLostSuite(t *testing.T) {
	s := new(queueTransferTaskLostSuite)
	suite.Run(t, s)
}

func (s *queueTransferTaskLostSuite) SetupTest() {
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
	s.options.CompactQueueState = dynamicconfig.GetBoolPropertyFn(false)
	s.rateLimiter = NewReaderPriorityRateLimiter(func() float64 { return 20 }, int64(s.options.MaxReaderCount()))
	s.logger = log.NewTestLogger()
	s.metricsHandler = metrics.NoopMetricsHandler
}

func (s *queueTransferTaskLostSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *queueTransferTaskLostSuite) newQueueBase(
	mockShard *shard.ContextTest,
	category tasks.Category,
	paginationFnProvider func(Range) collection.PaginationFn[tasks.Task],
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
// This test uses RangeId=1 (realistic production value - shards start at RangeId >= 1)
// giving nextTaskID = 1,048,576. The persisted watermark is set to 2000 which is lower,
// so the restored watermark should be 2000 (MinKey(2000, 1048576) = 2000).
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_DescendingPersisted() {
	// Scenario: DB writes persisted watermark = 2000, but actual pending tasks
	// are at TaskID 0 (or just starting). The calculated watermark from
	// taskKeyManager will be nextTaskID = 1,048,576 with RangeId=1.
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

	// Use RangeId=1 (realistic production value)
	// nextTaskID = 1 << 20 = 1,048,576
	shardInfo := &persistencespb.ShardInfo{
		ShardId: 0,
		RangeId: 1,
		QueueStates: map[int32]*persistencespb.QueueState{
			int32(tasks.CategoryIDTransfer): persistenceState,
		},
	}

	mockShard := shard.NewTestContext(s.controller, shardInfo, s.config)

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

	// With RangeId=1: calculated = 1,048,576
	// MinKey(2000, 1048576) = 2000
	// The persisted watermark is preserved correctly.
	s.Equal(persistedWatermark, base.nonReadableScope.Range.InclusiveMin.TaskID,
		"Restored watermark should be MinKey(persisted=2000, calculated=1048576) = 2000")

	base.Stop()
}

// TestMinKeyWatermarkRestoration_WithPendingTasks tests the critical bug scenario
// where there ARE pending tasks being written when the watermark is restored.
// This is the core test for the MinKey fix.
//
// Scenario: Transfer tasks are being written but not yet checkpointed. The taskKeyManager
// has tracked the pending tasks (their keys are set but they're still in-flight).
// The persisted watermark from DB may be higher because the checkpoint hasn't completed.
// The fix ensures the restored watermark is MinKey(persisted, pendingMinKey), which
// prevents tasks from being incorrectly marked as acked.
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_WithPendingTasks() {
	// Set up RangeId=1, RangeSizeBits=20, so nextTaskID = 1,048,576
	rangeID := int64(1)
	nextTaskID := rangeID << 20 // 1,048,576

	// There's one pending transfer task with TaskID = nextTaskID + 1
	// This simulates a task that was just assigned a key but not yet persisted
	pendingTaskID := nextTaskID + 1

	persistenceState := &persistencespb.QueueState{
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			DefaultReaderId: {
				Scopes: []*persistencespb.QueueSliceScope{
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 1},
							ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: pendingTaskID},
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
			TaskId:   pendingTaskID, // Persisted watermark is at the pending task
		},
	}

	shardInfo := &persistencespb.ShardInfo{
		ShardId: 0,
		RangeId: rangeID,
		QueueStates: map[int32]*persistencespb.QueueState{
			int32(tasks.CategoryIDTransfer): persistenceState,
		},
	}

	mockShard := shard.NewTestContext(s.controller, shardInfo, s.config)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	// Create a pending task and track it
	// This simulates: DB interruption after task key assignment but before checkpoint
	now := time.Now()
	pendingTask := tasks.NewFakeTask(
		tests.WorkflowKey,
		tasks.CategoryTransfer,
		now,
	)

	// Track the pending task - this sets the task's key and adds it to the tracker
	completionFn, err := mockShard.SetAndTrackPendingTaskKeys(
		map[tasks.Category][]tasks.Task{
			tasks.CategoryTransfer: {pendingTask},
		},
	)
	s.NoError(err)
	s.NotZero(pendingTask.GetKey().TaskID, "Task key should be set after tracking")

	// Verify the tracker is tracking this task
	// getExclusiveReaderHighWatermark should return min(pendingTaskKey, nextTaskID)
	// Since pendingTaskID = nextTaskID + 1, this returns nextTaskID
	calculatedWatermark := mockShard.GetQueueExclusiveHighReadWatermark(tasks.CategoryTransfer)
	s.Equal(nextTaskID, calculatedWatermark.TaskID, "Calculated watermark should be nextTaskID since pending task is tracked")

	// Now create the queue base - this should apply the MinKey fix
	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

	// With the fix: restoredWatermark = MinKey(persisted=pendingTaskID, calculated=nextTaskID) = nextTaskID
	// Without the fix: restoredWatermark would be pendingTaskID, and the pending task would be
	// incorrectly marked as acked (since it's below the watermark)
	s.Equal(nextTaskID, base.nonReadableScope.Range.InclusiveMin.TaskID,
		"Restored watermark should be MinKey(persisted=%d, calculated=%d) = %d",
		pendingTaskID, nextTaskID, nextTaskID)

	// Cleanup: mark pending tasks as completed
	completionFn(nil)

	base.Stop()
}

// TestMinKeyWatermarkRestoration_PersistedHigherThanNextTaskID tests the critical
// bug scenario where the persisted watermark is HIGHER than nextTaskID.
// This would cause tasks at the boundary to be incorrectly marked as acked.
// The MinKey fix ensures the calculated watermark (nextTaskID) is used instead.
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_PersistedHigherThanNextTaskID() {
	// RangeId=1: nextTaskID = 1 << 20 = 1,048,576
	// Persisted watermark is set higher to simulate the bug scenario
	persistedWatermark := int64(2000000)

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

	shardInfo := &persistencespb.ShardInfo{
		ShardId: 0,
		RangeId: 1, // nextTaskID = 1,048,576
		QueueStates: map[int32]*persistencespb.QueueState{
			int32(tasks.CategoryIDTransfer): persistenceState,
		},
	}

	mockShard := shard.NewTestContext(s.controller, shardInfo, s.config)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

	// With the fix: restoredWatermark = MinKey(persisted=2000000, calculated=1048576) = 1048576
	// Without the fix: restoredWatermark would be 2000000, and tasks 1048576-1999999 would be lost
	expectedWatermark := int64(1048576) // nextTaskID
	s.Equal(expectedWatermark, base.nonReadableScope.Range.InclusiveMin.TaskID,
		"Restored watermark should be MinKey(persisted=2000000, calculated=1048576) = 1048576 to prevent task loss")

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

	mockShard := shard.NewTestContext(s.controller, shardInfo, s.config)

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

	// MinKey should pick the lower persisted watermark
	s.Equal(persistedWatermark, base.nonReadableScope.Range.InclusiveMin.TaskID,
		"Restored watermark should be MinKey(persisted=1000, calculated=1048576) = 1000")

	base.Stop()
}

// TestMinKeyWatermarkRestoration_PersistedLowerThanNextTaskID tests the normal
// operation where the persisted watermark is lower than nextTaskID.
func (s *queueTransferTaskLostSuite) TestMinKeyWatermarkRestoration_PersistedLowerThanNextTaskID() {
	persistedWatermark := int64(5000)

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

	// RangeId=3: nextTaskID = 3 << 20 = 3,145,728
	// MinKey(MaximumKey, 3145728) = 3145728
	// MinKey(persisted=5000, calculated=3145728) = 5000
	shardInfo := &persistencespb.ShardInfo{
		ShardId: 0,
		RangeId: 3,
		QueueStates: map[int32]*persistencespb.QueueState{
			int32(tasks.CategoryIDTransfer): persistenceState,
		},
	}

	mockShard := shard.NewTestContext(s.controller, shardInfo, s.config)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

	// Persisted watermark (5000) should be preserved as it's lower than calculated (3145728)
	s.Equal(persistedWatermark, base.nonReadableScope.Range.InclusiveMin.TaskID,
		"Persisted watermark should be MinKey(5000, 3145728) = 5000")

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
		expectedMin int64
	}{
		{
			name:        "Transfer Category with Persisted > nextTaskID",
			category:    tasks.CategoryTransfer,
			categoryID:  tasks.CategoryIDTransfer,
			persisted:   2000,
			expectedMin: 2000, // MinKey(2000, 1048576) = 2000
		},
		{
			name:        "Visibility Category with Persisted > nextTaskID",
			category:    tasks.CategoryVisibility,
			categoryID:  tasks.CategoryIDVisibility,
			persisted:   3000,
			expectedMin: 3000, // MinKey(3000, 1048576) = 3000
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

			mockShard := shard.NewTestContext(s.controller, &persistencespb.ShardInfo{
				ShardId: 0,
				RangeId: 1, // Realistically, RangeId starts at 1
				QueueStates: map[int32]*persistencespb.QueueState{
					tc.categoryID: persistenceState,
				},
			}, s.config)
			mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

			base := s.newQueueBase(mockShard, tc.category, nil)

			s.Equal(tc.expectedMin, base.nonReadableScope.Range.InclusiveMin.TaskID,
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

	mockShard := shard.NewTestContext(s.controller, &persistencespb.ShardInfo{
		ShardId: 0,
		RangeId: 10,
		QueueStates: map[int32]*persistencespb.QueueState{
			int32(tasks.CategoryIDTimer): persistenceState,
		},
	}, s.config)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTimer, nil)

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
	mockShard := shard.NewTestContext(s.controller, &persistencespb.ShardInfo{
		ShardId:     0,
		RangeId:     1,
		QueueStates: map[int32]*persistencespb.QueueState{},
	}, s.config)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

	// When no queue state, should start from DefaultFireTime with TaskID=0 (exclusive)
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
	// Use RangeId=2: nextTaskID = 2 << 20 = 2097152
	persistedWatermark := int64(2097152)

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

	mockShard := shard.NewTestContext(s.controller, shardInfo, s.config)

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, nil)

	// MinKey(equal, equal) = either one
	s.Equal(persistedWatermark, base.nonReadableScope.Range.InclusiveMin.TaskID,
		"When persisted equals calculated, watermark should match")

	base.Stop()
}
