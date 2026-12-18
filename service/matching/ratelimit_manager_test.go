package matching

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common/cache"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/service/matching/simplelimiter"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type RateLimitManagerSuite struct {
	suite.Suite
	*require.Assertions
}

func TestRateLimitManagerSuite(t *testing.T) {
	suite.Run(t, new(RateLimitManagerSuite))
}

func (s *RateLimitManagerSuite) SetupTest() {
	s.Assertions = require.New(s.T())
}

func (s *RateLimitManagerSuite) TestUpdatePerKeySimpleRateLimitLocked_WhenFairnessKeyRateLimitDefaultIsNil() {
	mockUserDataManager := &mockUserDataManager{}
	config := newTaskQueueConfig(
		tqid.UnsafeTaskQueueFamily("test-namespace", "test-task-queue").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY),
		NewConfig(dynamicconfig.NewNoopCollection()),
		"test-namespace",
	)
	rateLimitManager := newRateLimitManager(mockUserDataManager, config, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	rateLimitManager.Start()
	rateLimitManager.mu.Lock()
	// Simulate the condition where fairnessKeyRateLimitDefault is nil
	rateLimitManager.fairnessKeyRateLimitDefault = nil
	// Add per-key ready entries to verify they get cleared
	rateLimitManager.perKeyReady.Put("key1", simplelimiter.Ready(1000))
	rateLimitManager.perKeyReady.Put("key2", simplelimiter.Ready(2000))
	// Set per-key limit to verify it gets cleared
	rateLimitManager.perKeyLimit = simplelimiter.Params{
		Interval: time.Second,
		Burst:    10,
	}
	// Verify initial state
	s.Equal(2, rateLimitManager.perKeyReady.Size())
	s.True(rateLimitManager.perKeyLimit.Limited())
	// Update the per-key simple rate limit with fairnessKeyRateLimitDefault as nil
	rateLimitManager.updatePerKeySimpleRateLimitWithBurstLocked(time.Second)
	// Verify that clearPerKeyRateLimitsLocked was called
	// The cache should be replaced with a new empty cache
	s.Equal(0, rateLimitManager.perKeyReady.Size(), "All per-key ready entries should be cleared")
	s.False(rateLimitManager.perKeyLimit.Limited(), "Per-key limit should be cleared")
	rateLimitManager.mu.Unlock()
}

func TestRateLimitManagerWholeQueueLimitSnapshot(t *testing.T) {
	t.Parallel()
	manager := &rateLimitManager{wholeQueueLimit: simplelimiter.MakeParams(1, time.Second)}
	initial := manager.GetWholeQueueLimit()
	require.Same(t, initial, manager.GetWholeQueueLimit())

	manager.wholeQueueLimit = simplelimiter.MakeParams(2, time.Second)
	require.Equal(t, manager.wholeQueueLimit, *manager.GetWholeQueueLimit())
	require.Equal(t, simplelimiter.MakeParams(1, time.Second), *initial)
}

func TestRateLimitManagerInitialGrants(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		rate    float64
		granted int32
	}{
		{name: "zero rate", rate: 0, granted: 0},
		{name: "one per second", rate: 1, granted: 2},
		{name: "ten per second", rate: 10, granted: 11},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			configClient := dynamicconfig.NewMemoryClient()
			configClient.OverrideSetting(dynamicconfig.AdminMatchingNamespaceTaskqueueToPartitionDispatchRate, test.rate)
			config := newTaskQueueConfig(
				tqid.UnsafeTaskQueueFamily("test-namespace", "test-task-queue").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY),
				NewConfig(dynamicconfig.NewCollection(configClient, log.NewNoopLogger())),
				"test-namespace",
			)
			manager := newRateLimitManager(nil, config, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
			manager.timeSource = clock.NewEventTimeSource().Update(time.Now())
			manager.Start()
			t.Cleanup(manager.Stop)

			require.Equal(t, test.granted, manager.grantTokens(nil, 20))
			require.Zero(t, manager.grantTokens(nil, 1))
		})
	}
}

func TestRateLimitManagerGrantTokens(t *testing.T) {
	t.Run("new matcher applies the whole queue limit", func(t *testing.T) {
		manager := &rateLimitManager{
			config:          &taskQueueConfig{},
			timeSource:      clock.NewEventTimeSource().Update(time.Now()),
			perKeyReady:     cache.New(10, nil),
			wholeQueueLimit: simplelimiter.MakeParams(2, 500*time.Millisecond),
		}

		granted := manager.grantTokens(nil, 5)
		require.Equal(t, int32(2), granted)
		granted = manager.grantTokens(nil, 1)
		require.Equal(t, int32(0), granted)
	})

	t.Run("new matcher isolates fairness keys", func(t *testing.T) {
		timeSource := clock.NewEventTimeSource().Update(time.Now())
		manager := &rateLimitManager{
			config:          &taskQueueConfig{},
			timeSource:      timeSource,
			perKeyReady:     cache.New(10, nil),
			wholeQueueLimit: simplelimiter.NoLimit(),
			perKeyLimit:     simplelimiter.MakeParams(1, 0),
		}

		keyOne := &commonpb.Priority{FairnessKey: "one"}
		keyTwo := &commonpb.Priority{FairnessKey: "two"}
		granted := manager.grantTokens(keyOne, 20)
		require.Equal(t, int32(1), granted)
		granted = manager.grantTokens(keyOne, 1)
		require.Equal(t, int32(0), granted)
		granted = manager.grantTokens(keyTwo, 1)
		require.Equal(t, int32(1), granted)

		timeSource.Advance(time.Second)
		granted = manager.grantTokens(keyOne, 2)
		require.Equal(t, int32(1), granted)
	})
}

// Additions to rateLimitManager for use by other unit tests:

func (r *rateLimitManager) UpdateSimpleRateLimitWithBurstForTesting(burstDuration time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updateSimpleRateLimitWithBurstLocked(burstDuration)
}

func (r *rateLimitManager) UpdatePerKeySimpleRateLimitWithBurstForTesting(burstDuration time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updatePerKeySimpleRateLimitWithBurstLocked(burstDuration)
}

func (r *rateLimitManager) SetAdminRateForTesting(rps float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.adminNsRate = rps
	r.adminTqRate = rps
}

func (r *rateLimitManager) SetEffectiveRPSAndSourceForTesting(rps float64, source enumspb.RateLimitSource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.effectiveRPS = rps
	r.fairnessKeyRateLimitDefault = &rps
	r.rateLimitSource = source
}

func (r *rateLimitManager) SetFairnessKeyRateLimitDefaultForTesting(rps float64, source enumspb.RateLimitSource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fairnessKeyRateLimitDefault = &rps
}

func (r *rateLimitManager) SetAPIConfigRPSForTesting(rps float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.apiConfigRPS = &rps
	r.computeEffectiveRPSAndSourceLocked()
}

func (r *rateLimitManager) SetWorkerRPSForTesting(rps float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.workerRPS = &rps
	r.computeEffectiveRPSAndSourceLocked()
}

// GetFairnessKeyRateLimitDefaultForTesting returns the stored per-partition fairness-key rate and
// whether it is set. It is the value stored after fraction and partition scaling.
func (r *rateLimitManager) GetFairnessKeyRateLimitDefaultForTesting() (float64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fairnessKeyRateLimitDefault == nil {
		return 0, false
	}
	return *r.fairnessKeyRateLimitDefault, true
}

func (r *rateLimitManager) GetNumReadPartitionsForTesting() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.numReadPartitions
}

// newConfigWithFraction returns a Config whose RateLimitFractionProvider always returns the given fraction.
func newConfigWithFraction(fraction float64) *Config {
	cfg := NewConfig(dynamicconfig.NewNoopCollection())
	cfg.RateLimitFractionProvider = TaskQueueRateLimitFractionProviderFunc(
		func(_ namespace.Name, _ string, _ enumspb.TaskQueueType) float64 {
			return fraction
		},
	)
	return cfg
}

// TestFractionScaling_ApiConfigRPS verifies that apiConfigRPS is scaled by the fraction
// before being divided by the number of read partitions.
func (s *RateLimitManagerSuite) TestFractionScaling_ApiConfigRPS() {
	cfg := newConfigWithFraction(0.5)
	config := newTaskQueueConfig(
		tqid.UnsafeTaskQueueFamily("test-ns", "test-tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW),
		cfg, "test-ns",
	)
	rlm := newRateLimitManager(&mockUserDataManager{}, config, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	rlm.Start()
	defer rlm.Stop()

	rlm.SetAPIConfigRPSForTesting(100.0)

	rps, source := rlm.GetEffectiveRPSAndSource()
	// effectiveRPS = apiRPS * fraction / numPartitions; GetEffectiveRPSAndSource multiplies back by numPartitions → apiRPS * fraction
	s.InEpsilon(50.0, rps, 1e-9)
	s.Equal(enumspb.RATE_LIMIT_SOURCE_API, source)
}

// TestFractionScaling_WorkerRPS verifies that workerRPS is scaled by the fraction.
func (s *RateLimitManagerSuite) TestFractionScaling_WorkerRPS() {
	cfg := newConfigWithFraction(0.5)
	config := newTaskQueueConfig(
		tqid.UnsafeTaskQueueFamily("test-ns", "test-tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW),
		cfg, "test-ns",
	)
	rlm := newRateLimitManager(&mockUserDataManager{}, config, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	rlm.Start()
	defer rlm.Stop()

	rlm.SetWorkerRPSForTesting(100.0)

	rps, source := rlm.GetEffectiveRPSAndSource()
	s.InEpsilon(50.0, rps, 1e-9)
	s.Equal(enumspb.RATE_LIMIT_SOURCE_WORKER, source)
}

// TestFractionScaling_FairnessKeyRateLimitDefault verifies that the per-key fairness rate default
// is also scaled by the fraction (Fix 3 coverage).
func (s *RateLimitManagerSuite) TestFractionScaling_FairnessKeyRateLimitDefault() {
	const fraction = 0.5
	const fairnessKeyRPS = float32(100)
	cfg := newConfigWithFraction(fraction)
	config := newTaskQueueConfig(
		tqid.UnsafeTaskQueueFamily("test-ns", "test-tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW),
		cfg, "test-ns",
	)
	udm := &mockUserDataManager{
		data: &persistencespb.VersionedTaskQueueUserData{
			Data: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
						Config: &taskqueuepb.TaskQueueConfig{
							FairnessKeysRateLimitDefault: &taskqueuepb.RateLimitConfig{
								RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: fairnessKeyRPS},
							},
						},
					},
				},
			},
		},
	}
	rlm := newRateLimitManager(udm, config, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	rlm.Start()
	defer rlm.Stop()

	rlm.UserDataChanged()

	got, ok := rlm.GetFairnessKeyRateLimitDefaultForTesting()
	s.True(ok)
	// val = fairnessKeyRPS * fraction / numPartitions
	numPartitions := rlm.GetNumReadPartitionsForTesting()
	want := float64(fairnessKeyRPS) * fraction / float64(numPartitions)
	s.InEpsilon(want, got, 1e-9)
}

// TestScaledNumReadPartitions_TakesPrecedenceOverConfig verifies that both the whole-queue and
// per-key limits are split across the read partition count from dynamic partition scaling when it
// is set, instead of the count from dynamic config.
func (s *RateLimitManagerSuite) TestScaledNumReadPartitions_TakesPrecedenceOverConfig() {
	const rps = 100
	dcClient := dynamicconfig.NewMemoryClient()
	dcClient.OverrideSetting(dynamicconfig.MatchingNumTaskqueueReadPartitions, 4)
	dc := dynamicconfig.NewCollection(dcClient, log.NewNoopLogger())
	dc.Start()
	defer dc.Stop()
	config := newTaskQueueConfig(
		tqid.UnsafeTaskQueueFamily("test-ns", "test-tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY),
		NewConfig(dc),
		"test-ns",
	)
	udm := &mockUserDataManager{
		data: &persistencespb.VersionedTaskQueueUserData{
			Data: &persistencespb.TaskQueueUserData{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {
						Config: &taskqueuepb.TaskQueueConfig{
							QueueRateLimit: &taskqueuepb.RateLimitConfig{
								RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: rps},
							},
							FairnessKeysRateLimitDefault: &taskqueuepb.RateLimitConfig{
								RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: rps},
							},
						},
					},
				},
			},
		},
	}
	rlm := newRateLimitManager(udm, config, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	rlm.Start()
	defer rlm.Stop()
	rlm.UserDataChanged()

	requireSplitAcross := func(partitions float64) {
		want := simplelimiter.MakeParams(rps/partitions, defaultBurstDuration)
		s.Equal(want, *rlm.GetWholeQueueLimit())
		s.Equal(want, rlm.GetPerKeyLimit(nil))
	}
	requireSplitAcross(4)

	// While scaling down, partitions beyond the write count still dispatch their backlog, so the
	// limits are split across the read count.
	udm.setPartitionScale(&taskqueuespb.PartitionScaleInfo{Read: 8, Write: 6})
	rlm.PartitionScaleChanged()
	requireSplitAcross(8)
}

// TestFractionScaling_ZeroFraction verifies that a zero fraction (fully drained) reduces
// the effective RPS to zero even when an API rate limit is set.
func (s *RateLimitManagerSuite) TestFractionScaling_ZeroFraction() {
	cfg := newConfigWithFraction(0.0)
	config := newTaskQueueConfig(
		tqid.UnsafeTaskQueueFamily("test-ns", "test-tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW),
		cfg, "test-ns",
	)
	rlm := newRateLimitManager(&mockUserDataManager{}, config, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	rlm.Start()
	defer rlm.Stop()

	rlm.SetAPIConfigRPSForTesting(100.0)

	rps, source := rlm.GetEffectiveRPSAndSource()
	s.InDelta(0.0, rps, 0.0)
	s.Equal(enumspb.RATE_LIMIT_SOURCE_API, source)
}

func TestUserDataRateLimitChangeDoesNotNotify(t *testing.T) {
	t.Parallel()
	r := &rateLimitManager{
		userDataManager: &mockUserDataManager{
			data: &persistencespb.VersionedTaskQueueUserData{
				Data: &persistencespb.TaskQueueUserData{
					PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
						int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {
							Config: &taskqueuepb.TaskQueueConfig{
								QueueRateLimit: &taskqueuepb.RateLimitConfig{
									RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 20},
								},
								FairnessKeysRateLimitDefault: &taskqueuepb.RateLimitConfig{
									RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 4},
								},
							},
						},
					},
				},
			},
		},
		perKeyReady:   cache.New(100, nil),
		timeSource:    clock.NewEventTimeSource().Update(time.Now()),
		config:        &taskQueueConfig{RateLimitFraction: func() float64 { return 1 }},
		taskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		adminNsRate:   100, adminTqRate: 100, numReadPartitions: 2,
		effectiveRPS: 100, wholeQueueLimit: simplelimiter.MakeParams(100, defaultBurstDuration),
	}
	notifications := 0
	r.onRateLimitChanged = func() { notifications++ }

	r.UserDataChanged()

	require.Equal(t, simplelimiter.MakeParams(10, defaultBurstDuration), *r.GetWholeQueueLimit())
	require.Equal(t, simplelimiter.MakeParams(2, defaultBurstDuration), r.GetPerKeyLimit(nil))
	require.Zero(t, notifications)
}

func TestRateLimitChangeNotifications(t *testing.T) {
	t.Parallel()
	udm := &mockUserDataManager{}
	r := &rateLimitManager{
		userDataManager: udm,
		timeSource:      clock.NewEventTimeSource().Update(time.Now()),
		config:          &taskQueueConfig{RateLimitFraction: func() float64 { return 1 }, FairnessKeyRateLimitCacheSize: func() int { return 100 }},
		adminNsRate:     100, adminTqRate: 100, configNumReadPartitions: 1, numReadPartitions: 1,
		effectiveRPS: 100, wholeQueueLimit: simplelimiter.MakeParams(100, defaultBurstDuration),
	}
	notifications := 0
	r.onRateLimitChanged = func() {
		notifications++
		// Callers can read the new parameters: notification must run outside r.mu.
		_ = r.GetWholeQueueLimit()
	}
	workerRate := func(rate float64) *pollMetadata {
		return &pollMetadata{taskQueueMetadata: &taskqueuepb.TaskQueueMetadata{MaxTasksPerSecond: wrapperspb.Double(rate)}}
	}
	scaledReadPartitions := func(read int32) {
		var scale *taskqueuespb.PartitionScaleInfo
		if read > 0 {
			scale = &taskqueuespb.PartitionScaleInfo{Read: read, Write: read}
		}
		udm.setPartitionScale(scale)
		r.PartitionScaleChanged()
	}
	for _, tc := range []struct {
		name   string
		update func()
		want   int
	}{
		{"worker stops dispatch", func() { r.InjectWorkerRPS(workerRate(0)) }, 1},
		{"same worker rate", func() { r.InjectWorkerRPS(workerRate(0)) }, 1},
		{"worker resumes dispatch", func() { r.InjectWorkerRPS(workerRate(10)) }, 2},
		{"namespace cap", func() { r.setAdminNsRate(5) }, 3},
		{"task queue cap", func() { r.setAdminTqRate(4) }, 4},
		{"partition count unchanged effective rate", func() { r.setNumReadPartitions(2) }, 4},
		{"partition count reduces rate", func() { r.setNumReadPartitions(4) }, 5},
		{"scaled partition count reduces rate", func() { scaledReadPartitions(5) }, 6},
		{"same scaled partition count", func() { scaledReadPartitions(5) }, 6},
		{"config partition count hidden by scaled count", func() { r.setNumReadPartitions(8) }, 6},
		{"scaled partition count cleared", func() { scaledReadPartitions(0) }, 7},
		{"worker removes rate", func() { r.InjectWorkerRPS(nil) }, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.update()
			require.Equal(t, tc.want, notifications)
		})
	}
}
