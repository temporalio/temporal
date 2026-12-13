package matching

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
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

func (s *RateLimitManagerSuite) TestPerKeyLimitClearedWhenFairnessKeyRateLimitDefaultUnset() {
	config := newTaskQueueConfig(
		tqid.UnsafeTaskQueueFamily("test-namespace", "test-task-queue").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY),
		NewConfig(dynamicconfig.NewNoopCollection()),
		"test-namespace",
	)
	udm := &mockUserDataManager{
		data: userDataWithFairnessKeysRateLimitDefault(enumspb.TASK_QUEUE_TYPE_ACTIVITY, &taskqueuepb.RateLimitConfig{
			RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 10},
		}),
	}
	rlm := newRateLimitManager(udm, config, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	rlm.Start()
	defer rlm.Stop()

	rlm.UserDataChanged()
	_, ok := rlm.GetFairnessKeyRateLimitDefaultForTesting()
	s.True(ok)
	s.True(rlm.GetPerKeyLimit(nil).Limited())

	// An empty RateLimitConfig means the limit was unset via the API.
	udm.Lock()
	udm.data = userDataWithFairnessKeysRateLimitDefault(enumspb.TASK_QUEUE_TYPE_ACTIVITY, &taskqueuepb.RateLimitConfig{})
	udm.Unlock()
	rlm.UserDataChanged()

	_, ok = rlm.GetFairnessKeyRateLimitDefaultForTesting()
	s.False(ok)
	// fcManager removes the per-key limiter from tasks when the limit is neither Limited nor Never.
	perKeyLimit := rlm.GetPerKeyLimit(nil)
	s.False(perKeyLimit.Limited())
	s.False(perKeyLimit.Never())
}

func userDataWithFairnessKeysRateLimitDefault(
	tqType enumspb.TaskQueueType,
	rateLimit *taskqueuepb.RateLimitConfig,
) *persistencespb.VersionedTaskQueueUserData {
	return &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(tqType): {
					Config: &taskqueuepb.TaskQueueConfig{
						FairnessKeysRateLimitDefault: rateLimit,
					},
				},
			},
		},
	}
}

func TestRateLimitManagerWholeQueueLimitSnapshot(t *testing.T) {
	t.Parallel()
	manager := &rateLimitManager{wholeQueueLimit: new(simplelimiter.MakeParams(1, time.Second))}
	initial := manager.GetWholeQueueLimit()
	require.Same(t, initial, manager.GetWholeQueueLimit())

	manager.wholeQueueLimit = new(simplelimiter.MakeParams(2, time.Second))
	require.Same(t, manager.wholeQueueLimit, manager.GetWholeQueueLimit())
	require.Equal(t, simplelimiter.MakeParams(1, time.Second), *initial)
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

func (r *rateLimitManager) SetFairnessKeyRateLimitDefaultForTesting(rps float64) {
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
		config:        &taskQueueConfig{RateLimitFraction: func() float64 { return 1 }},
		taskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		adminNsRate:   100, adminTqRate: 100, numReadPartitions: 2,
		effectiveRPS: 100, wholeQueueLimit: new(simplelimiter.MakeParams(100, defaultBurstDuration)),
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
	r := &rateLimitManager{
		config:      &taskQueueConfig{RateLimitFraction: func() float64 { return 1 }},
		adminNsRate: 100, adminTqRate: 100, numReadPartitions: 1,
		effectiveRPS: 100, wholeQueueLimit: new(simplelimiter.MakeParams(100, defaultBurstDuration)),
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
		{"worker removes rate", func() { r.InjectWorkerRPS(nil) }, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.update()
			require.Equal(t, tc.want, notifications)
		})
	}
}
