package tests

import (
	"slices"
	"time"

	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/tests/testcore"
)

func scalerDecreaseManagerSettings(enabled bool) dynamicconfig.PartitionScaleManagerSettings {
	return dynamicconfig.PartitionScaleManagerSettings{
		Enabled:            enabled,
		MaxRate:            100,
		BatchSize:          1,
		BackgroundInterval: time.Second,
		DrainBufferTime:    time.Second,
		ShrinkRatio:        1.0,
		ShrinkDelta:        100,
	}
}

func (s *PartitionScalingSuite) TestEnableDuringPartitionDecrease() {
	t := s.T()
	env := testcore.NewEnv(
		t,
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 4),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 4),
		testcore.WithDynamicConfig(
			dynamicconfig.MatchingPartitionScaleManager,
			scalerDecreaseManagerSettings(false),
		),
		testcore.WithDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
			Enabled: true,
			Fixed:   1,
		}),
	)
	awaitLog := func(capture *testlogger.Capture, message string) {
		s.AwaitTrue(func() bool {
			return slices.ContainsFunc(capture.Snapshot(), func(record testlogger.CapturedLog) bool {
				return record.Message == message
			})
		}, 20*time.Second, 100*time.Millisecond)
	}

	stopTasks := scalerBackgroundTasks(env, 10)
	defer stopTasks()
	s.AwaitTrue(scalerBacklogAtLeast(env, 5, 0, 1, 2, 3), 20*time.Second, time.Second)
	stopTasks()

	deferralLogCapture := env.StartNamespaceLogCapture()
	env.OverrideDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 2)
	env.OverrideDynamicConfig(
		dynamicconfig.MatchingPartitionScaleManager,
		scalerDecreaseManagerSettings(true),
	)
	awaitLog(deferralLogCapture, "defer managed scaling during partition decrease")

	capture := env.StartNamespaceMetricCapture()
	stopPolls := scalerBackgroundPolls(env, 3)
	defer stopPolls()
	s.AwaitTrue(scalerBacklogEmpty(env, 0, 1, 2, 3), 20*time.Second, time.Second)

	pollsByPartition := scalerCountPolls(env.Tv(), capture)
	t.Log("poll counts during deferred managed scaling", pollsByPartition)
	s.Len(pollsByPartition, 4)
	for _, partition := range []int{0, 1, 2, 3} {
		s.Contains(pollsByPartition, partition)
	}

	appliedLogCapture := env.StartNamespaceLogCapture()
	env.OverrideDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 2)
	awaitLog(appliedLogCapture, "new target")
	appliedLogCapture.RequireContains(t, testlogger.CapturedLogPattern{
		Level:   testlogger.Info,
		Message: "new target",
		Tags: map[string]any{
			"target":                        int32(1),
			metrics.ScalerShadowModeTagName: false,
		},
	})

	stopTasks = scalerBackgroundTasks(env, 10)
	defer stopTasks()
	s.Await(scalerBacklogUnchanged(env, 2*time.Second, 2, 3), 15*time.Second, time.Second)
	stopTasks()
}
