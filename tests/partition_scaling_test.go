package tests

import (
	"context"
	"maps"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
)

type scalerShrink int

const (
	// let write count drop all the way to target in one step, so tests don't have to wait
	// for it to catch up with the read count
	scalerShrinkFast scalerShrink = iota
	// use normal shrink settings, which keep the write count close to the read count.
	// needed for some tests.
	scalerShrinkSlow
)

func scalerEnvOptions(dcPartitions int, shrink scalerShrink) []testcore.TestOption {
	settings := dynamicconfig.PartitionScaleManagerSettings{
		Enabled:            true,
		MaxRate:            100,         // don't limit speed of changes
		BatchSize:          1,           // always go directly to scaler
		BackgroundInterval: time.Second, // ping scaler often and drain faster
		DrainBufferTime:    time.Second, // drain faster
		ShrinkRatio:        1.0,         // allow fast shrinking
		ShrinkDelta:        100,         // allow fast shrinking
	}
	if shrink == scalerShrinkSlow {
		settings.ShrinkRatio = 0.1
		settings.ShrinkDelta = 2
	}
	return []testcore.TestOption{
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, dcPartitions),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, dcPartitions),
		testcore.WithDynamicConfig(dynamicconfig.MatchingPartitionScaleManager, settings),
	}
}

func TestPartitionScaling_Up(t *testing.T) {
	// default dynamic config to 1 to ensure we turn on managed scaling immediately
	s := testcore.NewEnv(t, scalerEnvOptions(1, scalerShrinkFast)...)

	t.Log("set to 2 partitions using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   2,
	})

	t.Log("start sending 10 tasks/s")
	stopTasks := scalerBackgroundTasks(s, s.Tv(), 10)
	defer stopTasks()

	t.Log("wait until partitions 0,1 have 5 tasks backlog")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 5, 0, 1), 15*time.Second, time.Second)

	t.Log("check that 2,3 have no tasks (leave 4,5 unloaded)")
	s.True(scalerBacklogEmpty(s, s.Tv(), 2, 3)())

	t.Log("set to 6 partitions using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   6,
	})

	t.Log("wait until partitions 2,3,4,5 have 5 tasks backlog")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 5, 2, 3, 4, 5), 15*time.Second, time.Second)

	t.Log("stop sending tasks")
	stopTasks()

	t.Log("start background polls")
	stopPolls := scalerBackgroundPolls(s, s.Tv(), s.TaskPoller(), 3)
	defer stopPolls()

	t.Log("wait until all are drained")
	await.RequireTrue(t, scalerBacklogEmpty(s, s.Tv(), 0, 1, 2, 3, 4, 5), 15*time.Second, time.Second)
}

func TestPartitionScaling_Down(t *testing.T) {
	// default dynamic config to 1 to ensure we turn on managed scaling immediately
	s := testcore.NewEnv(t, scalerEnvOptions(1, scalerShrinkFast)...)

	t.Log("set to 6 partitions using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   6,
	})

	t.Log("start sending 10 tasks/s")
	stopTasks := scalerBackgroundTasks(s, s.Tv(), 10)
	defer stopTasks()

	t.Log("wait until partitions 0-5 have 5 tasks backlog")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 5, 0, 1, 2, 3, 4, 5), 15*time.Second, time.Second)

	t.Log("set to 4 partitions using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   4,
	})

	t.Log("wait until 4,5 see no new tasks over a 2s window")
	// nolint:staticcheck // until we rewrite the test
	await.Require(s.Context(), t, scalerBacklogUnchanged(s, s.Tv(), 2*time.Second, 4, 5), 15*time.Second, time.Millisecond)

	t.Log("stop sending tasks")
	stopTasks()

	t.Log("capture poll metrics")
	capture := s.StartNamespaceMetricCapture()

	t.Log("start background polls")
	stopPolls := scalerBackgroundPolls(s, s.Tv(), s.TaskPoller(), 3)
	defer stopPolls()

	t.Log("wait until all are drained")
	await.RequireTrue(t, scalerBacklogEmpty(s, s.Tv(), 0, 1, 2, 3, 4, 5), 15*time.Second, time.Second)

	// We want to check that polls went to all 6 partitions directly, even though we decreased
	// the target to 4. Note that tasks will be forwarded, so we'll still drain everything even
	// if we don't poll all 6. So we have to look at metrics.
	pollsByPartition := scalerCountPolls(s.Tv(), capture)
	t.Log("poll counts", pollsByPartition)
	s.Len(pollsByPartition, 6)

	// Note that this test does not test the read count eventually drops!
	// (i.e. polls will continue to go to 4,5 after they are drained)
	// That's tested in TestPartitionScaling_Down_AndStopPolling.
}

func TestPartitionScaling_Up_FromDC(t *testing.T) {
	// default dynamic config to 3
	s := testcore.NewEnv(t, scalerEnvOptions(3, scalerShrinkFast)...)

	t.Log("start sending 10 tasks/s")
	stopTasks := scalerBackgroundTasks(s, s.Tv(), 10)
	defer stopTasks()

	t.Log("wait until partitions 0,1,2 have 5 tasks backlog")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 5, 0, 1, 2), 15*time.Second, time.Second)

	t.Log("set to 6 partitions using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   6,
	})

	t.Log("wait until partitions 3,4,5 have 5 tasks backlog")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 5, 3, 4, 5), 15*time.Second, time.Second)

	t.Log("stop sending tasks")
	stopTasks()

	t.Log("start background polls")
	stopPolls := scalerBackgroundPolls(s, s.Tv(), s.TaskPoller(), 3)
	defer stopPolls()

	t.Log("wait until all are drained")
	await.RequireTrue(t, scalerBacklogEmpty(s, s.Tv(), 0, 1, 2, 3, 4, 5), 15*time.Second, time.Second)
}

func TestPartitionScaling_Down_FromDC(t *testing.T) {
	// default dynamic config to 6
	s := testcore.NewEnv(t, scalerEnvOptions(6, scalerShrinkFast)...)

	t.Log("start sending 10 tasks/s")
	stopTasks := scalerBackgroundTasks(s, s.Tv(), 10)
	defer stopTasks()

	t.Log("wait until partitions 0-5 have 5 tasks backlog")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 5, 0, 1, 2, 3, 4, 5), 15*time.Second, time.Second)

	t.Log("set to 4 partitions using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   4,
	})

	t.Log("wait until 4,5 see no new tasks over a 2s window")
	// nolint:staticcheck // until we rewrite the test
	await.Require(s.Context(), t, scalerBacklogUnchanged(s, s.Tv(), 2*time.Second, 4, 5), 15*time.Second, time.Millisecond)

	t.Log("stop sending tasks")
	stopTasks()

	t.Log("capture poll metrics")
	capture := s.StartNamespaceMetricCapture()

	t.Log("start background polls")
	stopPolls := scalerBackgroundPolls(s, s.Tv(), s.TaskPoller(), 3)
	defer stopPolls()

	t.Log("wait until all are drained")
	await.RequireTrue(t, scalerBacklogEmpty(s, s.Tv(), 0, 1, 2, 3, 4, 5), 15*time.Second, time.Second)

	// We want to check that polls went to all 6 partitions directly, even though we decreased
	// the target to 4. Note that tasks will be forwarded, so we'll still drain everything even
	// if we don't poll all 6. So we have to look at metrics.
	pollsByPartition := scalerCountPolls(s.Tv(), capture)
	t.Log("poll counts", pollsByPartition)
	s.Len(pollsByPartition, 6)
}

func TestPartitionScaling_Down_AndStopPolling(t *testing.T) {
	// default dynamic config to 1 to ensure we turn on managed scaling immediately
	s := testcore.NewEnv(t, scalerEnvOptions(1, scalerShrinkFast)...)

	t.Log("set to 6 partitions using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   6,
	})

	t.Log("start sending 10 tasks/s")
	stopTasks := scalerBackgroundTasks(s, s.Tv(), 10)
	defer stopTasks()

	capture := s.StartNamespaceMetricCapture()

	t.Log("start background polls")
	stopPolls := scalerBackgroundPolls(s, s.Tv(), s.TaskPoller(), 3)
	defer stopPolls()

	var polls map[int]int
	t.Log("wait for 10 successful polls on each partition")
	await.Require(s.Context(), t, func(c *await.T) {
		polls = scalerCountPolls(s.Tv(), capture)
		t.Log("polls(6)", polls)
		require.Len(c, polls, 6)
		for _, v := range polls {
			require.GreaterOrEqual(c, v, 10)
		}
	}, 15*time.Second, time.Second)

	t.Log("set to 3 partitions using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   3,
	})

	// initially, polls should continue going to all 6, but new tasks should go to only 3
	// eventually, the three will report that they are drained, and then new polls should only go to 3.
	await.Require(s.Context(), t, func(c *await.T) {
		polls2 := scalerCountPolls(s.Tv(), capture)
		diff := scalerSubtractPollCounts(polls2, polls)
		polls = polls2
		t.Log("polls(3)", diff)
		require.Len(c, diff, 3)
	}, 15*time.Second, time.Second)
}

// TestPartitionScaling_Backlog exercises backlog-count-based scaling (as opposed
// to add-rate-based scaling). Unlike the add-rate tests, this is not timing
// sensitive: partitions open once their accumulated backlog crosses BacklogBase,
// regardless of how fast tasks arrive. We build a backlog by sending tasks
// without polling, watch the scaler open partitions up to Max, then drain and
// confirm everything empties out.
func TestPartitionScaling_Backlog(t *testing.T) {
	// default dynamic config to 1 to ensure we turn on managed scaling immediately
	s := testcore.NewEnv(t, scalerEnvOptions(1, scalerShrinkFast)...)

	t.Log("enable backlog-based scaling (no fixed target, no add-rate windows)")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled:      true,
		BacklogReset: 2,  // clear once backlog drops below 2
		BacklogBase:  5,  // open a partition once backlog grows above 5
		BacklogCap:   20, // soft cap used to spread new tasks
		Max:          4,  // bound growth so the test stays fast and deterministic
	})

	t.Log("start sending 10 tasks/s without polling to build a backlog")
	stopTasks := scalerBackgroundTasks(s, s.Tv(), 10)
	defer stopTasks()

	t.Log("wait until backlog-based scaling has opened all 4 partitions (each has backlog)")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 1, 0, 1, 2, 3), 30*time.Second, time.Second)

	t.Log("stop sending tasks")
	stopTasks()

	t.Log("start background polls to drain")
	stopPolls := scalerBackgroundPolls(s, s.Tv(), s.TaskPoller(), 3)
	defer stopPolls()

	t.Log("wait until all partitions drain (backlog releases, scaler shrinks target)")
	await.RequireTrue(t, scalerBacklogEmpty(s, s.Tv(), 0, 1, 2, 3), 30*time.Second, time.Second)
}

// TestPartitionScaling_Disable_ToFewerPartitions checks that disabling the scaler falls back
// to the dynamic config settings, even when that's fewer partitions than the scaler had set.
func TestPartitionScaling_Disable_ToFewerPartitions(t *testing.T) {
	// default dynamic config to 1 to ensure we turn on managed scaling immediately.
	// use slow shrinking so that a regression that leaves backlog state set on disable keeps
	// write above 0, which this test detects. with fast shrinking, write would reach 0 either
	// way and clients would fall back to dynamic config even with stale scale info.
	s := testcore.NewEnv(t, scalerEnvOptions(1, scalerShrinkSlow)...)

	t.Log("set to 4 partitions using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   4,
	})

	t.Log("start sending 10 tasks/s")
	stopTasks := scalerBackgroundTasks(s, s.Tv(), 10)
	defer stopTasks()

	t.Log("wait until partitions 0-3 have 5 tasks backlog")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 5, 0, 1, 2, 3), 15*time.Second, time.Second)

	t.Log("disable scaler: tasks and polls should go to partition 0 only now")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: false,
	})

	t.Log("wait until 1,2,3 see no new tasks over a 2s window")
	// nolint:staticcheck // until we rewrite the test
	await.Require(s.Context(), t, scalerBacklogUnchanged(s, s.Tv(), 2*time.Second, 1, 2, 3), 15*time.Second, time.Millisecond)

	t.Log("stop sending tasks")
	stopTasks()

	t.Log("capture poll metrics")
	capture := s.StartNamespaceMetricCapture()

	t.Log("start background polls")
	stopPolls := scalerBackgroundPolls(s, s.Tv(), s.TaskPoller(), 3)
	defer stopPolls()

	t.Log("wait until all are drained (1,2,3 by forwarding to 0)")
	await.RequireTrue(t, scalerBacklogEmpty(s, s.Tv(), 0, 1, 2, 3), 15*time.Second, time.Second)

	t.Log("check that polls went to partition 0 only")
	pollsByPartition := scalerCountPolls(s.Tv(), capture)
	t.Log("poll counts", pollsByPartition)
	s.Len(pollsByPartition, 1)
	s.Contains(pollsByPartition, 0)
}

// TestPartitionScaling_Disable_ToMorePartitions is the inverse of FewerPartitions: the scaler
// sets the count below dynamic config count, and disabling it allows tasks/polls to all.
func TestPartitionScaling_Disable_ToMorePartitions(t *testing.T) {
	// default dynamic config to 4, which is what we should fall back to when disabling
	s := testcore.NewEnv(t, scalerEnvOptions(4, scalerShrinkFast)...)

	t.Log("set to 1 partition using scaler")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: true,
		Fixed:   1,
	})

	t.Log("start sending 10 tasks/s")
	stopTasks := scalerBackgroundTasks(s, s.Tv(), 10)
	defer stopTasks()

	t.Log("wait until partition 0 has 5 tasks backlog")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 5, 0), 15*time.Second, time.Second)

	t.Log("disable scaler: tasks and polls should go to all 4 partitions now")
	s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
		Enabled: false,
	})

	t.Log("wait until partitions 1,2,3 have 5 tasks backlog, i.e. tasks go to all 4 again")
	await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 5, 1, 2, 3), 15*time.Second, time.Second)

	t.Log("stop sending tasks")
	stopTasks()

	t.Log("capture poll metrics")
	capture := s.StartNamespaceMetricCapture()

	t.Log("start background polls")
	stopPolls := scalerBackgroundPolls(s, s.Tv(), s.TaskPoller(), 3)
	defer stopPolls()

	t.Log("wait until all are drained")
	await.RequireTrue(t, scalerBacklogEmpty(s, s.Tv(), 0, 1, 2, 3), 15*time.Second, time.Second)

	// As in TestPartitionScaling_Down, tasks get forwarded, so draining alone doesn't prove that
	// polls reached 1,2,3 directly. Check metrics for that.
	pollsByPartition := scalerCountPolls(s.Tv(), capture)
	t.Log("poll counts", pollsByPartition)
	s.Len(pollsByPartition, 4)
}

// TestPartitionScaling_FairnessSwitch checks that partition scale state survives switching
// between fairness and non-fairness modes. The two modes keep separate task queue metadata
// records, and scale state is stored in metadata, so the root must merge the state from the
// other mode's record when it switches. Otherwise it would forget about partitions that still
// have backlog.
func TestPartitionScaling_FairnessSwitch(t *testing.T) {
	// default dynamic config to 1 to ensure we turn on managed scaling immediately
	s := testcore.NewEnv(t, append(
		scalerEnvOptions(1, scalerShrinkFast),
		testcore.WithDynamicConfig(dynamicconfig.MatchingEnableFairness, false),
	)...)

	// scaleUpThenSwitch builds a backlog on partitions [0, high) in the current mode, lowers
	// the target to 2, and then switches fairness mode. After the switch, the read count must
	// still cover all partitions with backlog.
	scaleUpThenSwitch := func(high int, fairnessAfter bool) {
		t.Logf("set to %d partitions using scaler", high)
		s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
			Enabled: true,
			Fixed:   int32(high),
		})

		t.Log("start sending 10 tasks/s")
		stopTasks := scalerBackgroundTasks(s, s.Tv(), 10)
		defer stopTasks()

		allParts := make([]int, high)
		for i := range allParts {
			allParts[i] = i
		}
		t.Logf("wait until partitions 0-%d have 3 tasks backlog", high-1)
		await.RequireTrue(t, scalerBacklogAtLeast(s, s.Tv(), 3, allParts...), 30*time.Second, time.Second)

		t.Log("stop sending tasks")
		stopTasks()

		t.Log("set to 2 partitions using scaler (others keep backlog since there are no pollers)")
		s.OverrideDynamicConfig(dynamicconfig.MatchingPartitionScaler, dynamicconfig.SimplePartitionScalerSettings{
			Enabled: true,
			Fixed:   2,
		})
		await.Require(t.Context(), t, func(c *await.T) {
			info := scalerGetScaleInfo(c, s, s.Tv())
			require.Equal(c, int32(high), info.GetRead())
			require.Equal(c, int32(2), info.GetWrite())
		}, 15*time.Second, 200*time.Millisecond)

		t.Log("switch fairness to", fairnessAfter)
		s.OverrideDynamicConfig(dynamicconfig.MatchingEnableFairness, fairnessAfter)

		t.Log("wait until root reloads in the new mode, draining the old one, and has applied target 2")
		await.Require(t.Context(), t, func(c *await.T) {
			res := scalerDescribeRoot(c, s, s.Tv())
			var hasDraining bool
			for _, v := range res.GetVersionsInfoInternal() {
				for _, st := range v.GetPhysicalTaskQueueInfo().GetInternalTaskQueueStatus() {
					hasDraining = hasDraining || st.GetDraining()
				}
			}
			require.True(c, hasDraining)
			require.Equal(c, int32(2), res.GetScaleInfo().GetWrite())
		}, 15*time.Second, 200*time.Millisecond)

		t.Log("read count should still cover all partitions with backlog")
		info := scalerGetScaleInfo(t, s, s.Tv())
		require.Equal(t, int32(high), info.GetRead())

		t.Log("start background polls")
		stopPolls := scalerBackgroundPolls(s, s.Tv(), s.TaskPoller(), 3)
		defer stopPolls()

		t.Log("wait until all are drained")
		await.RequireTrue(t, scalerBacklogEmpty(s, s.Tv(), allParts...), 30*time.Second, time.Second)

		t.Log("wait until read count drops to 2")
		await.Require(t.Context(), t, func(c *await.T) {
			require.Equal(c, int32(2), scalerGetScaleInfo(c, s, s.Tv()).GetRead())
		}, 15*time.Second, 200*time.Millisecond)
	}

	// pri -> fair: fair metadata doesn't exist yet
	scaleUpThenSwitch(6, true)
	// fair -> pri: pri metadata exists but has stale scale state (6 partitions)
	scaleUpThenSwitch(8, false)
}

func scalerDescribeRoot(t require.TestingT, s testcore.Env, tv *testvars.TestVars) *adminservice.DescribeTaskQueuePartitionResponse {
	res, err := s.AdminClient().DescribeTaskQueuePartition(testcore.NewContext(), &adminservice.DescribeTaskQueuePartitionRequest{
		Namespace: s.Namespace().String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     tv.TaskQueue().Name,
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 0},
		},
		BuildIds: &taskqueuepb.TaskQueueVersionSelection{Unversioned: true},
	})
	require.NoError(t, err)
	return res
}

func scalerGetScaleInfo(t require.TestingT, s testcore.Env, tv *testvars.TestVars) *taskqueuespb.PartitionScaleInfo {
	return scalerDescribeRoot(t, s, tv).GetScaleInfo()
}

func scalerBackgroundTasks(s testcore.Env, tv *testvars.TestVars, rate float32) func() {
	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		t := time.NewTicker(time.Duration(float32(time.Second) / rate))
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				_, _ = s.FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
					Namespace:    s.Namespace().String(),
					WorkflowId:   uuid.NewString(),
					WorkflowType: tv.WorkflowType(),
					TaskQueue:    tv.TaskQueue(),
					Identity:     tv.ClientIdentity(),
					RequestId:    uuid.NewString(),
				})
			}
		}
	}()

	return cancel
}

func scalerBackgroundPolls(s testcore.Env, tv *testvars.TestVars, tp *taskpoller.TaskPoller, workers int) func() {
	ctx, cancel := context.WithCancel(context.Background())

	for range workers {
		go func() {
			for ctx.Err() == nil {
				_, _ = tp.PollAndHandleWorkflowTask(
					tv,
					taskpoller.CompleteWorkflowHandler,
					taskpoller.WithContext(ctx),
				)
			}
		}()
	}

	return cancel
}

func scalerGetBacklog(s testcore.Env, tv *testvars.TestVars, part int) (int, error) {
	ctx := testcore.NewContext()
	res, err := s.AdminClient().DescribeTaskQueuePartition(ctx, &adminservice.DescribeTaskQueuePartitionRequest{
		Namespace: s.Namespace().String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue:     tv.TaskQueue().Name,
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: int32(part)},
		},
		BuildIds: &taskqueuepb.TaskQueueVersionSelection{Unversioned: true},
	})
	if err != nil {
		return 0, err
	}
	var count int
	for _, versionInfoInternal := range res.VersionsInfoInternal {
		for _, st := range versionInfoInternal.PhysicalTaskQueueInfo.InternalTaskQueueStatus {
			count += int(st.ApproximateBacklogCount)
		}
	}
	return count, nil
}

func scalerBacklogAtLeast(s testcore.Env, tv *testvars.TestVars, target int, parts ...int) func() bool {
	return func() bool {
		for _, part := range parts {
			count, err := scalerGetBacklog(s, tv, part)
			if err != nil || count < target {
				return false
			}
		}
		return true
	}
}

func scalerBacklogEmpty(s testcore.Env, tv *testvars.TestVars, parts ...int) func() bool {
	return func() bool {
		for _, part := range parts {
			count, err := scalerGetBacklog(s, tv, part)
			if err != nil || count > 0 {
				return false
			}
		}
		return true
	}
}

func scalerBacklogUnchanged(s testcore.Env, tv *testvars.TestVars, sleep time.Duration, parts ...int) func(c *await.T) {
	return func(c *await.T) {
		before := make([]int, len(parts))
		for i, part := range parts {
			var err error
			before[i], err = scalerGetBacklog(s, tv, part)
			require.NoError(c, err)
		}

		time.Sleep(sleep) //nolint:forbidigo // trying to test a negative

		for i, part := range parts {
			after, err := scalerGetBacklog(s, tv, part)
			require.NoError(c, err)
			require.Equal(c, before[i], after)
		}
	}
}

func scalerCountPolls(tv *testvars.TestVars, capture *testcore.NamespaceMetricCapture) map[int]int {
	out := make(map[int]int)
	// Note that poll latency records the partition that the poll originally came to, not the
	// one it matched on if it was forwarded.
	for _, pt := range capture.Metric(metrics.PollLatencyPerTaskQueue.Name()) {
		tags := pt.Tags
		if tags["taskqueue"] != tv.TaskQueue().Name ||
			tags["task_type"] != "Workflow" {
			continue
		}
		part, err := strconv.Atoi(tags["partition"])
		if err != nil {
			continue
		}
		out[part]++
	}
	return out
}

// Returns "a - b" per-key, removing zeros.
func scalerSubtractPollCounts(a, b map[int]int) map[int]int {
	a = maps.Clone(a)
	for k, v := range b {
		a[k] = a[k] - v
		if a[k] == 0 {
			delete(a, k)
		}
	}
	return a
}
