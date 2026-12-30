package xdc

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/proto"
)

const (
	wciEast = "aws-us-east-1"
	wciWest = "aws-us-west-2"
)

// WCIFailoverSuite runs a CHASM WCI across two clusters, one per region.
type WCIFailoverSuite struct {
	xdcBaseSuite
	restorePollInterval func()
}

// wciPollInterval stands in for the 5-minute first-poll delay and overdue margin. It must outlast a cluster
// metadata refresh, so the replication cut lands before the first poll.
const wciPollInterval = 8 * time.Second

func TestWCIFailoverSuite(t *testing.T) {
	t.Parallel()
	s := &WCIFailoverSuite{}
	s.enableTransitionHistory = true
	suite.Run(t, s)
}

func (s *WCIFailoverSuite) SetupSuite() {
	s.restorePollInterval = workercontroller.SetMaxPollIntervalForTest(wciPollInterval)
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		// Replication can be cut while the clusters stay connected, as in a real outage; the cut
		// takes effect on the next metadata refresh.
		dynamicconfig.EnableSeparateReplicationEnableFlag.Key():  true,
		dynamicconfig.ClusterMetadataRefreshInterval.Key():       time.Second,
		dynamicconfig.StandbyTaskMissingEventsDiscardDelay.Key(): 2 * time.Second,
		dynamicconfig.EnableChasm.Key():                          true,
		wciclient.WorkerControllerEnabled.Key():                  true,
		wciclient.WorkerControllerEnabledComputeProviders.Key():  []string{string(iface.ComputeProviderTypeTestInvoke)},
		// Nothing runs in history by default.
		workercontroller.InProcessComputeProviders.Key(): []string{string(iface.ComputeProviderTypeTestInvoke)},
	}
	s.setupSuite()
	// Each cluster's history serves its own region.
	s.clusters[0].OverrideDynamicConfig(s.T(), workercontroller.HostRegion, wciEast)
	s.clusters[1].OverrideDynamicConfig(s.T(), workercontroller.HostRegion, wciWest)
}

func (s *WCIFailoverSuite) SetupTest() { s.setupTest() }
func (s *WCIFailoverSuite) TearDownSuite() {
	s.tearDownSuite()
	s.restorePollInterval()
}

type wciRef struct {
	ns, nsID, instanceID string
}

// createRegionalWCI creates a WCI with an "east" and a "west" group, each serving WORKFLOW in its own region.
func (s *WCIFailoverSuite) createRegionalWCI() wciRef {
	ns := s.createGlobalNamespace()
	nsResp, err := s.clusters[0].FrontendClient().DescribeNamespace(testcore.NewContext(), &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	s.Require().NoError(err)
	ref := wciRef{ns: ns, nsID: nsResp.GetNamespaceInfo().GetId(), instanceID: "wci-xdc-" + uuid.NewString()[:8]}

	upserts := map[string]*workercontrollerpb.ScalingGroupSpecUpdate{}
	for id, region := range map[string]string{"east": wciEast, "west": wciWest} {
		upserts[id] = &workercontrollerpb.ScalingGroupSpecUpdate{Spec: &workercontrollerpb.ScalingGroupSpec{
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			RegionIds: []string{region},
			Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: string(iface.ComputeProviderTypeTestInvoke)},
			Scaling:   &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmNoSync)},
		}}
	}
	_, err = s.clusters[0].WCIClient().UpdateWorkerControllerInstance(testcore.NewContext(), &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
		NamespaceId: ref.nsID, InstanceId: ref.instanceID, DeploymentName: "dep", BuildId: ref.instanceID,
		Identity: "xdc", UpsertScalingGroups: upserts,
	})
	s.Require().NoError(err)

	desc := &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: ref.instanceID}, Archetype: workercontroller.LibraryName + "." + workercontroller.InstanceComponent,
	}
	await.RequireTrue(s.T(), func() bool {
		_, err := s.clusters[1].AdminClient().DescribeMutableState(testcore.NewContext(), desc)
		return err == nil
	}, await.Timeout(10*time.Second), await.PollFixed(100*time.Millisecond), await.Messagef("replicated to the standby"))
	return ref
}

func (s *WCIFailoverSuite) recordTaskAdd(c int, ref wciRef) {
	_, err := s.clusters[c].WCIClient().RecordTaskAdd(testcore.NewContext(), &workercontrollerpb.RecordTaskAddRequest{
		NamespaceId: ref.nsID, InstanceId: ref.instanceID,
		Event: &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
	})
	s.Require().NoError(err)
}

// lastScaleUps reads, on cluster c, when each group's algorithm last scaled up (0 = never).
func (s *WCIFailoverSuite) lastScaleUps(c int, ref wciRef) map[string]int64 {
	resp, err := s.clusters[c].AdminClient().DescribeMutableState(testcore.NewContext(), &adminservice.DescribeMutableStateRequest{
		Namespace: ref.ns, Execution: &commonpb.WorkflowExecution{WorkflowId: ref.instanceID},
		Archetype: workercontroller.LibraryName + "." + workercontroller.InstanceComponent,
	})
	s.Require().NoError(err)
	out := map[string]int64{}
	for path, node := range resp.GetDatabaseMutableState().GetChasmNodes() {
		if !strings.HasPrefix(path, "ScalingGroups#") {
			continue
		}
		var g workercontrollerpb.ScalingGroupState
		s.Require().NoError(proto.Unmarshal(node.GetData().GetData(), &g))
		var status map[string]any
		if g.GetAlgorithmStatus() != nil {
			s.Require().NoError(converter.GetDefaultDataConverter().FromPayload(g.GetAlgorithmStatus(), &status))
		}
		ms, _ := status["last_scale_up_time_ms"].(float64)
		out[g.GetId()] = int64(ms)
	}
	return out
}

// After a failover the new active cluster's region scales: its group takes the task-adds.
func (s *WCIFailoverSuite) TestFailoverMovesScalingToTheNewRegion() {
	ref := s.createRegionalWCI()

	s.recordTaskAdd(0, ref)
	before := s.lastScaleUps(0, ref)
	s.Require().NotZero(before["east"], "east scales while cluster 0 is active")
	s.Require().Zero(before["west"])

	s.failover(ref.ns, 0, s.clusters[1].ClusterName(), 2)
	await.Require(testcore.NewContext(), s.T(), func(t *await.T) {
		_, err := s.clusters[1].WCIClient().RecordTaskAdd(testcore.NewContext(), &workercontrollerpb.RecordTaskAddRequest{
			NamespaceId: ref.nsID, InstanceId: ref.instanceID,
			Event: &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		})
		require.NoError(t, err)
	}, await.Timeout(10*time.Second), await.PollFixed(200*time.Millisecond))

	after := s.lastScaleUps(1, ref)
	s.Require().NotZero(after["west"], "west scales once cluster 1 is active")
	s.Require().Equal(before["east"], after["east"], "east didn't scale after the failover")
}

// setReplication turns replication between the clusters on or off, keeping them connected.
func (s *WCIFailoverSuite) setReplication(enable bool) {
	for i, j := range []int{1, 0} {
		_, err := s.clusters[i].AdminClient().AddOrUpdateRemoteCluster(testcore.NewContext(), &adminservice.AddOrUpdateRemoteClusterRequest{
			FrontendAddress:               s.clusters[j].Host().RemoteFrontendGRPCAddress(),
			FrontendHttpAddress:           s.clusters[j].Host().FrontendHTTPAddress(), //nolint:staticcheck // as the xdc base suite still sets it
			EnableRemoteClusterConnection: true,
			EnableReplication:             enable,
		})
		s.Require().NoError(err)
	}
}

// polls counts the metrics polls cluster c's history ran for the WCI since capture started.
func polls(capture *metricstest.Capture, ref wciRef) int {
	n := 0
	for _, r := range capture.Snapshot()[wcimetrics.Operations.Name()] {
		if r.Tags[wcimetrics.OperationTagName] == wcimetrics.OperationTypePullStats && r.Tags[wcimetrics.WorkerDeploymentBuildIDTag] == ref.instanceID {
			n++
		}
	}
	return n
}

// The poll timer is a side-effect timer, so a standby keeps it for ChasmStandbyTaskDiscardDelay, past the
// shorter timer discard delay, and the new active cluster runs it after a failover.
func (s *WCIFailoverSuite) TestOutageKeepsThePollTimer() {
	ref := s.createRegionalWCI()
	capture := s.outageThenFailover(ref)
	await.RequireTrue(s.T(), func() bool { return polls(capture, ref) > 0 }, await.Timeout(3*wciPollInterval), await.PollFixed(200*time.Millisecond),
		await.Messagef("the new active cluster runs the kept poll timer"))
}

// An outage longer than ChasmStandbyTaskDiscardDelay loses the poll timer: the standby discards it and the
// failover doesn't re-queue it. The next task-add re-arms it; an idle WCI stays stuck
// until the CHASM framework re-queues discarded timers.
func (s *WCIFailoverSuite) TestOutagePastTheDiscardDelayLosesThePollTimerUntilATaskAdd() {
	s.clusters[1].OverrideDynamicConfig(s.T(), dynamicconfig.ChasmStandbyTaskDiscardDelay, 2*time.Second)
	ref := s.createRegionalWCI()
	capture := s.outageThenFailover(ref)
	time.Sleep(3 * wciPollInterval) //nolint:forbidigo // several poll intervals
	s.Require().Zero(polls(capture, ref), "the discarded poll timer isn't re-queued on the new active cluster")

	s.recordTaskAdd(1, ref)
	await.RequireTrue(s.T(), func() bool { return polls(capture, ref) > 0 }, await.Timeout(3*wciPollInterval), await.PollFixed(200*time.Millisecond),
		await.Messagef("a task-add re-arms the overdue poll"))
}

// outageThenFailover cuts replication past the first poll and a 2 s discard delay, fails over to cluster 1,
// and returns a capture of cluster 1's metrics from then on.
func (s *WCIFailoverSuite) outageThenFailover(ref wciRef) *metricstest.Capture {
	s.setReplication(false)
	s.T().Cleanup(func() { s.setReplication(true) })

	// The active cluster polls at create + wciPollInterval; the standby's copy waits.
	time.Sleep(wciPollInterval + 2*time.Second + 3*time.Second) //nolint:forbidigo // past the first poll and the discard delay

	_, err := s.clusters[1].FrontendClient().UpdateNamespace(testcore.NewContext(), &workflowservice.UpdateNamespaceRequest{
		Namespace:         ref.ns,
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: s.clusters[1].ClusterName()},
	})
	s.Require().NoError(err, "failover issued on the standby")
	s.waitForNamespaceCacheRefresh()

	// The suite owns these clusters, and polls() filters to this WCI, so cluster-global capture is fine here.
	handler := s.clusters[1].Host().CaptureMetricsHandler() //nolint:staticcheck // xdc has no TestEnv capture helper
	capture := handler.StartCapture()
	s.T().Cleanup(func() { handler.StopCapture(capture) })
	return capture
}
