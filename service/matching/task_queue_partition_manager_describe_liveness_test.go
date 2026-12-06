package matching

import (
	"context"
	"slices"
	"time"

	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/testing/await"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const describeLivenessDeployment = "deployment-liveness"

func setDescribeLivenessData(
	s *PartitionManagerTestSuite,
	current string,
	statuses map[string]enumspb.WorkerDeploymentVersionStatus,
	deleted map[string]bool,
) {
	versions := make(map[string]*deploymentspb.WorkerDeploymentVersionData, len(statuses))
	for buildID, status := range statuses {
		versions[buildID] = &deploymentspb.WorkerDeploymentVersionData{
			Status:         status,
			Deleted:        deleted[buildID],
			RevisionNumber: 1,
			UpdateTime:     timestamppb.Now(),
		}
	}
	s.userDataMgr.Lock()
	defer s.userDataMgr.Unlock()
	s.userDataMgr.data = &persistencespb.VersionedTaskQueueUserData{
		Data: &persistencespb.TaskQueueUserData{
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
				int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
					DeploymentData: &persistencespb.DeploymentData{
						DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{
							describeLivenessDeployment: {
								RoutingConfig: &deploymentpb.RoutingConfig{
									CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
										DeploymentName: describeLivenessDeployment,
										BuildId:        current,
									},
								},
								Versions: versions,
							},
						},
					},
				},
			},
		},
	}
}

func loadDescribeLivenessQueues(s *PartitionManagerTestSuite, buildIDs ...string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, buildID := range buildIDs {
		_, err := s.partitionMgr.getVersionedQueue(ctx, "", "", &deploymentpb.Deployment{
			SeriesName: describeLivenessDeployment,
			BuildId:    buildID,
		}, true)
		s.Require().NoError(err)
	}
	_, err := s.partitionMgr.getVersionedQueue(ctx, "", "build-v1", nil, true)
	s.Require().NoError(err)
}

func loadedDescribeLivenessQueues(s *PartitionManagerTestSuite) []string {
	s.partitionMgr.versionedQueuesLock.RLock()
	defer s.partitionMgr.versionedQueuesLock.RUnlock()
	loaded := make([]string, 0, len(s.partitionMgr.versionedQueues))
	for version := range s.partitionMgr.versionedQueues {
		if version.Deployment() != nil {
			loaded = append(loaded, version.Deployment().GetBuildId())
		} else if version.BuildId() != "" {
			loaded = append(loaded, version.BuildId())
		} else {
			loaded = append(loaded, version.VersionSet())
		}
	}
	slices.Sort(loaded)
	return loaded
}

func cycleDescribeLivenessVersions(s *PartitionManagerTestSuite) {
	setDescribeLivenessData(s, "v1", map[string]enumspb.WorkerDeploymentVersionStatus{
		"v1": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT,
	}, nil)
	loadDescribeLivenessQueues(s, "v1")
	setDescribeLivenessData(s, "v2", map[string]enumspb.WorkerDeploymentVersionStatus{
		"v1": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING,
		"v2": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT,
		"v3": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE,
		"v4": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE,
		"v5": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE,
	}, nil)
	loadDescribeLivenessQueues(s, "v2", "v3", "v4", "v5")
	setDescribeLivenessData(s, "v2", map[string]enumspb.WorkerDeploymentVersionStatus{
		"v1": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED,
		"v2": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT,
		"v3": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED,
		"v4": enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING,
	}, map[string]bool{"v3": true})
}

func testDescribeLiveness(s *PartitionManagerTestSuite, describe func() error) {
	timeSource := clock.NewEventTimeSource().Update(time.Now())
	timeSource.UseAsyncTimers(true)
	s.partitionMgr.engine.timeSource = timeSource
	s.partitionMgr.config.MaxTaskQueueIdleTime = func() time.Duration { return 100 * time.Millisecond }
	defer s.partitionMgr.engine.Stop()

	cycleDescribeLivenessVersions(s)
	timeSource.Advance(100 * time.Millisecond)
	await.RequireTrue(s.T(), func() bool {
		return len(loadedDescribeLivenessQueues(s)) == 0
	}, 3*time.Second, 10*time.Millisecond)
	s.Require().Empty(loadedDescribeLivenessQueues(s))

	cycleDescribeLivenessVersions(s)
	for range 3 {
		s.Require().NoError(describe())
		timeSource.Advance(25 * time.Millisecond)
	}
	timeSource.Advance(50 * time.Millisecond)
	expected := []string{"build-v1", "v2", "v4"}
	await.RequireTrue(s.T(), func() bool {
		return slices.Equal(expected, loadedDescribeLivenessQueues(s))
	}, 3*time.Second, 10*time.Millisecond)
	s.Require().Equal(expected, loadedDescribeLivenessQueues(s))
}

func (s *PartitionManagerTestSuite) TestLegacyDescribeLiveness() {
	testDescribeLiveness(s, func() error {
		_, err := s.partitionMgr.LegacyDescribeTaskQueue(false)
		return err
	})
}

func (s *PartitionManagerTestSuite) TestDescribeLiveness() {
	testDescribeLiveness(s, func() error {
		_, err := s.partitionMgr.Describe(
			context.Background(),
			map[string]bool{},
			true,
			false,
			true,
			false,
			false,
		)
		return err
	})
}
