package matching

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
)

func deploymentMergeTestSnapshot(wallClock int64, deployment *persistencespb.WorkerDeploymentData) *persistencespb.TaskQueueUserData {
	snapshot := &persistencespb.TaskQueueUserData{
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW): {
				DeploymentData: &persistencespb.DeploymentData{
					DeploymentsData: map[string]*persistencespb.WorkerDeploymentData{"payments": deployment},
				},
			},
		},
	}
	if wallClock != 0 {
		snapshot.Clock = &clockspb.HybridLogicalClock{WallClock: wallClock}
	}
	return snapshot
}

func TestSummarizeDeploymentMerge(t *testing.T) {
	t.Parallel()
	incoming := &persistencespb.WorkerDeploymentData{
		Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
			"incoming-only":  {RevisionNumber: 1},
			"incoming-newer": {RevisionNumber: 12},
			"cached-newer":   {RevisionNumber: 8},
			"same-revision":  {RevisionNumber: 3, Status: enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT},
			"unchanged":      {RevisionNumber: 4},
		},
	}
	cached := &persistencespb.WorkerDeploymentData{
		Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
			"cached-only":    {RevisionNumber: 2},
			"incoming-newer": {RevisionNumber: 10},
			"cached-newer":   {RevisionNumber: 11},
			"same-revision":  {RevisionNumber: 3},
			"unchanged":      {RevisionNumber: 4},
		},
	}

	tests := []struct {
		name          string
		incomingClock int64
		cachedClock   int64
		mergeOther    bool
		counts        map[string]int
		resultFrom    string
	}{
		{
			name: "replace with newer incoming snapshot", incomingClock: 20, cachedClock: 10,
			counts: map[string]int{
				"added_from_incoming": 1, "newer_incoming_taken": 1, "older_incoming_taken": 1,
				"same_revision_differs": 1, "unchanged": 1, "cached_only_dropped": 1,
			},
			resultFrom: "incoming",
		},
		{
			name: "merge older incoming snapshot into cached base", incomingClock: 10, cachedClock: 20, mergeOther: true,
			counts: map[string]int{
				"added_from_incoming": 1, "newer_incoming_taken": 1, "newer_cached_kept": 1,
				"same_revision_differs": 1, "unchanged": 1, "cached_only_kept": 1,
			},
			resultFrom: "cached",
		},
		{
			name: "merge clockless cached snapshot into incoming base", incomingClock: 10, mergeOther: true,
			counts: map[string]int{
				"added_from_incoming": 1, "newer_incoming_taken": 1, "newer_cached_kept": 1,
				"same_revision_differs": 1, "unchanged": 1, "cached_only_kept": 1,
			},
			resultFrom: "incoming",
		},
		{
			name: "keep cached snapshot with revision merge disabled", incomingClock: 10, cachedClock: 20,
			counts: map[string]int{
				"incoming_only_discarded": 1, "older_cached_kept": 1, "newer_cached_kept": 1,
				"same_revision_differs": 1, "unchanged": 1, "cached_only_kept": 1,
			},
			resultFrom: "cached",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			incomingSnapshot := deploymentMergeTestSnapshot(test.incomingClock, incoming)
			cachedSnapshot := deploymentMergeTestSnapshot(test.cachedClock, cached)
			base, other, _ := selectTaskQueueUserData(cachedSnapshot, incomingSnapshot)
			if !test.mergeOther {
				other = nil
			}
			result, _ := mergeTaskQueueUserDataDeployments(base, other)

			summary := summarizeDeploymentMerge(incomingSnapshot, cachedSnapshot, result)
			require.Equal(t, test.counts, summary["counts"])
			require.Equal(t, false, summary["truncated"])
			entries, ok := summary["entries"].([]map[string]any)
			require.True(t, ok)
			require.Len(t, entries, 5)
			require.Equal(t, map[string]any{
				"task_queue_type": "TASK_QUEUE_TYPE_WORKFLOW", "kind": "version", "deployment": "payments",
				"build_id": "same-revision", "outcome": "same_revision_differs", "result_from": test.resultFrom,
				"incoming_revision": int64(3), "cached_revision": int64(3), "result_revision": int64(3),
			}, entries[0])
		})
	}
}

func TestSummarizeDeploymentMergePresence(t *testing.T) {
	t.Parallel()
	cache := deploymentMergeTestSnapshot(10, &persistencespb.WorkerDeploymentData{
		RoutingConfig: &deploymentpb.RoutingConfig{RevisionNumber: 2},
		Versions:      map[string]*deploymentspb.WorkerDeploymentVersionData{"version": nil},
	})
	incoming := deploymentMergeTestSnapshot(20, &persistencespb.WorkerDeploymentData{
		Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{
			"version": {Status: enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CREATED},
		},
	})
	result, _ := mergeTaskQueueUserDataDeployments(incoming, nil)
	require.Equal(t, map[string]any{
		"counts": map[string]int{"same_revision_differs": 1, "cached_only_dropped": 1},
		"entries": []map[string]any{
			{
				"task_queue_type": "TASK_QUEUE_TYPE_WORKFLOW", "kind": "version", "deployment": "payments",
				"build_id": "version", "incoming_revision": int64(0), "cached_revision": nil, "result_revision": int64(0),
				"outcome": "same_revision_differs", "result_from": "incoming",
			},
			{
				"task_queue_type": "TASK_QUEUE_TYPE_WORKFLOW", "kind": "routing_config", "deployment": "payments",
				"cached_revision": int64(2), "outcome": "cached_only_dropped",
			},
		},
		"truncated": false,
	}, summarizeDeploymentMerge(incoming, cache, result))
	require.Nil(t, summarizeDeploymentMerge(nil, nil, &persistencespb.TaskQueueUserData{}))
}

func TestSummarizeDeploymentMergeClonedNilValue(t *testing.T) {
	t.Parallel()
	incoming := deploymentMergeTestSnapshot(20, &persistencespb.WorkerDeploymentData{
		Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{"version": nil},
	})
	result, _ := mergeTaskQueueUserDataDeployments(incoming, nil)
	require.Equal(t, map[string]any{
		"counts": map[string]int{"added_from_incoming": 1},
		"entries": []map[string]any{{
			"task_queue_type": "TASK_QUEUE_TYPE_WORKFLOW", "kind": "version", "deployment": "payments",
			"build_id": "version", "incoming_revision": nil, "result_revision": int64(0), "outcome": "added_from_incoming",
		}},
		"truncated": false,
	}, summarizeDeploymentMerge(incoming, nil, result))
}

func TestSummarizeDeploymentMergeTruncation(t *testing.T) {
	t.Parallel()
	versions := make(map[string]*deploymentspb.WorkerDeploymentVersionData)
	for i := range 12 {
		versions[fmt.Sprintf("build-%02d", i)] = &deploymentspb.WorkerDeploymentVersionData{RevisionNumber: 1}
	}
	incoming := deploymentMergeTestSnapshot(20, &persistencespb.WorkerDeploymentData{Versions: versions})
	cached := deploymentMergeTestSnapshot(10, &persistencespb.WorkerDeploymentData{
		Versions: map[string]*deploymentspb.WorkerDeploymentVersionData{"cache-only": {RevisionNumber: 1}},
	})
	result, _ := mergeTaskQueueUserDataDeployments(incoming, nil)
	result.GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["payments"].Versions["result-only"] = &deploymentspb.WorkerDeploymentVersionData{RevisionNumber: 1}

	summary := summarizeDeploymentMerge(incoming, cached, result)
	require.Equal(t, map[string]int{"added_from_incoming": 12, "cached_only_dropped": 1, "unexpected": 1}, summary["counts"])
	require.Equal(t, true, summary["truncated"])
	entries, ok := summary["entries"].([]map[string]any)
	require.True(t, ok)
	var buildIDs []string
	for _, entry := range entries {
		buildID, ok := entry["build_id"].(string)
		require.True(t, ok)
		buildIDs = append(buildIDs, buildID)
	}
	require.Equal(t, []string{
		"result-only", "cache-only", "build-00", "build-01", "build-02",
		"build-03", "build-04", "build-05", "build-06", "build-07",
	}, buildIDs)
}
