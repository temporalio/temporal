package migration

import (
	"testing"

	"github.com/stretchr/testify/require"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	chasmtaskqueuepb "go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
)

func testPerType(weight float32) *persistencespb.TaskQueueTypeUserData {
	return &persistencespb.TaskQueueTypeUserData{
		Config: &taskqueuepb.TaskQueueConfig{FairnessWeightOverrides: map[string]float32{"key": weight}},
	}
}

func TestHasMigratedData(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name string
		data *persistencespb.TaskQueueUserData
		want bool
	}{
		{"nil", nil, false},
		{"clock only", &persistencespb.TaskQueueUserData{Clock: &clockspb.HybridLogicalClock{WallClock: 1}}, false},
		{"versioning v1/v2 only", &persistencespb.TaskQueueUserData{VersioningData: &persistencespb.VersioningData{
			VersionSets: []*persistencespb.CompatibleVersionSet{{SetIds: []string{"set"}}},
		}}, false},
		{"empty and nil per-type payloads", &persistencespb.TaskQueueUserData{PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			1: {}, 2: nil,
		}}, false},
		{"empty containers", &persistencespb.TaskQueueUserData{PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			1: {Config: &taskqueuepb.TaskQueueConfig{}, DeploymentData: &persistencespb.DeploymentData{}},
		}}, false},
		{"explicit zero rate", &persistencespb.TaskQueueUserData{PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			1: {Config: &taskqueuepb.TaskQueueConfig{QueueRateLimit: &taskqueuepb.RateLimitConfig{RateLimit: &taskqueuepb.RateLimit{}}}},
		}}, true},
		{"per-type payload", &persistencespb.TaskQueueUserData{PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			1: {}, 2: testPerType(3),
		}}, true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, testCase.want, HasMigratedData(testCase.data))
		})
	}
}

func TestMigratedPerTypePreservesInput(t *testing.T) {
	t.Parallel()
	data := testPerType(1)
	data.DeploymentData = &persistencespb.DeploymentData{}
	got := MigratedPerType(map[int32]*persistencespb.TaskQueueTypeUserData{1: data})
	require.Nil(t, got[1].GetDeploymentData())
	require.Equal(t, map[string]float32{"key": 1}, got[1].GetConfig().GetFairnessWeightOverrides())
	require.NotNil(t, data.GetDeploymentData())
}

func TestDifferingFields(t *testing.T) {
	t.Parallel()
	clock := &clockspb.HybridLogicalClock{WallClock: 10, Version: 1, ClusterId: 1}
	legacy := func() *persistencespb.TaskQueueUserData {
		return &persistencespb.TaskQueueUserData{
			Clock: clock,
			// Retired versioning data is not migrated and must not affect the comparison.
			VersioningData: &persistencespb.VersioningData{
				AssignmentRules: []*persistencespb.AssignmentRule{{}},
			},
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: testPerType(1), 2: testPerType(2), 3: {}},
		}
	}
	for _, testCase := range []struct {
		name          string
		noLegacyClock bool
		snapshot      *chasmtaskqueuepb.GetTaskQueueUserDataResponse
		want          []string
	}{
		{
			name: "equal with independent versions",
			snapshot: &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
				Version: 99, Clock: clock,
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: testPerType(1), 2: testPerType(2)},
			},
		},
		{
			name:          "Matching seeded a missing legacy clock",
			noLegacyClock: true,
			snapshot:      &chasmtaskqueuepb.GetTaskQueueUserDataResponse{Clock: clock, PerType: legacy().PerType},
		},
		{
			name:          "missing legacy clock does not mask drift",
			noLegacyClock: true,
			snapshot: &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
				Clock: clock, PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: testPerType(2), 2: testPerType(2)},
			},
			want: []string{"per_type[1]"},
		},
		{
			name:     "missing CHASM clock",
			snapshot: &chasmtaskqueuepb.GetTaskQueueUserDataResponse{PerType: legacy().PerType},
			want:     []string{ClockField},
		},
		{
			name:          "both clocks missing",
			noLegacyClock: true,
			snapshot:      &chasmtaskqueuepb.GetTaskQueueUserDataResponse{PerType: legacy().PerType},
			want:          []string{ClockField},
		},
		{
			name: "payload differs",
			snapshot: &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
				Clock:   clock,
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: testPerType(1), 2: testPerType(3)},
			},
			want: []string{"per_type[2]"},
		},
		{
			name: "type missing in CHASM",
			snapshot: &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
				Clock:   clock,
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{2: testPerType(2)},
			},
			want: []string{"per_type[1]"},
		},
		{
			name: "type left behind in CHASM",
			snapshot: &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
				Clock: clock,
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
					1: testPerType(1), 2: testPerType(2), 3: testPerType(3),
				},
			},
			want: []string{"per_type[3]"},
		},
		{
			name: "clock differs",
			snapshot: &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
				Clock:   &clockspb.HybridLogicalClock{WallClock: 11, Version: 1, ClusterId: 1},
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: testPerType(1), 2: testPerType(2)},
			},
			want: []string{ClockField},
		},
		{
			name: "payload and clock differ",
			snapshot: &chasmtaskqueuepb.GetTaskQueueUserDataResponse{
				PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: testPerType(4), 2: testPerType(2)},
			},
			want: []string{"per_type[1]", ClockField},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			row := legacy()
			if testCase.noLegacyClock {
				row.Clock = nil
			}
			fields := DifferingFields(row, testCase.snapshot)
			require.Equal(t, testCase.want, fields)
		})
	}
}

func TestClearedLegacyPayloadDiffersFromStaleChild(t *testing.T) {
	t.Parallel()
	legacy := &persistencespb.TaskQueueUserData{PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: {Config: &taskqueuepb.TaskQueueConfig{}}}}
	child := &chasmtaskqueuepb.GetTaskQueueUserDataResponse{PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: testPerType(5)}, Clock: &clockspb.HybridLogicalClock{WallClock: 1}}
	require.Equal(t, []string{"per_type[1]"}, DifferingFields(legacy, child))
}
