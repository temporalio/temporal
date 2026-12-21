// Package migration holds the checks used to validate the move of task queue user data from
// legacy storage to CHASM.
package migration

import (
	"fmt"
	"slices"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"google.golang.org/protobuf/proto"
)

// ClockField identifies a missing or mismatched CHASM clock.
const ClockField = "clock"

// MigratedPerType treats empty config and deployment containers as absent.
// Keep populated fields and unknown data intact, including explicit zero-valued limits.
func MigratedPerType(perType map[int32]*persistencespb.TaskQueueTypeUserData) map[int32]*persistencespb.TaskQueueTypeUserData {
	migrated := make(map[int32]*persistencespb.TaskQueueTypeUserData, len(perType))
	for taskQueueType, data := range perType {
		data = MigratedType(data)
		if data != nil {
			migrated[taskQueueType] = data
		}
	}
	return migrated
}

// MigratedType normalizes a single type consistently for stored and served comparisons.
func MigratedType(data *persistencespb.TaskQueueTypeUserData) *persistencespb.TaskQueueTypeUserData {
	emptyConfig := data.GetConfig() != nil && proto.Size(data.GetConfig()) == 0
	emptyDeployment := data.GetDeploymentData() != nil && proto.Size(data.GetDeploymentData()) == 0
	if emptyConfig || emptyDeployment {
		data = proto.CloneOf(data)
		if emptyConfig {
			data.Config = nil
		}
		if emptyDeployment {
			data.DeploymentData = nil
		}
	}
	if proto.Size(data) == 0 {
		return nil
	}
	return data
}

// HasMigratedData reports whether legacy user data holds anything the migration carries forward.
// Versioning v1/v2 data and the clock alone do not count.
func HasMigratedData(legacy *persistencespb.TaskQueueUserData) bool {
	return len(MigratedPerType(legacy.GetPerType())) > 0
}

// DifferingFields compares the migrated fields of legacy user data with a CHASM snapshot and
// returns the names of the fields that differ, per-type payloads first. The storage versions are
// independent and are not compared.
func DifferingFields(legacy *persistencespb.TaskQueueUserData, snapshot *taskqueuepb.GetTaskQueueUserDataResponse) []string {
	legacyPerType := MigratedPerType(legacy.GetPerType())
	chasmPerType := MigratedPerType(snapshot.GetPerType())

	taskQueueTypes := make([]int32, 0, len(legacyPerType)+len(chasmPerType))
	for taskQueueType := range legacyPerType {
		taskQueueTypes = append(taskQueueTypes, taskQueueType)
	}
	for taskQueueType := range chasmPerType {
		if _, ok := legacyPerType[taskQueueType]; !ok {
			taskQueueTypes = append(taskQueueTypes, taskQueueType)
		}
	}
	slices.Sort(taskQueueTypes)

	var fields []string
	for _, taskQueueType := range taskQueueTypes {
		if !proto.Equal(legacyPerType[taskQueueType], chasmPerType[taskQueueType]) {
			fields = append(fields, fmt.Sprintf("per_type[%d]", taskQueueType))
		}
	}
	// Matching generates a clock when seeding a legacy row that has none.
	// A CHASM clock is still required, and payload differences always count.
	if snapshot.GetClock() == nil || (legacy.GetClock() != nil && !proto.Equal(legacy.GetClock(), snapshot.GetClock())) {
		fields = append(fields, ClockField)
	}
	return fields
}
