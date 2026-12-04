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

// ClockField is the differing-field name reported when only the HLC differs.
const ClockField = "clock"

// MigratedPerType returns the per-type payloads that CHASM stores. Nil and empty payloads are
// dropped because the CHASM component ignores them on write.
func MigratedPerType(perType map[int32]*persistencespb.TaskQueueTypeUserData) map[int32]*persistencespb.TaskQueueTypeUserData {
	migrated := make(map[int32]*persistencespb.TaskQueueTypeUserData, len(perType))
	for taskQueueType, data := range perType {
		if proto.Size(data) > 0 {
			migrated[taskQueueType] = data
		}
	}
	return migrated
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
	if !proto.Equal(legacy.GetClock(), snapshot.GetClock()) {
		fields = append(fields, ClockField)
	}
	return fields
}

// OnlyClockDiffers reports whether the payloads match and only the HLC differs.
func OnlyClockDiffers(fields []string) bool {
	return len(fields) == 1 && fields[0] == ClockField
}
