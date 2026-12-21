package migration

import (
	"context"
	"slices"
	"time"

	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/util"
)

const (
	verifyAttempts = 4
	verifyBackoff  = 250 * time.Millisecond
)

type (
	// Verifier compares persisted legacy user data with the family's CHASM UserData child.
	// Reading both stores directly avoids triggering population or repair through Matching.
	Verifier struct {
		taskManager persistence.TaskManager
		chasmClient taskqueuepb.TaskQueueUserDataServiceClient
	}

	// Result is the outcome of verifying one task queue family.
	Result struct {
		State           enumsspb.TaskQueueUserDataMigrationState
		DifferingFields []string
		// Legacy is the persisted user data. Nil when the family has none.
		Legacy *persistencespb.VersionedTaskQueueUserData
		// Chasm is the CHASM snapshot. Nil when the execution or its UserData component is missing.
		Chasm *taskqueuepb.GetTaskQueueUserDataResponse
	}
)

func NewVerifier(
	taskManager persistence.TaskManager,
	chasmClient taskqueuepb.TaskQueueUserDataServiceClient,
) *Verifier {
	return &Verifier{taskManager: taskManager, chasmClient: chasmClient}
}

// Verify returns a mismatch or missing result only when it is stable: the same result was seen
// twice against one legacy version, each time with the CHASM read bracketed by legacy reads that
// returned that version. This keeps a mirror write that is still in flight from being reported
// as drift. If legacy user data keeps changing, it returns an Unavailable error.
func (v *Verifier) Verify(ctx context.Context, namespaceID string, taskQueue string) (*Result, error) {
	var previous *Result
	for attempt := range verifyAttempts {
		if attempt > 0 {
			if err := util.InterruptibleSleep(ctx, verifyBackoff); err != nil {
				return nil, err
			}
		}
		result, err := v.verifyOnce(ctx, namespaceID, taskQueue)
		if err != nil {
			return nil, err
		}
		if result == nil {
			// Legacy user data changed around the CHASM read.
			previous = nil
			continue
		}
		if result.State == enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MATCH {
			return result, nil
		}
		if previous != nil &&
			previous.State == result.State &&
			previous.Legacy.GetVersion() == result.Legacy.GetVersion() &&
			slices.Equal(previous.DifferingFields, result.DifferingFields) {
			return result, nil
		}
		previous = result
	}
	return nil, serviceerror.NewUnavailable("task queue user data kept changing during verification")
}

// verifyOnce returns nil without an error when legacy user data changed around the CHASM read.
func (v *Verifier) verifyOnce(ctx context.Context, namespaceID string, taskQueue string) (*Result, error) {
	before, err := v.readLegacy(ctx, namespaceID, taskQueue)
	if err != nil {
		return nil, err
	}
	snapshot, err := v.chasmClient.GetTaskQueueUserData(ctx, &taskqueuepb.GetTaskQueueUserDataRequest{
		NamespaceId: namespaceID,
		TaskQueue:   taskQueue,
	})
	if common.IsNotFoundError(err) {
		snapshot = nil
	} else if err != nil {
		return nil, err
	}
	after, err := v.readLegacy(ctx, namespaceID, taskQueue)
	if err != nil {
		return nil, err
	}
	if before.GetVersion() != after.GetVersion() {
		return nil, nil
	}

	result := &Result{Legacy: before, Chasm: snapshot}
	switch {
	case !HasMigratedData(before.GetData()):
		result.State = enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_EMPTY
	case snapshot == nil:
		result.State = enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISSING
	default:
		result.DifferingFields = DifferingFields(before.GetData(), snapshot)
		if len(result.DifferingFields) == 0 {
			result.State = enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MATCH
		} else {
			result.State = enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISMATCH
		}
	}
	return result, nil
}

func (v *Verifier) readLegacy(ctx context.Context, namespaceID, taskQueue string) (*persistencespb.VersionedTaskQueueUserData, error) {
	row, err := v.taskManager.GetTaskQueueUserData(ctx, &persistence.GetTaskQueueUserDataRequest{
		NamespaceID: namespaceID, TaskQueue: taskQueue,
	})
	if common.IsNotFoundError(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return row.UserData, nil
}
