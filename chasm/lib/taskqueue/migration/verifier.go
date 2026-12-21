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

// VerificationDelays gives the wait before each observation of storage or served data.
// A lagging copy gets the whole window to converge. A match ends the check immediately.
func VerificationDelays() [4]time.Duration {
	return [4]time.Duration{0, 250 * time.Millisecond, 500 * time.Millisecond, time.Second}
}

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

// Verify discards samples that raced a write. A failure must persist through
// the last two observations of the same versions before it counts as drift.
func (v *Verifier) Verify(ctx context.Context, namespaceID string, taskQueue string) (*Result, error) {
	return verifyStable(ctx, func() (*Result, error) {
		return v.verifyOnce(ctx, namespaceID, taskQueue)
	})
}

func verifyStable(ctx context.Context, read func() (*Result, error)) (*Result, error) {
	var previous *Result
	delays := VerificationDelays()
	for i, delay := range delays {
		if delay > 0 {
			if err := util.InterruptibleSleep(ctx, delay); err != nil {
				return nil, err
			}
		}
		result, err := read()
		if err != nil {
			return nil, err
		}
		if result == nil {
			previous = nil
			continue
		}
		if result.State == enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MATCH ||
			result.State == enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_EMPTY {
			return result, nil
		}
		if i == len(delays)-1 && previous != nil &&
			previous.State == result.State &&
			previous.Legacy.GetVersion() == result.Legacy.GetVersion() &&
			previous.Chasm.GetVersion() == result.Chasm.GetVersion() &&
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
	// A cleared legacy row can still have a stale CHASM child after a missed write.
	case !HasMigratedData(before.GetData()) && len(MigratedPerType(snapshot.GetPerType())) == 0:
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
