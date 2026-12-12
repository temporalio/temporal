package api

import (
	"errors"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow/update"
)

func IsRetryableError(err error) bool {
	return err == consts.ErrStaleState ||
		err == consts.ErrLocateCurrentWorkflowExecution ||
		err == consts.ErrBufferedQueryCleared ||
		persistence.IsConflictErr(err) ||
		isUpdateAbortedByServerErr(err) ||
		common.IsServiceHandlerRetryableError(err)
}

// isUpdateAbortedByServerErr reports whether err is update.AbortedByServerErr, either directly or as an
// operation error of a MultiOperation (Update-with-Start). It is a ResourceExhausted error, which
// common.IsServiceHandlerRetryableError doesn't retry, but retrying it recreates the aborted Update.
func isUpdateAbortedByServerErr(err error) bool {
	if errors.Is(err, update.AbortedByServerErr) {
		return true
	}
	if multiOpErr, ok := errors.AsType[*serviceerror.MultiOperationExecution](err); ok {
		for _, opErr := range multiOpErr.OperationErrors() {
			if errors.Is(opErr, update.AbortedByServerErr) {
				return true
			}
		}
	}
	return false
}

func IsHistoryEventOnCurrentBranch(
	mutableState historyi.MutableState,
	eventID int64,
	eventVersion int64,
) (bool, error) {
	if eventVersion == 0 {
		if eventID >= mutableState.GetNextEventID() {
			return false, &serviceerror.NotFound{Message: "History event not found"}
		}

		// there's no version, assume the event is on the current branch
		return true, nil
	}

	versionHistoryies := mutableState.GetExecutionInfo().GetVersionHistories()
	versionHistoryItem := versionhistory.NewVersionHistoryItem(eventID, eventVersion)
	if _, err := versionhistory.FindFirstVersionHistoryIndexByVersionHistoryItem(
		versionHistoryies,
		versionHistoryItem,
	); err != nil {
		return false, &serviceerror.NotFound{Message: "History event not found"}
	}

	// check if on current branch
	currentVersionHistory, err := versionhistory.GetCurrentVersionHistory(versionHistoryies)
	if err != nil {
		return false, err
	}

	return versionhistory.ContainsVersionHistoryItem(
		currentVersionHistory,
		versionHistoryItem,
	), nil
}
