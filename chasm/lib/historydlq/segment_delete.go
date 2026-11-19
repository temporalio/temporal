package historydlq

import (
	"slices"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
)

// MaxDeleteBatchSize limits the number of message IDs in one segment update.
const MaxDeleteBatchSize = 1000

type DeleteEntriesRequest struct {
	Segment    SegmentRef
	MessageIDs []int64
}

type DeleteEntriesResult struct {
	// AbsentMessageIDs lists the requested keys absent after the update.
	AbsentMessageIDs []int64
}

func validateDeleteEntriesRequest(req DeleteEntriesRequest) error {
	if err := validateSegmentRef(req.Segment); err != nil {
		return err
	}
	if len(req.MessageIDs) > MaxDeleteBatchSize {
		return serviceerror.NewInvalidArgument("history DLQ delete batch exceeds 1000 message IDs")
	}
	for _, messageID := range req.MessageIDs {
		if messageID < 0 {
			return serviceerror.NewInvalidArgument("history DLQ delete requires nonnegative message IDs")
		}
	}
	return nil
}

// DeleteEntries deletes selected entries in one update.
// Missing entries succeed. Unreadable entries are logged and deleted.
func (s *Segment) DeleteEntries(ctx chasm.MutableContext, req DeleteEntriesRequest) (DeleteEntriesResult, error) {
	if err := validateDeleteEntriesRequest(req); err != nil {
		return DeleteEntriesResult{}, err
	}
	if err := s.validateSegment(ctx, req.Segment); err != nil {
		return DeleteEntriesResult{}, err
	}
	result := DeleteEntriesResult{}
	messageIDs := slices.Clone(req.MessageIDs)
	slices.Sort(messageIDs)
	selectedIDs := make([]int64, 0, len(messageIDs))
	var reclaimedBytes int64
	for _, messageID := range slices.Compact(messageIDs) {
		field, present := s.Entries[messageID]
		if !present {
			result.AbsentMessageIDs = append(result.AbsentMessageIDs, messageID)
			continue
		}
		task, ok := field.TryGet(ctx)
		if !ok || task == nil {
			s.logCorruptEntry(ctx, messageID, "DeleteEntries", corruptEntryErr)
		}
		selectedIDs = append(selectedIDs, messageID)
		result.AbsentMessageIDs = append(result.AbsentMessageIDs, messageID)
		// An unreadable entry reclaims only its key and reserve.
		reclaimedBytes += entryRetainedBytes(messageID, task)
	}
	if len(selectedIDs) == 0 {
		return result, nil
	}
	for _, messageID := range selectedIDs {
		delete(s.Entries, messageID)
	}
	s.RetainedBytes -= reclaimedBytes
	return result, nil
}
