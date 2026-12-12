package historydlq

import (
	"maps"
	"slices"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives"
)

type SegmentRef struct {
	Queue             QueueKey
	BusinessID, RunID string
}

type ListEntriesRequest struct {
	Segment               SegmentRef
	AfterMessageID        int64
	InclusiveMaxMessageID int64
	PageSize              int
}

type EntryPage struct {
	MessageIDs []int64
	HasMore    bool
}

type SegmentStats struct {
	PendingCount, LastMessageID int64
}

var corruptEntryErr = serviceerror.NewDataLoss("history DLQ segment entry is missing")

func (s *Segment) logCorruptEntry(ctx chasm.Context, messageID int64, operation string, err error) {
	queue := s.GetQueue()
	ctx.Logger().Error("Corrupt history DLQ message",
		tag.TaskCategoryID(int(queue.GetTaskCategory())),
		tag.SourceCluster(queue.GetSourceCluster()),
		tag.TargetCluster(queue.GetTargetCluster()),
		tag.DLQMessageID(messageID),
		tag.Operation(operation),
		tag.Error(err),
	)
	metrics.HistoryDLQCorruptEntry.With(ctx.MetricsHandler()).Record(1)
}

func validateSegmentRef(ref SegmentRef) error {
	if ref.BusinessID == "" || ref.RunID == "" {
		return serviceerror.NewInvalidArgument("history DLQ requires an exact segment Business ID and Run ID")
	}
	return validateQueue(ref.Queue)
}

func validateListEntriesRequest(req ListEntriesRequest) error {
	if err := validateSegmentRef(req.Segment); err != nil {
		return err
	}
	if req.PageSize <= 0 || req.AfterMessageID < 0 || req.InclusiveMaxMessageID < 0 {
		return serviceerror.NewInvalidArgument("history DLQ requires a positive page size and nonnegative message bounds")
	}
	return nil
}

func (s *Segment) validateSegment(ctx chasm.Context, ref SegmentRef) error {
	if err := validateSegmentRef(ref); err != nil {
		return err
	}
	key := ctx.ExecutionKey()
	if key.NamespaceID != primitives.SystemNamespaceID || key.BusinessID != ref.BusinessID || key.RunID != ref.RunID {
		return serviceerror.NewNotFound("history DLQ segment not found")
	}
	if queueProtoToKey(s.GetQueue()) != ref.Queue {
		return serviceerror.NewFailedPrecondition("history DLQ reference does not match the segment queue")
	}
	return nil
}

// ListEntries returns pending message IDs in order without reading the entries.
func (s *Segment) ListEntries(ctx chasm.Context, req ListEntriesRequest) (EntryPage, error) {
	if err := validateListEntriesRequest(req); err != nil {
		return EntryPage{}, err
	}
	if err := s.validateSegment(ctx, req.Segment); err != nil {
		return EntryPage{}, err
	}
	var messageIDs []int64
	for messageID := range s.Entries {
		if messageID > req.AfterMessageID && messageID <= req.InclusiveMaxMessageID {
			messageIDs = append(messageIDs, messageID)
		}
	}
	slices.Sort(messageIDs)
	if len(messageIDs) > req.PageSize {
		return EntryPage{MessageIDs: messageIDs[:req.PageSize], HasMore: true}, nil
	}
	return EntryPage{MessageIDs: messageIDs}, nil
}

func (s *Segment) DescribeSegment(ctx chasm.Context, ref SegmentRef) (SegmentStats, error) {
	if err := s.validateSegment(ctx, ref); err != nil {
		return SegmentStats{}, err
	}
	stats := SegmentStats{PendingCount: int64(len(s.Entries))}
	if len(s.Entries) > 0 {
		stats.LastMessageID = slices.Max(slices.Collect(maps.Keys(s.Entries)))
	}
	return stats, nil
}
