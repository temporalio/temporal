package historydlq

import (
	"maps"
	"slices"
	"strconv"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	commonspb "go.temporal.io/server/api/common/v1"
	"go.temporal.io/server/chasm"
	historydlqpb "go.temporal.io/server/chasm/lib/historydlq/gen/historydlqpb/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	// Reserve headroom under the default 8 MiB mutable-state limit.
	segmentRetainedBytesLimit    int64 = 4 << 20
	segmentWarningBytesThreshold int64 = 3 << 20
	// Covers framework node metadata and paths.
	segmentNodeReserve int64 = 1024
)

type Segment struct {
	chasm.UnimplementedComponent
	*historydlqpb.SegmentState
	Entries    chasm.Map[int64, *commonspb.HistoryTask]
	Visibility chasm.Field[*chasm.Visibility]
}

type appendResult struct {
	MessageID               int64
	CrossedWarningThreshold bool
}

var (
	entryNotFoundErr         = serviceerror.NewNotFound("history DLQ segment entry not found")
	segmentBudgetExceededErr = &serviceerror.ResourceExhausted{
		Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
		Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
		Message: "history DLQ segment storage budget exceeded",
	}
	_ chasm.RootComponent                      = (*Segment)(nil)
	_ chasm.VisibilitySearchAttributesProvider = (*Segment)(nil)
	_ chasm.VisibilityMemoProvider             = (*Segment)(nil)
)

func NewSegment(ctx chasm.MutableContext, queue QueueKey) (*Segment, error) {
	if ctx.ExecutionKey().NamespaceID != primitives.SystemNamespaceID {
		return nil, serviceerror.NewInvalidArgument("history DLQ segments require the temporal-system namespace")
	}
	if err := validateQueue(queue); err != nil {
		return nil, err
	}
	state := &historydlqpb.SegmentState{
		Queue:         queueKeyToProto(queue),
		NextMessageId: firstMessageID,
	}
	state.RetainedBytes = int64(proto.Size(state)) + segmentNodeReserve
	if state.RetainedBytes > segmentRetainedBytesLimit {
		return nil, segmentBudgetExceededErr
	}
	return &Segment{
		SegmentState: state,
		Entries:      make(chasm.Map[int64, *commonspb.HistoryTask]),
		Visibility:   chasm.NewComponentField(ctx, chasm.NewVisibility(ctx)),
	}, nil
}

func (s *Segment) Append(ctx chasm.MutableContext, req EnqueueRequest) (appendResult, error) {
	if ctx.ExecutionKey().NamespaceID != primitives.SystemNamespaceID {
		return appendResult{}, serviceerror.NewInvalidArgument("history DLQ segments require the temporal-system namespace")
	}
	if queueProtoToKey(s.GetQueue()) != req.Queue {
		return appendResult{}, serviceerror.NewInvalidArgument("history DLQ entry does not belong to this segment")
	}
	if int64(proto.Size(req.Task)) > segmentRetainedBytesLimit-s.GetRetainedBytes() {
		return appendResult{}, segmentBudgetExceededErr
	}
	messageID := s.GetNextMessageId()
	task, err := cloneTaskForEnqueue(req.Task)
	if err != nil {
		return appendResult{}, err
	}
	entryBytes := entryRetainedBytes(messageID, task)
	if entryBytes > segmentRetainedBytesLimit-s.GetRetainedBytes() {
		return appendResult{}, segmentBudgetExceededErr
	}
	s.Entries[messageID] = chasm.NewDataField(ctx, task)
	s.NextMessageId++
	previousRetainedBytes := s.GetRetainedBytes()
	s.RetainedBytes += entryBytes
	return appendResult{
		MessageID:               messageID,
		CrossedWarningThreshold: previousRetainedBytes < segmentWarningBytesThreshold && s.GetRetainedBytes() >= segmentWarningBytesThreshold,
	}, nil
}

// entryRetainedBytes returns the bytes an entry counts against the segment budget.
func entryRetainedBytes(messageID int64, task *commonspb.HistoryTask) int64 {
	// CHASM stores numeric map keys as decimal path components.
	var pathKey [20]byte
	keyBytes := strconv.AppendInt(pathKey[:0], messageID, 10)
	return int64(proto.Size(task)+len(keyBytes)) + segmentNodeReserve
}

// ReadEntry returns a DataLoss error when the stored entry cannot be read.
func (s *Segment) ReadEntry(ctx chasm.Context, segment SegmentRef, messageID int64) (StoredMessage, error) {
	if err := s.validateSegment(ctx, segment); err != nil {
		return StoredMessage{}, err
	}
	if messageID < 0 {
		return StoredMessage{}, serviceerror.NewInvalidArgument("history DLQ requires a nonnegative message ID")
	}
	entryField, ok := s.Entries[messageID]
	if !ok {
		return StoredMessage{}, entryNotFoundErr
	}
	task, ok := entryField.TryGet(ctx)
	if !ok || task == nil {
		return StoredMessage{}, corruptEntryErr
	}
	return taskToStoredMessage(messageID, task)
}

// DeleteEntry deletes an entry and its payload. Missing entries succeed.
func (s *Segment) DeleteEntry(ctx chasm.MutableContext, segment SegmentRef, messageID int64) error {
	_, err := s.DeleteEntries(ctx, DeleteEntriesRequest{
		Segment: segment, MessageIDs: []int64{messageID},
	})
	return err
}

// minMessageID returns the smallest pending message ID, or -1 when the segment is empty.
func (s *Segment) minMessageID() int64 {
	if len(s.Entries) == 0 {
		return -1
	}
	return slices.Min(slices.Collect(maps.Keys(s.Entries)))
}

func (s *Segment) LifecycleState(chasm.Context) chasm.LifecycleState {
	// TODO: Evaluate segment closure after the full feature release.
	return chasm.LifecycleStateRunning
}

func (s *Segment) Terminate(chasm.MutableContext, chasm.TerminateComponentRequest) (chasm.TerminateComponentResponse, error) {
	return chasm.TerminateComponentResponse{}, serviceerror.NewFailedPrecondition("history DLQ segments do not support termination")
}

func (s *Segment) ContextMetadata(chasm.Context) map[string]string { return nil }

func (s *Segment) SearchAttributes(chasm.Context) []chasm.SearchAttributeKeyValue {
	queue := s.GetQueue()
	return []chasm.SearchAttributeKeyValue{
		categorySearchAttribute.Value(int64(queue.GetTaskCategory())),
		sourceSearchAttribute.Value(queue.GetSourceCluster()),
		minMessageIDSearchAttribute.Value(s.minMessageID()),
	}
}

func (s *Segment) Memo(chasm.Context) proto.Message { return &emptypb.Empty{} }
