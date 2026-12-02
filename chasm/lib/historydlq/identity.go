package historydlq

import (
	"fmt"
	"net/url"

	"go.temporal.io/api/serviceerror"
	commonspb "go.temporal.io/server/api/common/v1"
)

const (
	// segmentPartition is the only partition of a queue's segment.
	segmentPartition = 0
	// firstMessageID is the ID of a segment's first entry. It is above every QueueV2 DLQ message ID.
	firstMessageID int64 = 10_000_000
)

type QueueKey struct {
	CategoryID    int32
	SourceCluster string
	TargetCluster string
}

type EnqueueRequest struct {
	Queue QueueKey
	Task  *commonspb.HistoryTask
}

func validateQueue(queue QueueKey) error {
	if queue.CategoryID <= 0 || queue.SourceCluster == "" || queue.TargetCluster == "" {
		return serviceerror.NewInvalidArgument("history DLQ requires a queue identity")
	}
	return nil
}

// SegmentBusinessID returns the stable Business ID for a queue.
func SegmentBusinessID(queue QueueKey) (string, error) {
	if err := validateQueue(queue); err != nil {
		return "", err
	}
	// Escaping keeps ':' unique to separators.
	return fmt.Sprintf("historydlq:%d:%s:%s:%d",
		queue.CategoryID, url.QueryEscape(queue.SourceCluster), url.QueryEscape(queue.TargetCluster), segmentPartition), nil
}
