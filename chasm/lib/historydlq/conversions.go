package historydlq

import (
	commonspb "go.temporal.io/server/api/common/v1"
)

func queueKeyToProto(queue QueueKey) *commonspb.HistoryDLQKey {
	return &commonspb.HistoryDLQKey{
		TaskCategory:  queue.CategoryID,
		SourceCluster: queue.SourceCluster,
		TargetCluster: queue.TargetCluster,
	}
}

func queueProtoToKey(queue *commonspb.HistoryDLQKey) QueueKey {
	return QueueKey{
		CategoryID:    queue.GetTaskCategory(),
		SourceCluster: queue.GetSourceCluster(),
		TargetCluster: queue.GetTargetCluster(),
	}
}
