package historydlq

import (
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	commonspb "go.temporal.io/server/api/common/v1"
	"go.temporal.io/server/common"
)

type StoredMessage struct {
	MessageID int64
	Task      *commonspb.HistoryTask
}

func cloneTaskForEnqueue(task *commonspb.HistoryTask) (*commonspb.HistoryTask, error) {
	encoding := task.GetBlob().GetEncodingType()
	if task.GetShardId() <= 0 || len(task.GetBlob().GetData()) == 0 ||
		(encoding != enumspb.ENCODING_TYPE_PROTO3 && encoding != enumspb.ENCODING_TYPE_JSON) {
		return nil, serviceerror.NewInvalidArgument("history DLQ requires a nonempty supported task with the source shard")
	}
	return common.CloneProto(task), nil
}

func taskToStoredMessage(messageID int64, task *commonspb.HistoryTask) (StoredMessage, error) {
	if task.GetBlob() == nil {
		return StoredMessage{}, serviceerror.NewDataLoss("history DLQ entry is missing its task payload")
	}
	return StoredMessage{
		MessageID: messageID,
		Task:      common.CloneProto(task),
	}, nil
}
