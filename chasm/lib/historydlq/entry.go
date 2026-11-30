package historydlq

import (
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	commonspb "go.temporal.io/server/api/common/v1"
	historydlqpb "go.temporal.io/server/chasm/lib/historydlq/gen/historydlqpb/v1"
	"go.temporal.io/server/common"
)

type StoredMessage struct {
	Ref                MessageRef
	SourceTaskIdentity TaskIdentity
	Task               *commonspb.HistoryTask
}

func newEntry(req EnqueueRequest, enqueuedAt time.Time) (*historydlqpb.Entry, error) {
	encoding := req.Task.GetBlob().GetEncodingType()
	if req.Task.GetShardId() != req.SourceTaskIdentity.SourceShardID || len(req.Task.GetBlob().GetData()) == 0 ||
		(encoding != enumspb.ENCODING_TYPE_PROTO3 && encoding != enumspb.ENCODING_TYPE_JSON) {
		return nil, serviceerror.NewInvalidArgument("history DLQ requires a nonempty supported task with the source shard")
	}
	id, err := messageID(req.Queue, req.SourceTaskIdentity, enqueuedAt)
	if err != nil {
		return nil, err
	}
	return &historydlqpb.Entry{
		State: &historydlqpb.EntryState{
			SourceTaskIdentity: taskIdentityToEntryProto(req.SourceTaskIdentity),
			MessageId:          id,
		},
		Task: common.CloneProto(req.Task),
	}, nil
}

func entryToStoredMessage(entry *historydlqpb.Entry, ref MessageRef) (StoredMessage, error) {
	if entry.GetTask() == nil {
		return StoredMessage{}, serviceerror.NewDataLoss("history DLQ entry is missing its task")
	}
	return StoredMessage{
		Ref:                ref,
		SourceTaskIdentity: entryTaskIdentityProtoToIdentity(entry.GetState().GetSourceTaskIdentity()),
		Task:               common.CloneProto(entry.GetTask()),
	}, nil
}
