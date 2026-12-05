package historydlq

import (
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/testing/protorequire"
)

func TestTaskToStoredMessageMissingTask(t *testing.T) {
	t.Parallel()
	_, err := taskToStoredMessage(firstMessageID, nil)
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
}

func TestEntryRoundTrip(t *testing.T) {
	t.Parallel()
	for _, encoding := range []enumspb.EncodingType{enumspb.ENCODING_TYPE_PROTO3, enumspb.ENCODING_TYPE_JSON} {
		t.Run(encoding.String(), func(t *testing.T) {
			t.Parallel()
			req := testEnqueueRequest()
			req.Task.Blob.EncodingType = encoding
			task, err := cloneTaskForEnqueue(req.Task)
			require.NoError(t, err)
			stored, err := taskToStoredMessage(firstMessageID, task)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, req.Task, stored.Task)
			stored.Task.Blob.Data[0] = 'y'
			req.Task.Blob.Data[0] = 'x'
			again, err := taskToStoredMessage(firstMessageID, task)
			require.NoError(t, err)
			require.Equal(t, []byte("task payload"), again.Task.Blob.Data)
			again.Task = nil
			require.Equal(t, StoredMessage{MessageID: firstMessageID}, again)
		})
	}
}

func TestCloneTaskForEnqueueRejectsInvalidInput(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*EnqueueRequest)
	}{
		{"missing shard", func(r *EnqueueRequest) { r.Task.ShardId = 0 }},
		{"empty payload", func(r *EnqueueRequest) { r.Task.Blob.Data = nil }},
		{"unsupported encoding", func(r *EnqueueRequest) { r.Task.Blob.EncodingType = enumspb.ENCODING_TYPE_UNSPECIFIED }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := testEnqueueRequest()
			tc.change(&req)
			task, err := cloneTaskForEnqueue(req.Task)
			require.Error(t, err)
			require.Nil(t, task)
		})
	}
}
