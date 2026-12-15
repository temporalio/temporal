package sql

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.uber.org/mock/gomock"
)

func TestEnqueueMessageToDLQObservesStoredIDOnEmptyQueue(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	db := sqlplugin.NewMockDB(controller)
	tx := sqlplugin.NewMockTx(controller)
	queueType := persistence.NamespaceReplicationQueueType
	queue, err := newQueue(db, log.NewNoopLogger(), queueType, nil)
	require.NoError(t, err)
	var observation persistence.NamespaceReplicationDLQWriteObservation
	ctx := persistence.WithNamespaceReplicationDLQWriteObservation(t.Context(), &observation)
	blob := &commonpb.DataBlob{Data: []byte("task")}
	gomock.InOrder(
		db.EXPECT().BeginTx(ctx).Return(tx, nil),
		tx.EXPECT().GetLastEnqueuedMessageIDForUpdate(ctx, -queueType).Return(int64(0), sql.ErrNoRows),
		tx.EXPECT().InsertIntoMessages(ctx, []sqlplugin.QueueMessageRow{newQueueRow(-queueType, 0, blob)}).Return(nil, nil),
		tx.EXPECT().Commit().Return(nil),
	)

	id, err := queue.EnqueueMessageToDLQ(ctx, blob)

	require.NoError(t, err)
	require.Equal(t, int64(1), id)
	require.NotNil(t, observation.MessageID)
	require.Equal(t, int64(0), *observation.MessageID)
}
