package matching

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/service/matching/counter"
	"go.uber.org/mock/gomock"
)

func TestFairWriteBatchDeadline(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		earlierDeadline bool
		cancelParent    bool
		writeErr        error
	}{
		{name: "successful write"},
		{name: "failed write", writeErr: context.Canceled},
		{name: "earlier caller deadline", earlierDeadline: true},
		{name: "queue unload", cancelParent: true, writeErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancelParent := context.WithCancel(context.Background())
			defer cancelParent()
			if tc.earlierDeadline {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, time.Second)
				defer cancel()
			}
			ctrl := gomock.NewController(t)
			store := persistence.NewMockTaskManager(ctrl)
			family, err := tqid.NewTaskQueueFamily("namespace", "queue")
			require.NoError(t, err)
			partition := family.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(0)
			config := newTaskQueueConfig(partition.TaskQueue(), NewConfig(dynamicconfig.NewNoopCollection()), "namespace")
			logger := log.NewNoopLogger()
			db := newTaskQueueDB(config, store, UnversionedQueueKey(partition), logger, metrics.NoopMetricsHandler, false)
			db.subqueues = []*dbSubqueue{{}}
			pqMgr := NewMockphysicalTaskQueueManager(ctrl)
			pqMgr.EXPECT().GetFairnessWeightOverrides().Return(fairnessWeightOverrides{})
			backlogMgr := &fairBacklogManagerImpl{tqCtx: ctx, pqMgr: pqMgr, db: db, logger: logger}
			reader := newFairTaskReader(backlogMgr, subqueueZero, fairLevel{})
			// Keep write notifications buffered without starting a background read.
			reader.readPending = true
			backlogMgr.subqueues = []*fairTaskReader{reader}
			writer := &fairTaskWriter{
				backlogMgr: backlogMgr,
				config:     config,
				db:         db,
				logger:     logger,
				counters:   map[subqueueIndex]counter.Counter{subqueueZero: counter.NewMapCounter(10)},
			}
			var callCtx context.Context
			before := time.Now()
			store.EXPECT().CreateTasks(gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctxFromStore context.Context, _ *persistence.CreateTasksRequest) (*persistence.CreateTasksResponse, error) {
					callCtx = ctxFromStore
					deadline, ok := callCtx.Deadline()
					require.True(t, ok, "fair task writes must have a deadline")
					if tc.earlierDeadline {
						parentDeadline, _ := ctx.Deadline()
						require.Equal(t, parentDeadline, deadline)
					} else {
						require.False(t, deadline.Before(before.Add(ioTimeout)))
						require.False(t, deadline.After(time.Now().Add(ioTimeout)))
					}
					if tc.cancelParent {
						cancelParent()
						require.ErrorIs(t, callCtx.Err(), context.Canceled)
					}
					return &persistence.CreateTasksResponse{}, tc.writeErr
				},
			)
			err = writer.writeBatch([]*writeTaskRequest{{taskInfo: &persistencespb.TaskInfo{}}})
			require.ErrorIs(t, err, tc.writeErr)
			require.ErrorIs(t, callCtx.Err(), context.Canceled)
			require.False(t, reader.ackLevelPinnedByWriter)
			if tc.writeErr == nil {
				require.Len(t, reader.newlyWrittenTasks, 1)
			}
		})
	}
}
