package worker

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/set"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/service/history/tasks"
)

func TestLeaseExpiry(t *testing.T) {
	t.Parallel()
	ctx := &chasm.MockMutableContext{}
	group := newWorkerGroup()
	require.Equal(t, chasm.LifecycleStateRunning, group.LifecycleState(ctx))
	require.NoError(t, transitionLeaseExpired.Apply(group, ctx, eventLeaseExpired{}))
	require.Equal(t, chasm.LifecycleStateCompleted, group.LifecycleState(ctx))
}

func TestLeaseExpiryRescheduleBatches(t *testing.T) {
	t.Parallel()
	const rescheduleBatchSize = tasktoken.MaxRescheduleActivityTaskTokens
	for _, tc := range []struct {
		name      string
		close     func(chasm.MutableContext, *WorkerGroup) error
		wantSizes []int
	}{
		{
			name: "expiry",
			close: func(ctx chasm.MutableContext, group *WorkerGroup) error {
				return transitionLeaseExpired.Apply(group, ctx, eventLeaseExpired{numShards: 1})
			},
			wantSizes: []int{rescheduleBatchSize, 1},
		},
		{
			name: "termination",
			close: func(ctx chasm.MutableContext, group *WorkerGroup) error {
				_, err := group.Terminate(ctx, chasm.TerminateComponentRequest{})
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tree := newTestTree(t)
			serializer := tasktoken.NewSerializer()
			tokens := make([]string, 0, rescheduleBatchSize+1)
			wantTokens := make([][]byte, 0, rescheduleBatchSize+1)
			for i := range rescheduleBatchSize + 1 {
				token, err := serializer.Serialize(&tokenspb.Task{
					NamespaceId:      "ns-id",
					WorkflowId:       fmt.Sprintf("workflow-%03d", i),
					RunId:            "run-id",
					ActivityId:       "activity-id",
					Attempt:          1,
					ScheduledEventId: 5,
				})
				require.NoError(t, err)
				tokens = append(tokens, string(token))
				wantTokens = append(wantTokens, token)
			}
			wrongNamespace, err := serializer.Deserialize(wantTokens[0])
			require.NoError(t, err)
			wrongNamespace.NamespaceId = "other-namespace"
			wrongNamespaceToken, err := serializer.Serialize(wrongNamespace)
			require.NoError(t, err)
			standalone, err := serializer.Deserialize(wantTokens[0])
			require.NoError(t, err)
			standalone.ComponentRef = []byte("standalone")
			standaloneToken, err := serializer.Serialize(standalone)
			require.NoError(t, err)
			tree.update(map[string]set.Mutation[string]{
				"worker-1": {Add: tokens[:rescheduleBatchSize]},
				"worker-2": {
					Add: []string{tokens[0], tokens[rescheduleBatchSize], "\xff", string(wrongNamespaceToken), string(standaloneToken)},
				},
			})
			bindings := tree.read()
			tree.reload()
			ctx := chasm.NewMutableContext(t.Context(), tree.root)
			component, err := tree.root.Component(ctx, chasm.ComponentRef{})
			require.NoError(t, err)
			group := component.(*WorkerGroup)
			require.NoError(t, tc.close(ctx, group))
			require.ErrorIs(t, transitionLeaseExpired.Apply(group, ctx, eventLeaseExpired{}), chasm.ErrInvalidTransition)
			tree.closeTransaction()
			require.Len(t, tree.backend.TasksByCategory[tasks.CategoryTransfer], len(tc.wantSizes))

			tree.reload()
			if tc.wantSizes == nil {
				require.Equal(t, bindings, tree.read())
			} else {
				require.Empty(t, tree.read())
			}
			readCtx := chasm.NewContext(t.Context(), tree.root)
			component, err = tree.root.Component(readCtx, chasm.ComponentRef{})
			require.NoError(t, err)
			group = component.(*WorkerGroup)
			require.Equal(t, chasm.LifecycleStateCompleted, group.LifecycleState(readCtx))
			require.Len(t, group.RescheduleBatches, len(tc.wantSizes))
			var actualTokens [][]byte
			for i, size := range tc.wantSizes {
				batch := group.RescheduleBatches[i].Get(readCtx)
				require.Len(t, batch.State.GetTaskTokens(), size)
				require.Equal(t, int32(1), batch.State.GetShardId())
				actualTokens = append(actualTokens, batch.State.GetTaskTokens()...)
			}
			if len(tc.wantSizes) > 0 {
				require.Equal(t, wantTokens, actualTokens)
			}
		})
	}
}

func TestLeaseExpirySortsRescheduleTokensByWorkflow(t *testing.T) {
	t.Parallel()
	const namespaceID = "ns-id"
	serializer := tasktoken.NewSerializer()
	newToken := func(task *tokenspb.Task) string {
		task.NamespaceId = namespaceID
		task.Attempt = 1
		token, err := serializer.Serialize(task)
		require.NoError(t, err)
		return string(token)
	}
	workflowToken := func(workflowID, activityID string, scheduledEventID int64) string {
		return newToken(&tokenspb.Task{WorkflowId: workflowID, RunId: "run-id", ActivityId: activityID, ScheduledEventId: scheduledEventID})
	}
	ref, err := (&persistencespb.ChasmComponentRef{NamespaceId: namespaceID, BusinessId: "standalone-activity"}).Marshal()
	require.NoError(t, err)
	standalone := newToken(&tokenspb.Task{ComponentRef: ref})
	// Byte order would put wf-9 before wf-10, since a shorter ID has a smaller length prefix.
	wf9a, wf9b := workflowToken("wf-9", "a", 5), workflowToken("wf-9", "b", 7)
	wf10a, wf10b := workflowToken("wf-10", "a", 5), workflowToken("wf-10", "b", 7)

	tree := newTestTree(t)
	tree.update(map[string]set.Mutation[string]{
		"worker-1": {Add: []string{wf9b, wf10a, standalone}},
		"worker-2": {Add: []string{wf10b, wf9a, wf10a}},
	})
	tree.reload()
	ctx := chasm.NewMutableContext(t.Context(), tree.root)
	component, err := tree.root.Component(ctx, chasm.ComponentRef{})
	require.NoError(t, err)
	group := component.(*WorkerGroup)
	require.NoError(t, transitionLeaseExpired.Apply(group, ctx, eventLeaseExpired{numShards: 1}))
	tree.closeTransaction()

	tree.reload()
	readCtx := chasm.NewContext(t.Context(), tree.root)
	component, err = tree.root.Component(readCtx, chasm.ComponentRef{})
	require.NoError(t, err)
	group = component.(*WorkerGroup)
	require.Len(t, group.RescheduleBatches, 1)
	var got []string
	for _, token := range group.RescheduleBatches[0].Get(readCtx).State.GetTaskTokens() {
		got = append(got, string(token))
	}
	require.Equal(t, []string{standalone, wf10a, wf10b, wf9a, wf9b}, got)
}

func TestLeaseExpiryGroupsRescheduleBatchesByShard(t *testing.T) {
	t.Parallel()
	const (
		namespaceID = "ns-id"
		numShards   = 4
	)
	tree := newTestTree(t)
	serializer := tasktoken.NewSerializer()
	wantByShard := make(map[int32][][]byte)
	var tokens []string
	for i := range 20 {
		workflowID := fmt.Sprintf("workflow-%02d", i)
		token, err := serializer.Serialize(&tokenspb.Task{
			NamespaceId:      namespaceID,
			WorkflowId:       workflowID,
			RunId:            "run-id",
			ActivityId:       "activity-id",
			Attempt:          1,
			ScheduledEventId: 5,
		})
		require.NoError(t, err)
		tokens = append(tokens, string(token))
		shardID := common.WorkflowIDToHistoryShard(namespaceID, workflowID, numShards)
		wantByShard[shardID] = append(wantByShard[shardID], token)
	}
	require.Greater(t, len(wantByShard), 1)
	tree.update(map[string]set.Mutation[string]{
		"worker-1": {Add: tokens[:10]},
		"worker-2": {Add: tokens[10:]},
	})
	tree.reload()
	ctx := chasm.NewMutableContext(t.Context(), tree.root)
	component, err := tree.root.Component(ctx, chasm.ComponentRef{})
	require.NoError(t, err)
	group := component.(*WorkerGroup)
	require.NoError(t, transitionLeaseExpired.Apply(group, ctx, eventLeaseExpired{numShards: numShards}))
	tree.closeTransaction()
	require.Len(t, tree.backend.TasksByCategory[tasks.CategoryTransfer], len(wantByShard))

	tree.reload()
	readCtx := chasm.NewContext(t.Context(), tree.root)
	component, err = tree.root.Component(readCtx, chasm.ComponentRef{})
	require.NoError(t, err)
	group = component.(*WorkerGroup)
	gotByShard := make(map[int32][][]byte)
	for _, field := range group.RescheduleBatches {
		state := field.Get(readCtx).State
		require.NotContains(t, gotByShard, state.GetShardId())
		gotByShard[state.GetShardId()] = state.GetTaskTokens()
	}
	for shardID, want := range wantByShard {
		slices.SortFunc(want, bytes.Compare)
		require.Equal(t, want, gotByShard[shardID], "shard %d", shardID)
	}
	require.Len(t, gotByShard, len(wantByShard))
}
