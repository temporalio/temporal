package worker

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/set"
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

func TestLeaseExpiryRecoveryBatches(t *testing.T) {
	t.Parallel()
	const recoveryBatchSize = tasktoken.MaxForceRescheduleActivityTokens
	for _, tc := range []struct {
		name      string
		close     func(chasm.MutableContext, *WorkerGroup) error
		wantSizes []int
	}{
		{
			name: "expiry",
			close: func(ctx chasm.MutableContext, group *WorkerGroup) error {
				return transitionLeaseExpired.Apply(group, ctx, eventLeaseExpired{})
			},
			wantSizes: []int{recoveryBatchSize, 1},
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
			tokens := make([]string, 0, recoveryBatchSize+1)
			wantTokens := make([][]byte, 0, recoveryBatchSize+1)
			for i := range recoveryBatchSize + 1 {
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
				"worker-1": {Add: tokens[:recoveryBatchSize]},
				"worker-2": {
					Add: []string{tokens[0], tokens[recoveryBatchSize], "\xff", string(wrongNamespaceToken), string(standaloneToken)},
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
			require.Len(t, group.RecoveryBatches, len(tc.wantSizes))
			var actualTokens [][]byte
			for i, size := range tc.wantSizes {
				batch := group.RecoveryBatches[i].Get(readCtx)
				require.Len(t, batch.State.GetTaskTokens(), size)
				actualTokens = append(actualTokens, batch.State.GetTaskTokens()...)
			}
			if len(tc.wantSizes) > 0 {
				require.Equal(t, wantTokens, actualTokens)
			}
		})
	}
}
