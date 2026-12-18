package syncreplication

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/definition"
)

// TLA selfCheck: before replying CONFIRMED / releasing on an OK, the requester re-checks its OWN state.
func TestSelfCheck(t *testing.T) {
	w := &passiveWorld{activeIn: "B", current: "x", runs: map[string]*runState{
		"x": {history: []*persistencespb.VersionedTransition{vt(1, 2)}},
		"z": {history: []*persistencespb.VersionedTransition{vt(1, 1)}, zombie: true},
	}}
	_, wcc, _ := w.setup(t)
	ctx := context.Background()
	key := func(run string) definition.WorkflowKey { return definition.NewWorkflowKey("ns-id", "wf", run) }

	require.Empty(t, SelfCheck(ctx, wcc, key("x"), vt(1, 2), true, ""), "own state holds it")
	require.Contains(t, SelfCheck(ctx, wcc, key("x"), vt(2, 2), true, ""), "lineage", "adopted another branch: the VT is gone")
	require.Contains(t, SelfCheck(ctx, wcc, key("gone"), vt(1, 1), true, ""), "no longer exists")
	require.Contains(t, SelfCheck(ctx, wcc, key("z"), vt(1, 1), false, ""), "zombie")
	w.current = "y"
	w.runs["y"] = &runState{history: []*persistencespb.VersionedTransition{vt(1, 3)}}
	require.Contains(t, SelfCheck(ctx, wcc, key("x"), vt(1, 2), true, ""), "no longer current", "a new run replaced it")
	require.Empty(t, SelfCheck(ctx, wcc, key("x"), vt(1, 2), false, ""), "non-start barriers do not require current")
}
