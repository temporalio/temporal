package migration

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
)

func TestVerifyStable(t *testing.T) {
	t.Parallel()
	match := &Result{State: enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MATCH}
	empty := &Result{State: enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_EMPTY}
	missing := &Result{State: enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISSING}
	drift := &Result{State: enumsspb.TASK_QUEUE_USER_DATA_MIGRATION_STATE_MISMATCH, DifferingFields: []string{"per_type[1]"}}
	newLegacy := &Result{State: drift.State, DifferingFields: drift.DifferingFields, Legacy: &persistencespb.VersionedTaskQueueUserData{Version: 2}}
	newChasm := &Result{State: drift.State, DifferingFields: drift.DifferingFields, Chasm: &taskqueuepb.GetTaskQueueUserDataResponse{Version: 2}}
	for _, tc := range []struct {
		name  string
		reads []*Result
		want  *Result
	}{
		{"empty", []*Result{empty}, empty},
		{"recovers on final read", []*Result{drift, drift, drift, match}, match},
		{"persistent drift", []*Result{drift, drift, drift, drift}, drift},
		{"missing", []*Result{missing, missing, missing, missing}, missing},
		{"write raced read", []*Result{drift, drift, nil, drift}, nil},
		{"legacy advanced", []*Result{drift, drift, drift, newLegacy}, nil},
		{"CHASM advanced", []*Result{drift, drift, drift, newChasm}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				reads := tc.reads
				got, err := verifyStable(t.Context(), func() (*Result, error) {
					require.NotEmpty(t, reads)
					next := reads[0]
					reads = reads[1:]
					return next, nil
				})
				require.Empty(t, reads)
				if tc.want == nil {
					require.ErrorContains(t, err, "kept changing")
				} else {
					require.NoError(t, err)
					require.Same(t, tc.want, got)
				}
				if len(tc.reads) == 1 {
					require.Zero(t, time.Since(start))
				} else {
					require.Equal(t, 1750*time.Millisecond, time.Since(start))
				}
			})
		})
	}
}
