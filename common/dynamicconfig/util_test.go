package dynamicconfig

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
)

func TestConvertTaskDLQErrorRules(t *testing.T) {
	t.Run("decodes all fields from file config", func(t *testing.T) {
		rules, err := ConvertTaskDLQErrorRules([]any{
			map[string]any{
				"ErrorPattern":       "^Workflow is busy\\.$",
				"Namespaces":         []any{"ns-a", "ns-b"},
				"TaskTypes":          []any{"TASK_TYPE_TRANSFER_ACTIVITY_TASK", "task_type_activity_timeout"},
				"MinAttempts":        3,
				"MinVisibilityDelay": "2h",
				"EndTimeUnixSeconds": 1797292800,
			},
		})
		require.NoError(t, err)
		require.Len(t, rules, 1)
		require.Equal(t, "^Workflow is busy\\.$", rules[0].ErrorPattern)
		require.Equal(t, []string{"ns-a", "ns-b"}, rules[0].Namespaces)
		require.Equal(t, []enumsspb.TaskType{
			enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK,
			enumsspb.TASK_TYPE_ACTIVITY_TIMEOUT,
		}, rules[0].TaskTypes)
		require.Equal(t, 3, rules[0].MinAttempts)
		require.Equal(t, 2*time.Hour, rules[0].MinVisibilityDelay)
		require.Equal(t, int64(1797292800), rules[0].EndTimeUnixSeconds)
		require.Equal(t, time.Unix(1797292800, 0), rules[0].EndTime())
		require.True(t, rules[0].MatchesError("Workflow is busy."))
		require.False(t, rules[0].MatchesError("Workflow is busy. retry later"))
	})

	t.Run("only ErrorPattern leaves conditions unset", func(t *testing.T) {
		rules, err := ConvertTaskDLQErrorRules([]any{map[string]any{"ErrorPattern": "busy"}})
		require.NoError(t, err)
		require.Equal(t, []TaskDLQErrorRule{{ErrorPattern: "busy", errorRegexp: rules[0].errorRegexp}}, rules)
		require.True(t, rules[0].MatchesError("Workflow is busy."))
	})

	t.Run("nil input means no rules", func(t *testing.T) {
		rules, err := ConvertTaskDLQErrorRules(nil)
		require.NoError(t, err)
		require.Empty(t, rules)
	})

	t.Run("typed input is compiled without mutating the input", func(t *testing.T) {
		in := []TaskDLQErrorRule{{ErrorPattern: "busy"}}
		rules, err := ConvertTaskDLQErrorRules(in)
		require.NoError(t, err)
		require.True(t, rules[0].MatchesError("Workflow is busy."))
		require.Nil(t, in[0].errorRegexp)
	})

	t.Run("missing ErrorPattern and invalid regexp still decode", func(t *testing.T) {
		rules, err := ConvertTaskDLQErrorRules([]any{
			map[string]any{"Namespaces": []any{"ns-a"}},
			map[string]any{"ErrorPattern": "busy("},
		})
		require.NoError(t, err)
		require.Len(t, rules, 2)
		require.Error(t, rules[1].compileErr)
		require.False(t, rules[1].MatchesError("busy("))
	})

	t.Run("unknown task type is rejected", func(t *testing.T) {
		_, err := ConvertTaskDLQErrorRules([]any{
			map[string]any{"ErrorPattern": "busy", "TaskTypes": []any{"TransferActivityTask"}},
		})
		require.Error(t, err)
	})

	t.Run("rule without compiled regexp matches nothing", func(t *testing.T) {
		require.False(t, TaskDLQErrorRule{ErrorPattern: ".*"}.MatchesError("anything"))
	})
}

func TestConvertTaskDLQErrorRuleVisibilityDelay(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name  string
		value any
		want  time.Duration
	}{
		{name: "integer seconds", value: 2, want: 2 * time.Second},
		{name: "fractional seconds", value: 1.5, want: 1500 * time.Millisecond},
		{name: "integer overflow", value: int64(18_446_744_074)},
		{name: "unsigned overflow", value: uint64(18_446_744_074)},
		{name: "float overflow", value: 18_446_744_074.0},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rules, err := ConvertTaskDLQErrorRules([]any{map[string]any{
				"ErrorPattern":       "busy",
				"MinVisibilityDelay": tc.value,
				"EndTimeUnixSeconds": 1_800_000_000,
			}})
			if tc.want == 0 {
				require.ErrorContains(t, err, "MinVisibilityDelay")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, rules[0].MinVisibilityDelay)
		})
	}
}
