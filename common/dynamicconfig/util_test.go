package dynamicconfig

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
)

func TestConvertTaskDLQErrorRules(t *testing.T) {
	t.Run("decodes all fields from file config", func(t *testing.T) {
		const pattern = `^(Workflow is busy\.|element iolock timeout)$`
		rules, err := ConvertTaskDLQErrorRules([]any{
			map[string]any{
				"ErrorPattern": pattern,
				"Namespaces":   []any{"ns-a", "ns-b"},
				"TaskTypes":    []any{"TASK_TYPE_TRANSFER_ACTIVITY_TASK", "task_type_activity_timeout", "TASK_TYPE_TRANSFER_WORKFLOW_TASK"},
				"MinAttempts":  3,
				"MinDelay":     "2h",
				"ExpiryTime":   "2026-12-15T08:00:00+08:00",
			},
		})
		require.NoError(t, err)
		require.Len(t, rules, 1)
		require.Equal(t, pattern, rules[0].ErrorPattern)
		require.Equal(t, []string{"ns-a", "ns-b"}, rules[0].Namespaces)
		require.Equal(t, []enumsspb.TaskType{
			enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK,
			enumsspb.TASK_TYPE_ACTIVITY_TIMEOUT,
			enumsspb.TASK_TYPE_TRANSFER_WORKFLOW_TASK,
		}, rules[0].TaskTypes)
		require.Equal(t, 3, rules[0].MinAttempts)
		require.Equal(t, 2*time.Hour, rules[0].MinDelay)
		require.Equal(t, time.Date(2026, time.December, 15, 0, 0, 0, 0, time.UTC), rules[0].ExpiryTime.UTC())
		require.True(t, rules[0].ErrorPatternRegexp().MatchString("Workflow is busy."))
		require.True(t, rules[0].ErrorPatternRegexp().MatchString("element iolock timeout"))
		require.False(t, rules[0].ErrorPatternRegexp().MatchString("Workflow is busy. retry later"))
		require.False(t, rules[0].ErrorPatternRegexp().MatchString("retry after element iolock timeout"))
	})

	t.Run("only ErrorPattern leaves conditions unset", func(t *testing.T) {
		rules, err := ConvertTaskDLQErrorRules([]any{map[string]any{"ErrorPattern": "busy"}})
		require.NoError(t, err)
		require.Equal(t, []TaskDLQErrorRule{{ErrorPattern: "busy", errorPatternRegexp: rules[0].errorPatternRegexp}}, rules)
		require.True(t, rules[0].ErrorPatternRegexp().MatchString("Workflow is busy."))
	})

	t.Run("nil input means no rules", func(t *testing.T) {
		rules, err := ConvertTaskDLQErrorRules(nil)
		require.NoError(t, err)
		require.Empty(t, rules)
		require.NoError(t, ValidateTaskDLQErrorRules(rules))
	})

	t.Run("typed input is compiled without mutating the input", func(t *testing.T) {
		in := []TaskDLQErrorRule{{ErrorPattern: "busy"}}
		rules, err := ConvertTaskDLQErrorRules(in)
		require.NoError(t, err)
		require.True(t, rules[0].ErrorPatternRegexp().MatchString("Workflow is busy."))
		require.Nil(t, in[0].errorPatternRegexp)
	})

	t.Run("entries without an error pattern are invalid", func(t *testing.T) {
		t.Parallel()
		rules, err := ConvertTaskDLQErrorRules([]any{
			map[string]any{
				"ErrorPattern": "",
				"Namespaces":   []any{},
				"TaskTypes":    []any{},
				"MinAttempts":  0,
				"MinDelay":     "0s",
				"ExpiryTime":   0,
			},
			map[string]any{"Namespaces": []any{"ns-a"}},
		})
		require.NoError(t, err)
		require.Len(t, rules, 2)
		require.ErrorContains(t, ValidateTaskDLQErrorRules(rules), "rule 0: ErrorPattern is required")
		require.Nil(t, rules[0].ErrorPatternRegexp())
		require.Nil(t, rules[1].ErrorPatternRegexp())
	})

	t.Run("invalid regexp still decodes", func(t *testing.T) {
		rules, err := ConvertTaskDLQErrorRules([]any{
			map[string]any{"ErrorPattern": "busy("},
		})
		require.NoError(t, err)
		require.Len(t, rules, 1)
		require.Error(t, rules[0].compileErr)
		require.Nil(t, rules[0].ErrorPatternRegexp())
	})

	t.Run("whitespace-only patterns are rejected without trimming valid patterns", func(t *testing.T) {
		t.Parallel()
		rules, err := ConvertTaskDLQErrorRules([]TaskDLQErrorRule{
			{ErrorPattern: " \t "},
			{ErrorPattern: " busy "},
		})
		require.NoError(t, err)
		require.Len(t, rules, 2)
		require.ErrorContains(t, rules[0].Validate(), "ErrorPattern is required")
		require.Nil(t, rules[0].ErrorPatternRegexp())
		require.NoError(t, rules[1].Validate())
		require.False(t, rules[1].ErrorPatternRegexp().MatchString("busy"))
		require.True(t, rules[1].ErrorPatternRegexp().MatchString("workflow busy again"))
	})

	t.Run("unknown task type is rejected", func(t *testing.T) {
		_, err := ConvertTaskDLQErrorRules([]any{
			map[string]any{"ErrorPattern": "busy", "TaskTypes": []any{"TransferActivityTask"}},
		})
		require.Error(t, err)
	})

	t.Run("task type entries must be enum names", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name  string
			value any
		}{
			{name: "defined enum number", value: 4},
			{name: "whole-valued decimal", value: 4.0},
			{name: "fractional number", value: 4.5},
			{name: "JSON number", value: json.Number("4")},
			{name: "null entry", value: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				rules, err := ConvertTaskDLQErrorRules([]any{map[string]any{
					"ErrorPattern": "busy",
					"TaskTypes":    []any{"TASK_TYPE_TRANSFER_WORKFLOW_TASK", tc.value},
				}})
				require.ErrorContains(t, err, "entry 1 must be a TaskType name")
				require.Nil(t, rules)
			})
		}
	})

	t.Run("unknown field returns no partially decoded rules", func(t *testing.T) {
		t.Parallel()
		rules, err := ConvertTaskDLQErrorRules([]any{
			map[string]any{"ErrorPattern": "busy"},
			map[string]any{"ErrorPattern": "timeout", "Namespace": []any{"ns-a"}},
		})
		require.ErrorContains(t, err, "invalid keys: Namespace")
		require.Nil(t, rules)
	})

	t.Run("rule not decoded by the converter compiles on demand", func(t *testing.T) {
		require.True(t, TaskDLQErrorRule{ErrorPattern: ".*"}.ErrorPatternRegexp().MatchString("anything"))
		require.Nil(t, TaskDLQErrorRule{ErrorPattern: "busy("}.ErrorPatternRegexp())
	})
}

func TestConvertTaskDLQErrorRuleExpiryTime(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name    string
		value   any
		want    time.Time
		wantErr string
	}{
		{name: "integer zero", value: 0},
		{name: "float zero", value: float64(0)},
		{name: "Unix seconds", value: 1_800_043_200, want: time.Date(2027, time.January, 15, 20, 0, 0, 0, time.UTC)},
		{name: "fractional Unix seconds", value: 1_800_043_200.5, want: time.Date(2027, time.January, 15, 20, 0, 0, 500000000, time.UTC)},
		{name: "RFC3339 Unix epoch", value: "1970-01-01T00:00:00Z", want: time.Unix(0, 0).UTC()},
		{name: "quoted zero is an invalid timestamp", value: "0", wantErr: "failed to parse time"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rules, err := ConvertTaskDLQErrorRules([]any{map[string]any{
				"ErrorPattern": "busy",
				"ExpiryTime":   tc.value,
			}})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Len(t, rules, 1)
			require.Equal(t, tc.want, rules[0].ExpiryTime.UTC())
		})
	}
}

func TestConvertTaskDLQErrorRuleIntegerFilters(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name  string
		field string
		value any
	}{
		{name: "negative fractional attempts", field: "MinAttempts", value: -0.5},
		{name: "positive fractional attempts", field: "MinAttempts", value: 1.5},
		{name: "overflowing floating-point attempts", field: "MinAttempts", value: float64(uint64(math.MaxInt) + 1)},
		{name: "overflowing unsigned attempts", field: "MinAttempts", value: uint64(math.MaxUint64)},
		{name: "overflowing JSON attempts", field: "MinAttempts", value: json.Number("9223372036854775808")},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rules, err := ConvertTaskDLQErrorRules([]any{
				map[string]any{"ErrorPattern": "busy"},
				map[string]any{"ErrorPattern": "timeout", tc.field: tc.value},
			})
			require.ErrorContains(t, err, tc.field)
			require.ErrorContains(t, err, "expected a whole number in the range")
			require.Nil(t, rules)
		})
	}

	t.Run("integral floating-point filters decode without truncation", func(t *testing.T) {
		t.Parallel()
		rules, err := ConvertTaskDLQErrorRules([]any{map[string]any{
			"ErrorPattern": "busy",
			"MinAttempts":  3.0,
		}})
		require.NoError(t, err)
		require.Len(t, rules, 1)
		require.Equal(t, 3, rules[0].MinAttempts)
		require.NoError(t, ValidateTaskDLQErrorRules(rules))
	})
}

func TestConvertTaskDLQErrorRuleMinDelay(t *testing.T) {
	t.Parallel()

	const overflowingSeconds int64 = 18_446_744_074
	testCases := []struct {
		name    string
		value   any
		want    time.Duration
		wantErr bool
	}{
		{name: "zero seconds", value: 0},
		{name: "integer seconds", value: 2, want: 2 * time.Second},
		{name: "fractional seconds", value: 1.5, want: 1500 * time.Millisecond},
		{name: "string with units", value: "5h", want: 5 * time.Hour},
		{name: "integer overflow", value: overflowingSeconds, wantErr: true},
		{name: "unsigned overflow", value: uint64(overflowingSeconds), wantErr: true},
		{name: "float overflow", value: float64(overflowingSeconds), wantErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rules, err := ConvertTaskDLQErrorRules([]any{map[string]any{
				"ErrorPattern": "busy",
				"MinDelay":     tc.value,
				"ExpiryTime":   "2027-01-15T08:00:00Z",
			}})
			if tc.wantErr {
				require.ErrorContains(t, err, "MinDelay")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, rules[0].MinDelay)
		})
	}
	t.Run("shared hook wraps the same overflowing integer without an error", func(t *testing.T) {
		t.Parallel()
		got, err := mapstructureHookDuration(reflect.TypeOf(overflowingSeconds), durationType, overflowingSeconds)
		require.NoError(t, err)
		require.Equal(t, 290_448_384*time.Nanosecond, got)
	})
}
