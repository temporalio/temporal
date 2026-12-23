package dynamicconfig

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
)

func TestConvertServerVersionCheckSchedule(t *testing.T) {
	for name, tc := range map[string]struct {
		value    any
		expected []time.Duration
	}{
		"strings":           {value: []any{"5m", "1h", "24h"}, expected: []time.Duration{5 * time.Minute, time.Hour, 24 * time.Hour}},
		"single entry":      {value: []any{"24h"}, expected: []time.Duration{24 * time.Hour}},
		"typed durations":   {value: []time.Duration{time.Minute, time.Hour}, expected: []time.Duration{time.Minute, time.Hour}},
		"numeric as second": {value: []any{60, 3600}, expected: []time.Duration{time.Minute, time.Hour}},
	} {
		t.Run(name, func(t *testing.T) {
			schedule, err := convertServerVersionCheckSchedule(tc.value)
			require.NoError(t, err)
			require.Equal(t, tc.expected, schedule)
		})
	}
	for name, value := range map[string]any{
		"empty":          []any{},
		"zero":           []any{"0s", "1h"},
		"negative":       []any{"-1m", "1h"},
		"not increasing": []any{"1h", "30m"},
		"duplicate":      []any{"1h", "1h"},
		"invalid":        []any{"soon"},
		"not a list":     "5m",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := convertServerVersionCheckSchedule(value)
			require.Error(t, err)
		})
	}
}

func TestServerVersionCheckScheduleReplacesDefault(t *testing.T) {
	client := NewMemoryClient()
	collection := NewCollection(client, log.NewNoopLogger())
	get := ServerVersionCheckSchedule.Get(collection)
	require.Equal(t, []time.Duration{5 * time.Minute, 30 * time.Minute, time.Hour, 4 * time.Hour, 24 * time.Hour}, get())
	client.OverrideSetting(ServerVersionCheckSchedule, []any{"24h"})
	require.Equal(t, []time.Duration{24 * time.Hour}, get())
	client.OverrideSetting(ServerVersionCheckSchedule, []any{"1h", "5m"})
	require.Equal(t, []time.Duration{5 * time.Minute, 30 * time.Minute, time.Hour, 4 * time.Hour, 24 * time.Hour}, get())
}

func TestConvertHistoryReplicationRateLimiterSettings(t *testing.T) {
	testCases := map[string]struct {
		value    any
		expected HistoryReplicationRateLimiterSettings
	}{
		"bool":          {value: true, expected: HistoryReplicationRateLimiterSettings{Enabled: true, Scope: HistoryReplicationRateLimiterScopeAll}},
		"quoted bool":   {value: "true", expected: HistoryReplicationRateLimiterSettings{Enabled: true, Scope: HistoryReplicationRateLimiterScopeAll}},
		"bool disabled": {value: false, expected: HistoryReplicationRateLimiterSettings{Scope: HistoryReplicationRateLimiterScopeAll}},
		"all": {
			value:    map[string]any{"Enabled": true, "Scope": "all"},
			expected: HistoryReplicationRateLimiterSettings{Enabled: true, Scope: HistoryReplicationRateLimiterScopeAll},
		},
		"open force replication": {
			value:    map[string]any{"Enabled": true, "Scope": "openForceReplication"},
			expected: HistoryReplicationRateLimiterSettings{Enabled: true, Scope: HistoryReplicationRateLimiterScopeOpenForceReplication},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			settings, err := convertHistoryReplicationRateLimiterSettings(tc.value)
			require.NoError(t, err)
			require.Equal(t, tc.expected, settings)
		})
	}
}

func TestHistoryReplicationRateLimiterFailsClosed(t *testing.T) {
	testCases := map[string]any{
		"unknown scope":        map[string]any{"Enabled": true, "Scope": "open"},
		"missing scope":        map[string]any{"Enabled": true},
		"misspelled scope key": map[string]any{"Enabled": true, "Scop": HistoryReplicationRateLimiterScopeOpenForceReplication},
		"wrong field type":     map[string]any{"Enabled": true, "Scope": 1},
		"wrong value type":     42,
		"unparsable string":    "yes",
	}
	for name, value := range testCases {
		t.Run(name, func(t *testing.T) {
			_, err := convertHistoryReplicationRateLimiterSettings(value)
			require.Error(t, err)

			collection := NewCollection(StaticClient{HistoryReplicationRateLimiter.Key(): value}, log.NewNoopLogger())
			require.False(t, HistoryReplicationRateLimiter.Get(collection)("test-namespace").Enabled)
		})
	}
}

func TestTaskDLQErrorRuleValidate(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	testCases := []struct {
		name        string
		rule        TaskDLQErrorRule
		expectedErr string
	}{
		{
			name: "valid",
			rule: TaskDLQErrorRule{ErrorPattern: "busy", ExpiryTime: now.Add(time.Hour)},
		},
		{
			name: "a rule with a past ExpiryTime is valid",
			rule: TaskDLQErrorRule{ErrorPattern: "busy", ExpiryTime: now.Add(-time.Hour)},
		},
		{
			name:        "empty rule has no ErrorPattern",
			expectedErr: "ErrorPattern is required",
		},
		{
			name:        "expiry-only rule has no ErrorPattern",
			rule:        TaskDLQErrorRule{ExpiryTime: now.Add(time.Hour)},
			expectedErr: "ErrorPattern is required",
		},
		{
			name:        "missing ErrorPattern with a namespace filter",
			rule:        TaskDLQErrorRule{Namespaces: []string{"ns-a"}},
			expectedErr: "ErrorPattern is required",
		},
		{
			name:        "whitespace-only ErrorPattern",
			rule:        TaskDLQErrorRule{ErrorPattern: " \t "},
			expectedErr: "ErrorPattern is required",
		},
		{
			name:        "invalid ErrorPattern",
			rule:        TaskDLQErrorRule{ErrorPattern: "busy(", ExpiryTime: now.Add(time.Hour)},
			expectedErr: "invalid ErrorPattern",
		},
		{
			name: "valid ErrorPattern with optional fields omitted",
			rule: TaskDLQErrorRule{ErrorPattern: "busy"},
		},
		{
			name:        "negative MinAttempts invalidates an otherwise valid rule",
			rule:        TaskDLQErrorRule{ErrorPattern: "busy", MinAttempts: -1},
			expectedErr: "MinAttempts must not be negative",
		},
		{
			name:        "negative MinDelay",
			rule:        TaskDLQErrorRule{ErrorPattern: "busy", MinDelay: -time.Hour, ExpiryTime: now.Add(time.Hour)},
			expectedErr: "MinDelay must not be negative",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rules, err := ConvertTaskDLQErrorRules([]TaskDLQErrorRule{tc.rule})
			require.NoError(t, err)
			if tc.expectedErr == "" {
				require.NoError(t, tc.rule.Validate(), "raw rule")
				require.NoError(t, rules[0].Validate(), "decoded rule")
				return
			}
			require.ErrorContains(t, tc.rule.Validate(), tc.expectedErr, "raw rule")
			require.ErrorContains(t, rules[0].Validate(), tc.expectedErr, "decoded rule")
		})
	}
}

// TestValidateTaskDLQErrorRules doubles as a reference for writing history.TaskDLQErrorRules by hand: each json is the
// whole value passed to dynamic config, e.g. `--json '<json>'`. To check your own value, add a case and run
// `go test -tags test_dep ./common/dynamicconfig -run TestValidateTaskDLQErrorRules -v`.
// Before applying a rule with an expiry, check that its ExpiryTime is in the future.
func TestValidateTaskDLQErrorRules(t *testing.T) {
	parse := func(raw string) error {
		var config map[string]any
		if err := json.Unmarshal([]byte(raw), &config); err != nil {
			return err
		}
		var value any
		found := false
		for key, v := range config {
			if MakeKey(key) == HistoryTaskDLQErrorRules.Key() {
				value, found = v, true
			}
		}
		if !found {
			return errors.New("missing key history.TaskDLQErrorRules")
		}
		rules, err := ConvertTaskDLQErrorRules(value)
		if err != nil {
			return err
		}
		return ValidateTaskDLQErrorRules(rules)
	}

	testCases := []struct {
		name        string
		json        string
		expectedErr string
	}{
		{
			name: "valid: every field set",
			json: `{"history.TaskDLQErrorRules": [{
				"ErrorPattern": "^(Workflow is busy\\.|element iolock timeout)$",
				"Namespaces": ["ns-a", "ns-b"],
				"TaskTypes": ["TASK_TYPE_TRANSFER_WORKFLOW_TASK", "TASK_TYPE_TRANSFER_ACTIVITY_TASK"],
				"MinAttempts": 100,
				"MinDelay": "2h",
				"ExpiryTime": "2027-01-15T20:00:00Z"
			}]}`,
		},
		{
			name: "valid: busy workflow in one namespace after 100 attempts",
			json: `{"history.TaskDLQErrorRules": [{
				"ErrorPattern": "^Workflow is busy\\.$",
				"Namespaces": ["my-namespace"],
				"MinAttempts": 100,
				"ExpiryTime": "2027-01-15T20:00:00Z"
			}]}`,
		},
		{
			name: "valid: one task type that has waited at least 2h",
			json: `{"history.TaskDLQErrorRules": [{
				"ErrorPattern": "^Workflow is busy\\.$",
				"Namespaces": ["my-namespace"],
				"TaskTypes": ["TASK_TYPE_TRANSFER_ACTIVITY_TASK"],
				"MinDelay": "2h",
				"ExpiryTime": "2027-01-15T20:00:00Z"
			}]}`,
		},
		{
			name: "valid: several rules, any of which sends a task to the DLQ",
			json: `{"history.TaskDLQErrorRules": [
				{"ErrorPattern": "^Workflow is busy\\.$", "Namespaces": ["ns-a"], "MinAttempts": 100, "ExpiryTime": "2027-01-15T20:00:00Z"},
				{"ErrorPattern": "element iolock timeout", "Namespaces": ["ns-b", "ns-c"], "ExpiryTime": "2027-01-15T20:00:00Z"}
			]}`,
		},
		{
			name: "valid: error pattern only, with no expiry",
			json: `{"history.TaskDLQErrorRules": [{"ErrorPattern": "element iolock timeout"}]}`,
		},
		{
			name: "valid: task type by protobuf enum name",
			json: `{"history.TaskDLQErrorRules": [{"ErrorPattern": ".*", "TaskTypes": ["TASK_TYPE_TRANSFER_ACTIVITY_TASK"]}]}`,
		},
		{
			name:        "invalid: task type by protobuf enum number",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": ".*", "TaskTypes": [4]}]}`,
			expectedErr: "entry 0 must be a TaskType name",
		},
		{
			name: "valid: multiple task type names with delay in seconds",
			json: `{"history.TaskDLQErrorRules": [{
				"ErrorPattern": ".*",
				"TaskTypes": ["TASK_TYPE_TRANSFER_WORKFLOW_TASK", "TASK_TYPE_TRANSFER_ACTIVITY_TASK"],
				"MinDelay": 7200
			}]}`,
		},
		{
			name: "valid: MinAttempts written as a whole-valued decimal",
			json: `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "MinAttempts": 3.0}]}`,
		},
		{
			name: "valid: ExpiryTime in Unix seconds",
			json: `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "ExpiryTime": 1800259200}]}`,
		},
		{
			name: "valid: zero ExpiryTime means no expiry",
			json: `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "ExpiryTime": 0}]}`,
		},
		{
			name: "valid: empty list turns all rules off",
			json: `{"history.TaskDLQErrorRules": []}`,
		},
		{
			name:        "invalid: empty rule in a list",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy"}, {}]}`,
			expectedErr: "rule 1: ErrorPattern is required",
		},
		{
			name:        "invalid: expiry-only rule",
			json:        `{"history.TaskDLQErrorRules": [{"ExpiryTime": "2027-01-15T20:00:00Z"}]}`,
			expectedErr: "rule 0: ErrorPattern is required",
		},
		{
			name:        "invalid: null rule entry",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy"}, null]}`,
			expectedErr: "rule 1: ErrorPattern is required",
		},
		{
			name: "valid: any error for one namespace and task type",
			json: `{"history.TaskDLQErrorRules": [{
				"ErrorPattern": ".*",
				"Namespaces": ["my-namespace"],
				"TaskTypes": ["TASK_TYPE_TRANSFER_ACTIVITY_TASK"]
			}]}`,
		},
		{
			name:        "invalid: task type filter without ErrorPattern",
			json:        `{"history.TaskDLQErrorRules": [{"TaskTypes": ["TASK_TYPE_TRANSFER_ACTIVITY_TASK"]}]}`,
			expectedErr: "rule 0: ErrorPattern is required",
		},
		{
			name:        "invalid: delay filter with whitespace-only ErrorPattern",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "   ", "MinDelay": "2h"}]}`,
			expectedErr: "rule 0: ErrorPattern is required",
		},
		{
			name: "invalid: unknown field in one rule rejects the list",
			json: `{"history.TaskDLQErrorRules": [
				{"ErrorPattern": "busy"},
				{"ErrorPattern": "timeout", "Namespace": ["my-namespace"]}
			]}`,
			expectedErr: "invalid keys: Namespace",
		},
		{
			name:        "invalid: misspelled setting key",
			json:        `{"history.TaskDLQErrorRule": [{"ErrorPattern": "busy", "ExpiryTime": "2027-01-15T20:00:00Z"}]}`,
			expectedErr: "missing key history.TaskDLQErrorRules",
		},
		{
			name:        "invalid: rules not in a list",
			json:        `{"history.TaskDLQErrorRules": {"ErrorPattern": "busy", "ExpiryTime": "2027-01-15T20:00:00Z"}}`,
			expectedErr: "source data must be an array or slice",
		},
		{
			name:        "invalid: ExpiryTime without a time zone",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "ExpiryTime": "2027-01-15T20:00:00"}]}`,
			expectedErr: "failed to parse time",
		},
		{
			name:        "invalid: ErrorPattern is not a valid regexp",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "Workflow is busy(", "ExpiryTime": "2027-01-15T20:00:00Z"}]}`,
			expectedErr: "rule 0: invalid ErrorPattern",
		},
		{
			name:        "invalid: task type by display name instead of enum name",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "TaskTypes": ["TransferActivityTask"], "ExpiryTime": "2027-01-15T20:00:00Z"}]}`,
			expectedErr: `name "TransferActivityTask" not found in enum`,
		},
		{
			name: "invalid: numeric task type rejects an otherwise valid list",
			json: `{"history.TaskDLQErrorRules": [
				{"ErrorPattern": "busy"},
				{"ErrorPattern": "timeout", "TaskTypes": ["TASK_TYPE_TRANSFER_WORKFLOW_TASK", 999]}
			]}`,
			expectedErr: "entry 1 must be a TaskType name",
		},
		{
			name:        "invalid: MinDelay in words",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "MinDelay": "2 hours", "ExpiryTime": "2027-01-15T20:00:00Z"}]}`,
			expectedErr: "MinDelay",
		},
		{
			name:        "invalid: negative MinAttempts",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "MinAttempts": -1, "ExpiryTime": "2027-01-15T20:00:00Z"}]}`,
			expectedErr: "rule 0: MinAttempts must not be negative",
		},
		{
			name:        "invalid: negative MinDelay",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "MinDelay": "-2h", "ExpiryTime": "2027-01-15T20:00:00Z"}]}`,
			expectedErr: "rule 0: MinDelay must not be negative",
		},
		{
			name:        "invalid: MinAttempts as a string",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "MinAttempts": "100", "ExpiryTime": "2027-01-15T20:00:00Z"}]}`,
			expectedErr: "MinAttempts",
		},
		{
			name: "invalid: bad field value in one rule rejects an otherwise valid list",
			json: `{"history.TaskDLQErrorRules": [
				{"ErrorPattern": "busy", "ExpiryTime": "2027-01-15T20:00:00Z"},
				{"ErrorPattern": "busy", "MinAttempts": -1}
			]}`,
			expectedErr: "rule 1: MinAttempts must not be negative",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := parse(tc.json)
			if tc.expectedErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.expectedErr)
			t.Log(err)
		})
	}
}
