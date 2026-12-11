package dynamicconfig

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
)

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
	now := time.Unix(1_800_000_000, 0)
	compile := func(rule TaskDLQErrorRule) TaskDLQErrorRule {
		rules, err := ConvertTaskDLQErrorRules([]TaskDLQErrorRule{rule})
		require.NoError(t, err)
		return rules[0]
	}
	testCases := []struct {
		name        string
		rule        TaskDLQErrorRule
		expectedErr string
	}{
		{
			name: "valid",
			rule: TaskDLQErrorRule{ErrorPattern: "busy", EndTimeUnixSeconds: now.Add(time.Hour).Unix()},
		},
		{
			name: "EndTimeUnixSeconds in the past is ended, not corrupt",
			rule: TaskDLQErrorRule{ErrorPattern: "busy", EndTimeUnixSeconds: now.Add(-time.Hour).Unix()},
		},
		{
			name:        "missing ErrorPattern",
			rule:        TaskDLQErrorRule{EndTimeUnixSeconds: now.Add(time.Hour).Unix()},
			expectedErr: "ErrorPattern is required",
		},
		{
			name:        "invalid ErrorPattern",
			rule:        TaskDLQErrorRule{ErrorPattern: "busy(", EndTimeUnixSeconds: now.Add(time.Hour).Unix()},
			expectedErr: "invalid ErrorPattern",
		},
		{
			name:        "missing EndTimeUnixSeconds",
			rule:        TaskDLQErrorRule{ErrorPattern: "busy"},
			expectedErr: "EndTimeUnixSeconds is required",
		},
		{
			name:        "negative MinAttempts",
			rule:        TaskDLQErrorRule{ErrorPattern: "busy", MinAttempts: -1, EndTimeUnixSeconds: now.Add(time.Hour).Unix()},
			expectedErr: "MinAttempts must not be negative",
		},
		{
			name:        "negative MinVisibilityDelay",
			rule:        TaskDLQErrorRule{ErrorPattern: "busy", MinVisibilityDelay: -time.Hour, EndTimeUnixSeconds: now.Add(time.Hour).Unix()},
			expectedErr: "MinVisibilityDelay must not be negative",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := compile(tc.rule).Validate()
			if tc.expectedErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.expectedErr)
			t.Log(err)
		})
	}
}

// TestValidateTaskDLQErrorRules doubles as a reference for writing history.TaskDLQErrorRules by hand: each json is the
// whole value passed to dynamic config, e.g. `--json '<json>'`. To check your own value, add a case and run
// `go test -tags test_dep ./common/dynamicconfig -run TestValidateTaskDLQErrorRules -v`.
// Before applying the rule, check that its end time is greater than the current Unix time in seconds.
func TestValidateTaskDLQErrorRules(t *testing.T) {
	// The example timestamps use 2027-01-15T08:00:00Z as the reference time.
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
				"ErrorPattern": "^Workflow is busy\\.$",
				"Namespaces": ["ns-a", "ns-b"],
				"TaskTypes": ["TASK_TYPE_TRANSFER_WORKFLOW_TASK", "TASK_TYPE_TRANSFER_ACTIVITY_TASK"],
				"MinAttempts": 100,
				"MinVisibilityDelay": "2h",
				"EndTimeUnixSeconds": 1800043200
			}]}`,
		},
		{
			name: "valid: busy workflow in one namespace after 100 attempts",
			json: `{"history.TaskDLQErrorRules": [{
				"ErrorPattern": "^Workflow is busy\\.$",
				"Namespaces": ["my-namespace"],
				"MinAttempts": 100,
				"EndTimeUnixSeconds": 1800043200
			}]}`,
		},
		{
			name: "valid: one task type that has waited at least 2h",
			json: `{"history.TaskDLQErrorRules": [{
				"ErrorPattern": "^Workflow is busy\\.$",
				"Namespaces": ["my-namespace"],
				"TaskTypes": ["TASK_TYPE_TRANSFER_ACTIVITY_TASK"],
				"MinVisibilityDelay": "2h",
				"EndTimeUnixSeconds": 1800043200
			}]}`,
		},
		{
			name: "valid: several rules, any of which sends a task to the DLQ",
			json: `{"history.TaskDLQErrorRules": [
				{"ErrorPattern": "^Workflow is busy\\.$", "Namespaces": ["ns-a"], "MinAttempts": 100, "EndTimeUnixSeconds": 1800043200},
				{"ErrorPattern": "element iolock timeout", "Namespaces": ["ns-b", "ns-c"], "EndTimeUnixSeconds": 1800043200}
			]}`,
		},
		{
			name: "valid: no conditions matches every namespace and task type",
			json: `{"history.TaskDLQErrorRules": [{"ErrorPattern": "element iolock timeout", "EndTimeUnixSeconds": 1800043200}]}`,
		},
		{
			name: "valid: end time 72 hours after the example reference time",
			json: `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "EndTimeUnixSeconds": 1800259200}]}`,
		},
		{
			name: "valid: empty list turns all rules off",
			json: `{"history.TaskDLQErrorRules": []}`,
		},
		{
			name:        "invalid: misspelled field would silently widen the rule",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "Namespace": ["my-namespace"], "EndTimeUnixSeconds": 1800043200}]}`,
			expectedErr: "invalid keys: Namespace",
		},
		{
			name:        "invalid: misspelled setting key",
			json:        `{"history.TaskDLQErrorRule": [{"ErrorPattern": "busy", "EndTimeUnixSeconds": 1800043200}]}`,
			expectedErr: "missing key history.TaskDLQErrorRules",
		},
		{
			name:        "invalid: rules not in a list",
			json:        `{"history.TaskDLQErrorRules": {"ErrorPattern": "busy", "EndTimeUnixSeconds": 1800043200}}`,
			expectedErr: "source data must be an array or slice",
		},
		{
			name:        "invalid: missing EndTimeUnixSeconds",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy"}]}`,
			expectedErr: "rule 0: EndTimeUnixSeconds is required",
		},
		{
			name:        "invalid: EndTimeUnixSeconds as a date string",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "EndTimeUnixSeconds": "2027-01-15T20:00:00Z"}]}`,
			expectedErr: "EndTimeUnixSeconds",
		},
		{
			name:        "invalid: missing ErrorPattern",
			json:        `{"history.TaskDLQErrorRules": [{"Namespaces": ["my-namespace"], "EndTimeUnixSeconds": 1800043200}]}`,
			expectedErr: "rule 0: ErrorPattern is required",
		},
		{
			name:        "invalid: ErrorPattern is not a valid regexp",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "Workflow is busy(", "EndTimeUnixSeconds": 1800043200}]}`,
			expectedErr: "rule 0: invalid ErrorPattern",
		},
		{
			name:        "invalid: task type by display name instead of enum name",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "TaskTypes": ["TransferActivityTask"], "EndTimeUnixSeconds": 1800043200}]}`,
			expectedErr: `name "TransferActivityTask" not found in enum`,
		},
		{
			name:        "invalid: MinVisibilityDelay in words",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "MinVisibilityDelay": "2 hours", "EndTimeUnixSeconds": 1800043200}]}`,
			expectedErr: "MinVisibilityDelay",
		},
		{
			name:        "invalid: negative MinAttempts",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "MinAttempts": -1, "EndTimeUnixSeconds": 1800043200}]}`,
			expectedErr: "rule 0: MinAttempts must not be negative",
		},
		{
			name:        "invalid: negative MinVisibilityDelay",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "MinVisibilityDelay": "-2h", "EndTimeUnixSeconds": 1800043200}]}`,
			expectedErr: "rule 0: MinVisibilityDelay must not be negative",
		},
		{
			name:        "invalid: MinAttempts as a string",
			json:        `{"history.TaskDLQErrorRules": [{"ErrorPattern": "busy", "MinAttempts": "100", "EndTimeUnixSeconds": 1800043200}]}`,
			expectedErr: "MinAttempts",
		},
		{
			name: "invalid: one corrupt rule turns off every rule",
			json: `{"history.TaskDLQErrorRules": [
				{"ErrorPattern": "busy", "EndTimeUnixSeconds": 1800043200},
				{"ErrorPattern": "busy"}
			]}`,
			expectedErr: "rule 1: EndTimeUnixSeconds is required",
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
