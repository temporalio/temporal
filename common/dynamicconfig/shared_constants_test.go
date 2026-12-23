package dynamicconfig

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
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

func TestConvertReplicationLaneStreamSelectionSettings(t *testing.T) {
	t.Parallel()
	good := map[string]any{"RemoteCluster": "good", "Implementation": "lane", "ShardPercent": 100}
	goodRule := ReplicationLaneStreamSelectionRule{RemoteCluster: "good", Implementation: "lane", ShardPercent: 100}
	bad := func(kv ...any) map[string]any {
		rule := map[string]any{"RemoteCluster": "bad", "Implementation": "lane"}
		for i := 0; i < len(kv); i += 2 {
			rule[kv[i].(string)] = kv[i+1]
		}
		return rule
	}
	for _, tc := range []struct {
		name          string
		bad           any
		remoteCluster string
	}{
		{"QuotedShardPercent", bad("ShardPercent", "10"), "bad"},
		{"ScalarShardIDs", bad("ShardIDs", 7), "bad"},
		{"StringShardID", bad("ShardIDs", []any{7, "8"}), "bad"},
		{"IntImplementation", bad("Implementation", 1, "ShardPercent", 10), "bad"},
		{"IntRemoteCluster", map[string]any{"RemoteCluster": 5, "Implementation": "lane", "ShardPercent": 10}, ""},
		{"NotAMap", "lane", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			value := map[string]any{"Sender": []any{good, tc.bad}, "Receiver": []any{good}}
			settings, err := convertReplicationLaneStreamSelectionSettings(value)
			require.NoError(t, err)
			require.Len(t, settings.Sender, 2)
			require.Equal(t, goodRule, settings.Sender[0])
			require.Equal(t, tc.remoteCluster, settings.Sender[1].RemoteCluster)
			require.Error(t, settings.Sender[1].DecodeError)
			require.Equal(t, ReplicationLaneStreamSelectionRule{RemoteCluster: tc.remoteCluster, DecodeError: settings.Sender[1].DecodeError}, settings.Sender[1])
			require.Equal(t, []ReplicationLaneStreamSelectionRule{goodRule}, settings.Receiver)

			// The collection keeps the rules that decode instead of falling back to the default.
			collection := NewCollection(StaticClient{ReplicationLaneStreamSelection.Key(): value}, log.NewNoopLogger())
			require.Equal(t, goodRule, ReplicationLaneStreamSelection.Get(collection)().Sender[0])
		})
	}

	t.Run("DirectionNotAList", func(t *testing.T) {
		t.Parallel()
		settings, err := convertReplicationLaneStreamSelectionSettings(map[string]any{"Sender": bad("ShardPercent", 10), "Receiver": []any{good}})
		require.NoError(t, err)
		require.Len(t, settings.Sender, 1)
		require.Equal(t, "bad", settings.Sender[0].RemoteCluster)
		require.ErrorContains(t, settings.Sender[0].DecodeError, "not a list")
		require.Equal(t, []ReplicationLaneStreamSelectionRule{goodRule}, settings.Receiver)
	})
	t.Run("FieldNamesIgnoreCase", func(t *testing.T) {
		t.Parallel()
		settings, err := convertReplicationLaneStreamSelectionSettings(map[string]any{
			"sender": []any{map[string]any{"remotecluster": "good", "implementation": "lane", "shardpercent": 100}},
		})
		require.NoError(t, err)
		require.Equal(t, []ReplicationLaneStreamSelectionRule{goodRule}, settings.Sender)
	})
	t.Run("DecodeErrorIsNotConfigurable", func(t *testing.T) {
		t.Parallel()
		settings, err := convertReplicationLaneStreamSelectionSettings(map[string]any{
			"Sender": []any{map[string]any{"RemoteCluster": "good", "Implementation": "lane", "ShardPercent": 100, "DecodeError": "x"}},
		})
		require.NoError(t, err)
		require.Equal(t, []ReplicationLaneStreamSelectionRule{goodRule}, settings.Sender)
	})
	t.Run("TypedValue", func(t *testing.T) {
		t.Parallel()
		typed := ReplicationLaneStreamSelectionSettings{Sender: []ReplicationLaneStreamSelectionRule{goodRule}}
		settings, err := convertReplicationLaneStreamSelectionSettings(typed)
		require.NoError(t, err)
		require.Equal(t, typed, settings)
	})
	t.Run("Empty", func(t *testing.T) {
		t.Parallel()
		settings, err := convertReplicationLaneStreamSelectionSettings(map[string]any{})
		require.NoError(t, err)
		require.Equal(t, ReplicationLaneStreamSelectionSettings{}, settings)
	})
	t.Run("ValueNotAMap", func(t *testing.T) {
		t.Parallel()
		_, err := convertReplicationLaneStreamSelectionSettings([]any{good})
		require.Error(t, err)
	})
}

// loadYAMLFile reads dynamic config the way a server does: from a file, through the file-based
// client and a collection.
func loadYAMLFile(t *testing.T, contents string) *Collection {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dynamicconfig.yaml")
	require.NoError(t, os.WriteFile(path, []byte(contents), 0o600))
	doneCh := make(chan any)
	t.Cleanup(func() { close(doneCh) })
	client, err := NewFileBasedClient(&FileBasedClientConfig{Filepath: path, PollInterval: time.Minute}, log.NewNoopLogger(), doneCh)
	require.NoError(t, err)
	return NewCollection(client, log.NewNoopLogger())
}

func TestReplicationLaneStreamSelectionFromYAMLFile(t *testing.T) {
	t.Parallel()
	laneB := ReplicationLaneStreamSelectionRule{RemoteCluster: "cluster-b", Implementation: "lane", ShardPercent: 100}

	t.Run("Valid", func(t *testing.T) {
		t.Parallel()
		contents := `
history.ReplicationLaneStreamSelection:
  - value:
      Sender:
        - RemoteCluster: cluster-b
          Implementation: lane
          ShardPercent: 25
        - RemoteCluster: cluster-c
          Implementation: legacy
          ShardIDs: [1, 2, 3]
      Receiver:
        - remoteCluster: cluster-b
          implementation: lane
          shardPercent: 100
`
		expected := ReplicationLaneStreamSelectionSettings{
			Sender: []ReplicationLaneStreamSelectionRule{
				{RemoteCluster: "cluster-b", Implementation: "lane", ShardPercent: 25},
				{RemoteCluster: "cluster-c", Implementation: "legacy", ShardIDs: []int32{1, 2, 3}},
			},
			Receiver: []ReplicationLaneStreamSelectionRule{laneB},
		}
		require.Equal(t, expected, ReplicationLaneStreamSelection.Get(loadYAMLFile(t, contents))())

		// A valid value decodes exactly as it did with ConvertStructure.
		loaded := LoadYamlFile([]byte(contents))
		require.NoError(t, loaded.Err())
		raw := loaded.Map[ReplicationLaneStreamSelection.Key()][0].Value
		previous, err := ConvertStructure(ReplicationLaneStreamSelectionSettings{})(raw)
		require.NoError(t, err)
		require.Equal(t, expected, previous)
	})

	t.Run("BadlyTypedRules", func(t *testing.T) {
		t.Parallel()
		settings := ReplicationLaneStreamSelection.Get(loadYAMLFile(t, `
history.ReplicationLaneStreamSelection:
  - value:
      Sender:
        - RemoteCluster: cluster-b
          Implementation: lane
          ShardPercent: 100
        - RemoteCluster: cluster-c
          Implementation: lane
          ShardPercent: "10"
        - RemoteCluster: cluster-d
          Implementation: lane
          ShardIDs: 7
      Receiver:
        - RemoteCluster: cluster-b
          Implementation: lane
          ShardPercent: 100
`))()
		require.Len(t, settings.Sender, 3)
		require.Equal(t, laneB, settings.Sender[0])
		for i, remote := range []string{"cluster-c", "cluster-d"} {
			rule := settings.Sender[i+1]
			require.Equal(t, remote, rule.RemoteCluster)
			require.Error(t, rule.DecodeError)
			require.Empty(t, rule.Implementation)
		}
		require.Equal(t, []ReplicationLaneStreamSelectionRule{laneB}, settings.Receiver)
	})

	t.Run("DirectionNotAList", func(t *testing.T) {
		t.Parallel()
		settings := ReplicationLaneStreamSelection.Get(loadYAMLFile(t, `
history.ReplicationLaneStreamSelection:
  - value:
      Sender:
        RemoteCluster: cluster-b
        Implementation: lane
        ShardPercent: 100
      Receiver:
        - RemoteCluster: cluster-b
          Implementation: lane
          ShardPercent: 100
`))()
		require.Len(t, settings.Sender, 1)
		require.Equal(t, "cluster-b", settings.Sender[0].RemoteCluster)
		require.ErrorContains(t, settings.Sender[0].DecodeError, "not a list")
		require.Equal(t, []ReplicationLaneStreamSelectionRule{laneB}, settings.Receiver)
	})
}

func TestConvertReplicationLaneIsolationEntries(t *testing.T) {
	t.Parallel()
	good := map[string]any{"RemoteCluster": "good", "NamespaceID": "ns-a", "TasksPerSecond": 10}
	goodEntry := ReplicationLaneIsolationEntry{RemoteCluster: "good", NamespaceID: "ns-a", TasksPerSecond: 10}
	value := []any{good, map[string]any{"RemoteCluster": "bad", "NamespaceID": "ns-b", "TasksPerSecond": "10"}}

	entries, err := convertReplicationLaneIsolationEntries(value)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, goodEntry, entries[0])
	require.Equal(t, "bad", entries[1].RemoteCluster)
	require.Error(t, entries[1].DecodeError)
	require.Equal(t, ReplicationLaneIsolationEntry{RemoteCluster: "bad", DecodeError: entries[1].DecodeError}, entries[1])

	// The collection keeps the entries that decode instead of falling back to the default.
	collection := NewCollection(StaticClient{ReplicationLaneIsolation.Key(): value}, log.NewNoopLogger())
	require.Equal(t, goodEntry, ReplicationLaneIsolation.Get(collection)()[0])

	entries, err = convertReplicationLaneIsolationEntries(good)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "good", entries[0].RemoteCluster)
	require.ErrorContains(t, entries[0].DecodeError, "not a list")

	typed := []ReplicationLaneIsolationEntry{goodEntry}
	entries, err = convertReplicationLaneIsolationEntries(typed)
	require.NoError(t, err)
	require.Equal(t, typed, entries)
}

func TestReplicationLaneIsolationFromYAMLFile(t *testing.T) {
	t.Parallel()
	valid := []ReplicationLaneIsolationEntry{
		{RemoteCluster: "cluster-b", NamespaceID: "ns-a", TasksPerSecond: 2.5},
		{RemoteCluster: "cluster-b", NamespaceID: "ns-b", TasksPerSecond: 10},
	}
	const validYAML = `
history.ReplicationLaneIsolation:
  - value:
      - RemoteCluster: cluster-b
        NamespaceID: ns-a
        TasksPerSecond: 2.5
      - remoteCluster: cluster-b
        namespaceID: ns-b
        tasksPerSecond: 10
`
	require.Equal(t, valid, ReplicationLaneIsolation.Get(loadYAMLFile(t, validYAML))())

	// A valid value decodes exactly as it did with ConvertStructure.
	loaded := LoadYamlFile([]byte(validYAML))
	require.NoError(t, loaded.Err())
	previous, err := ConvertStructure([]ReplicationLaneIsolationEntry(nil))(loaded.Map[ReplicationLaneIsolation.Key()][0].Value)
	require.NoError(t, err)
	require.Equal(t, valid, previous)

	entries := ReplicationLaneIsolation.Get(loadYAMLFile(t, validYAML+`      - RemoteCluster: cluster-c
        NamespaceID: ns-c
        TasksPerSecond: "10"
`))()
	require.Len(t, entries, 3)
	require.Equal(t, valid, entries[:2])
	require.Equal(t, "cluster-c", entries[2].RemoteCluster)
	require.Error(t, entries[2].DecodeError)
	require.Empty(t, entries[2].NamespaceID)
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
