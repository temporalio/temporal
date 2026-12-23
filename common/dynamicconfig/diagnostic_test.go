package dynamicconfig

import (
	"os"
	"strings"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/primitives/timestamp"
)

func TestParseDiagnosticConstraints(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name     string
		input    string
		expected Constraints
	}{
		{name: "empty input", input: "  ", expected: Constraints{}},
		{name: "empty mapping", input: "{}", expected: Constraints{}},
		{
			name: "all fields",
			input: `{
  "namespace": "namespace-a",
  "namespaceId": "namespace-id-a",
  "taskQueueName": "queue-a",
  "destination": "cluster-a",
  "chasmTaskType": "chasm-task-a",
  "taskType": "Activity",
  "shardId": 12,
  "historyTaskType": "TransferWorkflowTask"
}`,
			expected: Constraints{
				Namespace:     "namespace-a",
				NamespaceID:   "namespace-id-a",
				TaskQueueName: "queue-a",
				Destination:   "cluster-a",
				ChasmTaskType: "chasm-task-a",
				TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
				ShardID:       12,
				TaskType:      enumsspb.TASK_TYPE_TRANSFER_WORKFLOW_TASK,
			},
		},
		{
			name:  "numeric enums",
			input: `{"taskType": 1, "historyTaskType": 4}`,
			expected: Constraints{
				TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				TaskType:      enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK,
			},
		},
		{name: "YAML mapping", input: "namespace: namespace-a", expected: Constraints{Namespace: "namespace-a"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			constraints, err := ParseDiagnosticConstraints(testCase.input)
			require.NoError(t, err)
			require.Equal(t, testCase.expected, constraints)
		})
	}

	for _, testCase := range []struct {
		name  string
		input string
	}{
		{name: "malformed", input: `{"namespace": [`},
		{name: "null", input: `null`},
		{name: "list", input: `[1]`},
		{name: "duplicate field", input: `{"namespace": "one", "namespace": "two"}`},
		{name: "duplicate field in other case", input: `{"namespace": "one", "Namespace": "two"}`},
		{name: "unknown field", input: `{"unknown": "value"}`},
		{name: "invalid value", input: `{"shardId": "one"}`},
		{name: "unspecified task type", input: `{"taskType": "Unspecified"}`},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseDiagnosticConstraints(testCase.input)
			require.Error(t, err)
		})
	}
}

func TestMarshalDiagnosticValueYAML(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name     string
		duration time.Duration
		yaml     string
	}{
		{name: "days", duration: 48 * time.Hour, yaml: "48h0m0s\n"},
		{name: "hours", duration: time.Hour, yaml: "1h0m0s\n"},
		{name: "minutes", duration: time.Minute, yaml: "1m0s\n"},
		{name: "seconds", duration: 10 * time.Second, yaml: "10s\n"},
		{name: "milliseconds", duration: time.Millisecond, yaml: "1ms\n"},
		{name: "microseconds", duration: time.Microsecond, yaml: "1µs\n"},
		{name: "nanoseconds", duration: time.Nanosecond, yaml: "1ns\n"},
		{name: "combined", duration: 10*time.Hour + 4*time.Minute + 5*time.Second, yaml: "10h4m5s\n"},
	} {
		t.Run("duration "+testCase.name, func(t *testing.T) {
			t.Parallel()
			encodedValue, err := MarshalDiagnosticValueYAML(testCase.duration)
			require.NoError(t, err)
			require.Equal(t, testCase.yaml, string(encodedValue))

			parsedValue, err := timestamp.ParseDurationDefaultSeconds(strings.TrimSpace(string(encodedValue)))
			require.NoError(t, err)
			require.Equal(t, testCase.duration, parsedValue)
		})
	}

	t.Run("exponential retry policy", func(t *testing.T) {
		t.Parallel()
		policy := backoff.NewExponentialRetryPolicy(2 * time.Second).
			WithMaximumInterval(time.Hour).
			WithBackoffCoefficient(3).
			WithExpirationInterval(4 * time.Minute).
			WithMaximumAttempts(5)
		data, err := MarshalDiagnosticValueYAML(policy)
		require.NoError(t, err)
		require.YAMLEq(t, `
initialInterval: 2s
maxInterval: 1h0m0s
backoffCoefficient: 3
expirationInterval: 4m0s
maximumAttempts: 5
`, string(data))
	})

	t.Run("template", func(t *testing.T) {
		t.Parallel()
		callbackTemplate, err := template.New("NexusCallbackURL").Parse("https://{{.NamespaceName}}/callback")
		require.NoError(t, err)
		data, err := MarshalDiagnosticValueYAML(callbackTemplate)
		require.NoError(t, err)
		require.Equal(t, "https://{{.NamespaceName}}/callback\n", string(data))
	})

	t.Run("nil template", func(t *testing.T) {
		t.Parallel()
		data, err := MarshalDiagnosticValueYAML((*template.Template)(nil))
		require.NoError(t, err)
		require.Equal(t, "null\n", string(data))
	})

	t.Run("unsupported value", func(t *testing.T) {
		t.Parallel()
		_, err := MarshalDiagnosticValueYAML(struct{ OnFatalError func(error) }{OnFatalError: func(error) {}})
		require.ErrorContains(t, err, "cannot marshal type: func(error)")
	})
}

func TestMarshalConstrainedValuesYAML(t *testing.T) {
	t.Parallel()

	data, err := MarshalConstrainedValuesYAML([]ConstrainedValue{
		{Constraints: Constraints{Namespace: "namespace-a"}, Value: 2},
		{Value: 1},
	})
	require.NoError(t, err)
	require.YAMLEq(t, `
- constraints:
    namespace: namespace-a
  value: 2
- constraints: {}
  value: 1
`, string(data))
}

func TestMarshalConfigValueMapYAML(t *testing.T) {
	t.Run("constraints round trip", func(t *testing.T) {
		key := MakeKey("test.all-constraints")
		expectedConstraints := Constraints{
			Namespace:     "namespace-a",
			NamespaceID:   "namespace-id-a",
			TaskQueueName: "queue-a",
			Destination:   "cluster-a",
			ChasmTaskType: "chasm-task-a",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			ShardID:       12,
			TaskType:      enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK,
		}

		encodedValues, err := MarshalConfigValueMapYAML(ConfigValueMap{
			key: {{Constraints: expectedConstraints, Value: 1500 * time.Millisecond}},
		})
		require.NoError(t, err)
		require.Contains(t, string(encodedValues), "taskType: 2")
		require.Contains(t, string(encodedValues), "historyTaskType: 4")

		loadedValues := LoadYamlFile(encodedValues)
		require.Empty(t, loadedValues.Errors)
		require.Equal(t, expectedConstraints, loadedValues.Map[key][0].Constraints)
		require.Equal(t, "1.5s", loadedValues.Map[key][0].Value)
	})

	t.Run("nested duration round trip", func(t *testing.T) {
		key := FrontendPersistenceDynamicRateLimitingParams.Key()
		params := DefaultDynamicRateLimitingParams
		params.RefreshInterval = 1500 * time.Millisecond
		encodedValues, err := MarshalConfigValueMapYAML(ConfigValueMap{
			key: {{Value: params}},
		})
		require.NoError(t, err)
		require.Contains(t, string(encodedValues), "refreshinterval: 1.5s")

		loadedValues := LoadYamlFile(encodedValues)
		require.Empty(t, loadedValues.Errors)

		collection := NewCollection(
			StaticClient{key: loadedValues.Map[key]},
			log.NewNoopLogger(),
		)
		require.Equal(t, params, FrontendPersistenceDynamicRateLimitingParams.Get(collection)())
	})

	t.Run("file-backed retry and DLQ settings round trip", func(t *testing.T) {
		original := LoadYamlFile([]byte(`
history.defaultActivityRetryPolicy:
  - value:
      InitialIntervalInSeconds: 10m
      MaximumIntervalCoefficient: 100.0
      BackoffCoefficient: 2.0
      MaximumAttempts: 0
history.TaskDLQErrorRules:
  - value:
      - errorpattern: busy
        namespaces: [test-namespace]
        tasktypes: [TASK_TYPE_TRANSFER_WORKFLOW_TASK]
        minattempts: 3
        mindelay: 1.5s
`))
		require.NoError(t, original.Err())
		require.Empty(t, original.Warnings)

		dumped, err := MarshalConfigValueMapYAML(original.Map)
		require.NoError(t, err)
		reloaded := LoadYamlFile(dumped)
		require.NoError(t, reloaded.Err())
		require.Empty(t, reloaded.Warnings)
		retryKey := DefaultActivityRetryPolicy.Key()
		dlqKey := HistoryTaskDLQErrorRules.Key()
		before := NewCollection(StaticClient{
			retryKey: original.Map[retryKey],
			dlqKey:   original.Map[dlqKey],
		}, log.NewNoopLogger())
		after := NewCollection(StaticClient{
			retryKey: reloaded.Map[retryKey],
			dlqKey:   reloaded.Map[dlqKey],
		}, log.NewNoopLogger())
		require.Equal(t, DefaultActivityRetryPolicy.Get(before)("test-namespace"), DefaultActivityRetryPolicy.Get(after)("test-namespace"))
		require.Equal(t, HistoryTaskDLQErrorRules.Get(before)(), HistoryTaskDLQErrorRules.Get(after)())
	})

	t.Run("repository config round trip", func(t *testing.T) {
		contents, err := os.ReadFile("config/testConfig.yaml")
		require.NoError(t, err)

		original := LoadYamlFile(contents)
		require.Empty(t, original.Errors)
		require.NotEmpty(t, original.Map)

		dumped, err := MarshalConfigValueMapYAML(original.Map)
		require.NoError(t, err)
		reloaded := LoadYamlFile(dumped)
		require.Empty(t, reloaded.Errors)
		require.Len(t, reloaded.Map, len(original.Map))
		for key, expectedValues := range original.Map {
			require.Equal(t, expectedValues, reloaded.Map[key], key.String())
		}
	})

	t.Run("unsupported value", func(t *testing.T) {
		_, err := MarshalConfigValueMapYAML(ConfigValueMap{
			MakeKey("invalid"): {{Value: make(chan struct{})}},
		})
		require.ErrorContains(t, err, "cannot marshal type: chan struct {}")
	})
}
