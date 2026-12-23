package tdbg

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

type dynamicConfigAdminClient struct {
	adminservice.AdminServiceClient
	dumpCalled      bool
	dumpOptions     []grpc.CallOption
	dumpError       error
	request         *adminservice.GetDynamicConfigValueRequest
	getResponse     *adminservice.GetDynamicConfigValueResponse
	getOptions      []grpc.CallOption
	describeRequest *adminservice.DescribeDynamicConfigSettingRequest
}

func (c *dynamicConfigAdminClient) DumpDynamicConfigValues(
	_ context.Context,
	_ *adminservice.DumpDynamicConfigValuesRequest,
	options ...grpc.CallOption,
) (*adminservice.DumpDynamicConfigValuesResponse, error) {
	c.dumpCalled = true
	c.dumpOptions = options
	if c.dumpError != nil {
		return nil, c.dumpError
	}
	return &adminservice.DumpDynamicConfigValuesResponse{
		Values: []byte(`frontend.workflowtimeskippingenabled:
  - constraints:
      namespace: A
    value: true
`),
	}, nil
}

func (c *dynamicConfigAdminClient) GetDynamicConfigValue(
	_ context.Context,
	request *adminservice.GetDynamicConfigValueRequest,
	options ...grpc.CallOption,
) (*adminservice.GetDynamicConfigValueResponse, error) {
	c.request = request
	c.getOptions = options
	if c.getResponse != nil {
		return c.getResponse, nil
	}
	return &adminservice.GetDynamicConfigValueResponse{Value: []byte("true")}, nil
}

func (c *dynamicConfigAdminClient) DescribeDynamicConfigSetting(
	_ context.Context,
	request *adminservice.DescribeDynamicConfigSettingRequest,
	_ ...grpc.CallOption,
) (*adminservice.DescribeDynamicConfigSettingResponse, error) {
	c.describeRequest = request
	return &adminservice.DescribeDynamicConfigSettingResponse{
		Key:                   request.GetKey(),
		ValueType:             "float64",
		ConstraintDescription: "[]Constraints{{Namespace: namespace, TaskQueueName: taskQueue, TaskQueueType: taskQueueType}, {}}",
	}, nil
}

type dynamicConfigClientFactory struct {
	ClientFactory
	adminClient adminservice.AdminServiceClient
}

func (f dynamicConfigClientFactory) AdminClient(*cli.Context) adminservice.AdminServiceClient {
	return f.adminClient
}

func TestGetDynamicConfigValue(t *testing.T) {
	adminClient := &dynamicConfigAdminClient{}
	var output bytes.Buffer
	var stderr bytes.Buffer
	app := NewCliApp(func(params *Params) {
		params.ClientFactory = dynamicConfigClientFactory{adminClient: adminClient}
		params.Writer = &output
		params.ErrWriter = &stderr
	})

	err := app.Run([]string{
		"tdbg",
		"dc", "get",
		"--key", "frontend.WorkflowTimeSkippingEnabled",
		"--constraints", `{"namespace":"A"}`,
	})
	require.NoError(t, err)
	require.Equal(t, "frontend.WorkflowTimeSkippingEnabled", adminClient.request.GetKey())
	require.JSONEq(t, `{"namespace":"A"}`, adminClient.request.GetConstraints())
	require.False(t, adminClient.request.GetIncludeConstrainedValues())
	require.Equal(t, "true\n", output.String())
	require.Equal(t, dynamicConfigNotesOutput(dynamicConfigResolutionNote, dynamicConfigGetNote), stderr.String())
}

func TestGetDynamicConfigValuePersistenceDynamicRateLimitingParams(t *testing.T) {
	value, err := dynamicconfig.MarshalValueYAML(dynamicconfig.DefaultDynamicRateLimitingParams)
	require.NoError(t, err)

	adminClient := &dynamicConfigAdminClient{
		getResponse: &adminservice.GetDynamicConfigValueResponse{Value: value},
	}
	var output bytes.Buffer
	var stderr bytes.Buffer
	app := NewCliApp(func(params *Params) {
		params.ClientFactory = dynamicConfigClientFactory{adminClient: adminClient}
		params.Writer = &output
		params.ErrWriter = &stderr
	})

	err = app.Run([]string{
		"tdbg",
		"dc", "get",
		"-k", "frontend.persistenceDynamicRateLimitingParams",
	})
	require.NoError(t, err)
	require.Equal(t, "frontend.persistenceDynamicRateLimitingParams", adminClient.request.GetKey())
	require.Equal(t, dynamicConfigNotesOutput(dynamicConfigResolutionNote), stderr.String())
	requireYAMLEq(t, `
		enabled: false
		refreshinterval: 10s
		latencythreshold: 0
		errorthreshold: 0
		ratebackoffstepsize: 0.3
		rateincreasestepsize: 0.1
		ratemultimin: 0.8
		ratemultimax: 1
	`, output.String())
}

func TestGetDynamicConfigValueInvalidConstraints(t *testing.T) {
	adminClient := &dynamicConfigAdminClient{}
	app := NewCliApp(func(params *Params) {
		params.ClientFactory = dynamicConfigClientFactory{adminClient: adminClient}
	})
	app.ExitErrHandler = func(*cli.Context, error) {}

	err := app.Run([]string{
		"tdbg",
		"dc", "get",
		"--key", "frontend.WorkflowTimeSkippingEnabled",
		"--constraints", `{shardId: one}`,
	})
	require.ErrorContains(t, err, "invalid dynamic config constraints")
	require.Nil(t, adminClient.request)
}

func TestGetDynamicConfigValueVerbose(t *testing.T) {
	adminClient := &dynamicConfigAdminClient{}
	adminClient.getResponse = &adminservice.GetDynamicConfigValueResponse{
		Value:                 []byte("true"),
		ConstraintDescription: "[]Constraints{{Namespace: namespace}, {}}",
		ConstrainedValues: []byte(`
- constraints:
    namespace: A
  value: true
- constraints:
    namespace: B
  value: false
- constraints: {}
  value: false
`),
	}
	var output bytes.Buffer
	var stderr bytes.Buffer
	app := NewCliApp(func(params *Params) {
		params.ClientFactory = dynamicConfigClientFactory{adminClient: adminClient}
		params.Writer = &output
		params.ErrWriter = &stderr
	})

	err := app.Run([]string{
		"tdbg",
		"dc", "get",
		"-k", "frontend.WorkflowTimeSkippingEnabled",
		"-c", `{"namespace":"A"}`,
		"-v",
	})
	require.NoError(t, err)
	require.True(t, adminClient.request.GetIncludeConstrainedValues())
	require.Equal(t, []grpc.CallOption{grpc.MaxCallRecvMsgSize(dynamicConfigMaxReceiveSize)}, adminClient.getOptions)
	require.Equal(t, dynamicConfigNotesOutput(dynamicConfigConstraintAliasNote, dynamicConfigResolutionNote, dynamicConfigGetNote), stderr.String())
	requireYAMLEq(t, `
		key: frontend.WorkflowTimeSkippingEnabled
		queryConstraints:
		  namespace: A
		constraintDescription: '[]Constraints{{Namespace: namespace}, {}}'
		effectiveValue: true
		constrainedValues:
		  - constraints:
		      namespace: A
		    value: true
		  - constraints:
		      namespace: B
		    value: false
		  - constraints: {}
		    value: false
	`, output.String())
}

func TestGetDynamicConfigValueVerboseWithoutConstraints(t *testing.T) {
	adminClient := &dynamicConfigAdminClient{
		getResponse: &adminservice.GetDynamicConfigValueResponse{
			Value:                 []byte("true"),
			ConstraintDescription: "[]Constraints{{}}",
			ConstrainedValues:     []byte("[]"),
		},
	}
	var output bytes.Buffer
	var stderr bytes.Buffer
	app := NewCliApp(func(params *Params) {
		params.ClientFactory = dynamicConfigClientFactory{adminClient: adminClient}
		params.Writer = &output
		params.ErrWriter = &stderr
	})

	err := app.Run([]string{
		"tdbg",
		"dc", "get",
		"-k", "frontend.persistenceDynamicRateLimitingParams",
		"-v",
	})
	require.NoError(t, err)
	require.Equal(t, dynamicConfigNotesOutput(dynamicConfigConstraintAliasNote, dynamicConfigResolutionNote), stderr.String())
	require.Contains(t, output.String(), "effectiveValue: true")
}

func TestFormatVerboseDynamicConfigValue(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		value string
	}{
		{name: "trailing blank lines", value: "line\n\n"},
		{name: "leading spaces", value: "  first line\nsecond line"},
		{name: "indented lines and trailing blank lines", value: "  first line\n  second line\n\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			effectiveValue, err := yaml.Marshal(tt.value)
			require.NoError(t, err)
			output, err := formatVerboseDynamicConfigValue("test.string", `{"namespace":"namespace-a"}`, &adminservice.GetDynamicConfigValueResponse{
				Value:             effectiveValue,
				ConstrainedValues: []byte("[]\n"),
			})
			require.NoError(t, err)
			var decoded struct {
				EffectiveValue string `yaml:"effectiveValue"`
			}
			require.NoError(t, yaml.Unmarshal([]byte(output), &decoded))
			require.Equal(t, tt.value, decoded.EffectiveValue)
		})
	}
}

func TestFormatVerboseDynamicConfigValueJSONConstraints(t *testing.T) {
	t.Parallel()

	output, err := formatVerboseDynamicConfigValue("test.key", `{"namespace":"\uD83D\uDE00","shardId":2147483647}`, &adminservice.GetDynamicConfigValueResponse{
		Value:             []byte("true\n"),
		ConstrainedValues: []byte("[]\n"),
	})
	require.NoError(t, err)

	var decoded struct {
		QueryConstraints map[string]any `yaml:"queryConstraints"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(output), &decoded))
	require.Equal(t, map[string]any{"namespace": "😀", "shardId": 2147483647}, decoded.QueryConstraints)
}

func TestFormatVerboseDynamicConfigValueSingleEntryCollections(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		value string
		want  any
	}{
		{name: "sequence", value: "- experiment\n", want: []any{"experiment"}},
		{name: "mapping", value: "foo: bar\n", want: map[string]any{"foo": "bar"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			output, err := formatVerboseDynamicConfigValue("test.key", "{}", &adminservice.GetDynamicConfigValueResponse{
				Value:             []byte(tt.value),
				ConstrainedValues: []byte("[]\n"),
			})
			require.NoError(t, err)
			var decoded struct {
				EffectiveValue any `yaml:"effectiveValue"`
			}
			require.NoError(t, yaml.Unmarshal([]byte(output), &decoded))
			require.Equal(t, tt.want, decoded.EffectiveValue)
		})
	}
}

func TestDescribeDynamicConfigSetting(t *testing.T) {
	adminClient := &dynamicConfigAdminClient{}
	var output bytes.Buffer
	var stderr bytes.Buffer
	app := NewCliApp(func(params *Params) {
		params.ClientFactory = dynamicConfigClientFactory{adminClient: adminClient}
		params.Writer = &output
		params.ErrWriter = &stderr
	})

	err := app.Run([]string{
		"tdbg",
		"dc", "describe",
		"-k", "admin.matchingNamespaceTaskqueueToPartitionDispatchRate",
	})
	require.NoError(t, err)
	require.Equal(t, "admin.matchingNamespaceTaskqueueToPartitionDispatchRate", adminClient.describeRequest.GetKey())
	requireYAMLEq(t, `
		key: admin.matchingNamespaceTaskqueueToPartitionDispatchRate
		valueType: float64
		constraintDescription: '[]Constraints{{Namespace: namespace, TaskQueueName: taskQueue, taskType: taskQueueType}, {}}'
	`, output.String())
	require.Equal(t, dynamicConfigNotesOutput(dynamicConfigConstraintAliasNote), stderr.String())
}

func TestFormatConstraintDescriptionForYAML(t *testing.T) {
	require.Equal(t,
		"[]Constraints{{taskType: taskQueueType}, {historyTaskType: taskType}, {ChasmTaskType: chasmTaskType}, {taskType: existingTaskQueueType}, {historyTaskType: existingTaskType}, {Namespace: namespace}}",
		formatConstraintDescriptionForYAML(
			"[]Constraints{{TaskQueueType: taskQueueType}, {TaskType: taskType}, {ChasmTaskType: chasmTaskType}, {taskType: existingTaskQueueType}, {historyTaskType: existingTaskType}, {Namespace: namespace}}",
		),
	)
}

func TestFormatConstraintDescriptionForYAMLDoesNotMixConstraintNames(t *testing.T) {
	constraints := dynamicconfig.Constraints{
		Namespace:     "namespace",
		NamespaceID:   "namespace-id",
		TaskQueueName: "task-queue",
		Destination:   "destination",
		ChasmTaskType: "chasm-task-type",
		TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		ShardID:       7,
		TaskType:      enumsspb.TASK_TYPE_TRANSFER_WORKFLOW_TASK,
	}

	require.Equal(t,
		"{Namespace:namespace NamespaceID:namespace-id TaskQueueName:task-queue Destination:destination ChasmTaskType:chasm-task-type taskType:Workflow ShardID:7 historyTaskType:TransferWorkflowTask}",
		formatConstraintDescriptionForYAML(fmt.Sprintf("%+v", constraints)),
	)
}

func dynamicConfigNotesOutput(notes ...string) string {
	return "\n" + strings.Join(notes, "\n") + "\n\n"
}

func TestDynamicConfigHelpShowsAliasUsage(t *testing.T) {
	for _, args := range [][]string{
		{"tdbg", "dc", "--help"},
		{"tdbg", "dc", "get", "--help"},
		{"tdbg", "dc", "describe", "--help"},
		{"tdbg", "dc", "dump", "--help"},
	} {
		t.Run(strings.Join(args[1:], " "), func(t *testing.T) {
			var output bytes.Buffer
			app := NewCliApp(func(params *Params) {
				params.Writer = &output
			})

			err := app.Run(args)
			require.NoError(t, err)
			require.Contains(t, output.String(), "tdbg dynamic-config")
			require.Contains(t, output.String(), "tdbg dc")
		})
	}
}

//parallelize:ignore CLI apps share mutable flag definitions.
func TestDumpDynamicConfigValues(t *testing.T) {

	for _, name := range []string{"stdout", "file"} {
		t.Run(name, func(t *testing.T) {
			adminClient := &dynamicConfigAdminClient{}
			var stdout bytes.Buffer
			var stderr bytes.Buffer
			app := NewCliApp(func(params *Params) {
				params.ClientFactory = dynamicConfigClientFactory{adminClient: adminClient}
				params.Writer = &stdout
				params.ErrWriter = &stderr
			})

			args := []string{"tdbg", "dc", "dump"}
			var filename string
			if name == "file" {
				filename = filepath.Join(t.TempDir(), "dynamic-config.yaml")
				args = append(args, "--output-filename", filename)
			}
			require.NoError(t, app.Run(args))
			require.True(t, adminClient.dumpCalled)
			require.Len(t, adminClient.dumpOptions, 1)
			maxReceiveSize, ok := adminClient.dumpOptions[0].(grpc.MaxRecvMsgSizeCallOption)
			require.True(t, ok)
			require.Equal(t, dynamicConfigMaxReceiveSize, maxReceiveSize.MaxRecvMsgSize)
			require.Equal(t, dynamicConfigDumpNote+"\n", stderr.String())

			contents := stdout.Bytes()
			if filename != "" {
				require.Empty(t, stdout.String())
				var err error
				contents, err = os.ReadFile(filename)
				require.NoError(t, err)
			}
			loadedValues := dynamicconfig.LoadYamlFile(contents)
			require.Empty(t, loadedValues.Errors)
			require.Equal(t, []dynamicconfig.ConstrainedValue{{
				Constraints: dynamicconfig.Constraints{Namespace: "A"},
				Value:       true,
			}}, loadedValues.Map[dynamicconfig.MakeKey("frontend.workflowtimeskippingenabled")])
		})
	}
}

//parallelize:ignore CLI apps share mutable flag definitions.
func TestDumpDynamicConfigValuesReturnsServerError(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "dynamic-config.yaml")
	adminClient := &dynamicConfigAdminClient{
		dumpError: status.Error(
			codes.Internal,
			`unable to encode dynamic config values: dynamic config key "invalid" constrained value at index 0: cannot marshal type: chan struct {}`,
		),
	}
	app := NewCliApp(func(params *Params) {
		params.ClientFactory = dynamicConfigClientFactory{adminClient: adminClient}
	})
	app.ExitErrHandler = func(*cli.Context, error) {}

	err := app.Run([]string{"tdbg", "dc", "dump", "--output-filename", filename})
	require.EqualError(
		t,
		err,
		`unable to dump dynamic config values: rpc error: code = Internal desc = unable to encode dynamic config values: dynamic config key "invalid" constrained value at index 0: cannot marshal type: chan struct {}`,
	)
	require.NoFileExists(t, filename)
}

func TestDynamicConfigDumpHelp(t *testing.T) {
	var output bytes.Buffer
	app := NewCliApp(func(params *Params) {
		params.Writer = &output
	})

	err := app.Run([]string{"tdbg", "dc", "dump", "--help"})
	require.NoError(t, err)
	require.Contains(t, output.String(), "Dump all configured dynamic config values")
	require.Contains(t, output.String(), "tdbg dynamic-config dump [command options]")
	require.Contains(t, output.String(), "tdbg dc dump [command options]")
	require.Contains(t, output.String(), "--output-filename")
}

func requireYAMLEq(t *testing.T, expected string, actual string) {
	t.Helper()
	var expectedValue any
	require.NoError(t, yaml.Unmarshal([]byte(strings.ReplaceAll(expected, "\t", "")), &expectedValue))
	var actualValue any
	require.NoError(t, yaml.Unmarshal([]byte(actual), &actualValue))
	require.Equal(t, expectedValue, actualValue)
}
