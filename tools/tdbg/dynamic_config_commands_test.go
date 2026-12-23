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
	require.Contains(t, stderr.String(), dynamicConfigConstraintAliasNote)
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

			args := []string{"tdbg", "dc", "dump-configured"}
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
			`unable to encode dynamic config values: cannot marshal type: chan struct {}`,
		),
	}
	app := NewCliApp(func(params *Params) {
		params.ClientFactory = dynamicConfigClientFactory{adminClient: adminClient}
	})
	app.ExitErrHandler = func(*cli.Context, error) {}

	err := app.Run([]string{"tdbg", "dc", "dump-configured", "--output-filename", filename})
	require.EqualError(
		t,
		err,
		`unable to dump dynamic config values: rpc error: code = Internal desc = unable to encode dynamic config values: cannot marshal type: chan struct {}`,
	)
	require.NoFileExists(t, filename)
}

func TestDynamicConfigDumpHelp(t *testing.T) {
	var output bytes.Buffer
	app := NewCliApp(func(params *Params) {
		params.Writer = &output
	})

	err := app.Run([]string{"tdbg", "dc", "dump-configured", "--help"})
	require.NoError(t, err)
	require.Contains(t, output.String(), "Dump all configured dynamic config values")
	require.Contains(t, output.String(), "tdbg dynamic-config dump-configured [command options]")
	require.Contains(t, output.String(), "tdbg dc dump-configured [command options]")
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
