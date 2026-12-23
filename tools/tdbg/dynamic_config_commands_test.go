package tdbg

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type dynamicConfigAdminClient struct {
	adminservice.AdminServiceClient
	dumpCalled  bool
	dumpOptions []grpc.CallOption
	dumpError   error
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

type dynamicConfigClientFactory struct {
	ClientFactory
	adminClient adminservice.AdminServiceClient
}

func (f dynamicConfigClientFactory) AdminClient(*cli.Context) adminservice.AdminServiceClient {
	return f.adminClient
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
