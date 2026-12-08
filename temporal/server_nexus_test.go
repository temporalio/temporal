package temporal_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/testvars"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestNexusOverInternalFrontendMTLS(t *testing.T) {
	// Not parallel: this branch's setTestPorts assigns fixed service ports.
	cfg := loadConfig(t)
	frontendTLS, frontendClientTLS := testServerTLSProfile(t)
	internodeTLS, _ := testServerTLSProfile(t)
	cfg.Global.TLS.Frontend = frontendTLS
	cfg.Global.TLS.Internode = internodeTLS
	frontend := string(primitives.FrontendService)
	frontendService := cfg.Services[frontend]
	// The SDK uses regular frontend gRPC. Both server-to-server HTTP calls must use internal frontend.
	frontendService.RPC.HTTPPort = 0
	cfg.Services[frontend] = frontendService
	frontendAddress := fmt.Sprintf("127.0.0.1:%d", frontendService.RPC.GRPCPort)
	clusterName := cfg.ClusterMetadata.CurrentClusterName
	clusterInfo := cfg.ClusterMetadata.ClusterInformation[clusterName]
	clusterInfo.RPCAddress = frontendAddress
	clusterInfo.HTTPAddress = ""
	cfg.ClusterMetadata.ClusterInformation[clusterName] = clusterInfo
	startInternalFrontendTestServer(t, cfg)

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	tv := testvars.New(t)
	callerNamespace := tv.NamespaceName().String()
	handlerNamespace := callerNamespace + "-handler"
	callerQueue := tv.TaskQueue().Name
	handlerQueue := tv.WithTaskQueueNumber(1).TaskQueue().Name
	handlerID := tv.WorkflowID()
	endpoint := "endpoint-" + uuid.NewString()
	operation := tv.Operation()
	finishSignal := tv.SignalName()
	newClient := func(namespace string) client.Client {
		c, err := client.DialContext(ctx, client.Options{
			HostPort: frontendAddress, Namespace: namespace,
			ConnectionOptions: client.ConnectionOptions{TLS: frontendClientTLS.Clone()},
		})
		require.NoError(t, err)
		t.Cleanup(c.Close)
		return c
	}
	callerClient := newClient(callerNamespace)
	for _, namespace := range []string{callerNamespace, handlerNamespace} {
		_, err := callerClient.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
			Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		})
		require.NoError(t, err)
	}
	handlerClient := newClient(handlerNamespace)
	_, err := callerClient.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpoint,
			Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{
				Namespace: handlerNamespace, TaskQueue: handlerQueue,
			}}},
		},
	})
	require.NoError(t, err)

	handler := func(ctx workflow.Context, input string) (string, error) {
		workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, nil)
		return "echo:" + input, nil
	}
	service := nexus.NewService(tv.Service())
	service.MustRegister(temporalnexus.NewWorkflowRunOperation(operation, handler,
		func(context.Context, string, nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: handlerID, TaskQueue: handlerQueue}, nil
		}))
	handlerWorker := worker.New(handlerClient, handlerQueue, worker.Options{})
	handlerWorker.RegisterNexusService(service)
	handlerWorker.RegisterWorkflow(handler)
	require.NoError(t, handlerWorker.Start())
	t.Cleanup(handlerWorker.Stop)

	caller := func(ctx workflow.Context, input string) (string, error) {
		future := workflow.NewNexusClient(endpoint, service.Name).ExecuteOperation(ctx, operation, input, workflow.NexusOperationOptions{
			ScheduleToCloseTimeout: 30 * time.Second,
		})
		var result string
		err := future.Get(ctx, &result)
		return result, err
	}
	callerWorker := worker.New(callerClient, callerQueue, worker.Options{})
	callerWorker.RegisterWorkflow(caller)
	require.NoError(t, callerWorker.Start())
	t.Cleanup(callerWorker.Stop)

	run, err := callerClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: callerQueue}, caller, "internal-https")
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		description, err := callerClient.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		require.NoError(c, err)
		pending := description.GetPendingNexusOperations()
		require.Len(c, pending, 1)
		require.Equal(c, enumspb.PENDING_NEXUS_OPERATION_STATE_STARTED, pending[0].GetState())
	}, 15*time.Second, 100*time.Millisecond)

	require.NoError(t, handlerClient.SignalWorkflow(ctx, handlerID, "", finishSignal, nil))
	var result string
	require.NoError(t, run.Get(ctx, &result))
	require.Equal(t, "echo:internal-https", result)
}
