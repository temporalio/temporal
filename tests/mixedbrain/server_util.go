package mixedbrain

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The main test owns the process except while its chaos goroutine is running.
type serverProcess struct {
	ctx     context.Context
	name    string
	binary  string
	env     []string
	logFile *os.File
	cancel  context.CancelFunc
	exited  <-chan error
}

func startServerProcess(t *testing.T, name, binary, logPath string, env []string) *serverProcess {
	t.Helper()

	file, err := os.Create(logPath)
	require.NoError(t, err)
	process := &serverProcess{ctx: t.Context(), name: name, binary: binary, env: env, logFile: file}
	t.Cleanup(func() {
		if err := process.stop(); err != nil {
			t.Error(err)
		}
		_ = file.Close()
	})
	require.NoError(t, process.start(), "start %s server", name)
	return process
}

func (p *serverProcess) start() error {
	ctx, cancel := context.WithCancel(p.ctx)
	cmd := exec.CommandContext(ctx, p.binary, "--allow-no-auth", "start")
	cmd.Env = p.env
	cmd.Stdout = p.logFile
	cmd.Stderr = p.logFile
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 15 * time.Second

	if err := cmd.Start(); err != nil {
		cancel()
		return err
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	p.cancel = cancel
	p.exited = exited
	return nil
}

func (p *serverProcess) stop() error {
	if p.exited == nil {
		return nil
	}
	defer p.cancel()
	exited := p.exited
	p.exited = nil

	var err error
	select {
	case err = <-exited:
		if p.ctx.Err() == nil {
			return fmt.Errorf("%s server exited unexpectedly: %v (logs: %s)", p.name, err, p.logFile.Name())
		}
	default:
		p.cancel()
		err = <-exited
	}
	if err == nil || errors.Is(err, context.Canceled) {
		return nil
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		if status, ok := exitErr.Sys().(syscall.WaitStatus); ok && status.Signal() == syscall.SIGTERM {
			return nil
		}
	}
	return fmt.Errorf("stop %s server: %w (logs: %s)", p.name, err, p.logFile.Name())
}

func (p *serverProcess) restart() error {
	if err := p.stop(); err != nil {
		return err
	}
	return p.start()
}

func registerNamespace(t *testing.T, conn *grpc.ClientConn, namespace string) {
	t.Helper()

	client := workflowservice.NewWorkflowServiceClient(conn)

	require.Eventually(t, func() bool {
		_, err := client.RegisterNamespace(t.Context(), &workflowservice.RegisterNamespaceRequest{
			Namespace:                        namespace,
			WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		})
		if err == nil {
			return true
		}
		st, ok := status.FromError(err)
		return ok && st.Code() == codes.AlreadyExists
	}, retryTimeout, time.Second, "failed to register namespace %s", namespace)
}

func createNexusEndpoint(t *testing.T, conn *grpc.ClientConn, endpointName, namespace, taskQueue string) {
	t.Helper()

	client := operatorservice.NewOperatorServiceClient(conn)

	require.Eventually(t, func() bool {
		_, err := client.CreateNexusEndpoint(t.Context(), &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpointName,
				Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_Worker_{
						Worker: &nexuspb.EndpointTarget_Worker{
							Namespace: namespace,
							TaskQueue: taskQueue,
						},
					},
				},
			},
		})
		if err == nil {
			return true
		}
		st, ok := status.FromError(err)
		return ok && st.Code() == codes.AlreadyExists
	}, retryTimeout, time.Second, "failed to create nexus endpoint %s", endpointName)
}

// waitForClusterFormation waits until the server sees every membership port in the cluster.
func waitForClusterFormation(t *testing.T, conn *grpc.ClientConn, timeout time.Duration, servers ...portSet) {
	t.Helper()
	require.NoError(t, waitForClusterFormationErr(t.Context(), conn, timeout, servers...))
}

func waitForClusterFormationErr(ctx context.Context, conn *grpc.ClientConn, timeout time.Duration, servers ...portSet) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	client := adminservice.NewAdminServiceClient(conn)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		if clusterFormed(ctx, client, servers) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for cluster formation: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func clusterFormed(ctx context.Context, client adminservice.AdminServiceClient, servers []portSet) bool {
	resp, err := client.DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
	if err != nil {
		return false
	}
	seen := make(map[int]bool)
	for _, member := range resp.GetMembershipInfo().GetReachableMembers() {
		_, portStr, err := net.SplitHostPort(member)
		if err != nil {
			continue
		}
		port, err := strconv.Atoi(portStr)
		if err == nil {
			seen[port] = true
		}
	}
	for _, server := range servers {
		for _, port := range []int{
			server.frontendMembership, server.historyMembership,
			server.matchingMembership, server.workerMembership,
		} {
			if !seen[port] {
				return false
			}
		}
	}
	return true
}

func requireServerAlive(t *testing.T, name, address string) {
	t.Helper()

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	_, err = adminservice.NewAdminServiceClient(conn).DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
	require.NoError(t, err, "%s server is not reachable", name)
}
