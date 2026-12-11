package tdbg

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc"
)

type listClusterMembersClient struct {
	adminservice.AdminServiceClient
	requests []*adminservice.ListClusterMembersRequest
}

func (c *listClusterMembersClient) AdminClient(*cli.Context) adminservice.AdminServiceClient {
	return c
}

func (c *listClusterMembersClient) WorkflowClient(*cli.Context) workflowservice.WorkflowServiceClient {
	panic("unimplemented")
}

func (c *listClusterMembersClient) ListClusterMembers(
	_ context.Context,
	request *adminservice.ListClusterMembersRequest,
	_ ...grpc.CallOption,
) (*adminservice.ListClusterMembersResponse, error) {
	c.requests = append(c.requests, request)
	return &adminservice.ListClusterMembersResponse{}, nil
}

func TestAdminListClusterMembersHeartbeatedWithin(t *testing.T) {
	testCases := []struct {
		name     string
		args     []string
		expected time.Duration
	}{
		{
			name:     "default",
			expected: 15 * time.Minute,
		},
		{
			name:     "time range",
			args:     []string{"--heartbeated-within", "2h"},
			expected: 2 * time.Hour,
		},
		{
			name:     "empty disables the filter",
			args:     []string{"--heartbeated-within", ""},
			expected: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client := &listClusterMembersClient{}
			app := NewCliApp(func(params *Params) {
				params.ClientFactory = client
				params.Writer = io.Discard
			})

			err := app.Run(append([]string{"tdbg", "membership", "list-db"}, tc.args...))
			require.NoError(t, err)
			require.Len(t, client.requests, 1)
			require.Equal(t, tc.expected, client.requests[0].GetLastHeartbeatWithin().AsDuration())
		})
	}
}

func TestAdminListClusterMembersRole(t *testing.T) {
	testCases := []struct {
		name        string
		args        []string
		expected    enumsspb.ClusterMemberRole
		expectedErr string
	}{
		{name: "default", expected: enumsspb.CLUSTER_MEMBER_ROLE_UNSPECIFIED},
		{name: "all", args: []string{"--role", "all"}, expected: enumsspb.CLUSTER_MEMBER_ROLE_UNSPECIFIED},
		{name: "frontend", args: []string{"--role", "frontend"}, expected: enumsspb.CLUSTER_MEMBER_ROLE_FRONTEND},
		{name: "history", args: []string{"--role", "history"}, expected: enumsspb.CLUSTER_MEMBER_ROLE_HISTORY},
		{name: "matching", args: []string{"--role", "matching"}, expected: enumsspb.CLUSTER_MEMBER_ROLE_MATCHING},
		{name: "worker case-insensitive", args: []string{"--role", "Worker"}, expected: enumsspb.CLUSTER_MEMBER_ROLE_WORKER},
		{name: "unknown", args: []string{"--role", "bogus"}, expectedErr: "bogus"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client := &listClusterMembersClient{}
			app := NewCliApp(func(params *Params) {
				params.ClientFactory = client
				params.Writer = io.Discard
				params.ErrWriter = io.Discard
			})
			app.ExitErrHandler = func(*cli.Context, error) {}

			err := app.Run(append([]string{"tdbg", "membership", "list-db"}, tc.args...))
			if tc.expectedErr != "" {
				require.ErrorContains(t, err, tc.expectedErr)
				require.Empty(t, client.requests)
				return
			}
			require.NoError(t, err)
			require.Len(t, client.requests, 1)
			require.Equal(t, tc.expected, client.requests[0].GetRole())
		})
	}
}

type deleteWorkflowClient struct {
	adminservice.AdminServiceClient
	requests []*adminservice.DeleteWorkflowExecutionRequest
}

func (c *deleteWorkflowClient) AdminClient(*cli.Context) adminservice.AdminServiceClient {
	return c
}

func (c *deleteWorkflowClient) WorkflowClient(*cli.Context) workflowservice.WorkflowServiceClient {
	panic("unimplemented")
}

func (c *deleteWorkflowClient) DeleteWorkflowExecution(
	_ context.Context,
	request *adminservice.DeleteWorkflowExecutionRequest,
	_ ...grpc.CallOption,
) (*adminservice.DeleteWorkflowExecutionResponse, error) {
	c.requests = append(c.requests, request)
	return &adminservice.DeleteWorkflowExecutionResponse{}, nil
}

func TestAdminDeleteWorkflowNamespace(t *testing.T) {
	testCases := []struct {
		name              string
		args              []string
		expectedNamespace string
		expectedID        string
	}{
		{
			name:       "namespace ID omits the default name",
			args:       []string{"workflow", "delete", "--namespace-id", "my-id"},
			expectedID: "my-id",
		},
		{
			name:              "namespace name and ID",
			args:              []string{"--namespace", "my-ns", "workflow", "delete", "--namespace-id", "my-id"},
			expectedNamespace: "my-ns",
			expectedID:        "my-id",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client := &deleteWorkflowClient{}
			app := NewCliApp(func(params *Params) {
				params.ClientFactory = client
				params.Writer = io.Discard
			})

			args := append([]string{"tdbg", "--yes"}, tc.args...)
			err := app.Run(append(args, "--workflow-id", "wf-id"))
			require.NoError(t, err)
			require.Len(t, client.requests, 1)
			require.Equal(t, tc.expectedNamespace, client.requests[0].GetNamespace())
			require.Equal(t, tc.expectedID, client.requests[0].GetNamespaceId())
		})
	}
}

func TestGetCategory(t *testing.T) {
	cat101 := tasks.NewCategory(101, tasks.CategoryTypeImmediate, "CategoryName")

	registry := tasks.NewDefaultTaskCategoryRegistry()
	registry.AddCategory(cat101)

	testCases := []struct {
		name        string
		input       string
		expectedCat tasks.Category
		expectedErr string
	}{
		{
			name:        "same case",
			input:       "CategoryName",
			expectedCat: cat101,
		},
		{
			name:        "different case",
			input:       "cAtEgOrYnAmE",
			expectedCat: cat101,
		},
		{
			name:        "not found",
			input:       "random",
			expectedErr: "unknown task category \"random\"",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s := require.New(t)
			cat, err := getCategory(registry, tc.input)
			if tc.expectedErr == "" {
				s.NoError(err)
				s.Equal(tc.expectedCat, cat)
			} else {
				s.ErrorContains(err, tc.expectedErr)
			}
		})
	}
}
