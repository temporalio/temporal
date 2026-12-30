package tdbg_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm/lib/all"
	"go.temporal.io/server/chasm/lib/workercontroller"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence/serialization"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type wciDescribeClient struct {
	adminservice.AdminServiceClient
	req   *adminservice.DescribeMutableStateRequest
	nodes map[string]*persistencespb.ChasmNode
	err   error
}

func (c *wciDescribeClient) DescribeMutableState(_ context.Context, req *adminservice.DescribeMutableStateRequest, _ ...grpc.CallOption) (*adminservice.DescribeMutableStateResponse, error) {
	c.req = req
	if c.err != nil {
		return nil, c.err
	}
	return &adminservice.DescribeMutableStateResponse{DatabaseMutableState: &persistencespb.WorkflowMutableState{ChasmNodes: c.nodes}}, nil
}

// wciNodes encodes a WCI's root and one group as history stores them, with a poll timer on the root.
func wciNodes(t *testing.T, nextPoll time.Time) map[string]*persistencespb.ChasmNode {
	t.Helper()
	registry, err := all.NewNilRegistry(log.NewNoopLogger())
	require.NoError(t, err)
	config, err := json.Marshal(map[string]any{"arn": "arn:aws:lambda:fn"})
	require.NoError(t, err)
	root := &workercontrollerpb.WorkerControllerInstanceState{
		DeploymentName: "dep", BuildId: "b1", Status: workercontrollerpb.WCI_STATUS_RUNNING,
		NextPollTime:     timestamppb.New(nextPoll),
		ValidationStatus: &workercontrollerpb.ValidationStatus{Result: workercontrollerpb.VALIDATION_RESULT_FAILED, ErrMessage: "bad role"},
		ScalingGroupSpecs: map[string]*workercontrollerpb.ScalingGroupSpec{"g": {
			Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "aws-lambda", Config: &commonpb.Payload{
				Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: config,
			}},
			Scaling: &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: "no-sync"},
		}},
	}
	group := &workercontrollerpb.ScalingGroupState{
		Id: "g", Status: workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, DesiredSize: 3, AppliedSize: -1, Attempt: 2,
		LastFailure: &failurepb.Failure{Message: "throttled by provider"},
	}
	component := func(fqn string, state proto.Message, tasks ...*persistencespb.ChasmComponentAttributes_Task) *persistencespb.ChasmNode {
		id, ok := registry.ComponentIDByFqn(fqn)
		require.True(t, ok, fqn)
		data, err := serialization.Encode(state)
		require.NoError(t, err)
		return &persistencespb.ChasmNode{
			Metadata: &persistencespb.ChasmNodeMetadata{Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
				ComponentAttributes: &persistencespb.ChasmComponentAttributes{TypeId: id, SideEffectTasks: tasks},
			}},
			Data: data,
		}
	}
	pollID, ok := registry.TaskIDFor(&workercontrollerpb.MetricsPollTimerTask{})
	require.True(t, ok)
	return map[string]*persistencespb.ChasmNode{
		"":                component("workercontroller.controller", root, &persistencespb.ChasmComponentAttributes_Task{TypeId: pollID, ScheduledTime: timestamppb.New(nextPoll)}),
		"ScalingGroups/g": component("workercontroller.scaling_group", group),
		"Visibility":      {Metadata: &persistencespb.ChasmNodeMetadata{}},
	}
}

func TestDescribeWorkerControllerInstance(t *testing.T) {
	nextPoll := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	admin := &wciDescribeClient{nodes: wciNodes(t, nextPoll)}
	stdout, _, err := runMigrate(t, migrateClientFactory{admin: admin}, "-n", "my-ns", "wc", "describe", "--deployment-name", "dep", "--build-id", "b1", "--verbose")
	require.NoError(t, err)
	require.Equal(t, workercontroller.Archetype, admin.req.GetArchetype())
	require.Contains(t, admin.req.GetExecution().GetWorkflowId(), "dep")
	for _, want := range []string{
		"my-ns", "dep:b1", "Running", "Failed", "bad role",
		nextPoll.Format(time.RFC3339) + " (in ",
		"BackingOff", "unknown", "aws-lambda", "no-sync",
		"throttled by provider",
		"workercontroller.metricsPollTimer",
		`{"arn":"arn:aws:lambda:fn"}`,
	} {
		require.Contains(t, stdout, want)
	}
	require.NotContains(t, stdout, "Unspecified", "unset enums are blank")
}

func TestDescribeWorkerControllerInstanceJSON(t *testing.T) {
	admin := &wciDescribeClient{nodes: wciNodes(t, time.Now())}
	stdout, _, err := runMigrate(t, migrateClientFactory{admin: admin}, "-n", "my-ns", "wc", "describe", "--deployment-name", "dep", "--build-id", "b1", "--print-json")
	require.NoError(t, err)
	var out struct {
		Root   map[string]any   `json:"root"`
		Groups []map[string]any `json:"groups"`
		Tasks  []map[string]any `json:"tasks"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &out))
	require.Equal(t, "dep", out.Root["deploymentName"])
	require.Len(t, out.Groups, 1)
	require.Len(t, out.Tasks, 1)
}

func TestDescribeWorkerControllerInstanceNotCHASM(t *testing.T) {
	_, _, err := runMigrate(t, migrateClientFactory{admin: &wciDescribeClient{err: serviceerror.NewNotFound("missing")}},
		"-n", "my-ns", "wc", "describe", "--deployment-name", "dep", "--build-id", "b1")
	require.ErrorContains(t, err, "may be workflow-backed")

	_, _, err = runMigrate(t, migrateClientFactory{admin: &wciDescribeClient{nodes: map[string]*persistencespb.ChasmNode{}}},
		"-n", "my-ns", "wc", "describe", "--deployment-name", "dep", "--build-id", "b1")
	require.ErrorContains(t, err, "not CHASM-backed")
}
