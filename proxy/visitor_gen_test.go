package proxy

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	apiproxy "go.temporal.io/api/proxy"
	"go.temporal.io/server/api/adminservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
)

// recorder collects what a visit saw.
type recorder struct {
	payloads []string
	failures []string
	opaque   []string
}

func (r *recorder) options() VisitOptions {
	return VisitOptions{
		Payloads: &apiproxy.VisitPayloadsOptions{
			Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
				for _, p := range ps {
					r.payloads = append(r.payloads, string(p.GetData()))
				}
				return ps, nil
			},
		},
		Failures: &apiproxy.VisitFailuresOptions{
			Visitor: func(_ *apiproxy.VisitFailuresContext, f *failurepb.Failure) error {
				r.failures = append(r.failures, f.GetMessage())
				return nil
			},
		},
		Opaque: func(_ context.Context, p string, _ []byte) error {
			r.opaque = append(r.opaque, p)
			return nil
		},
	}
}

func TestVisit_ReplicationTaskSyncActivityPayloads(t *testing.T) {
	resp := &adminservice.GetReplicationMessagesResponse{
		ShardMessages: map[int32]*replicationspb.ReplicationMessages{
			3: {
				ReplicationTasks: []*replicationspb.ReplicationTask{{
					Attributes: &replicationspb.ReplicationTask_SyncActivityTaskAttributes{
						SyncActivityTaskAttributes: &replicationspb.SyncActivityTaskAttributes{
							Details:     &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("details")}}},
							LastFailure: &failurepb.Failure{Message: "last"},
						},
					},
				}},
			},
		},
	}

	var r recorder
	require.NoError(t, Visit(context.Background(), resp, r.options()))
	require.Equal(t, []string{"details"}, r.payloads)
	require.Equal(t, []string{"last"}, r.failures)
}

func TestVisit_Int64KeyedMap(t *testing.T) {
	resp := &adminservice.DescribeMutableStateResponse{
		DatabaseMutableState: &persistencespb.WorkflowMutableState{
			ActivityInfos: map[int64]*persistencespb.ActivityInfo{
				5: {RetryLastFailure: &failurepb.Failure{Message: "retry"}},
			},
		},
	}

	var r recorder
	require.NoError(t, Visit(context.Background(), resp, r.options()))
	require.Equal(t, []string{"retry"}, r.failures)
}

func TestVisit_HistoryTaskBlobIsOpaque(t *testing.T) {
	resp := &adminservice.GetDLQTasksResponse{
		DlqTasks: []*commonspb.HistoryDLQTask{
			{Payload: &commonspb.HistoryTask{Blob: &commonpb.DataBlob{Data: []byte("task")}}},
			{Payload: &commonspb.HistoryTask{Blob: &commonpb.DataBlob{Data: []byte("task")}}},
		},
	}

	var r recorder
	require.NoError(t, Visit(context.Background(), resp, r.options()))
	// Both tasks are reported, so the visit continued past the first opaque blob.
	require.Equal(t, []string{"DlqTasks[0]/Payload/Blob", "DlqTasks[1]/Payload/Blob"}, r.opaque)
}

func TestVisit_HSMStateIsOpaque(t *testing.T) {
	resp := &adminservice.DescribeMutableStateResponse{
		DatabaseMutableState: &persistencespb.WorkflowMutableState{
			ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
				SubStateMachinesByType: map[string]*persistencespb.StateMachineMap{
					"callback": {
						MachinesById: map[string]*persistencespb.StateMachineNode{
							"cb1": {Data: []byte("hsm state")},
						},
					},
				},
			},
		},
	}

	var r recorder
	require.NoError(t, Visit(context.Background(), resp, r.options()))
	require.Equal(t, []string{
		"DatabaseMutableState/ExecutionInfo/SubStateMachinesByType[callback]/MachinesById[cb1]/Data",
	}, r.opaque)
}

func TestVisit_HSMMutationStateIsOpaque(t *testing.T) {
	attrs := &replicationspb.SyncWorkflowStateMutationAttributes{
		StateMutation: &persistencespb.WorkflowMutableStateMutation{
			UpdatedSubStateMachines: []*persistencespb.WorkflowMutableStateMutation_StateMachineNodeMutation{
				{Data: []byte("hsm state")},
			},
		},
	}

	var r recorder
	require.NoError(t, Visit(context.Background(), attrs, r.options()))
	require.Equal(t, []string{"StateMutation/UpdatedSubStateMachines[0]/Data"}, r.opaque)
}

func TestVisit_HSMTaskDataIsOpaque(t *testing.T) {
	resp := &adminservice.DescribeMutableStateResponse{
		DatabaseMutableState: &persistencespb.WorkflowMutableState{
			ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
				StateMachineTimers: []*persistencespb.StateMachineTimerGroup{
					{Infos: []*persistencespb.StateMachineTaskInfo{{Data: []byte("hsm task")}}},
				},
			},
		},
	}

	var r recorder
	require.NoError(t, Visit(context.Background(), resp, r.options()))
	require.Equal(t, []string{
		"DatabaseMutableState/ExecutionInfo/StateMachineTimers[0]/Infos[0]/Data",
	}, r.opaque)
}

func TestVisit_ImportTokenIsOpaque(t *testing.T) {
	var r recorder
	req := &adminservice.ImportWorkflowExecutionRequest{Token: []byte("state")}
	require.NoError(t, Visit(context.Background(), req, r.options()))
	resp := &adminservice.ImportWorkflowExecutionResponse{Token: []byte("state")}
	require.NoError(t, Visit(context.Background(), resp, r.options()))
	require.Equal(t, []string{"Token", "Token"}, r.opaque)
}

func TestVisit_SkipSearchAttributesInternal(t *testing.T) {
	info := &persistencespb.WorkflowExecutionInfo{
		SearchAttributes: map[string]*commonpb.Payload{"CustomKeyword": {Data: []byte("sa")}},
		Memo:             map[string]*commonpb.Payload{"note": {Data: []byte("memo")}},
	}

	var r recorder
	opts := r.options()
	opts.Payloads.SkipSearchAttributes = true
	require.NoError(t, Visit(context.Background(), info, opts))
	require.Equal(t, []string{"memo"}, r.payloads)
}

func TestVisit_InternalPayloadParent(t *testing.T) {
	info := &persistencespb.WorkflowExecutionInfo{
		Memo: map[string]*commonpb.Payload{"note": {Data: []byte("memo")}},
	}

	var parents []proto.Message
	opts := VisitOptions{
		Payloads: &apiproxy.VisitPayloadsOptions{
			Visitor: func(vctx *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
				parents = append(parents, vctx.Parent)
				return ps, nil
			},
		},
		Opaque: func(context.Context, string, []byte) error { return nil },
	}
	require.NoError(t, Visit(context.Background(), info, opts))
	require.Len(t, parents, 1)
	require.Same(t, info, parents[0])
}

func TestVisit_UntypedBytesAreOpaque(t *testing.T) {
	var r recorder
	msgs := []proto.Message{
		&adminservice.ImportWorkflowExecutionRequest{Token: []byte("mutable state")},
		&adminservice.ImportWorkflowExecutionResponse{Token: []byte("mutable state")},
		&adminservice.ListExecutionsResponse{NextPageToken: []byte("sort values")},
		&adminservice.ApplyNamespaceMutationRequest{
			NamespaceTaskPayload:    []byte("namespace"),
			ShadowLegacyTaskPayload: []byte("namespace"),
		},
		&persistencespb.WorkflowExecutionInfo{PersistenceMetadata: []byte("metadata")},
	}
	for _, m := range msgs {
		require.NoError(t, Visit(context.Background(), m, r.options()))
	}
	require.Equal(t, []string{
		"Token",
		"Token",
		"NextPageToken",
		"NamespaceTaskPayload",
		"ShadowLegacyTaskPayload",
		"PersistenceMetadata",
	}, r.opaque)
}
