package proxy

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	apiproxy "go.temporal.io/api/proxy"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type chasmSuite struct {
	parallelsuite.Suite[*chasmSuite]
}

func TestChasmSuite(t *testing.T) {
	parallelsuite.Run(t, &chasmSuite{})
}

// Registered CHASM IDs used by the tests. They are pinned by chasmComponents in
// chasm_schema_gen.go.
const (
	activityArchetypeID       uint32 = 3332429922
	workflowArchetypeID       uint32 = 2918170192
	nexusOperationComponentID uint32 = 131748067
)

func encodeProto(t *testing.T, m proto.Message) *commonpb.DataBlob {
	t.Helper()
	blob, err := serialization.EncodeWithEncoding(m, enumspb.ENCODING_TYPE_PROTO3)
	require.NoError(t, err)
	return blob
}

func decodeProto[T proto.Message](t *testing.T, blob *commonpb.DataBlob, m T) T {
	t.Helper()
	require.NoError(t, serialization.Decode(blob, m))
	return m
}

func componentNode(t *testing.T, typeID uint32, data proto.Message) *persistencespb.ChasmNode {
	t.Helper()
	return &persistencespb.ChasmNode{
		Metadata: &persistencespb.ChasmNodeMetadata{
			Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
				ComponentAttributes: &persistencespb.ChasmComponentAttributes{TypeId: typeID},
			},
		},
		Data: encodeProto(t, data),
	}
}

func dataNode(t *testing.T, data proto.Message) *persistencespb.ChasmNode {
	t.Helper()
	return &persistencespb.ChasmNode{
		Metadata: &persistencespb.ChasmNodeMetadata{
			Attributes: &persistencespb.ChasmNodeMetadata_DataAttributes{
				DataAttributes: &persistencespb.ChasmDataAttributes{},
			},
		},
		Data: encodeProto(t, data),
	}
}

func payloadsOf(data ...string) *commonpb.Payloads {
	ps := &commonpb.Payloads{}
	for _, d := range data {
		ps.Payloads = append(ps.Payloads, &commonpb.Payload{Data: []byte(d)})
	}
	return ps
}

func snapshotTask(archetypeID uint32, nodes map[string]*persistencespb.ChasmNode) *replicationspb.SyncVersionedTransitionTaskAttributes {
	return &replicationspb.SyncVersionedTransitionTaskAttributes{
		ArchetypeId: archetypeID,
		VersionedTransitionArtifact: &replicationspb.VersionedTransitionArtifact{
			StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateSnapshotAttributes{
				SyncWorkflowStateSnapshotAttributes: &replicationspb.SyncWorkflowStateSnapshotAttributes{
					State: &persistencespb.WorkflowMutableState{ChasmNodes: nodes},
				},
			},
		},
	}
}

func mutationTask(archetypeID uint32, nodes map[string]*persistencespb.ChasmNode) *replicationspb.SyncVersionedTransitionTaskAttributes {
	return &replicationspb.SyncVersionedTransitionTaskAttributes{
		ArchetypeId: archetypeID,
		VersionedTransitionArtifact: &replicationspb.VersionedTransitionArtifact{
			StateAttributes: &replicationspb.VersionedTransitionArtifact_SyncWorkflowStateMutationAttributes{
				SyncWorkflowStateMutationAttributes: &replicationspb.SyncWorkflowStateMutationAttributes{
					StateMutation: &persistencespb.WorkflowMutableStateMutation{UpdatedChasmNodes: nodes},
				},
			},
		},
	}
}

func mutationNodes(task *replicationspb.SyncVersionedTransitionTaskAttributes) map[string]*persistencespb.ChasmNode {
	return task.GetVersionedTransitionArtifact().GetSyncWorkflowStateMutationAttributes().GetStateMutation().GetUpdatedChasmNodes()
}

// operationRequestDataPath is the encoded path of a workflow's Nexus operation RequestData node:
// the Operations map, key "op1", field RequestData.
const operationRequestDataPath = "Operations#op1$RequestData"

func (s *chasmSuite) TestChasmDataNodeWithoutParent() {
	task := mutationTask(workflowArchetypeID, map[string]*persistencespb.ChasmNode{
		operationRequestDataPath: dataNode(s.T(), &nexusoperationpb.OperationRequestData{Input: &commonpb.Payload{Data: []byte("in")}}),
	})

	var r recorder
	s.NoError(Visit(context.Background(), task, r.options()))
	s.Equal([]string{"in"}, r.payloads)
	s.Empty(r.opaque)
}

// The server reads archetype_id 0 on a replication task as the workflow archetype, for tasks
// written before archetypes existed.
func (s *chasmSuite) TestChasmZeroArchetypeIsWorkflow() {
	task := mutationTask(0, map[string]*persistencespb.ChasmNode{
		operationRequestDataPath: dataNode(s.T(), &nexusoperationpb.OperationRequestData{Input: &commonpb.Payload{Data: []byte("in")}}),
	})

	var r recorder
	s.NoError(Visit(context.Background(), task, r.options()))
	s.Equal([]string{"in"}, r.payloads)
	s.Empty(r.opaque)
}

func (s *chasmSuite) TestChasmDataNodeUnresolvable() {
	requestData := dataNode(s.T(), &nexusoperationpb.OperationRequestData{Input: &commonpb.Payload{Data: []byte("in")}})
	original := proto.Clone(requestData.GetData())
	// The activity archetype has no Operations field, so the data node's owner can't be found.
	task := mutationTask(activityArchetypeID, map[string]*persistencespb.ChasmNode{
		operationRequestDataPath: requestData,
		"Operations#op2": componentNode(s.T(), nexusOperationComponentID, &nexusoperationpb.OperationState{
			LastAttemptFailure: &failurepb.Failure{Message: "op2 failed"},
		}),
	})

	var r recorder
	s.NoError(Visit(context.Background(), task, r.options()))
	s.Equal([]string{
		"VersionedTransitionArtifact/SyncWorkflowStateMutationAttributes/StateMutation/UpdatedChasmNodes[" +
			operationRequestDataPath + "]/Data",
	}, r.opaque)
	s.Empty(r.payloads)
	s.Equal([]string{"op2 failed"}, r.failures)
	s.True(proto.Equal(original, mutationNodes(task)[operationRequestDataPath].GetData()))
}

func (s *chasmSuite) TestChasmUnknownComponentType() {
	node := componentNode(s.T(), 12345, &activitypb.ActivityRequestData{Input: payloadsOf("in")})
	original := proto.Clone(node.GetData())
	task := mutationTask(0, map[string]*persistencespb.ChasmNode{"Unknown": node})

	var r recorder
	s.NoError(Visit(context.Background(), task, r.options()))
	s.Equal([]string{
		"VersionedTransitionArtifact/SyncWorkflowStateMutationAttributes/StateMutation/UpdatedChasmNodes[Unknown]/Data",
	}, r.opaque)
	s.Empty(r.payloads)
	s.True(proto.Equal(original, mutationNodes(task)["Unknown"].GetData()))
}

func (s *chasmSuite) TestChasmUnknownFields() {
	requestData := dataNode(s.T(), &activitypb.ActivityRequestData{Input: payloadsOf("in")})
	requestData.Data.Data = protowire.AppendVarint(protowire.AppendTag(requestData.Data.Data, 999, protowire.VarintType), 7)
	task := snapshotTask(activityArchetypeID, map[string]*persistencespb.ChasmNode{
		"":            componentNode(s.T(), activityArchetypeID, &activitypb.ActivityState{}),
		"RequestData": requestData,
	})

	var r recorder
	s.NoError(Visit(context.Background(), task, r.options()))
	s.Equal([]string{
		"VersionedTransitionArtifact/SyncWorkflowStateSnapshotAttributes/State/ChasmNodes[RequestData]/Data",
	}, r.opaque)
	s.Equal([]string{"in"}, r.payloads)

	// The unknown field survives re-encoding.
	nodes := task.GetVersionedTransitionArtifact().GetSyncWorkflowStateSnapshotAttributes().GetState().GetChasmNodes()
	got := decodeProto(s.T(), nodes["RequestData"].GetData(), &activitypb.ActivityRequestData{})
	s.NotEmpty(got.ProtoReflect().GetUnknown())
}

// registerPayloadTask registers a task type whose data holds payloads, for the duration of the
// test. No task registered by the server carries a payload today, but task data is visited like
// any other CHASM data, so a future one would be.
func registerPayloadTask(t *testing.T) uint32 {
	t.Helper()
	const id uint32 = 4000000001
	require.NotContains(t, chasmTasks, id)
	chasmTasks[id] = func() proto.Message { return &activitypb.ActivityRequestData{} }
	t.Cleanup(func() { delete(chasmTasks, id) })
	return id
}

// Sequential: registerPayloadTask changes chasmTasks, which every visit reads.
func (s *chasmSuite) TestChasmTaskData(parallelsuite.Sequential) {
	taskType := registerPayloadTask(s.T())
	root := componentNode(s.T(), activityArchetypeID, &activitypb.ActivityState{})
	root.GetMetadata().GetComponentAttributes().PureTasks = []*persistencespb.ChasmComponentAttributes_Task{
		{TypeId: taskType, Data: encodeProto(s.T(), &activitypb.ActivityRequestData{Input: payloadsOf("task")})},
	}
	task := snapshotTask(activityArchetypeID, map[string]*persistencespb.ChasmNode{"": root})

	var r recorder
	s.NoError(Visit(context.Background(), task, r.options()))
	s.Equal([]string{"task"}, r.payloads)
	s.Empty(r.opaque)

	s.NoError(Visit(context.Background(), task, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque}))
	pure := root.GetMetadata().GetComponentAttributes().GetPureTasks()[0]
	got := decodeProto(s.T(), pure.GetData(), &activitypb.ActivityRequestData{})
	s.Equal("xtask", string(got.GetInput().GetPayloads()[0].GetData()))
}

// Sequential: registerPayloadTask changes chasmTasks, which every visit reads.
func (s *chasmSuite) TestChasmTaskInfoData(parallelsuite.Sequential) {
	taskType := registerPayloadTask(s.T())
	info := &persistencespb.TimerTaskInfo{
		TaskDetails: &persistencespb.TimerTaskInfo_ChasmTaskInfo{
			ChasmTaskInfo: &persistencespb.ChasmTaskInfo{
				TypeId: taskType,
				Data:   encodeProto(s.T(), &activitypb.ActivityRequestData{Input: payloadsOf("task")}),
			},
		},
	}

	var r recorder
	s.NoError(Visit(context.Background(), info, r.options()))
	s.Equal([]string{"task"}, r.payloads)
	s.Empty(r.opaque)

	s.NoError(Visit(context.Background(), info, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque}))
	got := decodeProto(s.T(), info.GetChasmTaskInfo().GetData(), &activitypb.ActivityRequestData{})
	s.Equal("xtask", string(got.GetInput().GetPayloads()[0].GetData()))
}

func (s *chasmSuite) TestChasmTaskInfoRegisteredType() {
	// The data of a registered task type decodes, so it doesn't go to Opaque, and survives
	// re-encoding.
	info := &persistencespb.TimerTaskInfo{
		TaskDetails: &persistencespb.TimerTaskInfo_ChasmTaskInfo{
			ChasmTaskInfo: &persistencespb.ChasmTaskInfo{
				TypeId: 2628039524,
				Data:   encodeProto(s.T(), &activitypb.ActivityDispatchTask{Stamp: 3}),
			},
		},
	}

	var r recorder
	s.NoError(Visit(context.Background(), info, r.options()))
	s.Empty(r.opaque)
	got := decodeProto(s.T(), info.GetChasmTaskInfo().GetData(), &activitypb.ActivityDispatchTask{})
	s.Equal(int32(3), got.GetStamp())
}

// Sequential: registerPayloadTask changes chasmTasks, which every visit reads.
func (s *chasmSuite) TestChasmNodeMetadata(parallelsuite.Sequential) {
	taskType := registerPayloadTask(s.T())
	root := componentNode(s.T(), activityArchetypeID, &activitypb.ActivityState{})
	attrs := root.GetMetadata().GetComponentAttributes()
	attrs.UserMetadata = &sdkpb.UserMetadata{Summary: &commonpb.Payload{Data: []byte("summary")}}
	attrs.SideEffectTasks = []*persistencespb.ChasmComponentAttributes_Task{
		{TypeId: taskType, Data: encodeProto(s.T(), &activitypb.ActivityRequestData{Input: payloadsOf("task")})},
	}
	task := snapshotTask(activityArchetypeID, map[string]*persistencespb.ChasmNode{"": root})

	var r recorder
	s.NoError(Visit(context.Background(), task, r.options()))
	// Task data is decoded by its type once, not also walked as part of the metadata.
	s.ElementsMatch([]string{"summary", "task"}, r.payloads)
	s.Empty(r.opaque)

	s.NoError(Visit(context.Background(), task, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque}))
	s.Equal("xsummary", string(attrs.GetUserMetadata().GetSummary().GetData()))
	got := decodeProto(s.T(), attrs.GetSideEffectTasks()[0].GetData(), &activitypb.ActivityRequestData{})
	s.Equal("xtask", string(got.GetInput().GetPayloads()[0].GetData()))
}

func (s *chasmSuite) TestIdentityVisitorPreservesMessage() {
	root := componentNode(s.T(), activityArchetypeID, &activitypb.ActivityState{ActivityType: &commonpb.ActivityType{Name: "act"}})
	root.GetMetadata().GetComponentAttributes().UserMetadata = &sdkpb.UserMetadata{
		Summary: &commonpb.Payload{Data: []byte("summary")},
	}
	unknown := componentNode(s.T(), 12345, &activitypb.ActivityRequestData{Input: payloadsOf("unknown")})
	// Map fields marshal in random order, so re-encoding this node would likely change its bytes.
	headers := map[string]string{}
	for _, k := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		headers[k] = "v" + k
	}
	operationData := dataNode(s.T(), &nexusoperationpb.OperationRequestData{
		Input:       &commonpb.Payload{Data: []byte("op")},
		NexusHeader: headers,
	})
	resp := &adminservice.GetReplicationMessagesResponse{
		ShardMessages: map[int32]*replicationspb.ReplicationMessages{
			1: {
				ReplicationTasks: []*replicationspb.ReplicationTask{
					{
						Attributes: &replicationspb.ReplicationTask_HistoryTaskAttributes{
							HistoryTaskAttributes: &replicationspb.HistoryTaskAttributes{
								Events: encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "a")),
							},
						},
					},
					{
						Attributes: &replicationspb.ReplicationTask_SyncVersionedTransitionTaskAttributes{
							SyncVersionedTransitionTaskAttributes: snapshotTask(activityArchetypeID, map[string]*persistencespb.ChasmNode{
								"":            root,
								"RequestData": dataNode(s.T(), &activitypb.ActivityRequestData{Input: payloadsOf("in")}),
								"Unknown":     unknown,
							}),
						},
					},
					{
						Attributes: &replicationspb.ReplicationTask_SyncVersionedTransitionTaskAttributes{
							SyncVersionedTransitionTaskAttributes: mutationTask(workflowArchetypeID, map[string]*persistencespb.ChasmNode{
								operationRequestDataPath: operationData,
							}),
						},
					},
				},
			},
		},
	}
	want := proto.Clone(resp)
	tasks := resp.GetShardMessages()[1].GetReplicationTasks()
	eventBlob := tasks[0].GetHistoryTaskAttributes().GetEvents()
	wantEventBytes := bytes.Clone(eventBlob.GetData())
	wantOperationBytes := bytes.Clone(operationData.GetData().GetData())

	identity := &apiproxy.VisitPayloadsOptions{
		Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
			return ps, nil
		},
	}
	var visited int
	counting := &apiproxy.VisitPayloadsOptions{
		Visitor: func(ctx *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
			visited += len(ps)
			return identity.Visitor(ctx, ps)
		},
	}
	s.NoError(Visit(context.Background(), resp, VisitOptions{Payloads: counting, Opaque: noopOpaque}))
	// The event input, the summary, the RequestData input, and the operation input.
	s.Equal(4, visited)
	s.True(proto.Equal(want, resp), "got %v", resp)
	s.True(bytes.Equal(wantEventBytes, eventBlob.GetData()), "event blob bytes changed")
	s.True(bytes.Equal(wantOperationBytes, operationData.GetData().GetData()), "operation data bytes changed")
}

func (s *chasmSuite) TestChasmActivitySnapshot() {
	task := snapshotTask(activityArchetypeID, map[string]*persistencespb.ChasmNode{
		"":            componentNode(s.T(), activityArchetypeID, &activitypb.ActivityState{ActivityType: &commonpb.ActivityType{Name: "act"}}),
		"RequestData": dataNode(s.T(), &activitypb.ActivityRequestData{Input: payloadsOf("in")}),
	})

	var r recorder
	s.NoError(Visit(context.Background(), task, r.options()))
	s.Equal([]string{"in"}, r.payloads)
	s.Empty(r.opaque)

	// A rewriting visitor's change lands in the re-encoded node.
	s.NoError(Visit(context.Background(), task, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque}))
	nodes := task.GetVersionedTransitionArtifact().GetSyncWorkflowStateSnapshotAttributes().GetState().GetChasmNodes()
	got := decodeProto(s.T(), nodes["RequestData"].GetData(), &activitypb.ActivityRequestData{})
	s.Equal("xin", string(got.GetInput().GetPayloads()[0].GetData()))
	root := decodeProto(s.T(), nodes[""].GetData(), &activitypb.ActivityState{})
	s.Equal("act", root.GetActivityType().GetName())
}
