package historydlq

import (
	"bytes"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	commonspb "go.temporal.io/server/api/common/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestSegmentNamespace(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		namespaceID string
	}{
		{"empty", ""},
		{"user namespace", "user-namespace"},
		{"namespace name instead of ID", "temporal-system"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
			ctx := newSegmentContext(&now)
			key := ctx.ExecutionKey()
			key.NamespaceID = tc.namespaceID
			ctx.HandleExecutionKey = func() chasm.ExecutionKey { return key }
			segment, err := NewSegment(ctx, testEnqueueRequest().Queue)
			require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			require.Nil(t, segment)
		})
	}
}

func TestSegmentNamespaceAccess(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"append", "read", "delete"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
			ctx := newSegmentContext(&now)
			req := testEnqueueRequest()
			segment, err := NewSegment(ctx, req.Queue)
			require.NoError(t, err)
			refResult, err := segment.Append(ctx, req)
			ref := refResult.MessageID
			require.NoError(t, err)
			before := proto.Clone(segment.SegmentState)
			wrongCtx := newSegmentContext(&now)
			key := ctx.ExecutionKey()
			key.NamespaceID = "user-namespace"
			wrongCtx.HandleExecutionKey = func() chasm.ExecutionKey { return key }
			switch operation {
			case "append":
				_, err = segment.Append(wrongCtx, req)
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			case "read":
				_, err = segment.ReadEntry(wrongCtx, testSegmentRef(ctx), ref)
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
			case "delete":
				err = segment.DeleteEntry(wrongCtx, testSegmentRef(ctx), ref)
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
			default:
				t.Fatalf("unknown operation %q", operation)
			}
			protorequire.ProtoEqual(t, before, segment.SegmentState)
			require.Len(t, segment.Entries, 1)
			stored, err := segment.ReadEntry(ctx, testSegmentRef(ctx), ref)
			require.NoError(t, err)
			require.NotNil(t, stored.Task)
			protorequire.ProtoEqual(t, req.Task, stored.Task)
		})
	}
}

func TestSegmentQueueIdentity(t *testing.T) {
	t.Parallel()
	req := testEnqueueRequest()
	segmentID, err := SegmentBusinessID(req.Queue)
	require.NoError(t, err)
	retryID, err := SegmentBusinessID(req.Queue)
	require.NoError(t, err)
	require.Equal(t, segmentID, retryID)

	changedQueue := req.Queue
	changedQueue.TargetCluster = "other-target"
	otherID, err := SegmentBusinessID(changedQueue)
	require.NoError(t, err)
	require.NotEqual(t, segmentID, otherID)

	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	require.Equal(t, req.Queue.CategoryID, segment.GetQueue().GetTaskCategory())
	require.Equal(t, req.Queue.SourceCluster, segment.GetQueue().GetSourceCluster())
	require.Equal(t, req.Queue.TargetCluster, segment.GetQueue().GetTargetCluster())
	require.Empty(t, segment.Entries)
	require.Equal(t, firstMessageID, segment.GetNextMessageId())
	require.Equal(t, []chasm.SearchAttributeKeyValue{
		categorySearchAttribute.Value(int64(req.Queue.CategoryID)),
		sourceSearchAttribute.Value(req.Queue.SourceCluster),
		minMessageIDSearchAttribute.Value(-1),
	}, segment.SearchAttributes(ctx))
	require.IsType(t, &emptypb.Empty{}, segment.Memo(ctx))
}

func TestSegmentAppendDistinctEntries(t *testing.T) {
	t.Parallel()
	for _, encoding := range []enumspb.EncodingType{enumspb.ENCODING_TYPE_PROTO3, enumspb.ENCODING_TYPE_JSON} {
		t.Run(encoding.String(), func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 5, 12, 0, 0, 123, time.UTC)
			ctx := newSegmentContext(&now)
			first := testEnqueueRequest()
			first.Task.Blob.EncodingType = encoding
			segment, err := NewSegment(ctx, first.Queue)
			require.NoError(t, err)
			firstRefResult, err := segment.Append(ctx, first)
			firstRef := firstRefResult.MessageID
			require.NoError(t, err)
			second := testEnqueueRequest()
			second.Task.Blob.EncodingType = encoding
			secondRefResult, err := segment.Append(ctx, second)
			secondRef := secondRefResult.MessageID
			require.NoError(t, err)

			require.Equal(t, firstMessageID, firstRef)
			require.Equal(t, firstRef+1, secondRef)
			require.Len(t, segment.Entries, 2)
			require.Equal(t, minMessageIDSearchAttribute.Value(min(firstRef, secondRef)), segment.SearchAttributes(ctx)[2])

			stored, err := segment.ReadEntry(ctx, testSegmentRef(ctx), secondRef)
			require.NoError(t, err)
			require.Equal(t, secondRef, stored.MessageID)
			require.NotNil(t, stored.Task)
			protorequire.ProtoEqual(t, second.Task, stored.Task)
			second.Task.Blob.Data[0] = 'x'
			stored.Task.Blob.Data[0] = 'y'
			again, err := segment.ReadEntry(ctx, testSegmentRef(ctx), secondRef)
			require.NoError(t, err)
			require.Equal(t, []byte("task payload"), again.Task.Blob.Data)
		})
	}
}

func TestSegmentAppendSameTaskTwice(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	first, err := segment.Append(ctx, req)
	require.NoError(t, err)
	second, err := segment.Append(ctx, req)
	require.NoError(t, err)
	require.Equal(t, first.MessageID+1, second.MessageID)
	require.Len(t, segment.Entries, 2)
	for _, ref := range []int64{first.MessageID, second.MessageID} {
		stored, err := segment.ReadEntry(ctx, testSegmentRef(ctx), ref)
		require.NoError(t, err)
		protorequire.ProtoEqual(t, req.Task, stored.Task)
	}
}

func TestSegmentRetryAfterResolution(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	acceptedResult, err := segment.Append(ctx, req)
	accepted := acceptedResult.MessageID
	require.NoError(t, err)
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), accepted))
	retryResult, err := segment.Append(ctx, req)
	retry := retryResult.MessageID
	require.NoError(t, err)
	require.Equal(t, accepted+1, retry)
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), accepted))
	stored, err := segment.ReadEntry(ctx, testSegmentRef(ctx), retry)
	require.NoError(t, err)
	protorequire.ProtoEqual(t, req.Task, stored.Task)
}

func TestSegmentDeleteOneEntry(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	first := testEnqueueRequest()
	second := testEnqueueRequest()
	segment, err := NewSegment(ctx, first.Queue)
	require.NoError(t, err)
	firstRefResult, err := segment.Append(ctx, first)
	firstRef := firstRefResult.MessageID
	require.NoError(t, err)
	secondRefResult, err := segment.Append(ctx, second)
	secondRef := secondRefResult.MessageID
	require.NoError(t, err)

	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), firstRef))
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), firstRef))
	_, err = segment.ReadEntry(ctx, testSegmentRef(ctx), firstRef)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	require.NotContains(t, segment.Entries, firstRef)
	pending, err := segment.ReadEntry(ctx, testSegmentRef(ctx), secondRef)
	require.NoError(t, err)
	require.NotNil(t, pending.Task)
}

func TestSegmentReferenceValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*SegmentRef, *int64)
	}{
		{"business ID", func(segment *SegmentRef, _ *int64) { segment.BusinessID = "other-segment" }},
		{"run ID", func(segment *SegmentRef, _ *int64) { segment.RunID = "replacement-run" }},
		{"segment queue", func(segment *SegmentRef, _ *int64) { segment.Queue.TargetCluster = "other-target" }},
		{"unknown message ID", func(_ *SegmentRef, ref *int64) { *ref++ }},
		{"negative message ID", func(_ *SegmentRef, ref *int64) { *ref = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
			ctx := newSegmentContext(&now)
			req := testEnqueueRequest()
			segment, err := NewSegment(ctx, req.Queue)
			require.NoError(t, err)
			result, err := segment.Append(ctx, req)
			require.NoError(t, err)
			segmentRef := testSegmentRef(ctx)
			invalidSegment, invalidMessage := segmentRef, result.MessageID
			tc.change(&invalidSegment, &invalidMessage)
			before := proto.Clone(segment.SegmentState)
			_, readErr := segment.ReadEntry(ctx, invalidSegment, invalidMessage)
			deleteErr := segment.DeleteEntry(ctx, invalidSegment, invalidMessage)
			switch tc.name {
			case "business ID", "run ID":
				require.ErrorAs(t, readErr, new(*serviceerror.NotFound))
				require.ErrorAs(t, deleteErr, new(*serviceerror.NotFound))
			case "segment queue":
				require.ErrorAs(t, readErr, new(*serviceerror.FailedPrecondition))
				require.ErrorAs(t, deleteErr, new(*serviceerror.FailedPrecondition))
			case "unknown message ID":
				require.ErrorAs(t, readErr, new(*serviceerror.NotFound))
				require.NoError(t, deleteErr)
			case "negative message ID":
				require.ErrorAs(t, readErr, new(*serviceerror.InvalidArgument))
				require.ErrorAs(t, deleteErr, new(*serviceerror.InvalidArgument))
			default:
				t.Fatalf("unknown case %q", tc.name)
			}
			protorequire.ProtoEqual(t, before, segment.SegmentState)
			stored, err := segment.ReadEntry(ctx, segmentRef, result.MessageID)
			require.NoError(t, err)
			protorequire.ProtoEqual(t, req.Task, stored.Task)
			require.Equal(t, result.MessageID, stored.MessageID)
		})
	}
}

func TestSegmentPersistence(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 123, time.UTC)
	registry := chasm.NewRegistry(log.NewTestLogger())
	require.NoError(t, registry.Register(&chasm.CoreLibrary{}))
	require.NoError(t, registry.Register(NewNilLibrary()))
	backend := &chasm.MockNodeBackend{
		HandleNow: func() time.Time { return now },
		HandleGetWorkflowKey: func() definition.WorkflowKey {
			return definition.NewWorkflowKey(primitives.SystemNamespaceID, "segment-business", "segment-run")
		},
		HandleGetExecutionInfo:    func() *persistencespb.WorkflowExecutionInfo { return &persistencespb.WorkflowExecutionInfo{} },
		HandleGetCurrentVersion:   func() int64 { return 1 },
		HandleNextTransitionCount: func() int64 { return 1 },
	}
	root := chasm.NewEmptyTree(registry, backend, chasm.DefaultPathEncoder, log.NewTestLogger(), metrics.NoopMetricsHandler)
	ctx := chasm.NewMutableContext(t.Context(), root)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	refResult, err := segment.Append(ctx, req)
	ref := refResult.MessageID
	require.NoError(t, err)
	require.Equal(t, firstMessageID, ref)
	require.NoError(t, root.SetRootComponent(segment))
	reload := func() chasm.NodesMutation {
		wantState := proto.Clone(segment.SegmentState)
		mutation, err := root.CloseTransaction(t.Context(), true)
		require.NoError(t, err)
		nodes := root.Snapshot(nil).Nodes
		for path, node := range nodes {
			nodes[path] = proto.Clone(node).(*persistencespb.ChasmNode)
		}
		root, err = chasm.NewTreeFromDB(nodes, registry, backend, chasm.DefaultPathEncoder, log.NewTestLogger(), metrics.NoopMetricsHandler)
		require.NoError(t, err)
		now = now.Add(time.Hour)
		ctx = chasm.NewMutableContext(t.Context(), root)
		component, err := root.Component(ctx, chasm.ComponentRef{})
		require.NoError(t, err)
		segment = component.(*Segment)
		protorequire.ProtoEqual(t, wantState, segment.SegmentState)
		return mutation
	}
	checkStored := func(ref int64, wantTask *commonspb.HistoryTask) {
		stored, err := segment.ReadEntry(ctx, testSegmentRef(ctx), ref)
		require.NoError(t, err)
		protorequire.ProtoEqual(t, wantTask, stored.Task)
		require.Equal(t, ref, stored.MessageID)
	}
	reload()
	checkStored(ref, req.Task)
	second := testEnqueueRequest()
	second.Task.Blob.Data = []byte("second payload")
	secondRefResult, err := segment.Append(ctx, second)
	secondRef := secondRefResult.MessageID
	require.NoError(t, err)
	require.Equal(t, ref+1, secondRef)
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), ref))
	mutation := reload()
	require.Equal(t, map[string]struct{}{"Entries#10000000": {}}, mutation.DeletedNodes)
	require.NotContains(t, segment.Entries, ref)
	_, err = segment.ReadEntry(ctx, testSegmentRef(ctx), ref)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), ref))
	checkStored(secondRef, second.Task)
	againResult, err := segment.Append(ctx, req)
	again := againResult.MessageID
	require.NoError(t, err)
	require.Equal(t, secondRef+1, again)
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), secondRef))
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), again))
	reload()
	require.Equal(t, chasm.LifecycleStateRunning, segment.LifecycleState(ctx))
	require.Empty(t, segment.Entries)
	require.Equal(t, again+1, segment.GetNextMessageId())
	_, err = segment.ReadEntry(ctx, testSegmentRef(ctx), again)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
}

func TestSegmentDeleteDeletesEntry(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	emptyRetainedBytes := segment.GetRetainedBytes()
	refResult, err := segment.Append(ctx, req)
	ref := refResult.MessageID
	require.NoError(t, err)
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), ref))
	require.Empty(t, segment.Entries)
	require.Equal(t, emptyRetainedBytes, segment.GetRetainedBytes())
	require.Equal(t, minMessageIDSearchAttribute.Value(-1), segment.SearchAttributes(ctx)[2])
	require.Equal(t, chasm.LifecycleStateRunning, segment.LifecycleState(ctx))
	_, err = segment.ReadEntry(ctx, testSegmentRef(ctx), ref)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), ref))
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), ref))
	require.Equal(t, emptyRetainedBytes, segment.GetRetainedBytes())
}

func TestSegmentDeleteMissingEntryValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*SegmentRef, *int64)
	}{
		{"business ID", func(ref *SegmentRef, _ *int64) { ref.BusinessID = "other-segment" }},
		{"run ID", func(ref *SegmentRef, _ *int64) { ref.RunID = "other-run" }},
		{"queue", func(ref *SegmentRef, _ *int64) { ref.Queue.TargetCluster = "other-target" }},
		{"negative message ID", func(_ *SegmentRef, ref *int64) { *ref = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
			ctx := newSegmentContext(&now)
			req := testEnqueueRequest()
			segment, err := NewSegment(ctx, req.Queue)
			require.NoError(t, err)
			result, err := segment.Append(ctx, req)
			require.NoError(t, err)
			require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), result.MessageID))
			before := proto.Clone(segment.SegmentState)
			ref := result.MessageID
			segmentRef := testSegmentRef(ctx)
			tc.change(&segmentRef, &ref)
			err = segment.DeleteEntry(ctx, segmentRef, ref)
			switch tc.name {
			case "business ID", "run ID":
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
			case "queue":
				require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
			default:
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			}
			protorequire.ProtoEqual(t, before, segment.SegmentState)
			require.Empty(t, segment.Entries)
		})
	}
}

func TestSegmentRejectsOtherQueue(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	acceptedResult, err := segment.Append(ctx, req)
	accepted := acceptedResult.MessageID
	require.NoError(t, err)
	req.Queue.TargetCluster += "-other"
	before := proto.Clone(segment.SegmentState)
	refResult, err := segment.Append(ctx, req)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.Equal(t, int64(0), refResult.MessageID)
	protorequire.ProtoEqual(t, before, segment.SegmentState)
	require.Len(t, segment.Entries, 1)
	stored, err := segment.ReadEntry(ctx, testSegmentRef(ctx), accepted)
	require.NoError(t, err)
	require.NotNil(t, stored.Task)
}

func TestSegmentAdmissionBudget(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	first := testEnqueueRequest()
	first.Task.Blob.Data = bytes.Repeat([]byte{42}, 3<<20)
	segment, err := NewSegment(ctx, first.Queue)
	require.NoError(t, err)
	firstRefResult, err := segment.Append(ctx, first)
	firstRef := firstRefResult.MessageID
	require.NoError(t, err)
	before := proto.Clone(segment.SegmentState)
	second := testEnqueueRequest()
	second.Task.Blob.Data = bytes.Repeat([]byte{42}, 2<<20)
	_, err = segment.Append(ctx, second)
	require.ErrorAs(t, err, new(*serviceerror.ResourceExhausted))
	protorequire.ProtoEqual(t, before, segment.SegmentState)
	require.Len(t, segment.Entries, 1)
	otherShard := second
	otherShard.Task = proto.Clone(second.Task).(*commonspb.HistoryTask)
	otherShard.Task.ShardId++
	_, err = segment.Append(ctx, otherShard)
	require.ErrorAs(t, err, new(*serviceerror.ResourceExhausted))
	protorequire.ProtoEqual(t, before, segment.SegmentState)
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), firstRef))
	secondRefResult, err := segment.Append(ctx, second)
	secondRef := secondRefResult.MessageID
	require.NoError(t, err)
	stored, err := segment.ReadEntry(ctx, testSegmentRef(ctx), secondRef)
	require.NoError(t, err)
	protorequire.ProtoEqual(t, second.Task, stored.Task)
	before = proto.Clone(segment.SegmentState)
	first.Task.Blob.Data = bytes.Repeat([]byte{42}, 4<<20)
	_, err = segment.Append(ctx, first)
	require.ErrorAs(t, err, new(*serviceerror.ResourceExhausted))
	protorequire.ProtoEqual(t, before, segment.SegmentState)
	require.LessOrEqual(t, segment.GetRetainedBytes(), int64(4<<20))
}

func TestSegmentOversizedEntry(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	req.Task.Blob.Data = bytes.Repeat([]byte{42}, 4<<20)
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	before := proto.Clone(segment.SegmentState)
	_, err = segment.Append(ctx, req)
	require.ErrorAs(t, err, new(*serviceerror.ResourceExhausted))
	protorequire.ProtoEqual(t, before, segment.SegmentState)
	require.Empty(t, segment.Entries)
}

func newSegmentContext(now *time.Time) *chasm.MockMutableContext {
	return &chasm.MockMutableContext{MockContext: chasm.MockContext{
		HandleNow: func(chasm.Component) time.Time { return *now },
		HandleExecutionKey: func() chasm.ExecutionKey {
			return chasm.ExecutionKey{NamespaceID: primitives.SystemNamespaceID, BusinessID: "segment-business", RunID: "segment-run"}
		},
	}}
}

func TestSegmentEntryStoresSourceShard(t *testing.T) {
	t.Parallel()
	for _, shardID := range []int32{7, 42} {
		t.Run(fmt.Sprint(shardID), func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
			ctx := newSegmentContext(&now)
			req := testEnqueueRequest()
			req.Task.ShardId = shardID
			segment, err := NewSegment(ctx, req.Queue)
			require.NoError(t, err)
			result, err := segment.Append(ctx, req)
			require.NoError(t, err)
			stored, err := segment.ReadEntry(ctx, testSegmentRef(ctx), result.MessageID)
			require.NoError(t, err)
			require.Equal(t, shardID, stored.Task.GetShardId())
			segment.Entries[result.MessageID].Get(ctx).Blob = nil
			page, err := segment.ListEntries(ctx, ListEntriesRequest{
				Segment:               testSegmentRef(ctx),
				InclusiveMaxMessageID: math.MaxInt64, PageSize: 1,
			})
			require.NoError(t, err)
			require.Equal(t, EntryPage{MessageIDs: []int64{result.MessageID}}, page)
		})
	}
}

func TestSegmentRejectsInvalidTask(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*EnqueueRequest)
	}{
		{"nil task", func(req *EnqueueRequest) { req.Task = nil }},
		{"nil blob", func(req *EnqueueRequest) { req.Task.Blob = nil }},
		{"empty payload", func(req *EnqueueRequest) { req.Task.Blob.Data = nil }},
		{"unspecified encoding", func(req *EnqueueRequest) { req.Task.Blob.EncodingType = enumspb.ENCODING_TYPE_UNSPECIFIED }},
		{"unsupported encoding", func(req *EnqueueRequest) { req.Task.Blob.EncodingType = enumspb.EncodingType(100) }},
		{"missing source shard", func(req *EnqueueRequest) { req.Task.ShardId = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
			ctx := newSegmentContext(&now)
			req := testEnqueueRequest()
			segment, err := NewSegment(ctx, req.Queue)
			require.NoError(t, err)
			before := proto.Clone(segment.SegmentState)
			tc.change(&req)
			result, err := segment.Append(ctx, req)
			require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			require.Equal(t, appendResult{}, result)
			protorequire.ProtoEqual(t, before, segment.SegmentState)
			require.Empty(t, segment.Entries)
		})
	}
}

func TestSegmentWarningThreshold(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	req.Task.Blob.Data = bytes.Repeat([]byte{42}, 2<<20)
	first, err := segment.Append(ctx, req)
	require.NoError(t, err)
	require.False(t, first.CrossedWarningThreshold)
	require.Less(t, segment.GetRetainedBytes(), segmentWarningBytesThreshold)
	req.Task.Blob.Data = bytes.Repeat([]byte{42}, 1<<20)
	crossing, err := segment.Append(ctx, req)
	require.NoError(t, err)
	require.True(t, crossing.CrossedWarningThreshold)
	require.GreaterOrEqual(t, segment.GetRetainedBytes(), segmentWarningBytesThreshold)
	req.Task.Blob.Data = []byte("small payload")
	above, err := segment.Append(ctx, req)
	require.NoError(t, err)
	require.False(t, above.CrossedWarningThreshold)
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx), crossing.MessageID))
	require.Less(t, segment.GetRetainedBytes(), segmentWarningBytesThreshold)
	req.Task.Blob.Data = bytes.Repeat([]byte{42}, 1<<20)
	recrossing, err := segment.Append(ctx, req)
	require.NoError(t, err)
	require.True(t, recrossing.CrossedWarningThreshold)
}

func testSegmentRef(ctx chasm.Context) SegmentRef {
	key := ctx.ExecutionKey()
	return SegmentRef{Queue: testEnqueueRequest().Queue, BusinessID: key.BusinessID, RunID: key.RunID}
}
