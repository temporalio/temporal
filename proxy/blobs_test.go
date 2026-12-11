package proxy

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	apiproxy "go.temporal.io/api/proxy"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/proto"
)

func prefixPayloads(prefix string) *apiproxy.VisitPayloadsOptions {
	return &apiproxy.VisitPayloadsOptions{
		Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
			for _, p := range ps {
				p.Data = append([]byte(prefix), p.GetData()...)
			}
			return ps, nil
		},
	}
}

func scheduledEvent(id int64, input string) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId: id,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(input)}}},
			},
		},
	}
}

func encodeEvents(t *testing.T, enc enumspb.EncodingType, events ...*historypb.HistoryEvent) *commonpb.DataBlob {
	t.Helper()
	blob, err := serialization.EncodeWithEncoding(&historypb.History{Events: events}, enc)
	require.NoError(t, err)
	return blob
}

func decodeEvents(t *testing.T, blob *commonpb.DataBlob) []*historypb.HistoryEvent {
	t.Helper()
	events, err := serialization.NewSerializer().DeserializeEvents(blob)
	require.NoError(t, err)
	return events
}

func inputOf(e *historypb.HistoryEvent) string {
	return string(e.GetActivityTaskScheduledEventAttributes().GetInput().GetPayloads()[0].GetData())
}

func TestVisit_EventBlobPayloads(t *testing.T) {
	resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{
			encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "a"), scheduledEvent(2, "b")),
			encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(3, "c")),
		},
	}

	err := Visit(context.Background(), resp, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque})
	require.NoError(t, err)

	var got []string
	for _, blob := range resp.GetHistoryBatches() {
		require.Equal(t, enumspb.ENCODING_TYPE_PROTO3, blob.GetEncodingType())
		for _, e := range decodeEvents(t, blob) {
			got = append(got, inputOf(e))
		}
	}
	require.Equal(t, []string{"xa", "xb", "xc"}, got)
}

func TestVisit_EventBlobKeepsJSONEncoding(t *testing.T) {
	resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{encodeEvents(t, enumspb.ENCODING_TYPE_JSON, scheduledEvent(1, "a"))},
	}

	err := Visit(context.Background(), resp, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque})
	require.NoError(t, err)

	blob := resp.GetHistoryBatches()[0]
	require.Equal(t, enumspb.ENCODING_TYPE_JSON, blob.GetEncodingType())
	events := decodeEvents(t, blob)
	require.Len(t, events, 1)
	require.Equal(t, "xa", inputOf(events[0]))
}

func TestVisit_EventBlobFallback(t *testing.T) {
	garbage := func() *commonpb.DataBlob {
		return &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{0xff, 0xff, 0xff}}
	}

	t.Run("with fallback", func(t *testing.T) {
		resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{HistoryBatches: []*commonpb.DataBlob{garbage()}}
		var decodeErr error
		err := Visit(context.Background(), resp, VisitOptions{
			Payloads: prefixPayloads("x"),
			Opaque: func(context.Context, string, []byte) error {
				t.Fatal("Opaque must not be called when the fallback decodes the blob")
				return nil
			},
			EventBlobFallback: func(_ context.Context, _ *commonpb.DataBlob, err error) ([]*historypb.HistoryEvent, error) {
				decodeErr = err
				return []*historypb.HistoryEvent{scheduledEvent(1, "a")}, nil
			},
		})
		require.NoError(t, err)
		require.Error(t, decodeErr)

		blob := resp.GetHistoryBatches()[0]
		require.Equal(t, enumspb.ENCODING_TYPE_PROTO3, blob.GetEncodingType())
		events := decodeEvents(t, blob)
		require.Len(t, events, 1)
		require.Equal(t, "xa", inputOf(events[0]))
	})

	t.Run("without fallback", func(t *testing.T) {
		resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{HistoryBatches: []*commonpb.DataBlob{garbage()}}
		var gotPath string
		var gotData []byte
		err := Visit(context.Background(), resp, VisitOptions{
			Payloads: prefixPayloads("x"),
			Opaque: func(_ context.Context, p string, data []byte) error {
				gotPath, gotData = p, data
				return nil
			},
		})
		require.NoError(t, err)
		require.Equal(t, "HistoryBatches[0]", gotPath)
		require.Equal(t, []byte{0xff, 0xff, 0xff}, gotData)
		require.Equal(t, []byte{0xff, 0xff, 0xff}, resp.GetHistoryBatches()[0].GetData())
	})

	// Writing back an empty History would silently drop the original events.
	t.Run("fallback returns nothing", func(t *testing.T) {
		resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{HistoryBatches: []*commonpb.DataBlob{garbage()}}
		err := Visit(context.Background(), resp, VisitOptions{
			Payloads: prefixPayloads("x"),
			Opaque:   noopOpaque,
			EventBlobFallback: func(context.Context, *commonpb.DataBlob, error) ([]*historypb.HistoryEvent, error) {
				return nil, nil
			},
		})
		require.ErrorContains(t, err, "returned no events")
		require.Equal(t, []byte{0xff, 0xff, 0xff}, resp.GetHistoryBatches()[0].GetData())
	})
}

func TestVisit_EmptyBlobs(t *testing.T) {
	opts := VisitOptions{
		Payloads: prefixPayloads("x"),
		Opaque: func(_ context.Context, p string, _ []byte) error {
			t.Fatalf("Opaque must not be called, got path %q", p)
			return nil
		},
	}

	t.Run("event blobs", func(t *testing.T) {
		resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
			HistoryBatches: []*commonpb.DataBlob{nil, {EncodingType: enumspb.ENCODING_TYPE_PROTO3}},
		}
		require.NoError(t, Visit(context.Background(), resp, opts))
		require.Empty(t, resp.GetHistoryBatches()[1].GetData())
	})

	t.Run("task blobs", func(t *testing.T) {
		req := &adminservice.AddTasksRequest{
			Tasks: []*adminservice.AddTasksRequest_Task{
				{CategoryId: tasks.CategoryIDTimer},
				{CategoryId: tasks.CategoryIDTimer, Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3}},
				{CategoryId: 999},
			},
		}
		require.NoError(t, Visit(context.Background(), req, opts))
	})
}

func TestVisit_AddTasksTimerTaskWithChasmInfo(t *testing.T) {
	info := &persistencespb.TimerTaskInfo{
		NamespaceId: "ns",
		WorkflowId:  "wf",
		TaskDetails: &persistencespb.TimerTaskInfo_ChasmTaskInfo{
			ChasmTaskInfo: &persistencespb.ChasmTaskInfo{
				TypeId: 1,
				Data:   &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte("chasm")},
			},
		},
	}
	blob, err := serialization.EncodeWithEncoding(info, enumspb.ENCODING_TYPE_PROTO3)
	require.NoError(t, err)
	req := &adminservice.AddTasksRequest{
		Tasks: []*adminservice.AddTasksRequest_Task{{CategoryId: tasks.CategoryIDTimer, Blob: blob}},
	}

	var opaquePaths []string
	err = Visit(context.Background(), req, VisitOptions{
		Payloads: prefixPayloads("x"),
		Opaque: func(_ context.Context, p string, _ []byte) error {
			opaquePaths = append(opaquePaths, p)
			return nil
		},
	})
	require.NoError(t, err)

	// Type 1 is not a registered task type, so its data can't be decoded and is reported as
	// opaque. No registered task type carries a payload; TestVisit_ChasmTaskInfoData covers
	// decoding by type with one registered by the test.
	require.Len(t, opaquePaths, 1)
	require.True(t, strings.HasSuffix(opaquePaths[0], "ChasmTaskInfo/Data"), opaquePaths[0])

	got := &persistencespb.TimerTaskInfo{}
	require.NoError(t, serialization.Decode(req.GetTasks()[0].GetBlob(), got))
	require.True(t, proto.Equal(info, got), "got %v", got)
}

func TestVisit_ChangedPayloadReencodes(t *testing.T) {
	resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "a"))},
	}

	// The visitor changes the payload in place and hands back the same pointer, so only a
	// comparison of contents can tell that the blob needs re-encoding.
	inPlace := &apiproxy.VisitPayloadsOptions{
		Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
			for _, p := range ps {
				p.Data = []byte("changed")
			}
			return ps, nil
		},
	}
	require.NoError(t, Visit(context.Background(), resp, VisitOptions{Payloads: inPlace, Opaque: noopOpaque}))

	events := decodeEvents(t, resp.GetHistoryBatches()[0])
	require.Len(t, events, 1)
	require.Equal(t, "changed", inputOf(events[0]))
}

func TestVisit_ConcurrentPayloadVisitorReencodes(t *testing.T) {
	var events []*historypb.HistoryEvent
	var want []string
	for i := range 16 {
		input := fmt.Sprintf("in%d", i)
		events = append(events, scheduledEvent(int64(i+1), input))
		want = append(want, "x"+input)
	}
	resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, events...)},
	}

	// api-go calls the visitor from several goroutines at once, so change tracking must be safe
	// for concurrent use.
	payloads := prefixPayloads("x")
	payloads.ConcurrencyLimit = 4
	require.NoError(t, Visit(context.Background(), resp, VisitOptions{Payloads: payloads, Opaque: noopOpaque}))

	var got []string
	for _, e := range decodeEvents(t, resp.GetHistoryBatches()[0]) {
		got = append(got, inputOf(e))
	}
	require.Equal(t, want, got)
}

func TestVisit_AddTasksNestedChasmChangeReencodesBoth(t *testing.T) {
	taskType := registerPayloadTask(t)
	info := &persistencespb.TimerTaskInfo{
		TaskDetails: &persistencespb.TimerTaskInfo_ChasmTaskInfo{
			ChasmTaskInfo: &persistencespb.ChasmTaskInfo{
				TypeId: taskType,
				Data:   encodeProto(t, &activitypb.ActivityRequestData{Input: payloadsOf("task")}),
			},
		},
	}
	req := &adminservice.AddTasksRequest{
		Tasks: []*adminservice.AddTasksRequest_Task{{CategoryId: tasks.CategoryIDTimer, Blob: encodeProto(t, info)}},
	}

	require.NoError(t, Visit(context.Background(), req, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque}))

	// The change is in the CHASM task data, a blob inside the task blob, so both are re-encoded.
	outer := decodeProto(t, req.GetTasks()[0].GetBlob(), &persistencespb.TimerTaskInfo{})
	inner := decodeProto(t, outer.GetChasmTaskInfo().GetData(), &activitypb.ActivityRequestData{})
	require.Equal(t, "xtask", string(inner.GetInput().GetPayloads()[0].GetData()))
}

func TestVisit_AddTasksUnknownCategory(t *testing.T) {
	data := []byte("whatever")
	req := &adminservice.AddTasksRequest{
		Tasks: []*adminservice.AddTasksRequest_Task{
			{CategoryId: 999, Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: data}},
		},
	}

	var gotPath string
	var gotData []byte
	err := Visit(context.Background(), req, VisitOptions{
		Payloads: prefixPayloads("x"),
		Opaque: func(_ context.Context, p string, d []byte) error {
			gotPath, gotData = p, d
			return nil
		},
	})
	require.NoError(t, err)
	require.Equal(t, "Tasks[0]/Blob", gotPath)
	require.Equal(t, data, gotData)
	require.Equal(t, data, req.GetTasks()[0].GetBlob().GetData())
}
