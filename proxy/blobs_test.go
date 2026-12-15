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
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/protobuf/proto"
)

type blobsSuite struct {
	parallelsuite.Suite[*blobsSuite]
}

func TestBlobsSuite(t *testing.T) {
	parallelsuite.Run(t, &blobsSuite{})
}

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

func (s *blobsSuite) TestEventBlobPayloads() {
	resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{
			encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "a"), scheduledEvent(2, "b")),
			encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(3, "c")),
		},
	}

	err := Visit(context.Background(), resp, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque})
	s.NoError(err)

	var got []string
	for _, blob := range resp.GetHistoryBatches() {
		s.Equal(enumspb.ENCODING_TYPE_PROTO3, blob.GetEncodingType())
		for _, e := range decodeEvents(s.T(), blob) {
			got = append(got, inputOf(e))
		}
	}
	s.Equal([]string{"xa", "xb", "xc"}, got)
}

func (s *blobsSuite) TestEventBlobKeepsJSONEncoding() {
	resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{encodeEvents(s.T(), enumspb.ENCODING_TYPE_JSON, scheduledEvent(1, "a"))},
	}

	err := Visit(context.Background(), resp, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque})
	s.NoError(err)

	blob := resp.GetHistoryBatches()[0]
	s.Equal(enumspb.ENCODING_TYPE_JSON, blob.GetEncodingType())
	events := decodeEvents(s.T(), blob)
	s.Len(events, 1)
	s.Equal("xa", inputOf(events[0]))
}

func (s *blobsSuite) TestEventBlobFallback() {
	garbage := func() *commonpb.DataBlob {
		return &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{0xff, 0xff, 0xff}}
	}

	s.Run("with fallback", func(s *blobsSuite) {
		resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{HistoryBatches: []*commonpb.DataBlob{garbage()}}
		var decodeErr error
		err := Visit(context.Background(), resp, VisitOptions{
			Payloads: prefixPayloads("x"),
			Opaque: func(context.Context, string, []byte) error {
				s.FailNow("Opaque must not be called when the fallback decodes the blob")
				return nil
			},
			EventBlobFallback: func(_ context.Context, _ *commonpb.DataBlob, err error) ([]*historypb.HistoryEvent, error) {
				decodeErr = err
				return []*historypb.HistoryEvent{scheduledEvent(1, "a")}, nil
			},
		})
		s.NoError(err)
		s.Error(decodeErr)

		blob := resp.GetHistoryBatches()[0]
		s.Equal(enumspb.ENCODING_TYPE_PROTO3, blob.GetEncodingType())
		events := decodeEvents(s.T(), blob)
		s.Len(events, 1)
		s.Equal("xa", inputOf(events[0]))
	})

	s.Run("without fallback", func(s *blobsSuite) {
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
		s.NoError(err)
		s.Equal("HistoryBatches[0]", gotPath)
		s.Equal([]byte{0xff, 0xff, 0xff}, gotData)
		s.Equal([]byte{0xff, 0xff, 0xff}, resp.GetHistoryBatches()[0].GetData())
	})

	// Writing back an empty History would silently drop the original events.
	s.Run("fallback returns nothing", func(s *blobsSuite) {
		resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{HistoryBatches: []*commonpb.DataBlob{garbage()}}
		err := Visit(context.Background(), resp, VisitOptions{
			Payloads: prefixPayloads("x"),
			Opaque:   noopOpaque,
			EventBlobFallback: func(context.Context, *commonpb.DataBlob, error) ([]*historypb.HistoryEvent, error) {
				return nil, nil
			},
		})
		s.ErrorContains(err, "returned no events")
		s.Equal([]byte{0xff, 0xff, 0xff}, resp.GetHistoryBatches()[0].GetData())
	})
}

func (s *blobsSuite) TestEmptyBlobs() {
	// Built per subtest, so a failing Opaque call fails the subtest that made it.
	opts := func(s *blobsSuite) VisitOptions {
		return VisitOptions{
			Payloads: prefixPayloads("x"),
			Opaque: func(_ context.Context, p string, _ []byte) error {
				s.Failf("Opaque must not be called", "got path %q", p)
				return nil
			},
		}
	}

	s.Run("event blobs", func(s *blobsSuite) {
		resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
			HistoryBatches: []*commonpb.DataBlob{nil, {EncodingType: enumspb.ENCODING_TYPE_PROTO3}},
		}
		s.NoError(Visit(context.Background(), resp, opts(s)))
		s.Empty(resp.GetHistoryBatches()[1].GetData())
	})

	s.Run("task blobs", func(s *blobsSuite) {
		req := &adminservice.AddTasksRequest{
			Tasks: []*adminservice.AddTasksRequest_Task{
				{CategoryId: tasks.CategoryIDTimer},
				{CategoryId: tasks.CategoryIDTimer, Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3}},
				{CategoryId: 999},
			},
		}
		s.NoError(Visit(context.Background(), req, opts(s)))
	})
}

func (s *blobsSuite) TestAddTasksTimerTaskWithChasmInfo() {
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
	s.NoError(err)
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
	s.NoError(err)

	// Type 1 is not a registered task type, so its data can't be decoded and is reported as
	// opaque. No registered task type carries a payload; TestVisit_ChasmTaskInfoData covers
	// decoding by type with one registered by the test.
	s.Len(opaquePaths, 1)
	s.True(strings.HasSuffix(opaquePaths[0], "ChasmTaskInfo/Data"), opaquePaths[0])

	got := &persistencespb.TimerTaskInfo{}
	s.NoError(serialization.Decode(req.GetTasks()[0].GetBlob(), got))
	s.True(proto.Equal(info, got), "got %v", got)
}

func (s *blobsSuite) TestChangedPayloadReencodes() {
	resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "a"))},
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
	s.NoError(Visit(context.Background(), resp, VisitOptions{Payloads: inPlace, Opaque: noopOpaque}))

	events := decodeEvents(s.T(), resp.GetHistoryBatches()[0])
	s.Len(events, 1)
	s.Equal("changed", inputOf(events[0]))
}

func (s *blobsSuite) TestConcurrentPayloadVisitorReencodes() {
	var events []*historypb.HistoryEvent
	var want []string
	for i := range 16 {
		input := fmt.Sprintf("in%d", i)
		events = append(events, scheduledEvent(int64(i+1), input))
		want = append(want, "x"+input)
	}
	resp := &adminservice.GetWorkflowExecutionRawHistoryV2Response{
		HistoryBatches: []*commonpb.DataBlob{encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, events...)},
	}

	// api-go calls the visitor from several goroutines at once, so change tracking must be safe
	// for concurrent use.
	payloads := prefixPayloads("x")
	payloads.ConcurrencyLimit = 4
	s.NoError(Visit(context.Background(), resp, VisitOptions{Payloads: payloads, Opaque: noopOpaque}))

	var got []string
	for _, e := range decodeEvents(s.T(), resp.GetHistoryBatches()[0]) {
		got = append(got, inputOf(e))
	}
	s.Equal(want, got)
}

// Sequential: registerPayloadTask changes chasmTasks, which every visit reads.
func (s *blobsSuite) TestAddTasksNestedChasmChangeReencodesBoth(parallelsuite.Sequential) {
	taskType := registerPayloadTask(s.T())
	info := &persistencespb.TimerTaskInfo{
		TaskDetails: &persistencespb.TimerTaskInfo_ChasmTaskInfo{
			ChasmTaskInfo: &persistencespb.ChasmTaskInfo{
				TypeId: taskType,
				Data:   encodeProto(s.T(), &activitypb.ActivityRequestData{Input: payloadsOf("task")}),
			},
		},
	}
	req := &adminservice.AddTasksRequest{
		Tasks: []*adminservice.AddTasksRequest_Task{{CategoryId: tasks.CategoryIDTimer, Blob: encodeProto(s.T(), info)}},
	}

	s.NoError(Visit(context.Background(), req, VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque}))

	// The change is in the CHASM task data, a blob inside the task blob, so both are re-encoded.
	outer := decodeProto(s.T(), req.GetTasks()[0].GetBlob(), &persistencespb.TimerTaskInfo{})
	inner := decodeProto(s.T(), outer.GetChasmTaskInfo().GetData(), &activitypb.ActivityRequestData{})
	s.Equal("xtask", string(inner.GetInput().GetPayloads()[0].GetData()))
}

func (s *blobsSuite) TestAddTasksUnknownCategory() {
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
	s.NoError(err)
	s.Equal("Tasks[0]/Blob", gotPath)
	s.Equal(data, gotData)
	s.Equal(data, req.GetTasks()[0].GetBlob().GetData())
}
