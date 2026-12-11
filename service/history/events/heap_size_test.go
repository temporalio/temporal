package events

import (
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestEstimateProtoHeapEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("nil message and nil protoreflect", func(t *testing.T) {
		t.Parallel()
		require.Zero(t, estimateProtoHeap(nil, 0))
		var nilEvent *historypb.HistoryEvent
		require.Zero(t, estimateProtoHeap(nilEvent.ProtoReflect(), 0))
		var nilPayload *commonpb.Payload
		require.Zero(t, estimatePayloadHeap(nilPayload))
		var nilPayloads *commonpb.Payloads
		require.Zero(t, estimatePayloadsHeap(nilPayloads))
	})

	t.Run("nil elements in repeated messages", func(t *testing.T) {
		t.Parallel()
		evWithoutNil := &historypb.HistoryEvent{
			Links: []*commonpb.Link{
				{
					Variant: &commonpb.Link_WorkflowEvent_{
						WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns"},
					},
				},
			},
		}
		evWithNil := &historypb.HistoryEvent{
			Links: []*commonpb.Link{
				nil,
				{
					Variant: &commonpb.Link_WorkflowEvent_{
						WorkflowEvent: &commonpb.Link_WorkflowEvent{Namespace: "ns"},
					},
				},
			},
		}
		sizeWithoutNil := estimateProtoHeap(evWithoutNil.ProtoReflect(), 0)
		sizeWithNil := estimateProtoHeap(evWithNil.ProtoReflect(), 0)
		// The extra nil element contributes one pointer slot in the slice, not a Link struct.
		require.Equal(t, sizeWithoutNil+ptrSize, sizeWithNil)

		psWithoutNil := &commonpb.Payloads{Payloads: []*commonpb.Payload{makeJSONPayload(`"ok"`)}}
		psWithNil := &commonpb.Payloads{Payloads: []*commonpb.Payload{nil, makeJSONPayload(`"ok"`)}}
		require.Equal(t, estimateProtoHeap(psWithoutNil.ProtoReflect(), 0)+ptrSize, estimateProtoHeap(psWithNil.ProtoReflect(), 0))
	})

	t.Run("nil value in map of messages", func(t *testing.T) {
		t.Parallel()
		hdrWithNil := &commonpb.Header{
			Fields: map[string]*commonpb.Payload{
				"nil": nil,
				"ok":  makeJSONPayload(`"v"`),
			},
		}
		hdrBothPresent := &commonpb.Header{
			Fields: map[string]*commonpb.Payload{
				"nil": {},
				"ok":  makeJSONPayload(`"v"`),
			},
		}
		szNil := estimateProtoHeap(hdrWithNil.ProtoReflect(), 0)
		szPresent := estimateProtoHeap(hdrBothPresent.ProtoReflect(), 0)
		require.Equal(t, szNil+int(unsafe.Sizeof(commonpb.Payload{})), szPresent)
	})

	t.Run("non-nil oneof wrapper holding nil message pointer", func(t *testing.T) {
		t.Parallel()
		emptyEv := &historypb.HistoryEvent{}
		nilAttrEv := &historypb.HistoryEvent{
			Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
				ActivityTaskScheduledEventAttributes: nil,
			},
		}
		require.Equal(t, estimateProtoHeap(emptyEv.ProtoReflect(), 0)+ptrSize, estimateProtoHeap(nilAttrEv.ProtoReflect(), 0))
	})

	t.Run("empty containers", func(t *testing.T) {
		t.Parallel()
		ev := &historypb.HistoryEvent{
			Links: []*commonpb.Link{},
			Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
				ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
					Header: &commonpb.Header{Fields: map[string]*commonpb.Payload{}},
					Input:  &commonpb.Payloads{Payloads: []*commonpb.Payload{}},
				},
			},
		}
		require.Positive(t, estimateProtoHeap(ev.ProtoReflect(), 0))
		require.Equal(t, int(unsafe.Sizeof(commonpb.Payload{})), estimatePayloadHeap(&commonpb.Payload{
			Metadata: map[string][]byte{},
			Data:     []byte{},
		}))
	})

	t.Run("real oneofs and proto3 optional synthetic oneofs", func(t *testing.T) {
		t.Parallel()
		fdp := &descriptorpb.FileDescriptorProto{
			Name:    new("test_oneof.proto"),
			Package: new("test.v1"),
			Syntax:  new("proto3"),
			MessageType: []*descriptorpb.DescriptorProto{
				{
					Name: new("Inner"),
					Field: []*descriptorpb.FieldDescriptorProto{
						{
							Name:     new("x"),
							Number:   proto.Int32(1),
							Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
							Type:     descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
							JsonName: new("x"),
						},
					},
				},
				{
					Name: new("Outer"),
					OneofDecl: []*descriptorpb.OneofDescriptorProto{
						{Name: new("real_oneof")},
						{Name: new("_opt_int")},
						{Name: new("_opt_str")},
						{Name: new("_opt_bytes")},
						{Name: new("_opt_msg")},
					},
					Field: []*descriptorpb.FieldDescriptorProto{
						{
							Name:       new("r_int"),
							Number:     proto.Int32(1),
							Label:      descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
							Type:       descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
							OneofIndex: proto.Int32(0),
							JsonName:   new("rInt"),
						},
						{
							Name:       new("r_str"),
							Number:     proto.Int32(2),
							Label:      descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
							Type:       descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
							OneofIndex: proto.Int32(0),
							JsonName:   new("rStr"),
						},
						{
							Name:       new("r_bytes"),
							Number:     proto.Int32(3),
							Label:      descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
							Type:       descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum(),
							OneofIndex: proto.Int32(0),
							JsonName:   new("rBytes"),
						},
						{
							Name:       new("r_msg"),
							Number:     proto.Int32(4),
							Label:      descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
							Type:       descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
							TypeName:   new(".test.v1.Inner"),
							OneofIndex: proto.Int32(0),
							JsonName:   new("rMsg"),
						},
						{
							Name:           new("opt_int"),
							Number:         proto.Int32(5),
							Label:          descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
							Type:           descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
							OneofIndex:     proto.Int32(1),
							Proto3Optional: new(true),
							JsonName:       new("optInt"),
						},
						{
							Name:           new("opt_str"),
							Number:         proto.Int32(6),
							Label:          descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
							Type:           descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
							OneofIndex:     proto.Int32(2),
							Proto3Optional: new(true),
							JsonName:       new("optStr"),
						},
						{
							Name:           new("opt_bytes"),
							Number:         proto.Int32(7),
							Label:          descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
							Type:           descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum(),
							OneofIndex:     proto.Int32(3),
							Proto3Optional: new(true),
							JsonName:       new("optBytes"),
						},
						{
							Name:           new("opt_msg"),
							Number:         proto.Int32(8),
							Label:          descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
							Type:           descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
							TypeName:       new(".test.v1.Inner"),
							OneofIndex:     proto.Int32(4),
							Proto3Optional: new(true),
							JsonName:       new("optMsg"),
						},
					},
				},
			},
		}

		fd, err := protodesc.NewFile(fdp, nil)
		require.NoError(t, err)
		outerDesc := fd.Messages().ByName("Outer")
		fields := outerDesc.Fields()

		// Real oneof wrappers.
		require.Equal(t, ptrSize, oneofWrapperSize(fields.ByName("r_int")))
		require.Equal(t, stringHeaderSize, oneofWrapperSize(fields.ByName("r_str")))
		require.Equal(t, sliceHeaderSize, oneofWrapperSize(fields.ByName("r_bytes")))
		require.Equal(t, ptrSize, oneofWrapperSize(fields.ByName("r_msg")))

		// Proto3 optional synthetic oneofs.
		require.Equal(t, ptrSize, oneofWrapperSize(fields.ByName("opt_int")))
		require.Equal(t, stringHeaderSize, oneofWrapperSize(fields.ByName("opt_str")))
		require.Zero(t, oneofWrapperSize(fields.ByName("opt_bytes")))
		require.Zero(t, oneofWrapperSize(fields.ByName("opt_msg")))

		// Verify dynamicpb traversal exercises both real and synthetic oneofs cleanly.
		// Note: protoreflect.ValueOfBytes clips cap to len, so r_bytes contributes len(b).
		msg := dynamicpb.NewMessage(outerDesc)
		msg.Set(fields.ByName("r_bytes"), protoreflect.ValueOfBytes([]byte("abcd")))
		msg.Set(fields.ByName("opt_str"), protoreflect.ValueOfString("hello"))
		msg.Set(fields.ByName("opt_int"), protoreflect.ValueOfInt64(42))
		baseMsg := dynamicpb.NewMessage(outerDesc)
		delta := estimateProtoHeap(msg, 0) - estimateProtoHeap(baseMsg, 0)
		expectedDelta := sliceHeaderSize + len("abcd") + stringHeaderSize + len("hello") + ptrSize
		require.Equal(t, expectedDelta, delta)
	})

	t.Run("fieldElemSize for scalar, enum, string, bytes, message", func(t *testing.T) {
		t.Parallel()
		require.Equal(t, 1, fieldElemSize(protoreflect.BoolKind))
		require.Equal(t, 4, fieldElemSize(protoreflect.Int32Kind))
		require.Equal(t, 4, fieldElemSize(protoreflect.Sint32Kind))
		require.Equal(t, 4, fieldElemSize(protoreflect.Sfixed32Kind))
		require.Equal(t, 4, fieldElemSize(protoreflect.Uint32Kind))
		require.Equal(t, 4, fieldElemSize(protoreflect.Fixed32Kind))
		require.Equal(t, 4, fieldElemSize(protoreflect.FloatKind))
		require.Equal(t, 4, fieldElemSize(protoreflect.EnumKind))
		require.Equal(t, stringHeaderSize, fieldElemSize(protoreflect.StringKind))
		require.Equal(t, sliceHeaderSize, fieldElemSize(protoreflect.BytesKind))
		require.Equal(t, ptrSize, fieldElemSize(protoreflect.Int64Kind))
		require.Equal(t, ptrSize, fieldElemSize(protoreflect.DoubleKind))
		require.Equal(t, ptrSize, fieldElemSize(protoreflect.MessageKind))
	})

	t.Run("excess capacity on byte slices and Payloads slice", func(t *testing.T) {
		t.Parallel()
		smallData := make([]byte, 4)
		overcapData := make([]byte, 4, 4096)
		overcapMeta := make([]byte, 4, 2048)

		pSmall := &commonpb.Payload{Metadata: map[string][]byte{"k": smallData}, Data: smallData}
		pOvercap := &commonpb.Payload{Metadata: map[string][]byte{"k": overcapMeta}, Data: overcapData}
		require.Equal(t, estimatePayloadHeap(pSmall)+(4096-4)+(2048-4), estimatePayloadHeap(pOvercap))

		// Non-fast-path bytes field: protoreflect.ValueOfBytes clips cap to len, so len is counted.
		blobSmall := &commonpb.DataBlob{Data: make([]byte, 4)}
		blobLarge := &commonpb.DataBlob{Data: make([]byte, 4096)}
		require.Equal(t, estimateProtoHeap(blobSmall.ProtoReflect(), 0)+(4096-4), estimateProtoHeap(blobLarge.ProtoReflect(), 0))

		// Payloads slice excess capacity.
		psTight := &commonpb.Payloads{Payloads: make([]*commonpb.Payload, 1, 1)}
		psOvercap := &commonpb.Payloads{Payloads: make([]*commonpb.Payload, 1, 16)}
		require.Equal(t, estimatePayloadsHeap(psTight)+(16-1)*ptrSize, estimatePayloadsHeap(psOvercap))
	})

	t.Run("unknown fields on fast-path and generic messages", func(t *testing.T) {
		t.Parallel()
		rawUnk := protowire.AppendTag(nil, 999, protowire.VarintType)
		rawUnk = protowire.AppendVarint(rawUnk, 12345)
		unk := make([]byte, len(rawUnk), 2048)
		copy(unk, rawUnk)

		pBase := &commonpb.Payload{}
		pUnk := &commonpb.Payload{}
		pUnk.ProtoReflect().SetUnknown(unk)
		require.Equal(t, estimatePayloadHeap(pBase)+2048, estimatePayloadHeap(pUnk))

		psBase := &commonpb.Payloads{}
		psUnk := &commonpb.Payloads{}
		psUnk.ProtoReflect().SetUnknown(unk)
		require.Equal(t, estimatePayloadsHeap(psBase)+2048, estimatePayloadsHeap(psUnk))

		tsBase := timestamppb.New(time.Unix(1700000000, 0))
		tsUnk := timestamppb.New(time.Unix(1700000000, 0))
		tsUnk.ProtoReflect().SetUnknown(unk)
		require.Equal(t, estimateProtoHeap(tsBase.ProtoReflect(), 0)+2048, estimateProtoHeap(tsUnk.ProtoReflect(), 0))

		durBase := durationpb.New(time.Second)
		durUnk := durationpb.New(time.Second)
		durUnk.ProtoReflect().SetUnknown(unk)
		require.Equal(t, estimateProtoHeap(durBase.ProtoReflect(), 0)+2048, estimateProtoHeap(durUnk.ProtoReflect(), 0))

		evBase := &historypb.HistoryEvent{EventId: 1}
		evUnk := &historypb.HistoryEvent{EventId: 1}
		evUnk.ProtoReflect().SetUnknown(unk)
		require.Equal(t, estimateProtoHeap(evBase.ProtoReflect(), 0)+2048, estimateProtoHeap(evUnk.ProtoReflect(), 0))
	})

	t.Run("cyclic and deeply nested Failure.Cause terminates cleanly", func(t *testing.T) {
		t.Parallel()
		cyclic := &failurepb.Failure{Message: "cycle"}
		cyclic.Cause = cyclic
		cyclicEv := &historypb.HistoryEvent{
			Attributes: &historypb.HistoryEvent_ActivityTaskFailedEventAttributes{
				ActivityTaskFailedEventAttributes: &historypb.ActivityTaskFailedEventAttributes{
					Failure: cyclic,
				},
			},
		}
		require.Positive(t, estimateProtoHeap(cyclicEv.ProtoReflect(), 0))

		buildChain := func(depth int) *failurepb.Failure {
			root := &failurepb.Failure{Message: "root"}
			cur := root
			for range depth - 1 {
				next := &failurepb.Failure{Message: "nested"}
				cur.Cause = next
				cur = next
			}
			return root
		}
		sizeAtLimit := estimateProtoHeap(buildChain(maxProtoDepth).ProtoReflect(), 0)
		sizePastLimit := estimateProtoHeap(buildChain(maxProtoDepth+36).ProtoReflect(), 0)
		require.Positive(t, sizeAtLimit)
		require.Equal(t, sizeAtLimit, sizePastLimit)
	})

	t.Run("estimateMapSize boundary behavior", func(t *testing.T) {
		t.Parallel()
		require.Zero(t, estimateMapSize(0, stringHeaderSize, ptrSize))
		require.Zero(t, estimateMapSize(-1, stringHeaderSize, ptrSize))

		oneGroup := estimateMapSize(1, stringHeaderSize, ptrSize)
		sevenEntries := estimateMapSize(7, stringHeaderSize, ptrSize)
		eightEntries := estimateMapSize(8, stringHeaderSize, ptrSize)
		require.Equal(t, oneGroup, sevenEntries)
		require.Greater(t, eightEntries, sevenEntries)
	})

	t.Run("estimateEventHeapSize includes key overhead and strings", func(t *testing.T) {
		t.Parallel()
		shortKey := EventKey{
			NamespaceID: namespace.ID("a"),
			WorkflowID:  "b",
			RunID:       "c",
			ShardUUID:   "d",
		}
		longKey := EventKey{
			NamespaceID: namespace.ID("aaaaaaaaaa"),
			WorkflowID:  "bbbbbbbbbb",
			RunID:       "cccccccccc",
			ShardUUID:   "dddddddddd",
		}
		ev := &historypb.HistoryEvent{EventId: 1}
		shortSz := estimateEventHeapSize(shortKey, ev)
		longSz := estimateEventHeapSize(longKey, ev)
		require.Equal(t, shortSz+36, longSz)
		require.GreaterOrEqual(t, shortSz, cacheEntryOverhead+4)
	})
}

func BenchmarkEstimateEventHeapSize(b *testing.B) {
	key := EventKey{
		NamespaceID: namespace.ID("00000000-0000-0000-0000-000000000001"),
		WorkflowID:  "workflow-bench-000001",
		RunID:       "11111111-2222-3333-4444-555555555555",
		EventID:     10,
		Version:     1,
		ShardUUID:   "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
	}

	cases := []struct {
		name  string
		event *historypb.HistoryEvent
	}{
		{
			name: "timer_started",
			event: &historypb.HistoryEvent{
				EventId:   5,
				EventTime: timestamppb.New(time.Unix(1700000000, 0)),
				EventType: enumspb.EVENT_TYPE_TIMER_STARTED,
				Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{
					TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{
						TimerId:            "timer-1",
						StartToFireTimeout: durationpb.New(30 * time.Second),
					},
				},
			},
		},
		{
			name: "activity_scheduled_with_headers",
			event: &historypb.HistoryEvent{
				EventId:   10,
				EventTime: timestamppb.New(time.Unix(1700000000, 0)),
				EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
				Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
					ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
						ActivityId:   "act-10",
						ActivityType: &commonpb.ActivityType{Name: "process-order"},
						TaskQueue:    &taskqueuepb.TaskQueue{Name: "orders-tq", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
						Header: &commonpb.Header{
							Fields: map[string]*commonpb.Payload{
								"trace-id":   makeJSONPayload(`"0af7651916cd43dd8448eb211c80319c"`),
								"span-id":    makeJSONPayload(`"b7ad6b7169203331"`),
								"caller-ctx": makeJSONPayload(`"checkout-service"`),
							},
						},
						Input: &commonpb.Payloads{
							Payloads: []*commonpb.Payload{
								makeJSONPayload(`{"order_id":"ord-12345","amount":4999}`),
								makeJSONPayload(`{"region":"us-west-2"}`),
								makeJSONPayload(`{"attempt_source":"primary"}`),
							},
						},
						ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
						StartToCloseTimeout:    durationpb.New(2 * time.Minute),
					},
				},
			},
		},
	}

	for _, tc := range cases {
		raw, err := proto.Marshal(tc.event)
		if err != nil {
			b.Fatal(err)
		}
		var ev historypb.HistoryEvent
		if err := proto.Unmarshal(raw, &ev); err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sink int
			for b.Loop() {
				sink += estimateEventHeapSize(key, &ev)
			}
			_ = sink
		})
	}
}
