package proxy

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	apiproxy "go.temporal.io/api/proxy"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	workflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestVisit_RequiresOpaque(t *testing.T) {
	err := Visit(context.Background(), nil, VisitOptions{})
	require.ErrorContains(t, err, "Opaque")
}

func TestVisit_RequiresPayloadsOrFailures(t *testing.T) {
	err := Visit(context.Background(), &historypb.HistoryEvent{}, VisitOptions{Opaque: noopOpaque})
	require.ErrorContains(t, err, "Payloads or Failures")
}

func TestVisit_PublicMessage(t *testing.T) {
	event := &historypb.HistoryEvent{
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("in")}}},
			},
		},
	}

	err := VisitPayloads(context.Background(), event, apiproxy.VisitPayloadsOptions{
		Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
			for _, p := range ps {
				p.Data = append([]byte("x"), p.GetData()...)
			}
			return ps, nil
		},
	}, noopOpaque)
	require.NoError(t, err)

	got := event.GetActivityTaskScheduledEventAttributes().GetInput().GetPayloads()[0].GetData()
	require.Equal(t, "xin", string(got))
}

func TestVisit_FailuresAfterOrdering(t *testing.T) {
	for _, tc := range []struct {
		name          string
		failuresAfter bool
		want          []string
	}{
		{"default failures first", false, []string{"failure", "payload"}},
		{"failures after", true, []string{"payload", "failure"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := &historypb.HistoryEvent{
				Attributes: &historypb.HistoryEvent_ActivityTaskFailedEventAttributes{
					ActivityTaskFailedEventAttributes: &historypb.ActivityTaskFailedEventAttributes{
						Failure: &failurepb.Failure{
							EncodedAttributes: &commonpb.Payload{Data: []byte("attrs")},
						},
					},
				},
			}

			var calls []string
			err := Visit(context.Background(), event, VisitOptions{
				Payloads: &apiproxy.VisitPayloadsOptions{
					Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
						calls = append(calls, "payload")
						return ps, nil
					},
				},
				Failures: &apiproxy.VisitFailuresOptions{
					Visitor: func(_ *apiproxy.VisitFailuresContext, _ *failurepb.Failure) error {
						calls = append(calls, "failure")
						return nil
					},
				},
				FailuresAfter: tc.failuresAfter,
				Opaque:        noopOpaque,
			})
			require.NoError(t, err)
			require.Equal(t, tc.want, calls)
		})
	}
}

func TestVisit_UnknownInternalTypeErrors(t *testing.T) {
	err := VisitPayloads(context.Background(), &persistencespb.ShardInfo{}, apiproxy.VisitPayloadsOptions{
		Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
			return ps, nil
		},
	}, noopOpaque)
	require.ErrorContains(t, err, "not an admin service")
}

func failedEventAny(t *testing.T) *anypb.Any {
	t.Helper()
	a, err := anypb.New(&historypb.HistoryEvent{
		Attributes: &historypb.HistoryEvent_ActivityTaskFailedEventAttributes{
			ActivityTaskFailedEventAttributes: &historypb.ActivityTaskFailedEventAttributes{
				Failure: &failurepb.Failure{Message: "boom"},
			},
		},
	})
	require.NoError(t, err)
	return a
}

func TestVisitAny_PayloadHookOnlyStillVisitsFailures(t *testing.T) {
	var hookCalls, failureCalls int
	w := newWalker(VisitOptions{
		Payloads: &apiproxy.VisitPayloadsOptions{
			Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
				return ps, nil
			},
			WellKnownAnyVisitor: func(*apiproxy.VisitPayloadsContext, *anypb.Any) error {
				hookCalls++
				return nil
			},
		},
		Failures: &apiproxy.VisitFailuresOptions{
			Visitor: func(_ *apiproxy.VisitFailuresContext, _ *failurepb.Failure) error {
				failureCalls++
				return nil
			},
		},
		Opaque: noopOpaque,
	})

	require.NoError(t, w.visitAny(context.Background(), nil, failedEventAny(t)))
	require.Equal(t, 1, hookCalls)
	require.Equal(t, 1, failureCalls)
}

func TestVisitAny_BothHookedDoesNotTraverse(t *testing.T) {
	var payloadHook, failureHook, payloadVisits, failureVisits int
	w := newWalker(VisitOptions{
		Payloads: &apiproxy.VisitPayloadsOptions{
			Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
				payloadVisits++
				return ps, nil
			},
			WellKnownAnyVisitor: func(*apiproxy.VisitPayloadsContext, *anypb.Any) error {
				payloadHook++
				return nil
			},
		},
		Failures: &apiproxy.VisitFailuresOptions{
			Visitor: func(_ *apiproxy.VisitFailuresContext, _ *failurepb.Failure) error {
				failureVisits++
				return nil
			},
			WellKnownAnyVisitor: func(*apiproxy.VisitFailuresContext, *anypb.Any) error {
				failureHook++
				return nil
			},
		},
		Opaque: noopOpaque,
	})

	require.NoError(t, w.visitAny(context.Background(), nil, failedEventAny(t)))
	require.Equal(t, 1, payloadHook)
	require.Equal(t, 1, failureHook)
	require.Zero(t, payloadVisits)
	require.Zero(t, failureVisits)
}

func TestVisitAny_UnregisteredTypeIsOpaque(t *testing.T) {
	var gotPath string
	var gotData []byte
	w := newWalker(VisitOptions{
		Payloads: &apiproxy.VisitPayloadsOptions{
			Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
				return ps, nil
			},
		},
		Opaque: func(_ context.Context, p string, data []byte) error {
			gotPath, gotData = p, data
			return nil
		},
	})

	a := &anypb.Any{TypeUrl: "type.googleapis.com/no.such.Type", Value: []byte("raw")}
	var root *path
	require.NoError(t, w.visitAny(context.Background(), root.field("Details", "details").index(1), a))
	require.Equal(t, "Details[1]", gotPath)
	require.Equal(t, "raw", string(gotData))
}

// api-go silently skips a message it doesn't know, so an Any holding a registered type the
// walker has no case for must go to Opaque instead.
func TestVisitAny_RegisteredTypeWithoutCaseIsOpaque(t *testing.T) {
	a, err := anypb.New(&tokenspb.HistoryContinuation{RunId: "run"})
	require.NoError(t, err)
	op := &nexusoperationpb.OperationState{ParentData: a}

	var r recorder
	require.NoError(t, Visit(context.Background(), op, r.options()))
	require.Equal(t, []string{"ParentData"}, r.opaque)
}

func TestVisitAny_NexusParentDataIsKnown(t *testing.T) {
	opData, err := anypb.New(&workflowpb.NexusOperationParentData{ScheduledEventId: 5})
	require.NoError(t, err)
	cancelData, err := anypb.New(&workflowpb.NexusCancellationParentData{RequestedEventId: 6})
	require.NoError(t, err)

	var r recorder
	require.NoError(t, Visit(context.Background(), &nexusoperationpb.OperationState{ParentData: opData}, r.options()))
	require.NoError(t, Visit(context.Background(), &nexusoperationpb.CancellationState{ParentData: cancelData}, r.options()))
	require.Empty(t, r.opaque)
}

func noopOpaque(context.Context, string, []byte) error { return nil }

func TestPath_String(t *testing.T) {
	var root *path
	require.Equal(t, "A[2]/B[7]", root.field("A", "a").index(2).field("B", "b").key(int64(7)).String())
}

// TestPath_HandWrittenFieldsExist checks the full names the hand-written walk puts on paths,
// which fieldFullName builds without looking them up.
func TestPath_HandWrittenFieldsExist(t *testing.T) {
	for _, name := range []protoreflect.FullName{
		addTasksBlobField,
		chasmNodeMetadataField,
		chasmNodeDataField,
		chasmComponentAttributesField,
		chasmSideEffectTasksField,
		chasmPureTasksField,
		chasmComponentTaskDataField,
		chasmTaskInfoDataField,
	} {
		d, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
		require.NoError(t, err, name)
		require.Implements(t, (*protoreflect.FieldDescriptor)(nil), d, name)
	}
}

func TestPathFromContext_NamesTheVisitedField(t *testing.T) {
	events := func() *commonpb.DataBlob {
		return encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "in"))
	}
	testCases := []struct {
		name   string
		msg    proto.Message
		field  protoreflect.FullName
		key    string
		hasKey bool
	}{
		{
			name:  "reapplied events",
			msg:   &adminservice.ReapplyEventsRequest{Events: events()},
			field: "temporal.server.api.adminservice.v1.ReapplyEventsRequest.events",
		},
		{
			name:  "run history events",
			msg:   &replicationspb.HistoryTaskAttributes{Events: events()},
			field: "temporal.server.api.replication.v1.HistoryTaskAttributes.events",
		},
		{
			name: "internal memo value",
			msg: &persistencespb.WorkflowExecutionInfo{
				Memo: map[string]*commonpb.Payload{"owner": {Data: []byte("in")}},
			},
			field:  "temporal.server.api.persistence.v1.WorkflowExecutionInfo.memo",
			key:    "owner",
			hasKey: true,
		},
		{
			name: "heartbeat details",
			msg: &persistencespb.ActivityInfo{
				LastHeartbeatDetails: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("in")}}},
			},
			field: "temporal.server.api.persistence.v1.ActivityInfo.last_heartbeat_details",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var paths []Path
			opts := VisitOptions{
				Payloads: &apiproxy.VisitPayloadsOptions{
					Visitor: func(vctx *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
						p, ok := PathFromContext(vctx)
						require.True(t, ok)
						paths = append(paths, p)
						return ps, nil
					},
				},
				Opaque: noopOpaque,
			}
			require.NoError(t, Visit(context.Background(), tc.msg, opts))
			require.Len(t, paths, 1)
			require.Equal(t, tc.field, paths[0].FieldName())
			key, ok := paths[0].Key()
			require.Equal(t, tc.hasKey, ok)
			require.Equal(t, tc.key, key)
		})
	}
}

func TestVisit_MessageHookContextReachesPayloads(t *testing.T) {
	type trailKey struct{}
	trail := func(ctx context.Context) []string {
		s, _ := ctx.Value(trailKey{}).([]string)
		return s
	}
	// The hook appends each message it enters, with its path, to a trail on the context. A
	// payload's visit context then shows which messages enclose it, outermost first.
	hook := func(ctx context.Context, m proto.Message) (context.Context, error) {
		p, ok := PathFromContext(ctx)
		require.True(t, ok)
		entry := string(m.ProtoReflect().Descriptor().Name()) + "@" + p.String()
		return context.WithValue(ctx, trailKey{}, append(slices.Clone(trail(ctx)), entry)), nil
	}
	testCases := []struct {
		name string
		msg  proto.Message
		want []string
	}{
		{
			name: "nested internal messages",
			msg: &persistencespb.WorkflowMutableState{
				ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
					Memo: map[string]*commonpb.Payload{"owner": {Data: []byte("in")}},
				},
			},
			want: []string{"WorkflowMutableState@", "WorkflowExecutionInfo@ExecutionInfo"},
		},
		{
			name: "event batch",
			msg: &adminservice.ReapplyEventsRequest{
				Events: encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "in")),
			},
			want: []string{"ReapplyEventsRequest@", "History@Events"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var got [][]string
			opts := VisitOptions{
				Payloads: &apiproxy.VisitPayloadsOptions{
					Visitor: func(vctx *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
						got = append(got, trail(vctx))
						return ps, nil
					},
				},
				Opaque:      noopOpaque,
				MessageHook: hook,
			}
			require.NoError(t, Visit(context.Background(), tc.msg, opts))
			require.Equal(t, [][]string{tc.want}, got)
		})
	}
}

func TestVisit_MessageHookFailures(t *testing.T) {
	hookErr := errors.New("hook failed")
	testCases := []struct {
		name    string
		hook    MessageHookFunc
		wantErr string
	}{
		{
			name: "error",
			hook: func(context.Context, proto.Message) (context.Context, error) {
				return nil, hookErr
			},
			wantErr: "hook failed",
		},
		{
			name: "nil context",
			hook: func(ctx context.Context, m proto.Message) (context.Context, error) {
				if _, ok := m.(*persistencespb.WorkflowExecutionInfo); ok {
					return nil, nil
				}
				return ctx, nil
			},
			wantErr: "proxy: MessageHook returned a nil context at ExecutionInfo",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			msg := &persistencespb.WorkflowMutableState{
				ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
					Memo: map[string]*commonpb.Payload{"owner": {Data: []byte("in")}},
				},
			}
			visited := false
			opts := VisitOptions{
				Payloads: &apiproxy.VisitPayloadsOptions{
					Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
						visited = true
						return ps, nil
					},
				},
				Opaque:      noopOpaque,
				MessageHook: tc.hook,
			}
			require.EqualError(t, Visit(context.Background(), msg, opts), tc.wantErr)
			require.False(t, visited, "the payload under a failed hook must not be visited")
		})
	}
}

func TestCovers(t *testing.T) {
	testCases := []struct {
		name protoreflect.FullName
		want bool
	}{
		{"temporal.api.history.v1.HistoryEvent", true},
		{"temporal.server.api.persistence.v1.WorkflowMutableState", true},
		{"temporal.server.api.batch.v1.BatchOperationInput", true},
		{"temporal.server.api.schedule.v1.StartScheduleArgs", true},
		// Registered, but nothing the walk visits reaches it.
		{"temporal.server.api.token.v1.HistoryContinuation", false},
		{"temporal.server.api.nosuch.v1.Message", false},
	}
	opts := VisitOptions{
		Payloads: &apiproxy.VisitPayloadsOptions{
			Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
				return ps, nil
			},
		},
		Opaque: noopOpaque,
	}
	for _, tc := range testCases {
		t.Run(string(tc.name), func(t *testing.T) {
			require.Equal(t, tc.want, Covers(tc.name))

			// Covers must agree with what Visit accepts.
			mt, err := protoregistry.GlobalTypes.FindMessageByName(tc.name)
			if err != nil {
				return
			}
			err = Visit(context.Background(), mt.New().Interface(), opts)
			if tc.want {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
