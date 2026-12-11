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
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"
)

type visitSuite struct {
	parallelsuite.Suite[*visitSuite]
}

func TestVisitSuite(t *testing.T) {
	parallelsuite.Run(t, &visitSuite{})
}

func (s *visitSuite) TestVisit_RequiresOpaque() {
	err := Visit(context.Background(), nil, VisitOptions{})
	s.ErrorContains(err, "Opaque")
}

func (s *visitSuite) TestVisit_RequiresPayloadsOrFailures() {
	err := Visit(context.Background(), &historypb.HistoryEvent{}, VisitOptions{Opaque: noopOpaque})
	s.ErrorContains(err, "Payloads or Failures")
}

func (s *visitSuite) TestVisit_PublicMessage() {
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
	s.NoError(err)

	got := event.GetActivityTaskScheduledEventAttributes().GetInput().GetPayloads()[0].GetData()
	s.Equal("xin", string(got))
}

func (s *visitSuite) TestVisit_FailuresAfterOrdering() {
	for _, tc := range []struct {
		name          string
		failuresAfter bool
		want          []string
	}{
		{"default failures first", false, []string{"failure", "payload"}},
		{"failures after", true, []string{"payload", "failure"}},
	} {
		s.Run(tc.name, func(s *visitSuite) {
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
			s.NoError(err)
			s.Equal(tc.want, calls)
		})
	}
}

func (s *visitSuite) TestVisit_UnknownInternalTypeErrors() {
	err := VisitPayloads(context.Background(), &persistencespb.HistoryTreeInfo{}, apiproxy.VisitPayloadsOptions{
		Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
			return ps, nil
		},
	}, noopOpaque)
	s.ErrorContains(err, "not an admin service")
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

func (s *visitSuite) TestVisitAny_PayloadHookOnlyStillVisitsFailures() {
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

	s.NoError(w.visitAny(context.Background(), nil, failedEventAny(s.T())))
	s.Equal(1, hookCalls)
	s.Equal(1, failureCalls)
}

func (s *visitSuite) TestVisitAny_BothHookedDoesNotTraverse() {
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

	s.NoError(w.visitAny(context.Background(), nil, failedEventAny(s.T())))
	s.Equal(1, payloadHook)
	s.Equal(1, failureHook)
	s.Zero(payloadVisits)
	s.Zero(failureVisits)
}

func (s *visitSuite) TestVisitAny_UnregisteredTypeIsOpaque() {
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
	s.NoError(w.visitAny(context.Background(), root.field("Details", "details").index(1), a))
	s.Equal("Details[1]", gotPath)
	s.Equal("raw", string(gotData))
}

// api-go silently skips a message it doesn't know, so an Any holding a registered type the
// walker has no case for must go to Opaque instead.
func (s *visitSuite) TestVisitAny_RegisteredTypeWithoutCaseIsOpaque() {
	a, err := anypb.New(&tokenspb.HistoryContinuation{RunId: "run"})
	s.NoError(err)
	op := &nexusoperationpb.OperationState{ParentData: a}

	var r recorder
	s.NoError(Visit(context.Background(), op, r.options()))
	s.Equal([]string{"ParentData"}, r.opaque)
}

func (s *visitSuite) TestVisitAny_NexusParentDataIsKnown() {
	opData, err := anypb.New(&workflowpb.NexusOperationParentData{ScheduledEventId: 5})
	s.NoError(err)
	cancelData, err := anypb.New(&workflowpb.NexusCancellationParentData{RequestedEventId: 6})
	s.NoError(err)

	var r recorder
	s.NoError(Visit(context.Background(), &nexusoperationpb.OperationState{ParentData: opData}, r.options()))
	s.NoError(Visit(context.Background(), &nexusoperationpb.CancellationState{ParentData: cancelData}, r.options()))
	s.Empty(r.opaque)
}

func noopOpaque(context.Context, string, []byte) error { return nil }

func (s *visitSuite) TestPath_String() {
	var root *path
	s.Equal("A[2]/B[7]", root.field("A", "a").index(2).field("B", "b").key(int64(7)).String())
}

// TestPath_HandWrittenFieldsExist checks the full names the hand-written walk puts on paths,
// which fieldFullName builds without looking them up.
func (s *visitSuite) TestPath_HandWrittenFieldsExist() {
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
		s.NoError(err, name)
		s.Implements((*protoreflect.FieldDescriptor)(nil), d, name)
	}
}

func (s *visitSuite) TestPathFromContext_NamesTheVisitedField() {
	events := func() *commonpb.DataBlob {
		return encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "in"))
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
		s.Run(tc.name, func(s *visitSuite) {
			var paths []Path
			opts := VisitOptions{
				Payloads: &apiproxy.VisitPayloadsOptions{
					Visitor: func(vctx *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
						p, ok := PathFromContext(vctx)
						s.True(ok)
						paths = append(paths, p)
						return ps, nil
					},
				},
				Opaque: noopOpaque,
			}
			s.NoError(Visit(context.Background(), tc.msg, opts))
			s.Len(paths, 1)
			s.Equal(tc.field, paths[0].FieldName())
			key, ok := paths[0].Key()
			s.Equal(tc.hasKey, ok)
			s.Equal(tc.key, key)
		})
	}
}

func (s *visitSuite) TestVisit_MessageHookContextReachesPayloads() {
	type trailKey struct{}
	trail := func(ctx context.Context) []string {
		entries, _ := ctx.Value(trailKey{}).([]string)
		return entries
	}
	// The hook appends each message it enters, with its path, to a trail on the context. A
	// payload's visit context then shows which messages enclose it, outermost first. It is built
	// per subtest so its assertion fails the subtest that ran it.
	hook := func(s *visitSuite) MessageHookFunc {
		return func(ctx context.Context, m proto.Message) (context.Context, error) {
			p, ok := PathFromContext(ctx)
			s.True(ok)
			entry := string(m.ProtoReflect().Descriptor().Name()) + "@" + p.String()
			return context.WithValue(ctx, trailKey{}, append(slices.Clone(trail(ctx)), entry)), nil
		}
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
				Events: encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "in")),
			},
			want: []string{"ReapplyEventsRequest@", "History@Events"},
		},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func(s *visitSuite) {
			var got [][]string
			opts := VisitOptions{
				Payloads: &apiproxy.VisitPayloadsOptions{
					Visitor: func(vctx *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
						got = append(got, trail(vctx))
						return ps, nil
					},
				},
				Opaque:      noopOpaque,
				MessageHook: hook(s),
			}
			s.NoError(Visit(context.Background(), tc.msg, opts))
			s.Equal([][]string{tc.want}, got)
		})
	}
}

func (s *visitSuite) TestVisit_MessageHookFailures() {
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
		s.Run(tc.name, func(s *visitSuite) {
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
			s.EqualError(Visit(context.Background(), msg, opts), tc.wantErr)
			s.False(visited, "the payload under a failed hook must not be visited")
		})
	}
}

func (s *visitSuite) TestCovers() {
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
		s.Run(string(tc.name), func(s *visitSuite) {
			s.Equal(tc.want, Covers(tc.name))

			// Covers must agree with what Visit accepts.
			mt, err := protoregistry.GlobalTypes.FindMessageByName(tc.name)
			if err != nil {
				return
			}
			err = Visit(context.Background(), mt.New().Interface(), opts)
			if tc.want {
				s.NoError(err)
			} else {
				s.Error(err)
			}
		})
	}
}
