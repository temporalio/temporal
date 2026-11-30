package proxy

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	apiproxy "go.temporal.io/api/proxy"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	workflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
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
	require.NoError(t, w.visitAny(context.Background(), root.field("Details").index(1), a))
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
	require.Equal(t, "A[2]/B[7]", root.field("A").index(2).field("B").key(int64(7)).String())
}
