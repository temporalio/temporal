package scheduleaudit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/persistence/serialization"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeClosedLoader struct {
	listed []string                       // schedule IDs; each is listed with run ID "run-<id>"
	states map[string]ClosedScheduleState // schedule ID -> state; absent IDs are NotFound

	mu         sync.Mutex
	listWindow [2]time.Time
	looked     []string // "<schedule ID>/<run ID>" passed to LookupClosedSchedule
}

func (f *fakeClosedLoader) ListClosedSchedules(_ context.Context, _ string, closedAfter, closedBefore time.Time, yield func(ClosedSchedule) error) error {
	f.listWindow = [2]time.Time{closedAfter, closedBefore}
	for _, id := range f.listed {
		if err := yield(ClosedSchedule{ID: id, RunID: "run-" + id}); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeClosedLoader) LookupClosedSchedule(_ context.Context, _, scheduleID, runID string) (ClosedScheduleState, error) {
	f.mu.Lock()
	f.looked = append(f.looked, scheduleID+"/"+runID)
	f.mu.Unlock()
	s, ok := f.states[scheduleID]
	if !ok {
		return ClosedScheduleState{}, status.Error(codes.NotFound, "not found")
	}
	return s, nil
}

var (
	closedWindowStart = mustParseTime("2026-11-01T00:00:00Z")
	closedWindowEnd   = mustParseTime("2026-12-01T00:00:00Z")
	closedFireAt      = mustParseTime("2026-11-07T03:27:58Z")
	closedAt          = mustParseTime("2026-11-07T03:28:01Z")
)

func oneShotSpec(t time.Time) *schedulepb.ScheduleSpec {
	r := func(v int) []*schedulepb.Range { return []*schedulepb.Range{{Start: int32(v), End: int32(v)}} }
	return &schedulepb.ScheduleSpec{StructuredCalendar: []*schedulepb.StructuredCalendarSpec{{
		Second: r(t.Second()), Minute: r(t.Minute()), Hour: r(t.Hour()),
		DayOfMonth: r(t.Day()), Month: r(int(t.Month())), Year: r(t.Year()),
		DayOfWeek: []*schedulepb.Range{{Start: 0, End: 6, Step: 1}},
	}}}
}

// idleClosedState is a one-shot schedule closed by an idle task armed an hour before its only start, which was left
// buffered.
func idleClosedState(id string) ClosedScheduleState {
	return ClosedScheduleState{
		RunID:     "run-" + id,
		CloseTime: closedAt,
		Scheduler: &schedulerpb.SchedulerState{
			ScheduleId: id,
			Closed:     true,
			Schedule: &schedulepb.Schedule{
				Spec: oneShotSpec(closedFireAt),
				Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{
					StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{WorkflowType: &commonpb.WorkflowType{Name: "W"}},
				}},
				Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP},
				State:    &schedulepb.ScheduleState{},
			},
			Info:          &schedulepb.ScheduleInfo{CreateTime: timestamppb.New(closedFireAt.Add(-7 * 24 * time.Hour))},
			IdleCloseTime: timestamppb.New(closedFireAt.Add(-time.Hour)),
		},
		Invoker: &schedulerpb.InvokerState{BufferedStarts: []*schedulespb.BufferedStart{{
			WorkflowId:  id + "-wf",
			NominalTime: timestamppb.New(closedFireAt),
			ActualTime:  timestamppb.New(closedFireAt),
		}}},
		ClosedByIdle: true,
	}
}

func closedAuditor(closed *fakeClosedLoader, executions *fakeExecutionLoader) *Auditor {
	return &Auditor{
		WindowStart: closedWindowStart,
		WindowEnd:   closedWindowEnd,
		AsOf:        closedWindowEnd,
		Schedules:   &fakeScheduleLoader{},
		Executions:  executions,
		Closed:      closed,
		Progress:    io.Discard,
		Stats:       NewStats(),
	}
}

func byScheduleID(results []Result) map[string]Result {
	out := make(map[string]Result, len(results))
	for _, r := range results {
		out[r.ScheduleID] = r
	}
	return out
}

func TestAuditorClosed(t *testing.T) {
	t.Run("namespace target audits closed schedules up to their close time", func(t *testing.T) {
		deleted := idleClosedState("deleted")
		deleted.ClosedByIdle = false
		// Hourly, deleted at 03:28:01 with nothing started: the fires up to the close are missed, later ones aren't due.
		hourly := idleClosedState("hourly")
		hourly.ClosedByIdle = false
		hourly.Scheduler.Schedule.Spec = hourlyAllHoursSpec()
		hourly.Scheduler.Info.CreateTime = timestamppb.New(mustParseTime("2026-11-07T00:30:00Z"))
		hourly.Invoker = &schedulerpb.InvokerState{}
		sentinel := idleClosedState("sentinel")
		sentinel.Scheduler.Sentinel = true
		closed := &fakeClosedLoader{
			listed: []string{"victim", "started", "deleted", "hourly", "sentinel"},
			states: map[string]ClosedScheduleState{
				"victim":   idleClosedState("victim"),
				"started":  idleClosedState("started"),
				"deleted":  deleted,
				"hourly":   hourly,
				"sentinel": sentinel,
			},
		}
		executions := &fakeExecutionLoader{byScheduleID: map[string][]Execution{
			"started": {{
				WorkflowID:  "started-wf",
				StartTime:   closedFireAt,
				Status:      enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				NominalTime: closedFireAt,
			}},
		}}
		a := closedAuditor(closed, executions)

		results, err := runAudit(a, Target{Namespace: "ns"})
		require.NoError(t, err)
		require.Equal(t, [2]time.Time{closedWindowStart, closedWindowEnd}, closed.listWindow)
		got := byScheduleID(results)
		require.Len(t, got, 4) // the sentinel is skipped

		victim := got["victim"]
		require.Equal(t, auditStatusComplete, victim.AuditStatus)
		require.Equal(t, closedAt, victim.WindowEnd)
		require.Equal(t, map[time.Time]string{closedFireAt: categoryIdleDropped}, victim.Missed)
		require.Equal(t, &ClosedDetails{
			RunID:         "run-victim",
			CloseTime:     closedAt,
			ClosedBy:      closedByIdle,
			ArmedLate:     true,
			IdleCloseTime: closedFireAt.Add(-time.Hour),
		}, victim.Closed)
		require.Equal(t, "W", victim.WorkflowType)
		require.Equal(t, enumspb.SCHEDULE_OVERLAP_POLICY_SKIP, victim.OverlapPolicy)

		// The buffered start's workflow is in visibility: it ran and only its recording was lost.
		require.Empty(t, got["started"].Missed)
		require.Equal(t, 1, got["started"].Matched)

		require.Equal(t, map[time.Time]string{closedFireAt: categoryDroppedOnClose}, got["deleted"].Missed)
		require.Equal(t, closedByOther, got["deleted"].Closed.ClosedBy)
		require.False(t, got["deleted"].Closed.ArmedLate)

		require.Equal(t, map[time.Time]string{
			mustParseTime("2026-11-07T01:00:00Z"): categoryRealMiss,
			mustParseTime("2026-11-07T02:00:00Z"): categoryRealMiss,
			mustParseTime("2026-11-07T03:00:00Z"): categoryRealMiss,
		}, got["hourly"].Missed)

		require.Equal(t, StatsSnapshot{Listed: 5, Audited: 4, Skipped: 1, ClosedListed: 5}, a.Stats.Snapshot())
	})

	t.Run("without the flag closed schedules aren't listed", func(t *testing.T) {
		closed := &fakeClosedLoader{listed: []string{"victim"}}
		a := closedAuditor(closed, &fakeExecutionLoader{})
		a.Closed = nil
		results, err := runAudit(a, Target{Namespace: "ns"})
		require.NoError(t, err)
		require.Empty(t, results)
		require.Zero(t, closed.listWindow)
	})

	t.Run("schedule changed in the window still reports dropped starts", func(t *testing.T) {
		state := idleClosedState("victim")
		state.Scheduler.Info.UpdateTime = timestamppb.New(closedWindowStart.Add(time.Hour))
		results, err := runAudit(
			closedAuditor(&fakeClosedLoader{listed: []string{"victim"}, states: map[string]ClosedScheduleState{"victim": state}}, &fakeExecutionLoader{}),
			Target{Namespace: "ns"})
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Equal(t, auditStatusInconclusiveScheduleChanged, results[0].AuditStatus)
		require.Equal(t, map[time.Time]string{closedFireAt: categoryIdleDropped}, results[0].Missed)
	})

	t.Run("start buffered before the visibility query is unverified", func(t *testing.T) {
		state := idleClosedState("victim")
		early := closedWindowStart.Add(-time.Hour)
		state.Invoker.BufferedStarts[0].NominalTime = timestamppb.New(early)
		results, err := runAudit(
			closedAuditor(&fakeClosedLoader{listed: []string{"victim"}, states: map[string]ClosedScheduleState{"victim": state}}, &fakeExecutionLoader{}),
			Target{Namespace: "ns"})
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Equal(t, categoryUnverifiedOnClose, results[0].Missed[early])
	})

	t.Run("schedule-id target not found by DescribeSchedule is audited as closed", func(t *testing.T) {
		closed := &fakeClosedLoader{states: map[string]ClosedScheduleState{"victim": idleClosedState("victim")}}
		results, err := runAudit(closedAuditor(closed, &fakeExecutionLoader{}), Target{Namespace: "ns", ScheduleID: "victim"})
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Equal(t, map[time.Time]string{closedFireAt: categoryIdleDropped}, results[0].Missed)
		// A named schedule is read by its current execution.
		require.Equal(t, []string{"victim/"}, closed.looked)
	})

	t.Run("schedule-id target closed before the window is skipped", func(t *testing.T) {
		state := idleClosedState("victim")
		state.CloseTime = closedWindowStart.Add(-time.Hour)
		closed := &fakeClosedLoader{states: map[string]ClosedScheduleState{"victim": state}}
		results, err := runAudit(closedAuditor(closed, &fakeExecutionLoader{}), Target{Namespace: "ns", ScheduleID: "victim"})
		require.NoError(t, err)
		require.Empty(t, results)
	})

	t.Run("schedule-id target found nowhere keeps the not-found error", func(t *testing.T) {
		_, err := runAudit(closedAuditor(&fakeClosedLoader{}, &fakeExecutionLoader{}), Target{Namespace: "ns", ScheduleID: "missing"})
		require.ErrorContains(t, err, `schedule "missing" not found in namespace "ns"`)
	})

	t.Run("listed schedule gone before it is read is skipped", func(t *testing.T) {
		results, err := runAudit(closedAuditor(&fakeClosedLoader{listed: []string{"gone"}}, &fakeExecutionLoader{}), Target{Namespace: "ns"})
		require.NoError(t, err)
		require.Empty(t, results)
	})
}

func encodeChasmNode(t *testing.T, m proto.Message) *persistencespb.ChasmNode {
	blob, err := serialization.Encode(m)
	require.NoError(t, err)
	return &persistencespb.ChasmNode{Data: blob}
}

func schedulerMutableState(t *testing.T, state ClosedScheduleState, events ...string) *persistencespb.WorkflowMutableState {
	nodes := map[string]*persistencespb.ChasmNode{
		"":        encodeChasmNode(t, state.Scheduler),
		"Invoker": encodeChasmNode(t, state.Invoker),
	}
	if len(events) > 0 {
		log := &schedulerpb.EventLog{}
		for _, m := range events {
			log.Events = append(log.Events, &schedulerpb.Event{Message: m})
		}
		nodes["EventLog"] = encodeChasmNode(t, log)
	}
	return &persistencespb.WorkflowMutableState{
		ExecutionInfo:  &persistencespb.WorkflowExecutionInfo{CloseTime: timestamppb.New(state.CloseTime)},
		ExecutionState: &persistencespb.WorkflowExecutionState{RunId: state.RunID},
		ChasmNodes:     nodes,
	}
}

func TestDecodeClosedScheduleState(t *testing.T) {
	state := idleClosedState("s")
	state.Invoker.BufferedStarts = append(state.Invoker.BufferedStarts,
		&schedulespb.BufferedStart{WorkflowId: "no-nominal", ActualTime: timestamppb.New(closedFireAt)},
		&schedulespb.BufferedStart{WorkflowId: "started", ActualTime: timestamppb.New(closedFireAt), RunId: "run"},
	)

	got, err := decodeClosedScheduleState(schedulerMutableState(t, state, "updated via API", idleClosedEventMessage))
	require.NoError(t, err)
	require.Equal(t, "run-s", got.RunID)
	require.Equal(t, closedAt, got.CloseTime)
	require.True(t, got.ClosedByIdle)
	require.Equal(t, closedByIdle, got.closedBy())
	require.Equal(t, []pendingStart{
		{workflowID: "s-wf", nominalTime: closedFireAt, actualTime: closedFireAt},
		{workflowID: "no-nominal", nominalTime: closedFireAt, actualTime: closedFireAt},
	}, got.PendingStarts())

	got, err = decodeClosedScheduleState(schedulerMutableState(t, state, migrationStartedEventMessage))
	require.NoError(t, err)
	require.Equal(t, closedByMigration, got.closedBy())

	// The event log is created lazily.
	got, err = decodeClosedScheduleState(schedulerMutableState(t, state))
	require.NoError(t, err)
	require.Equal(t, closedByOther, got.closedBy())

	_, err = decodeClosedScheduleState(&persistencespb.WorkflowMutableState{})
	require.ErrorContains(t, err, "not found")
}

func TestClosedScheduleQuery(t *testing.T) {
	require.Equal(t,
		fmt.Sprintf(`TemporalNamespaceDivision = '%d' AND ExecutionStatus != 'Running' AND `+
			`CloseTime >= "2026-11-01T00:00:00Z" AND CloseTime < "2026-12-01T00:00:00Z"`, chasm.SchedulerArchetypeID),
		closedScheduleQuery(closedWindowStart, closedWindowEnd))
}

type closedAdminClient struct {
	adminservice.AdminServiceClient
	t     *testing.T
	state *persistencespb.WorkflowMutableState
}

func (c *closedAdminClient) DescribeMutableState(
	_ context.Context, req *adminservice.DescribeMutableStateRequest, _ ...grpc.CallOption,
) (*adminservice.DescribeMutableStateResponse, error) {
	require.Equal(c.t, chasm.SchedulerArchetypeID, req.GetArchetypeId())
	if req.GetExecution().GetWorkflowId() != "victim" {
		// Errors are plain gRPC status errors, as tdbg's client receives them from a real server.
		return nil, status.Error(codes.NotFound, "not found")
	}
	return &adminservice.DescribeMutableStateResponse{DatabaseMutableState: c.state}, nil
}

func TestGRPCClosedScheduleLoader(t *testing.T) {
	admin := &closedAdminClient{t: t, state: schedulerMutableState(t, idleClosedState("victim"), idleClosedEventMessage)}
	limiter := &countingLimiter{}
	loader := &grpcClosedScheduleLoader{adminClient: admin, retrier: &grpcRetrier{}, limiter: limiter, listLimiter: limiter}

	got, err := loader.LookupClosedSchedule(t.Context(), "ns", "victim", "")
	require.NoError(t, err)
	require.Equal(t, "run-victim", got.RunID)
	require.Equal(t, closedAt, got.CloseTime)
	require.True(t, got.ClosedByIdle)

	_, err = loader.LookupClosedSchedule(t.Context(), "ns", "missing", "")
	require.Equal(t, codes.NotFound, status.Code(err))
	// NotFound isn't retried.
	require.Equal(t, 2, limiter.waits)
}

func TestGRPCClosedScheduleLoaderLists(t *testing.T) {
	client := &executionWorkflowClient{responses: []*workflowservice.ListWorkflowExecutionsResponse{
		{
			Executions:    []*workflowpb.WorkflowExecutionInfo{{Execution: &commonpb.WorkflowExecution{WorkflowId: "a", RunId: "run-a"}}},
			NextPageToken: []byte("next"),
		},
		{Executions: []*workflowpb.WorkflowExecutionInfo{{Execution: &commonpb.WorkflowExecution{WorkflowId: "b", RunId: "run-b"}}}},
	}}
	limiter := &countingLimiter{}
	loader := &grpcClosedScheduleLoader{client: client, retrier: &grpcRetrier{}, limiter: limiter, listLimiter: limiter}

	var got []ClosedSchedule
	require.NoError(t, loader.ListClosedSchedules(t.Context(), "ns", closedWindowStart, closedWindowEnd, func(s ClosedSchedule) error {
		got = append(got, s)
		return nil
	}))
	require.Equal(t, []ClosedSchedule{{ID: "a", RunID: "run-a"}, {ID: "b", RunID: "run-b"}}, got)
	require.Len(t, client.requests, 2)
	require.Equal(t, closedScheduleQuery(closedWindowStart, closedWindowEnd), client.requests[0].GetQuery())
	require.Equal(t, []byte("next"), client.requests[1].GetNextPageToken())
}

func TestRowWriterClosedSchedule(t *testing.T) {
	state := idleClosedState("victim")
	closedResult := Result{
		Namespace:      "ns",
		ScheduleID:     "victim",
		WorkflowType:   "W",
		WindowStart:    closedWindowStart,
		WindowEnd:      closedAt,
		AsOf:           closedWindowEnd,
		DelayThreshold: time.Minute,
		Missed:         map[time.Time]string{closedFireAt: categoryIdleDropped},
		Closed:         state.details(),
	}
	openResult := Result{
		Namespace:   "ns",
		ScheduleID:  "open",
		WindowStart: closedWindowStart,
		WindowEnd:   closedWindowEnd,
		Missed:      map[time.Time]string{closedFireAt: categoryRealMiss},
	}
	var buf bytes.Buffer
	rw := NewRowWriter(&buf, 0)
	for _, r := range []Result{closedResult, openResult} {
		wrote, err := rw.Write(r)
		require.NoError(t, err)
		require.True(t, wrote)
	}
	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	require.Len(t, lines, 2)

	var closedRow, openRow map[string]any
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &closedRow))
	require.NoError(t, json.Unmarshal([]byte(lines[1]), &openRow))

	require.Equal(t, "complete", closedRow["audit_status"])
	require.Equal(t, true, closedRow["closed"])
	require.Equal(t, "run-victim", closedRow["run_id"])
	require.Equal(t, "2026-11-07T03:28:01Z", closedRow["close_time"])
	require.Equal(t, "idle", closedRow["closed_by"])
	require.Equal(t, true, closedRow["armed_late"])
	require.Equal(t, "2026-11-07T02:27:58Z", closedRow["idle_close_time"])
	require.Equal(t, "2026-11-07T03:28:01Z", closedRow["window"].(map[string]any)["end"])
	require.InDelta(t, float64(1), closedRow["counts"].(map[string]any)["idle_dropped"], 0)
	require.Equal(t, []any{map[string]any{"nominal": "2026-11-07T03:27:58Z", "category": "idle_dropped"}}, closedRow["misses"])

	// Open rows carry the same columns, zero-valued, so schema inference from open rows alone still sees them.
	require.Equal(t, false, openRow["closed"])
	require.Empty(t, openRow["run_id"])
	require.Nil(t, openRow["close_time"])
	require.Empty(t, openRow["closed_by"])
	require.Equal(t, false, openRow["armed_late"])
	require.InDelta(t, float64(0), openRow["counts"].(map[string]any)["idle_dropped"], 0)
	require.Equal(t, sortedKeys(closedRow), sortedKeys(openRow))
	require.Equal(t, sortedKeys(closedRow["counts"].(map[string]any)), sortedKeys(openRow["counts"].(map[string]any)))
}

func sortedKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
