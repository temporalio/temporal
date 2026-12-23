package scheduleinvariants

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	chasmspb "go.temporal.io/server/api/chasm/v1"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/service/worker/scheduler/scheduleaudit"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func sampledAuditParams() dynamicconfig.ScheduleInvariantsScannerParams {
	p := dynamicconfig.DefaultScheduleInvariantsScannerParams
	p.SampledAuditEnabled = true
	return p
}

// hourlySchedule describes an hourly schedule created two days before testNow.
func hourlySchedule() *workflowservice.DescribeScheduleResponse {
	return &workflowservice.DescribeScheduleResponse{
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
			},
			State:    &schedulepb.ScheduleState{},
			Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP},
		},
		Info: &schedulepb.ScheduleInfo{CreateTime: timestamppb.New(testNow.Add(-48 * time.Hour))},
	}
}

// startedRuns returns a completed run for every hour from first to last, except those in skip.
func startedRuns(scheduleID string, first, last time.Time, skip ...time.Time) []*workflowpb.WorkflowExecutionInfo {
	var out []*workflowpb.WorkflowExecutionInfo
	for t := first; !t.After(last); t = t.Add(time.Hour) {
		skipped := false
		for _, s := range skip {
			skipped = skipped || s.Equal(t)
		}
		if skipped {
			continue
		}
		out = append(out, &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: fmt.Sprintf("%s-%s", scheduleID, t.Format(time.RFC3339))},
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			StartTime: timestamppb.New(t),
			CloseTime: timestamppb.New(t.Add(time.Minute)),
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				"TemporalScheduledById":      payload.EncodeString(scheduleID),
				"TemporalScheduledStartTime": payload.EncodeString(t.Format(time.RFC3339)),
			}},
		})
	}
	return out
}

// expectSampledNamespace sets up a single namespace whose candidate listing returns scheduleID.
func expectSampledNamespace(d *testDeps, scheduleID string) {
	ns := localNS("id-1", "ns-1", testClusterName)
	d.namespaceRegistry.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{ns}).AnyTimes()
	d.namespaceRegistry.EXPECT().GetNamespace(namespace.Name("ns-1")).Return(ns, nil).AnyTimes()
	d.visibilityManager.EXPECT().ListChasmExecutions(gomock.Any(), &visibilityservice.ListChasmExecutionsRequest{
		ArchetypeId: chasm.SchedulerArchetypeID,
		NamespaceId: "id-1",
		Namespace:   "ns-1",
		Query:       sampledAuditCandidateQuery(),
		PageSize:    sampledAuditCandidatePageSize,
	}).Return(&visibilityservice.ListChasmExecutionsResponse{
		Executions: []*chasmspb.VisibilityExecutionInfo{chasmExec(scheduleID)},
	}, nil).AnyTimes()
}

func TestSampledAuditCandidateQuery_ListsOnlyV2Schedules(t *testing.T) {
	require.Equal(t,
		fmt.Sprintf(`TemporalNamespaceDivision = "%d" AND TemporalSchedulePaused = false AND ExecutionStatus = "Running"`, chasm.SchedulerArchetypeID),
		sampledAuditCandidateQuery())
}

func TestSampledAuditNamespaces(t *testing.T) {
	d := newTestDeps(t)
	d.namespaceRegistry.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{
		localNS("id-1", "ns-1", testClusterName),
		globalNS("id-2", "ns-2", "other-cluster"),
		localNS("id-3", "ns-3", testClusterName),
	}).AnyTimes()

	params := sampledAuditParams()
	require.ElementsMatch(t, []string{"ns-1", "ns-3"}, d.newActivitiesWithParams(params).sampledAuditNamespaces(),
		"no list configured: every namespace active here")

	params.SampledAuditNamespaces = []string{"ns-3", "ns-2", "ns-missing", "ns-3"}
	require.Equal(t, []string{"ns-3"}, d.newActivitiesWithParams(params).sampledAuditNamespaces(),
		"configured list, minus namespaces not active here, without duplicates")
}

func TestSampledAudit_ReportsMissOnlyOnceConfirmed(t *testing.T) {
	d := newTestDeps(t)
	expectSampledNamespace(d, "sched-1")
	missed := testNow.Add(-3 * time.Hour) // 09:00
	runs := startedRuns("sched-1", testNow.Add(-6*time.Hour), testNow.Add(-time.Hour), missed)

	// Pass 1 audits the sample; pass 2 re-audits it as a suspect and does not sample it again.
	d.frontendClient.EXPECT().DescribeSchedule(gomock.Any(), gomock.Any()).Return(hourlySchedule(), nil).Times(2)
	d.visibilityManager.EXPECT().ListWorkflowExecutions(gomock.Any(), gomock.Any()).
		Return(&manager.ListWorkflowExecutionsResponse{Executions: runs}, nil).Times(2)

	rec := metricstest.NewCaptureHandler()
	d.metricsHandler = rec
	capture := rec.StartCapture()
	defer rec.StopCapture(capture)
	a := d.newActivitiesWithParams(sampledAuditParams())

	require.NoError(t, a.runSampledAudit(context.Background()))
	snapshot := capture.Snapshot()
	require.Len(t, snapshot[metrics.ScheduleInvariantsScannerSampledAuditAuditedCount.Name()], 1)
	require.Empty(t, snapshot[metrics.ScheduleInvariantsScannerSampledAuditMissCount.Name()],
		"a miss seen once is only a suspect")

	require.NoError(t, a.runSampledAudit(context.Background()))
	snapshot = capture.Snapshot()
	miss := snapshot[metrics.ScheduleInvariantsScannerSampledAuditMissCount.Name()]
	require.Len(t, miss, 1)
	require.Equal(t, int64(1), miss[0].Value)
	require.Equal(t, "ns-1", miss[0].Tags["namespace"])
	require.Empty(t, a.suspects, "a confirmed suspect is not carried forward")
}

func TestSampledAudit_SuspectClearedWhenRunAppears(t *testing.T) {
	d := newTestDeps(t)
	expectSampledNamespace(d, "sched-1")
	first, last := testNow.Add(-6*time.Hour), testNow.Add(-time.Hour)
	missed := testNow.Add(-3 * time.Hour)

	d.frontendClient.EXPECT().DescribeSchedule(gomock.Any(), gomock.Any()).Return(hourlySchedule(), nil).Times(2)
	gomock.InOrder(
		d.visibilityManager.EXPECT().ListWorkflowExecutions(gomock.Any(), gomock.Any()).
			Return(&manager.ListWorkflowExecutionsResponse{Executions: startedRuns("sched-1", first, last, missed)}, nil),
		// Indexed late: the run is there on the re-check.
		d.visibilityManager.EXPECT().ListWorkflowExecutions(gomock.Any(), gomock.Any()).
			Return(&manager.ListWorkflowExecutionsResponse{Executions: startedRuns("sched-1", first, last)}, nil),
	)

	rec := metricstest.NewCaptureHandler()
	d.metricsHandler = rec
	capture := rec.StartCapture()
	defer rec.StopCapture(capture)
	a := d.newActivitiesWithParams(sampledAuditParams())

	require.NoError(t, a.runSampledAudit(context.Background()))
	require.NoError(t, a.runSampledAudit(context.Background()))

	snapshot := capture.Snapshot()
	require.Empty(t, snapshot[metrics.ScheduleInvariantsScannerSampledAuditMissCount.Name()])
	require.Len(t, snapshot[metrics.ScheduleInvariantsScannerSampledAuditUnconfirmedCount.Name()], 1)
}

func TestSampledAudit_DeletedScheduleIsDropped(t *testing.T) {
	d := newTestDeps(t)
	expectSampledNamespace(d, "sched-1")
	d.frontendClient.EXPECT().DescribeSchedule(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewNotFound("schedule not found"))

	rec := metricstest.NewCaptureHandler()
	d.metricsHandler = rec
	capture := rec.StartCapture()
	defer rec.StopCapture(capture)

	require.NoError(t, d.newActivitiesWithParams(sampledAuditParams()).runSampledAudit(context.Background()))
	snapshot := capture.Snapshot()
	require.Empty(t, snapshot[metrics.ScheduleInvariantsScannerErrorCount.Name()])
	require.Empty(t, snapshot[metrics.ScheduleInvariantsScannerSampledAuditAuditedCount.Name()])
}

func TestSampledAudit_BusyNamespaceIsSkippedWithoutRetry(t *testing.T) {
	d := newTestDeps(t)
	expectSampledNamespace(d, "sched-1")
	d.frontendClient.EXPECT().DescribeSchedule(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "busy")).Times(1)

	rec := metricstest.NewCaptureHandler()
	d.metricsHandler = rec
	capture := rec.StartCapture()
	defer rec.StopCapture(capture)

	require.NoError(t, d.newActivitiesWithParams(sampledAuditParams()).runSampledAudit(context.Background()))
	errs := capture.Snapshot()[metrics.ScheduleInvariantsScannerErrorCount.Name()]
	require.Len(t, errs, 1)
	require.Equal(t, sampledAuditSubScanner, errs[0].Tags["sub_scanner"])
}

func TestSampledAudit_FailedRecheckKeepsSuspect(t *testing.T) {
	d := newTestDeps(t)
	expectSampledNamespace(d, "sched-1")
	d.frontendClient.EXPECT().DescribeSchedule(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "busy"))
	a := d.newActivitiesWithParams(sampledAuditParams())
	missed := []time.Time{testNow.Add(-3 * time.Hour)}
	a.addSuspect("ns-1", "sched-1", missed)

	require.NoError(t, a.runSampledAudit(context.Background()))
	require.Equal(t, map[suspectKey][]time.Time{{namespace: "ns-1", scheduleID: "sched-1"}: missed}, a.suspects)
}

func TestUnexplainedMisses(t *testing.T) {
	hour := func(h int) time.Time { return time.Date(2026, 8, 21, h, 0, 0, 0, time.UTC) }
	scheduled := func(hours ...int) []scheduleaudit.ScheduledTime {
		var out []scheduleaudit.ScheduledTime
		for _, h := range hours {
			out = append(out, scheduleaudit.ScheduledTime{Nominal: hour(h), Jittered: hour(h)})
		}
		return out
	}
	realMiss := func(times ...time.Time) map[time.Time]string {
		m := map[time.Time]string{}
		for _, t := range times {
			m[t] = "real_miss"
		}
		return m
	}
	base := func() scheduleaudit.Result {
		return scheduleaudit.Result{
			WindowStart: hour(5),
			WindowEnd:   hour(12),
			CreateTime:  hour(0),
			Scheduled:   scheduled(6, 7, 8, 9, 10, 11),
			Expected:    6,
			Actual:      5,
			Missed:      realMiss(hour(9)),
		}
	}

	tests := []struct {
		name   string
		result func() scheduleaudit.Result
		loaded []scheduleaudit.Execution
		want   []time.Time
		class  string
	}{
		{
			name:   "unexplained",
			result: base,
			want:   []time.Time{hour(9)},
		},
		{
			name: "created just after the nominal time",
			result: func() scheduleaudit.Result {
				r := base()
				r.CreateTime = hour(9).Add(19 * time.Second)
				r.WindowStart = hour(9).Add(19 * time.Second)
				return r
			},
			class: classCreatedAfterNominal,
		},
		{
			name: "never ran",
			result: func() scheduleaudit.Result {
				r := base()
				r.CreateTime = hour(6)
				r.Actual = 0
				r.Missed = realMiss(hour(6), hour(7))
				return r
			},
			class: classNeverRan,
		},
		{
			name: "frequent schedule with a small share missed",
			result: func() scheduleaudit.Result {
				r := base()
				r.Expected = 960
				r.Actual = 959
				return r
			},
			class: classFrequentPartial,
		},
		{
			// The 08:00 run is the schedule's own; the others are not exactly an hour away.
			name:   "no unscheduled run exactly an hour away",
			result: base,
			loaded: []scheduleaudit.Execution{{NominalTime: hour(8)}, {NominalTime: hour(8).Add(30 * time.Minute)}, {NominalTime: hour(8).Add(time.Second)}},
			want:   []time.Time{hour(9)},
		},
		{
			name:   "run exactly an hour away, at an unscheduled time",
			result: func() scheduleaudit.Result { r := base(); r.Scheduled = scheduled(6, 7, 9, 10, 11); return r },
			loaded: []scheduleaudit.Execution{{NominalTime: hour(8)}},
			class:  classTimezoneOffset,
		},
		{
			name:   "run an hour away but before the window",
			result: func() scheduleaudit.Result { r := base(); r.WindowStart = hour(8).Add(30 * time.Minute); return r },
			loaded: []scheduleaudit.Execution{{NominalTime: hour(8)}},
			want:   []time.Time{hour(9)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := newTestDeps(t)
			rec := metricstest.NewCaptureHandler()
			d.metricsHandler = rec
			capture := rec.StartCapture()
			defer rec.StopCapture(capture)

			got := d.newActivities().unexplainedMisses(tc.result(), tc.loaded)
			require.Equal(t, tc.want, got)
			filtered := capture.Snapshot()[metrics.ScheduleInvariantsScannerSampledAuditFilteredCount.Name()]
			if tc.class == "" {
				require.Empty(t, filtered)
				return
			}
			require.Len(t, filtered, 1)
			require.Equal(t, tc.class, filtered[0].Tags["class"])
		})
	}
}
