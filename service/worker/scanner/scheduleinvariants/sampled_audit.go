package scheduleinvariants

import (
	"context"
	"fmt"
	"io"
	"slices"
	"time"

	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/service/worker/scheduler/scheduleaudit"
)

const (
	sampledAuditSubScanner = "sampled_audit"

	// sampledAuditCandidatePageSize is the size of the single visibility page each pass picks
	// its sample from.
	sampledAuditCandidatePageSize = 50
	// sampledAuditMaxSchedulesPerNamespace caps SampledAuditSchedulesPerNamespace, so a
	// misconfiguration can't turn the sample into a namespace-wide audit.
	sampledAuditMaxSchedulesPerNamespace = 2
	// sampledAuditMaxSuspects bounds the in-memory set of schedules waiting for confirmation.
	sampledAuditMaxSuspects = 1000
	// sampledAuditExecutionPageSize and sampledAuditMaxExecutionPages bound the visibility
	// reads for one audit. A schedule whose window holds more starts than that is skipped.
	sampledAuditExecutionPageSize = 1000
	sampledAuditMaxExecutionPages = 5
	// sampledAuditMaxLoggedMisses bounds how many missed times one log line carries.
	sampledAuditMaxLoggedMisses = 5

	// createGrace: a nominal time less than this before the schedule's create time is not a
	// miss. A schedule created a few seconds after a nominal time, before its jittered fire,
	// is never expected to take that action.
	createGrace = time.Minute
	// A schedule expecting at least frequentScheduleMinExpected fires in the window that
	// missed no more than frequentScheduleMaxMissedPercent of them is treated as overlap or
	// backlog noise: it recovers at its next fire.
	frequentScheduleMinExpected      = 48
	frequentScheduleMaxMissedPercent = 5
	// timezoneOffset: a miss with an unscheduled run exactly this far away is a timezone
	// rules disagreement (seen for America/Winnipeg in manual audits), not a lost action.
	timezoneOffset = time.Hour
)

// Classes of real_miss that the sampled audit filters out as known false positives.
const (
	classCreatedAfterNominal = "created_after_nominal"
	classNeverRan            = "never_ran"
	classTimezoneOffset      = "timezone_offset"
	classFrequentPartial     = "frequent_partial"
)

type suspectKey struct {
	namespace  string
	scheduleID string
}

// ScanSampledAudit is a long-running activity that, on each pass, audits a few running V2
// (CHASM) schedules per namespace, picked at random: it recomputes each schedule's expected
// fires over a recent window and checks them against the workflows the schedule started.
//
// A miss is reported only after it is seen twice. A schedule with unexplained misses becomes a
// suspect and is audited again on the next pass; only the misses found both times are counted
// and logged. This keeps visibility lag and one-off races out of the metric.
//
// Calls are paced to stay far below any customer's limits: at most
// sampledAuditMaxSchedulesPerNamespace DescribeSchedule frontend calls per namespace per pass
// (plus one per suspect), under SampledAuditFrontendRPS across all namespaces, with no retries.
// Visibility reads go to the visibility manager directly at background-low priority, under the
// scanner's shared VisibilityRPS limiter.
func (a *Activities) ScanSampledAudit(ctx context.Context) error {
	return a.runForeverWithInterval(ctx, a.runSampledAudit)
}

func (a *Activities) runSampledAudit(ctx context.Context) error {
	for _, nsName := range a.sampledAuditNamespaces() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := a.sampledAuditNamespace(ctx, nsName); err != nil {
			a.recordScanError(nsName, sampledAuditSubScanner, err)
		}
	}
	return nil
}

// sampledAuditNamespaces returns the configured namespaces that are active in this cluster, or
// every active namespace when none are configured.
func (a *Activities) sampledAuditNamespaces() []string {
	active := a.ListAllNamespaces()
	configured := a.opts().SampledAuditNamespaces
	if len(configured) == 0 {
		return active
	}
	var out []string
	for _, name := range configured {
		if slices.Contains(active, name) && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	return out
}

func (a *Activities) sampledAuditNamespace(ctx context.Context, nsName string) error {
	ns, err := a.namespaceRegistry.GetNamespace(namespace.Name(nsName))
	if err != nil {
		return err
	}
	// Mark in-process visibility reads as background-low work attributed to this namespace, the
	// lowest priority for the persistence rate limiter.
	ctx = headers.SetCallerInfo(ctx, headers.NewBackgroundLowCallerInfo(nsName))
	opts := a.opts()
	windowEnd := a.timeSource.Now().UTC().Add(-opts.SampledAuditSettleMargin)

	// Re-audit last pass's suspects first, over a window starting before their earliest miss, so
	// the misses being confirmed are still inside it, with room for the timezone check.
	// A failed re-check (say, the namespace is busy) keeps it and the remaining suspects for the
	// next pass.
	suspects := a.takeSuspects(nsName)
	rechecked := map[string]struct{}{}
	for scheduleID, missed := range suspects {
		results, loaded, err := a.auditSchedules(ctx, ns, []string{scheduleID}, missed[0].Add(-timezoneOffset-time.Second), windowEnd)
		if err != nil {
			for id, m := range suspects {
				if _, done := rechecked[id]; !done {
					a.addSuspect(nsName, id, m)
				}
			}
			return err
		}
		rechecked[scheduleID] = struct{}{}
		a.confirmSuspect(nsName, scheduleID, missed, results, loaded)
	}

	sample, err := a.sampleSchedules(ctx, ns, min(opts.SampledAuditSchedulesPerNamespace, sampledAuditMaxSchedulesPerNamespace))
	if err != nil {
		return err
	}
	sample = slices.DeleteFunc(sample, func(id string) bool {
		_, ok := rechecked[id]
		return ok
	})
	if len(sample) == 0 {
		return nil
	}
	results, loaded, err := a.auditSchedules(ctx, ns, sample, windowEnd.Add(-opts.SampledAuditWindow), windowEnd)
	for _, r := range results {
		a.evaluateSample(r, loaded[r.ScheduleID])
	}
	return err
}

// sampledAuditCandidateQuery selects running, unpaused schedules. The explicit
// TemporalNamespaceDivision filter keeps the listing to V2 (CHASM) schedules; it is what the
// visibility layer would add for this archetype, spelled out so it can't silently widen.
func sampledAuditCandidateQuery() string {
	return fmt.Sprintf(
		`%s = "%d" AND TemporalSchedulePaused = false AND ExecutionStatus = "Running"`,
		sadefs.TemporalNamespaceDivision,
		chasm.SchedulerArchetypeID,
	)
}

// sampleSchedules reads one page of candidate schedules and returns up to k of them at random.
// One page is cheap and bounded; the sample favors whatever order visibility returns, which is
// acceptable for a background spot check.
func (a *Activities) sampleSchedules(ctx context.Context, ns *namespace.Namespace, k int) ([]string, error) {
	if k <= 0 {
		return nil, nil
	}
	if err := a.rateLimiter.Wait(ctx); err != nil {
		return nil, err
	}
	resp, err := a.visibilityManager.ListChasmExecutions(ctx, &visibilityservice.ListChasmExecutionsRequest{
		ArchetypeId: chasm.SchedulerArchetypeID,
		NamespaceId: ns.ID().String(),
		Namespace:   ns.Name().String(),
		Query:       sampledAuditCandidateQuery(),
		PageSize:    sampledAuditCandidatePageSize,
	})
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(resp.GetExecutions()))
	for _, exec := range resp.GetExecutions() {
		ids = append(ids, exec.GetBusinessId())
	}
	a.shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	return ids[:min(k, len(ids))], nil
}

// auditSchedules runs the schedule audit over the given schedules for (windowStart, windowEnd].
// It returns every result the audit produced, even when it also returns an error, along with
// all visibility rows it read per schedule (including runs the audit itself discarded, which
// the timezone filter needs).
func (a *Activities) auditSchedules(
	ctx context.Context,
	ns *namespace.Namespace,
	scheduleIDs []string,
	windowStart, windowEnd time.Time,
) ([]scheduleaudit.Result, map[string][]scheduleaudit.Execution, error) {
	loaders := &auditLoaders{a: a, ns: ns, loaded: map[string][]scheduleaudit.Execution{}}
	auditor := &scheduleaudit.Auditor{
		WindowStart: windowStart,
		WindowEnd:   windowEnd,
		AsOf:        a.timeSource.Now().UTC(),
		Concurrency: 1,
		Progress:    io.Discard,
		Schedules:   loaders,
		Executions:  loaders,
		Stats:       scheduleaudit.NewStats(),
	}
	targets := make(chan scheduleaudit.Target, len(scheduleIDs))
	for _, id := range scheduleIDs {
		targets <- scheduleaudit.Target{Namespace: ns.Name().String(), ScheduleID: id}
	}
	close(targets)
	var results []scheduleaudit.Result
	err := auditor.Run(ctx, targets, func(r scheduleaudit.Result) error {
		results = append(results, r)
		return nil
	})
	return results, loaders.loaded, err
}

// evaluateSample records a sampled schedule's audit and holds any unexplained misses for
// confirmation on the next pass.
func (a *Activities) evaluateSample(r scheduleaudit.Result, loaded []scheduleaudit.Execution) {
	metrics.ScheduleInvariantsScannerSampledAuditAuditedCount.With(a.metricsHandler).Record(1)
	if !r.Complete() {
		metrics.ScheduleInvariantsScannerSampledAuditInconclusiveCount.With(a.metricsHandler).Record(1)
		return
	}
	misses := a.unexplainedMisses(r, loaded)
	if len(misses) == 0 {
		return
	}
	a.logger.Debug("sampled schedule audit found unexplained misses; re-checking next pass",
		tag.WorkflowNamespace(r.Namespace),
		tag.ScheduleID(r.ScheduleID),
		tag.NewInt("missed", len(misses)))
	a.addSuspect(r.Namespace, r.ScheduleID, misses)
}

// confirmSuspect re-checks a suspect's earlier misses. Only misses found on both passes are
// counted and logged.
func (a *Activities) confirmSuspect(
	nsName, scheduleID string,
	earlier []time.Time,
	results []scheduleaudit.Result,
	loaded map[string][]scheduleaudit.Execution,
) {
	var confirmed []time.Time
	var r scheduleaudit.Result
	if len(results) == 1 && results[0].Complete() {
		r = results[0]
		now := a.unexplainedMisses(r, loaded[scheduleID])
		for _, t := range earlier {
			if slices.ContainsFunc(now, t.Equal) {
				confirmed = append(confirmed, t)
			}
		}
	}
	if len(confirmed) == 0 {
		// Gone (deleted, paused, updated) or the run showed up late: not a miss.
		metrics.ScheduleInvariantsScannerSampledAuditUnconfirmedCount.With(a.metricsHandler).Record(1)
		a.logger.Debug("sampled schedule audit suspect not confirmed on re-check",
			tag.WorkflowNamespace(nsName), tag.ScheduleID(scheduleID))
		return
	}
	metrics.ScheduleInvariantsScannerSampledAuditMissCount.With(
		a.metricsHandler.WithTags(metrics.NamespaceTag(nsName))).Record(int64(len(confirmed)))
	logged := confirmed[:min(len(confirmed), sampledAuditMaxLoggedMisses)]
	a.logger.Warn("sampled schedule audit confirmed missed actions",
		tag.WorkflowNamespace(nsName),
		tag.ScheduleID(scheduleID),
		tag.NewStringTag("overlap-policy", r.OverlapPolicy.String()),
		tag.NewDurationTag("catchup-window", r.CatchupWindow),
		tag.NewTimeTag("create-time", r.CreateTime),
		tag.NewInt("expected", r.Expected),
		tag.NewInt("actual", r.Actual),
		tag.NewInt("missed", len(confirmed)),
		tag.NewAnyTag("missed-nominal-times", logged))
}

// unexplainedMisses returns r's real_miss nominal times minus the known false-positive classes
// (see the class constants), recording a metric for each one filtered out.
func (a *Activities) unexplainedMisses(r scheduleaudit.Result, loaded []scheduleaudit.Execution) []time.Time {
	misses := r.RealMisses()
	if len(misses) == 0 {
		return nil
	}
	filtered := func(class string, n int) {
		metrics.ScheduleInvariantsScannerSampledAuditFilteredCount.With(
			a.metricsHandler.WithTags(metrics.StringTag("class", class))).Record(int64(n))
	}
	// Created inside the window and never started anything: usually a namespace with no worker
	// (a preview or PR environment) or a first run that is still going.
	if r.Actual == 0 && r.Expected > 1 && r.CreateTime.After(r.WindowStart) {
		filtered(classNeverRan, len(misses))
		return nil
	}
	if r.Expected >= frequentScheduleMinExpected && len(misses)*100 <= r.Expected*frequentScheduleMaxMissedPercent {
		filtered(classFrequentPartial, len(misses))
		return nil
	}
	// Keyed by UnixNano: time.Time map keys also compare location.
	scheduled := make(map[int64]struct{}, len(r.Scheduled))
	for _, st := range r.Scheduled {
		scheduled[st.Nominal.UnixNano()] = struct{}{}
	}
	var out []time.Time
	for _, t := range misses {
		switch {
		case !r.CreateTime.IsZero() && t.Before(r.CreateTime.Add(createGrace)):
			filtered(classCreatedAfterNominal, 1)
		case hasRunAtOffset(t, r.WindowStart, r.WindowEnd, loaded, scheduled):
			filtered(classTimezoneOffset, 1)
		default:
			out = append(out, t)
		}
	}
	return out
}

// hasRunAtOffset reports whether a run exists exactly timezoneOffset before or after nominal,
// at a time inside the window that the schedule did not expect to fire. Runs outside the window
// are skipped: the loaded rows include earlier runs, which the window's expected fires don't cover.
func hasRunAtOffset(nominal, windowStart, windowEnd time.Time, loaded []scheduleaudit.Execution, scheduled map[int64]struct{}) bool {
	for _, e := range loaded {
		if !e.NominalTime.After(windowStart) || e.NominalTime.After(windowEnd) {
			continue
		}
		if _, ok := scheduled[e.NominalTime.UnixNano()]; ok {
			continue
		}
		if e.NominalTime.Equal(nominal.Add(-timezoneOffset)) || e.NominalTime.Equal(nominal.Add(timezoneOffset)) {
			return true
		}
	}
	return false
}

func (a *Activities) addSuspect(nsName, scheduleID string, misses []time.Time) {
	a.suspectsMu.Lock()
	defer a.suspectsMu.Unlock()
	if a.suspects == nil {
		a.suspects = map[suspectKey][]time.Time{}
	}
	if len(a.suspects) >= sampledAuditMaxSuspects {
		return
	}
	a.suspects[suspectKey{namespace: nsName, scheduleID: scheduleID}] = misses
}

// takeSuspects removes and returns the namespace's suspects, keyed by schedule ID. Each
// suspect's misses are in time order.
func (a *Activities) takeSuspects(nsName string) map[string][]time.Time {
	a.suspectsMu.Lock()
	defer a.suspectsMu.Unlock()
	out := map[string][]time.Time{}
	for k, misses := range a.suspects {
		if k.namespace == nsName {
			out[k.scheduleID] = misses
			delete(a.suspects, k)
		}
	}
	return out
}
