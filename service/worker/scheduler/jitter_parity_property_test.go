package scheduler_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/server/chasm"
	chasmscheduler "go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"go.temporal.io/server/common/dynamicconfig"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"pgregory.net/rapid"
)

// parityObservation is the user-visible outcome compared between V1 and V2.
type parityObservation struct {
	Starts              []string
	ActionCount         int64
	OverlapSkipped      int64
	BufferDropped       int64
	MissedCatchupWindow int64
}

// TestJitterPauseUpdateParityV1V2 drives the real V1 workflow and the real V2
// CHASM scheduler through the same random timeline of pause, unpause and
// update (including jitter changes) and requires identical starts and counters.
func TestJitterPauseUpdateParityV1V2(t *testing.T) {
	t.Parallel()
	// Ten batches of rapid's default 100 cases: the narrow pause window needs a
	// few hundred cases to surface reliably.
	for i := range 10 {
		t.Run(fmt.Sprintf("batch%d", i), func(t *testing.T) {
			rapid.Check(t, func(rt *rapid.T) {
				start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				interval := rapid.SampledFrom([]time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}).Draw(rt, "interval")
				phase := time.Duration(rapid.Int64Range(0, int64(interval/time.Second)-1).Draw(rt, "phaseSec")) * time.Second
				jitter := drawJitter(rt, "jitter")
				sched := paritySchedule(interval, phase, jitter)
				horizon := 4*interval + 10*time.Minute + parityOffset

				// Ops land half a millisecond off: task and fire times are millisecond-aligned,
				// so V1 timer/signal ordering never ties.
				paused := false
				var ops []legacyscheduler.ParityOp
				for i := range rapid.IntRange(0, 6).Draw(rt, "numOps") {
					at := drawOpAt(rt, i, interval, phase, jitter, horizon)
					op := legacyscheduler.ParityOp{At: at}
					switch rapid.SampledFrom([]string{"pause", "unpause", "updateSame", "updateJitter"}).Draw(rt, fmt.Sprintf("op%dKind", i)) {
					case "pause":
						op.Patch = &schedulepb.SchedulePatch{Pause: "pause"}
					case "unpause":
						op.Patch = &schedulepb.SchedulePatch{Unpause: "unpause"}
					case "updateSame":
						op.Update = proto.CloneOf(sched)
					case "updateJitter":
						op.Update = proto.CloneOf(sched)
						op.Update.Spec.Jitter = durationpb.New(drawJitter(rt, fmt.Sprintf("op%dJitter", i)))
					default:
						rt.Fatalf("unhandled op kind")
					}
					ops = append(ops, op)
				}
				slices.SortStableFunc(ops, func(a, b legacyscheduler.ParityOp) int { return int(a.At - b.At) })
				// V1 keeps one pending patch, so same-instant patches overwrite each other.
				for i := 1; i < len(ops); i++ {
					ops[i].At = max(ops[i].At, ops[i-1].At+time.Millisecond)
				}
				// Updates replace State; carry the pause state the prior ops left behind.
				for i := range ops {
					switch {
					case ops[i].Patch != nil:
						paused = ops[i].Patch.Pause != "" || paused && ops[i].Patch.Unpause == ""
					case ops[i].Update != nil:
						ops[i].Update.State = &schedulepb.ScheduleState{Paused: paused}
					default:
					}
				}

				v1 := observeV1(t, sched, start, ops, horizon)
				v2 := observeV2(t, sched, start, ops, horizon)
				v2 = withoutKnownV1CacheDrops(rt, v1, v2, start, ops)
				v1 = withoutKnownV2JitterLoweringDrops(rt, v1, v2, start, ops)
				if !parityEqual(v1, v2) {
					rt.Fatalf("V1 and V2 diverge\nV1: %+v\nV2: %+v", v1, v2)
				}
			})
		})
	}
}

const parityOffset = 500 * time.Microsecond

// drawOpAt picks an op time, biased into the windows around nominal times
// where pending jittered actions live.
func drawOpAt(rt *rapid.T, i int, interval, phase, jitter, horizon time.Duration) time.Duration {
	var at time.Duration
	if rapid.Bool().Draw(rt, fmt.Sprintf("op%dNearNominal", i)) {
		k := time.Duration(rapid.IntRange(0, 3).Draw(rt, fmt.Sprintf("op%dSlot", i)))
		window := max(jitter, time.Second)
		delta := time.Duration(rapid.Int64Range(-int64(window/time.Millisecond), int64(window/time.Millisecond)).Draw(rt, fmt.Sprintf("op%dDeltaMs", i))) * time.Millisecond
		at = max(phase+k*interval+delta, 0)
	} else {
		at = time.Duration(rapid.Int64Range(0, int64(horizon/time.Millisecond)-1).Draw(rt, fmt.Sprintf("op%dAtMs", i))) * time.Millisecond
	}
	return min(at, horizon-time.Second) + parityOffset
}

func drawJitter(rt *rapid.T, label string) time.Duration {
	return rapid.SampledFrom([]time.Duration{0, 10 * time.Second, time.Minute, 4 * time.Minute, 10 * time.Minute}).Draw(rt, label)
}

func paritySchedule(interval, phase, jitter time.Duration) *schedulepb.Schedule {
	return &schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{
			Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(interval), Phase: durationpb.New(phase)}},
			Jitter:   durationpb.New(jitter),
		},
		Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{
			StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
				WorkflowId:   "wid",
				WorkflowType: &commonpb.WorkflowType{Name: "wt"},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: "tq"},
			},
		}},
		Policies: &schedulepb.SchedulePolicies{
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
			CatchupWindow: durationpb.New(time.Hour),
		},
		State: &schedulepb.ScheduleState{},
	}
}

func observeV1(t *testing.T, sched *schedulepb.Schedule, start time.Time, ops []legacyscheduler.ParityOp, horizon time.Duration) parityObservation {
	starts, info := legacyscheduler.RunV1ForParity(t, proto.CloneOf(sched),
		schedulertest.NamespaceID, schedulertest.ScheduleID, start, ops, horizon)
	obs := parityObservation{
		ActionCount:         info.GetActionCount(),
		OverlapSkipped:      info.GetOverlapSkipped(),
		BufferDropped:       info.GetBufferDropped(),
		MissedCatchupWindow: info.GetMissedCatchupWindow(),
	}
	for _, s := range starts {
		obs.Starts = append(obs.Starts, formatStart(s.WorkflowID, s.At))
	}
	return obs
}

func observeV2(t *testing.T, sched *schedulepb.Schedule, start time.Time, ops []legacyscheduler.ParityOp, horizon time.Duration) parityObservation {
	d := schedulertest.NewDriver(t,
		schedulertest.WithStartTime(start),
		schedulertest.WithSchedule(proto.CloneOf(sched)),
	)
	for _, op := range ops {
		d.RunUntil(start.Add(op.At))
		if op.Patch != nil {
			require.NoError(t, d.Patch(op.Patch))
		} else {
			require.NoError(t, d.Update(proto.CloneOf(op.Update)))
		}
	}
	d.RunUntil(start.Add(horizon))

	var obs parityObservation
	for _, s := range d.Starts() {
		obs.Starts = append(obs.Starts, formatStart(s.WorkflowID, s.At))
	}
	d.ReadScheduler(func(s *chasmscheduler.Scheduler, _ chasm.Context) {
		obs.ActionCount = s.Info.GetActionCount()
		obs.OverlapSkipped = s.Info.GetOverlapSkipped()
		obs.BufferDropped = s.Info.GetBufferDropped()
		obs.MissedCatchupWindow = s.Info.GetMissedCatchupWindow()
	})
	return obs
}

func formatStart(workflowID string, at time.Time) string {
	return workflowID + " @ " + at.Format(time.RFC3339Nano)
}

// withoutKnownV1CacheDrops removes V2 starts that V1 drops only through a V1
// bug. A paused pass advances V1's cursor to now, past a pending jittered
// action's nominal time. V1's next-time cache searches by actual time, so the
// action survives while the cache holds it, but an Update (which clears the
// cache) or a pause outlasting the cache window makes V1 refill by nominal time
// from the cursor and lose it. V2 keeps such an action: a paused pass moves
// V1's cursor to the resume time, so any pause ending after the action's
// nominal time and before its fire qualifies. Any other
// divergence, including V2 missing a start V1 made, is left in place.
func withoutKnownV1CacheDrops(rt *rapid.T, v1, v2 parityObservation, start time.Time, ops []legacyscheduler.ParityOp) parityObservation {
	if slices.Equal(v1.Starts, v2.Starts) {
		return v2
	}
	inV1 := make(map[string]bool, len(v1.Starts))
	for _, s := range v1.Starts {
		inV1[s] = true
	}
	paused := pausedIntervals(start, ops)
	var kept []string
	var excused int64
	for _, s := range v2.Starts {
		if inV1[s] || !resumedInsidePendingWindow(rt, s, paused) {
			kept = append(kept, s)
			continue
		}
		excused++
	}
	v2.Starts = kept
	v2.ActionCount -= excused
	return v2
}

type pausedInterval struct{ from, to time.Time }

// pausedIntervals returns [pause, resume) spans; an Update carrying an
// unpaused State resumes like Unpause.
func pausedIntervals(start time.Time, ops []legacyscheduler.ParityOp) []pausedInterval {
	var out []pausedInterval
	var from time.Time
	paused := false
	for _, op := range ops {
		at := start.Add(op.At)
		nowPaused := paused
		switch {
		case op.Patch != nil && op.Patch.Pause != "":
			nowPaused = true
		case op.Patch != nil && op.Patch.Unpause != "":
			nowPaused = false
		case op.Update != nil:
			nowPaused = op.Update.GetState().GetPaused()
		default:
		}
		if nowPaused && !paused {
			from = at
		}
		if !nowPaused && paused {
			out = append(out, pausedInterval{from: from, to: at})
		}
		paused = nowPaused
	}
	return out
}

func resumedInsidePendingWindow(rt *rapid.T, entry string, paused []pausedInterval) bool {
	nominal, at := parseStart(rt, entry)
	for _, iv := range paused {
		if nominal.Before(iv.to) && iv.to.Before(at) {
			return true
		}
	}
	return false
}

// withoutKnownV2JitterLoweringDrops removes V1 starts that V2 drops through a
// known V2 limitation (PR #12810). An Update that lowers the jitter can move a
// pending action's fire before that Update, so V2 filters it and its cursor
// passes the action. If a later Update raises the jitter so the action fires
// after all, V2 can't walk back and drops it; V1 fires it. Excuses only a start
// with an Update before its fire under whose spec it would have fired before
// that Update. Any other divergence is left in place.
func withoutKnownV2JitterLoweringDrops(rt *rapid.T, v1, v2 parityObservation, start time.Time, ops []legacyscheduler.ParityOp) parityObservation {
	if slices.Equal(v1.Starts, v2.Starts) {
		return v1
	}
	inV2 := make(map[string]bool, len(v2.Starts))
	for _, s := range v2.Starts {
		inV2[s] = true
	}
	var kept []string
	var excused int64
	for _, s := range v1.Starts {
		if inV2[s] || !earlierUpdateMovedFireBeforeIt(rt, s, start, ops) {
			kept = append(kept, s)
			continue
		}
		excused++
	}
	v1.Starts = kept
	v1.ActionCount -= excused
	return v1
}

func earlierUpdateMovedFireBeforeIt(rt *rapid.T, entry string, start time.Time, ops []legacyscheduler.ParityOp) bool {
	nominal, at := parseStart(rt, entry)
	builder := legacyscheduler.NewSpecBuilder(dynamicconfig.GetIntPropertyFn(0), dynamicconfig.GetIntPropertyFn(0))
	for _, op := range ops {
		updateAt := start.Add(op.At)
		if op.Update == nil || !updateAt.After(nominal) || !updateAt.Before(at) {
			continue
		}
		compiled, err := builder.NewCompiledSpec(op.Update.GetSpec())
		if err != nil {
			rt.Fatalf("compile spec: %v", err)
		}
		next, err := compiled.GetNextTime(schedulertest.NamespaceID+"-"+schedulertest.ScheduleID, nominal.Add(-time.Second))
		if err != nil {
			rt.Fatalf("next time: %v", err)
		}
		if next.Nominal.Equal(nominal) && next.Next.Before(updateAt) {
			return true
		}
	}
	return false
}

func parseStart(rt *rapid.T, entry string) (nominal, at time.Time) {
	var nominalStr, atStr string
	if _, err := fmt.Sscanf(entry, "wid-%s @ %s", &nominalStr, &atStr); err != nil {
		rt.Fatalf("unparseable start %q: %v", entry, err)
	}
	nominal, err := time.Parse(time.RFC3339, nominalStr)
	if err != nil {
		rt.Fatalf("unparseable nominal in %q: %v", entry, err)
	}
	at, err = time.Parse(time.RFC3339Nano, atStr)
	if err != nil {
		rt.Fatalf("unparseable start time in %q: %v", entry, err)
	}
	return nominal, at
}

func parityEqual(v1, v2 parityObservation) bool {
	return slices.Equal(v1.Starts, v2.Starts) &&
		v1.ActionCount == v2.ActionCount &&
		v1.OverlapSkipped == v2.OverlapSkipped &&
		v1.BufferDropped == v2.BufferDropped &&
		v1.MissedCatchupWindow == v2.MissedCatchupWindow
}
