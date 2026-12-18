package spec

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"time"

	schedulepb "go.temporal.io/api/schedule/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The standalone planner exercises traversal across updates, retries and restarts.
// Planner retains one compiled spec and the actual time of the last consumed
// occurrence. A single owner must serialize its calls. Reconstruct the planner
// with the persisted cursor when resuming a batch.
type Planner struct {
	borrowed bool
	spec     *testPlan
	seed     string
	cursor   time.Time
}

func NewPlanner(input *schedulepb.ScheduleSpec, seed string, cursor time.Time) (*Planner, error) {
	return newPlanner(input, seed, cursor, false)
}

// NewBorrowedPlanner never clones the customer's spec. All inputs, including
// later updates, must be immutable for as long as the planner uses them.
func NewBorrowedPlanner(input *schedulepb.ScheduleSpec, seed string, cursor time.Time) (*Planner, error) {
	return newPlanner(input, seed, cursor, true)
}

func newPlanner(
	input *schedulepb.ScheduleSpec,
	seed string,
	cursor time.Time,
	borrowed bool,
) (*Planner, error) {
	cs, err := Compile(input)
	if err != nil {
		return nil, err
	}
	if !borrowed {
		cs.spec = proto.CloneOf(input)
	}
	return &Planner{borrowed: borrowed, spec: cs, seed: seed, cursor: cursor}, nil
}

// Update preserves pending jitter across unchanged requests. A different spec
// becomes effective after the later of effective and the existing cursor.
// Reconstruct explicitly to refresh named zone data without changing the spec.
func (p *Planner) Update(input *schedulepb.ScheduleSpec, effective time.Time) error {
	if proto.Equal(input, p.spec.Original()) {
		return nil
	}
	next, err := newPlanner(input, p.seed, p.cursor, p.borrowed)
	if err != nil {
		return err
	}
	if effective.After(next.cursor) {
		next.cursor = effective
	}
	*p = *next
	return nil
}

func (p *Planner) Cursor() time.Time { return p.cursor }

// Preview walks from the consumed cursor so a still-pending jittered occurrence
// remains visible even after its nominal time.
func (p *Planner) Preview(now time.Time, count int) ([]GetNextTimeResult, error) {
	// A nominal earlier than now minus maximum jitter cannot still be pending.
	after := p.cursor
	if lower := now.Add(-max(time.Duration(0), p.spec.spec.GetJitter().AsDuration())); lower.After(after) {
		after = lower
	}
	var out []GetNextTimeResult
	for len(out) < count {
		r, err := p.spec.GetNextTime(p.seed, after)
		if err != nil {
			return nil, err
		}
		if r.Next.IsZero() {
			break
		}
		after = r.Next
		if r.Next.After(now) {
			out = append(out, r)
		}
	}
	return out, nil
}

// Advance consumes up to count results through an inclusive actual-time bound.
// A failed batch leaves the cursor unchanged. Use a separate planner for backfills.
func (p *Planner) Advance(end time.Time, count int) ([]GetNextTimeResult, error) {
	after := p.cursor
	var out []GetNextTimeResult
	for len(out) < count {
		r, err := p.spec.GetNextTime(p.seed, after)
		if err != nil {
			return nil, err
		}
		if r.Next.IsZero() || r.Next.After(end) {
			break
		}
		out = append(out, r)
		after = r.Next
	}
	p.cursor = after
	return out, nil
}

func TestPendingAcrossUpdate(t *testing.T) {
	s := &schedulepb.ScheduleSpec{
		CronString: []string{"@every 15m"},
		Jitter:     durationpb.New(10 * time.Minute),
	}
	start := time.Unix(1800000000, 0).UTC()
	p, err := NewPlanner(s, "seed", start)
	if err != nil {
		t.Fatal(err)
	}
	original := p.spec
	expected, err := p.Preview(start, 20)
	if err != nil || len(expected) != 20 {
		t.Fatal(err)
	}
	pending := expected[0]
	mid := pending.Nominal.Add(pending.Next.Sub(pending.Nominal) / 2)
	if !mid.After(pending.Nominal) {
		t.Fatal("fixture needs positive jitter")
	}
	for range 3 {
		if err = p.Update(proto.CloneOf(s), mid); err != nil || p.spec != original {
			t.Fatal("unnecessary invalidation", err)
		}
		if got, e := p.Advance(mid, 5); e != nil || len(got) != 0 || !p.Cursor().Equal(start) {
			t.Fatal(got, e)
		}
		if got, e := p.Preview(mid, 1); e != nil || !slices.Equal(got, expected[:1]) {
			t.Fatal(got, e)
		}
	}
	var all []GetNextTimeResult
	for range 7 {
		got, e := p.Advance(expected[19].Next, 3)
		if e != nil {
			t.Fatal(e)
		}
		all = append(all, got...)
		p, err = NewPlanner(s, "seed", p.Cursor())
		if err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(all, expected) {
		t.Fatal("chunk/restart mismatch")
	}
	s.CronString[0] = "invalid"
	if p.Update(s, mid) == nil || !p.Cursor().Equal(expected[19].Next) {
		t.Fatal("failed update changed progress")
	}
	s.CronString[0] = "@every 1h"
	if p.Update(s, mid) != nil || !p.Cursor().Equal(expected[19].Next) {
		t.Fatal("rewound cursor")
	}
}

// Mirror Planner.qnt's two finite schedules. Use the production jitter draw
// with independently specified caps. No calendar search in the reference.
func TestPlannerLedger(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tick := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }
	specs := []*schedulepb.ScheduleSpec{
		{
			CronString: []string{"0,3,5,8 0 0 1 1 * 2026"},
			ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
				{Second: "3"},
			},
			Jitter: durationpb.New(4 * time.Second),
		},
		{CronString: []string{"1,4,6,9 0 0 1 1 * 2026"}, Jitter: durationpb.New(4 * time.Second)},
	}
	const seed = "planner"
	var ledger [2][]GetNextTimeResult
	for v, pairs := range [][][2]int{{{0, 3}, {5, 3}, {8, 4}}, {{1, 3}, {4, 2}, {6, 3}, {9, 4}}} {
		for _, pair := range pairs {
			n := tick(pair[0])
			fire := new(CompiledSpec).addJitter(seed, n, time.Duration(pair[1])*time.Second)
			ledger[v] = append(ledger[v], GetNextTimeResult{Nominal: n, Next: fire})
		}
	}
	rng := rand.New(rand.NewPCG(44, 1))
	for trial := range 200 {
		v, now, checkpoint := 0, 0, tick(-1)
		pending := ledger[v]
		construct := func() *Planner {
			p, err := newPlanner(specs[v], seed, checkpoint, trial%2 == 0)
			if err != nil {
				t.Fatal(err)
			}
			return p
		}
		p := construct()
		for step := range 20 {
			now = min(13, now+rng.IntN(3))
			at := tick(now)
			op := rng.IntN(6)
			switch op {
			case 0, 1, 2: // wake, retry, or abort after speculative evaluation
				got, err := p.Advance(at, 1)
				var want []GetNextTimeResult
				if len(pending) > 0 && !pending[0].Next.After(at) {
					want = pending[:1]
				}
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("%d/%d advance got %v want %v err %v", trial, step, got, want, err)
				}
				if op == 2 {
					p = construct()
				} else if len(want) > 0 {
					checkpoint = want[0].Next
					pending = pending[1:]
				}
			case 3:
				p = construct()
			default:
				if op == 5 {
					v = 1 - v
					checkpoint = at
					pending = ledger[v]
					for len(pending) > 0 && !pending[0].Nominal.After(at) {
						pending = pending[1:]
					}
				}
				if err := p.Update(proto.CloneOf(specs[v]), at); err != nil {
					t.Fatal(err)
				}
			}
			want := pending
			for len(want) > 0 && !want[0].Next.After(at) {
				want = want[1:]
			}
			got, err := p.Preview(at, 5)
			if err != nil || !p.Cursor().Equal(checkpoint) || !slices.Equal(got, want) {
				t.Fatalf(
					"%d/%d op %d cursor %v want %v preview %v want %v err %v",
					trial,
					step,
					op,
					p.Cursor(),
					checkpoint,
					got,
					want,
					err,
				)
			}
		}
	}
}

// State projected from Quint ITF. Regenerate with python3 checks/trace_planner.py.
type plannerTraceState struct {
	Op                                        string
	Now, Revision, Checkpoint, Accepted, Last int
	Pending                                   []int
}

func TestQuintPlannerTraces(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("testdata/planner.json")
	if err != nil {
		t.Fatal(err)
	}
	var traces [][]plannerTraceState
	if err = json.Unmarshal(data, &traces); err != nil {
		t.Fatal(err)
	}
	// Seed 653 puts every real FarmHash draw in the last allowed whole
	// second, as in Planner.qnt. Keep exact milliseconds to catch drift.
	const seed = "653"
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tick := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }
	actualMS := map[int]int{0: 2584, 5: 7237, 8: 11968, 1: 3651, 4: 5004, 6: 8089, 9: 12485}
	result := func(t *testing.T, n int) GetNextTimeResult {
		ms, ok := actualMS[n]
		if !ok {
			t.Fatalf("unknown model nominal %d", n)
		}
		return GetNextTimeResult{Nominal: tick(n), Next: base.Add(time.Duration(ms) * time.Millisecond)}
	}
	specs := []*schedulepb.ScheduleSpec{
		{
			CronString: []string{"0,3,5,8 0 0 1 1 * 2026"},
			ExcludeCalendar: []*schedulepb.CalendarSpec{ //nolint:staticcheck // Test legacy input.
				{Second: "3"},
			},
			Jitter: durationpb.New(4 * time.Second),
		},
		{CronString: []string{"1,4,6,9 0 0 1 1 * 2026"}, Jitter: durationpb.New(4 * time.Second)},
	}
	fired := map[int]bool{}
	for i, trace := range traces {
		if len(trace) == 0 || trace[0].Op != "init" {
			t.Fatalf("trace %d must start at init", i)
		}
		for _, state := range trace {
			fired[state.Last] = true
		}
		for _, borrowed := range []bool{false, true} {
			t.Run(fmt.Sprintf("trace%d/borrowed=%v", i, borrowed), func(t *testing.T) {
				rev, accepted, last := 0, 0, -1
				restore := func(cursor time.Time) *Planner {
					p, err := newPlanner(specs[rev], seed, cursor, borrowed)
					if err != nil {
						t.Fatal(err)
					}
					return p
				}
				p := restore(tick(-1))
				for k, state := range trace {
					// A tick includes its entire second. Updates use the nominal
					// boundary, while queries include every draw in this tick.
					through := tick(state.Now + 1).Add(-time.Nanosecond)
					before := p.Cursor()
					switch state.Op {
					case "init":
						if k != 0 {
							t.Fatal("unexpected init")
						}
					case "change", "patch":
						if state.Op == "change" {
							rev = 1 - rev
						}
						if err := p.Update(proto.CloneOf(specs[rev]), tick(state.Now)); err != nil {
							t.Fatal(err)
						}
					case "restore":
						p = restore(before)
					case "wake", "retry", "abort":
						got, err := p.Advance(through, 1)
						var want []GetNextTimeResult
						if pending := trace[k-1].Pending; len(pending) > 0 &&
							!result(t, pending[0]).Next.After(through) {
							want = []GetNextTimeResult{result(t, pending[0])}
						}
						if err != nil || !slices.Equal(got, want) {
							t.Fatalf("step %d %s got %v want %v err %v", k, state.Op, got, want, err)
						}
						if state.Op == "abort" {
							p = restore(before)
						} else if len(got) > 0 {
							accepted++
							last = int(got[0].Next.Unix() - base.Unix())

							if !p.Cursor().Equal(got[0].Next) {
								t.Fatalf("step %d lost fractional cursor", k)
							}
						}
					default:
						t.Fatalf("unknown operation %q", state.Op)
					}
					var want []GetNextTimeResult
					for _, n := range state.Pending {
						if r := result(t, n); r.Next.After(through) {
							want = append(want, r)
						}
					}
					single, err := p.Preview(through, 1)
					if err != nil || !slices.Equal(single, want[:min(1, len(want))]) {
						t.Fatalf("step %d single preview %v want first of %v err %v", k, single, want, err)
					}
					got, err := p.Preview(through, 5)
					cursor := int(p.Cursor().Unix() - base.Unix())
					if rev != state.Revision || accepted != state.Accepted || last != state.Last ||
						cursor != state.Checkpoint ||
						err != nil ||
						!slices.Equal(got, want) {
						t.Fatalf(
							"step %d model %+v got revision %d accepted %d last %d cursor %d preview %v want %v err %v",
							k,
							state,
							rev,
							accepted,
							last,
							cursor,
							got,
							want,
							err,
						)
					}
				}
			})
		}
	}
	for _, ms := range actualMS {
		if !fired[ms/1000] {
			t.Errorf("missing Quint trace for fire at %dms", ms)
		}
	}
}
