package scheduler_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/metrics"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/testing/mockapi/workflowservicemock/v1"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
)

// deadlineHonoringEngine fails writes whose context has expired, as the persistence-backed engine
// does. The in-memory test engine otherwise commits regardless of the caller's deadline.
type deadlineHonoringEngine struct{ *chasmtest.Engine }

func (e deadlineHonoringEngine) UpdateComponent(
	ctx context.Context,
	ref chasm.ComponentRef,
	updateFn func(chasm.MutableContext, chasm.Component) error,
	opts ...chasm.TransitionOption,
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return e.Engine.UpdateComponent(ctx, ref, updateFn, opts...)
}

// startPacingEnv drives InvokerExecuteTask the way the outbound queue does: a fresh task deadline
// on every execution, and the task retried as-is when Execute returns an error.
type startPacingEnv struct {
	t       *testing.T
	env     *schedulerTestEngine
	handler *scheduler.InvokerExecuteTaskHandler

	mu         sync.Mutex
	requestIDs []string
}

func newStartPacingEnv(t *testing.T, respond func(ctx context.Context, attempt int) (*workflowservice.StartWorkflowExecutionResponse, error)) *startPacingEnv {
	sched := defaultSchedule()
	sched.Spec = &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}}}
	sched.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
	sched.Policies.CatchupWindow = durationpb.New(24 * time.Hour)
	p := &startPacingEnv{t: t, env: newSchedulerTestEngine(t, sched)}

	client := workflowservicemock.NewMockWorkflowServiceClient(gomock.NewController(t))
	client.EXPECT().StartWorkflowExecution(gomock.Any(), gomock.Any()).AnyTimes().
		DoAndReturn(func(ctx context.Context, req *workflowservice.StartWorkflowExecutionRequest, _ ...grpc.CallOption) (*workflowservice.StartWorkflowExecutionResponse, error) {
			p.mu.Lock()
			p.requestIDs = append(p.requestIDs, req.RequestId)
			attempt := len(p.requestIDs)
			p.mu.Unlock()
			return respond(ctx, attempt)
		})
	config := defaultConfig()
	config.StateAccessBuffer = func(string) time.Duration { return 50 * time.Millisecond }
	p.handler = scheduler.NewInvokerExecuteTaskHandler(scheduler.InvokerTaskHandlerOptions{
		Config:         config,
		MetricsHandler: metrics.NoopMetricsHandler,
		BaseLogger:     p.env.logger,
		FrontendClient: client,
	})
	return p
}

func (p *startPacingEnv) rpcs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.requestIDs...)
}

func (p *startPacingEnv) fire(at time.Time) {
	p.t.Helper()
	p.env.timeSource.Update(at)
	_, err := p.env.engine.FirePureTasks(p.env.rootRef, at)
	require.NoError(p.t, err)
}

func (p *startPacingEnv) invokerRef() chasm.ComponentRef {
	p.t.Helper()
	var encoded []byte
	require.NoError(p.t, p.env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
		var err error
		encoded, err = ctx.Ref(s.Invoker.Get(ctx))
		return err
	}))
	ref, err := chasm.DeserializeComponentRef(encoded)
	require.NoError(p.t, err)
	return ref
}

// execute runs one InvokerExecuteTask with the given task deadline (0: none). It reports whether
// the task was invalidated, and Execute's error.
func (p *startPacingEnv) execute(taskTimeout time.Duration) (invalidated bool, err error) {
	p.t.Helper()
	var valid bool
	require.NoError(p.t, p.env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
		var verr error
		valid, verr = p.handler.Validate(ctx, s.Invoker.Get(ctx), chasm.TaskInvocation{}, &schedulerpb.InvokerExecuteTask{})
		return verr
	}))
	if !valid {
		return true, nil
	}
	ctx := context.Background()
	if taskTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, taskTimeout)
		defer cancel()
	}
	engineCtx := chasm.NewEngineContext(ctx, deadlineHonoringEngine{p.env.engine})
	return false, p.handler.Execute(engineCtx, p.invokerRef(), chasm.TaskAttributes{}, &schedulerpb.InvokerExecuteTask{})
}

func (p *startPacingEnv) bufferedStarts() []*struct {
	attempt int64
	backoff time.Time
	runID   string
} {
	p.t.Helper()
	var out []*struct {
		attempt int64
		backoff time.Time
		runID   string
	}
	require.NoError(p.t, p.env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
		for _, b := range s.Invoker.Get(ctx).GetBufferedStarts() {
			out = append(out, &struct {
				attempt int64
				backoff time.Time
				runID   string
			}{b.GetAttempt(), b.GetBackoffTime().AsTime(), b.GetRunId()})
		}
		return nil
	}))
	return out
}

// INV-CHAOS3 (CHAOS-3): when the start RPCs use up the task deadline (overloaded frontend), the
// invoker must still persist the attempt and its backoff. Before the fix the result write ran on
// the expired context, failed, and the queue re-ran the task with the attempt unchanged: no backoff
// and no attempt cap, one StartWorkflowExecution per re-execution (551 in 79 s in the chaos run).
func TestInvokerStartPacing_DeadlineExhaustingStartsAreBackedOff(t *testing.T) {
	t.Parallel()
	const taskTimeout = 300 * time.Millisecond
	p := newStartPacingEnv(t, func(ctx context.Context, _ int) (*workflowservice.StartWorkflowExecutionResponse, error) {
		<-ctx.Done() // the frontend never answers within the call deadline
		return nil, ctx.Err()
	})
	first := p.env.timeSource.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	p.fire(first)

	// The queue re-runs the task (and any duplicate execute tasks) at once, with the clock
	// standing still: only the first execution may reach the frontend.
	for range 20 {
		_, err := p.execute(taskTimeout)
		require.NoError(t, err, "the result write must keep a budget after the start RPCs")
	}
	require.Len(t, p.rpcs(), 1, "re-executions inside the backoff must not reach the frontend")
	starts := p.bufferedStarts()
	require.Len(t, starts, 1)
	require.Equal(t, int64(2), starts[0].attempt, "the failed attempt is recorded")
	require.True(t, starts[0].backoff.After(p.env.timeSource.Now()), "and backed off")

	// Walking the clock through every persisted backoff: the delays grow, the attempts stop at the
	// cap, and the action is dropped as failed.
	var prevDelay time.Duration
	for {
		starts = p.bufferedStarts()
		if len(starts) == 0 {
			break
		}
		delay := starts[0].backoff.Sub(p.env.timeSource.Now())
		require.Positive(t, delay)
		require.GreaterOrEqual(t, delay, prevDelay*7/10, "backoff does not shrink (exponential, 20%% jitter, capped)")
		prevDelay = delay
		p.fire(starts[0].backoff)
		_, err := p.execute(taskTimeout)
		require.NoError(t, err)
		require.LessOrEqual(t, len(p.rpcs()), scheduler.InvokerMaxStartAttempts)
	}
	ids := p.rpcs()
	require.Len(t, ids, scheduler.InvokerMaxStartAttempts, "bounded: exactly the attempt cap")
	for _, id := range ids {
		require.Equal(t, ids[0], id, "every retry reuses the action's request id")
	}
}

// INV-CHAOS3: a sync start whose outcome is Unconfirmed (SURF-C-4), or a transient overload error,
// is retried with backoff and the same request id, bounded by the attempt cap, and the action is
// recorded once a retry confirms (the server dedupes the request id onto the committed run).
func TestInvokerStartPacing_TransientAndUnconfirmedRetriedThenConfirmed(t *testing.T) {
	t.Parallel()
	for name, mkErr := range map[string]func() error{
		"unconfirmed": func() error {
			return serviceerrors.NewSyncReplicationUnconfirmed("the passive did not confirm in time")
		},
		"unavailable": func() error { return serviceerror.NewUnavailable("System Persistence Max QPS Reached.") },
		"resource-exhausted": func() error {
			return &serviceerror.ResourceExhausted{Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED, Message: "System Persistence Max QPS Reached."}
		},
	} {
		t.Run(name+"/confirms", func(t *testing.T) {
			t.Parallel()
			const failures = 4
			p := newStartPacingEnv(t, func(_ context.Context, attempt int) (*workflowservice.StartWorkflowExecutionResponse, error) {
				if attempt <= failures {
					return nil, mkErr()
				}
				return &workflowservice.StartWorkflowExecutionResponse{RunId: "committed-run"}, nil
			})
			first := p.env.timeSource.Now().UTC().Truncate(time.Hour).Add(time.Hour)
			p.fire(first)
			for i := 1; i <= failures; i++ {
				_, err := p.execute(0)
				require.NoError(t, err)
				for range 5 { // duplicate execute tasks inside the backoff are invalidated
					invalidated, err := p.execute(0)
					require.NoError(t, err)
					require.True(t, invalidated)
				}
				starts := p.bufferedStarts()
				require.Len(t, starts, 1, "%s is retryable: the action stays buffered", name)
				require.Equal(t, int64(i+1), starts[0].attempt)
				require.True(t, starts[0].backoff.After(p.env.timeSource.Now()))
				p.fire(starts[0].backoff)
			}
			_, err := p.execute(0)
			require.NoError(t, err)
			ids := p.rpcs()
			require.Len(t, ids, failures+1)
			for _, id := range ids {
				require.Equal(t, ids[0], id, "same request id: the confirm dedupes, never a second run")
			}
			require.NoError(t, p.env.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
				require.Equal(t, int64(1), s.Info.ActionCount)
				resp, err := s.Describe(ctx, &schedulerpb.DescribeScheduleRequest{}, newLegacySpecBuilder(0, 0))
				require.NoError(t, err)
				acts := resp.FrontendResponse.Info.RecentActions
				require.Len(t, acts, 1)
				require.Equal(t, "committed-run", acts[0].StartWorkflowResult.RunId)
				return nil
			}))
		})
		t.Run(name+"/bounded", func(t *testing.T) {
			t.Parallel()
			p := newStartPacingEnv(t, func(context.Context, int) (*workflowservice.StartWorkflowExecutionResponse, error) {
				return nil, mkErr()
			})
			first := p.env.timeSource.Now().UTC().Truncate(time.Hour).Add(time.Hour)
			p.fire(first)
			for range 3 * scheduler.InvokerMaxStartAttempts {
				_, err := p.execute(0)
				require.NoError(t, err)
				starts := p.bufferedStarts()
				if len(starts) == 0 {
					break
				}
				p.fire(starts[0].backoff)
			}
			require.Empty(t, p.bufferedStarts(), "the action is dropped (failed) at the cap")
			require.Len(t, p.rpcs(), scheduler.InvokerMaxStartAttempts)
		})
	}
}
