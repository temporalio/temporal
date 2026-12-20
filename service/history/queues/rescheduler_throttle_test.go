package queues

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
)

type (
	throttledExecutable struct {
		*MockExecutable
		key      ThrottleKey
		known    bool
		admitted bool
	}

	recordingGate struct {
		fireCh  chan struct{}
		updates []time.Time
	}
)

func (e *throttledExecutable) SetThrottleAdmitted(admitted bool) {
	e.admitted = admitted
}

func (g *recordingGate) FireCh() <-chan struct{}    { return g.fireCh }
func (g *recordingGate) FireAfter(_ time.Time) bool { return false }
func (g *recordingGate) Close()                     {}
func (g *recordingGate) Update(next time.Time) bool {
	g.updates = append(g.updates, next)
	return true
}

func newThrottledExecutable(ctrl *gomock.Controller, key ThrottleKey, known bool) *throttledExecutable {
	mock := NewMockExecutable(ctrl)
	mock.EXPECT().State().Return(ctasks.TaskStatePending).AnyTimes()
	mock.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
	return &throttledExecutable{MockExecutable: mock, key: key, known: known}
}

func newTestRescheduler(
	t testing.TB,
	ctrl *gomock.Controller,
	timeSource clock.TimeSource,
	state *ThrottleState,
) (*reschedulerImpl, *MockScheduler, *recordingGate) {
	t.Helper()

	scheduler := NewMockScheduler(ctrl)

	r := NewRescheduler(
		scheduler,
		func(e Executable) RescheduleKey { return RescheduleKey{NamespaceID: e.GetNamespaceID()} },
		timeSource,
		log.NewTestLogger(),
		metrics.NoopMetricsHandler,
		state,
	)
	gate := &recordingGate{fireCh: make(chan struct{}, 1)}
	r.timerGate = gate
	return r, scheduler, gate
}

// addThrottled parks a task the way the executable does: with the class it last failed under.
func addThrottled(r *reschedulerImpl, e *throttledExecutable, at time.Time) {
	cause := enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED
	if e.known {
		cause = e.key.Cause
	}
	r.Add(e, at, cause)
}

func apsKey(namespaceID namespace.ID) ThrottleKey {
	return NewThrottleKey(namespaceID, enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT, "")
}

func TestReschedule_ThrottledClassDoesNotBlockHealthyClass(t *testing.T) {
	ctrl := gomock.NewController(t)
	overrides := defaultThrottleOverrides()
	overrides.initialRate = 1
	state, stateClock := newTestThrottleState(overrides)

	now := stateClock.Now()
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(now)

	r, scheduler, _ := newTestRescheduler(t, ctrl, timeSource, state)

	key := apsKey("ns-throttled")
	require.True(t, admitOK(state, key))

	throttled := newThrottledExecutable(ctrl, key, true)
	throttled.EXPECT().GetNamespaceID().Return("ns-throttled").AnyTimes()
	healthy := newThrottledExecutable(ctrl, ThrottleKey{}, false)
	healthy.EXPECT().GetNamespaceID().Return("ns-healthy").AnyTimes()

	addThrottled(r, throttled, now)
	addThrottled(r, healthy, now)

	submitted := make([]Executable, 0, 2)
	scheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(e Executable) bool {
		submitted = append(submitted, e)
		return true
	}).AnyTimes()

	r.reschedule()

	require.Len(t, submitted, 1)
	require.Same(t, Executable(healthy), submitted[0])
	require.Equal(t, 1, r.Len())
}

func TestReschedule_BudgetIsCeilingNotQuota(t *testing.T) {
	ctrl := gomock.NewController(t)
	overrides := defaultThrottleOverrides()
	overrides.initialRate = 1000
	state, stateClock := newTestThrottleState(overrides)

	now := stateClock.Now()
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(now)

	r, scheduler, gate := newTestRescheduler(t, ctrl, timeSource, state)

	key := apsKey("ns-1")
	notDue := newThrottledExecutable(ctrl, key, true)
	notDue.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
	addThrottled(r, notDue, now.Add(time.Minute))

	scheduler.EXPECT().TrySubmit(gomock.Any()).Times(0)

	gate.updates = nil
	r.reschedule()

	require.Equal(t, 1, r.Len(), "budget must not pull forward a task that is not due")
	require.Len(t, gate.updates, 1)
	require.Equal(t, now.Add(time.Minute), gate.updates[0])

	require.Zero(t, throttleLen(state),
		"a not-due head must not reach the gate at all, so the class is not even created")
}

func TestReschedule_EveryPendingClassArmsAWake(t *testing.T) {
	ctrl := gomock.NewController(t)
	state, stateClock := newTestThrottleState(defaultThrottleOverrides())

	now := stateClock.Now()
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(now)

	r, scheduler, gate := newTestRescheduler(t, ctrl, timeSource, state)
	scheduler.EXPECT().TrySubmit(gomock.Any()).Times(0)

	for i, delay := range []time.Duration{5 * time.Minute, time.Minute, 3 * time.Minute} {
		e := newThrottledExecutable(ctrl, ThrottleKey{}, false)
		namespaceID := string(rune('a' + i))
		e.EXPECT().GetNamespaceID().Return(namespaceID).AnyTimes()
		addThrottled(r, e, now.Add(delay))
	}

	gate.updates = nil
	r.reschedule()

	require.Len(t, gate.updates, 3, "each class that is not due yet arms its own wake")
	for _, delay := range []time.Duration{time.Minute, 3 * time.Minute, 5 * time.Minute} {
		require.Contains(t, gate.updates, now.Add(delay),
			"a class must not be left parked with no wake; the gate keeps the earliest")
	}
}

// A blocked class looks again a fixed number of times per window, whatever its rate.
func TestReschedule_BudgetRetryIntervalIsAFractionOfTheWindow(t *testing.T) {
	for _, tc := range []struct {
		name   string
		window time.Duration
		want   time.Duration
	}{
		{name: "default window", window: time.Second, want: 100 * time.Millisecond},
		{name: "long window", window: 10 * time.Second, want: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			overrides := defaultThrottleOverrides()
			overrides.initialRate = 1
			state, stateClock := newTestThrottleStateWithWindow(overrides, tc.window)

			now := stateClock.Now()
			timeSource := clock.NewEventTimeSource()
			timeSource.Update(now)
			r, scheduler, gate := newTestRescheduler(t, ctrl, timeSource, state)

			key := apsKey("ns-1")
			// Burst is one window's worth of credit, so drain it all to deny the next Admit.
			for admitOK(state, key) {
			}

			e := newThrottledExecutable(ctrl, key, true)
			e.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
			addThrottled(r, e, now)

			scheduler.EXPECT().TrySubmit(gomock.Any()).Times(0)
			gate.updates = nil
			r.reschedule()

			require.Len(t, gate.updates, 1)
			require.Equal(t, now.Add(tc.want), gate.updates[0])
		})
	}
}

func TestReschedule_DisablingControllerDrainsExistingGatedQueues(t *testing.T) {
	ctrl := gomock.NewController(t)
	enabled := true
	o := defaultThrottleOverrides()
	o.initialRate = 1
	state, stateClock := newTestThrottleState(o)
	overrideThrottleSetting(state, func(c *dynamicconfig.TaskThrottleControllerSettings) { c.Enabled = enabled })

	now := stateClock.Now()
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(now)
	r, scheduler, _ := newTestRescheduler(t, ctrl, timeSource, state)
	key := apsKey("ns-1")
	require.True(t, admitOK(state, key))

	for range 3 {
		e := newThrottledExecutable(ctrl, key, true)
		e.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
		addThrottled(r, e, now)
	}

	enabled = false
	scheduler.EXPECT().TrySubmit(gomock.Any()).Return(true).Times(3)
	r.reschedule()
	require.Zero(t, r.Len())
}

func TestReschedule_PermitIsVisibleBeforeSubmit(t *testing.T) {
	ctrl := gomock.NewController(t)
	state, stateClock := newTestThrottleState(defaultThrottleOverrides())
	now := stateClock.Now()
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(now)
	r, scheduler, _ := newTestRescheduler(t, ctrl, timeSource, state)

	key := apsKey("ns-1")
	e := newThrottledExecutable(ctrl, key, true)
	e.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
	addThrottled(r, e, now)

	scheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(Executable) bool {
		require.True(t, e.admitted)
		return true
	})
	r.reschedule()
	require.Zero(t, r.Len())
}

func TestReschedule_HighPriorityGetsBudgetFirst(t *testing.T) {
	ctrl := gomock.NewController(t)
	o := defaultThrottleOverrides()
	o.initialRate = 1
	state, stateClock := newTestThrottleState(o)
	now := stateClock.Now()
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(now)

	scheduler := NewMockScheduler(ctrl)
	r := NewRescheduler(scheduler, RescheduleKeyFn, timeSource, log.NewTestLogger(), metrics.NoopMetricsHandler, state)
	r.timerGate = &recordingGate{fireCh: make(chan struct{}, 1)}

	key := apsKey("ns-1")
	preemptable := newThrottledExecutable(ctrl, key, true)
	preemptable.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
	preemptable.EXPECT().GetPriority().Return(ctasks.PriorityPreemptable).AnyTimes()
	high := newThrottledExecutable(ctrl, key, true)
	high.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
	high.EXPECT().GetPriority().Return(ctasks.PriorityHigh).AnyTimes()
	addThrottled(r, preemptable, now)
	addThrottled(r, high, now)

	var submitted []Executable
	scheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(e Executable) bool {
		submitted = append(submitted, e)
		return true
	}).AnyTimes()
	r.reschedule()

	require.Len(t, submitted, 1)
	require.Same(t, Executable(high), submitted[0])
}

func TestReschedule_FailedSubmitRefundsTheToken(t *testing.T) {
	ctrl := gomock.NewController(t)
	overrides := defaultThrottleOverrides()
	overrides.initialRate = 1
	state, stateClock := newTestThrottleState(overrides)

	now := stateClock.Now()
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(now)

	r, scheduler, _ := newTestRescheduler(t, ctrl, timeSource, state)

	key := apsKey("ns-1")
	e := newThrottledExecutable(ctrl, key, true)
	e.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
	addThrottled(r, e, now)

	scheduler.EXPECT().TrySubmit(gomock.Any()).Return(false).Times(1)
	r.reschedule()
	require.Equal(t, 1, r.Len())
	require.False(t, e.admitted)

	scheduler.EXPECT().TrySubmit(gomock.Any()).Return(true).Times(1)
	r.reschedule()
	require.Zero(t, r.Len())
	require.True(t, e.admitted, "a gated release must tell the task the controller metered it")

	releases, rejections := throttleCounters(state, key)
	require.Equal(t, int64(1), releases, "only the submit that happened may be counted")
	require.Zero(t, rejections)
}

func TestReschedule_ControllerOffDrainsEveryPriority(t *testing.T) {
	ctrl := gomock.NewController(t)
	o := defaultThrottleOverrides()
	o.enabled = false
	state, stateClock := newTestThrottleState(o)
	now := stateClock.Now()
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(now)

	scheduler := NewMockScheduler(ctrl)
	r := NewRescheduler(scheduler, RescheduleKeyFn, timeSource, log.NewTestLogger(), metrics.NoopMetricsHandler, state)
	r.timerGate = &recordingGate{fireCh: make(chan struct{}, 1)}

	// Parked under a budget, but the controller is off, so nothing is gated.
	key := apsKey("ns-1")
	for _, p := range []ctasks.Priority{
		ctasks.PriorityPreemptable, ctasks.PriorityLow, ctasks.PriorityHigh,
	} {
		e := newThrottledExecutable(ctrl, key, true)
		e.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
		e.EXPECT().GetPriority().Return(p).AnyTimes()
		addThrottled(r, e, now)
	}

	var submitted []ctasks.Priority
	scheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(e Executable) bool {
		submitted = append(submitted, e.GetPriority())
		return true
	}).AnyTimes()
	r.reschedule()

	require.ElementsMatch(t,
		[]ctasks.Priority{ctasks.PriorityHigh, ctasks.PriorityLow, ctasks.PriorityPreemptable},
		submitted,
		"a disabled controller must drain every priority")
	require.Zero(t, throttleLen(state), "a disabled controller must track nothing")
}

// A queue wired without a controller still parks tasks under a class key, so the gate must
// tolerate a nil state rather than dereference it.
func TestReschedule_NilControllerStillDispatchesClassedWork(t *testing.T) {
	ctrl := gomock.NewController(t)
	timeSource := clock.NewEventTimeSource()
	now := time.Unix(0, 0)
	timeSource.Update(now)

	scheduler := NewMockScheduler(ctrl)
	r := NewRescheduler(
		scheduler,
		func(e Executable) RescheduleKey { return RescheduleKey{NamespaceID: e.GetNamespaceID()} },
		timeSource, log.NewTestLogger(), metrics.NoopMetricsHandler, nil,
	)
	r.timerGate = &recordingGate{fireCh: make(chan struct{}, 1)}

	e := newThrottledExecutable(ctrl, apsKey("ns-1"), true)
	e.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
	addThrottled(r, e, now)
	r.Lock()
	require.Len(t, r.pqMap, 1)
	for key := range r.pqMap {
		require.NotEqual(t, enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED, key.ThrottleCause, "the class key must carry the cause")
	}
	r.Unlock()

	scheduler.EXPECT().TrySubmit(gomock.Any()).Return(true).Times(1)
	require.NotPanics(t, r.reschedule)
	require.Zero(t, r.Len())
	require.False(t, e.admitted, "a task the controller never metered must not be marked")
}

// Tasks with priorities outside PriorityOrder still need to drain.
func TestReschedule_UnnamedPriorityStillDrains(t *testing.T) {
	ctrl := gomock.NewController(t)
	state, stateClock := newTestThrottleState(defaultThrottleOverrides())
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(stateClock.Now())
	now := timeSource.Now()

	unnamed := ctasks.Priority(-1)
	require.NotContains(t, ctasks.PriorityName, unnamed)

	scheduler := NewMockScheduler(ctrl)
	r := NewRescheduler(
		scheduler,
		func(e Executable) RescheduleKey {
			return RescheduleKey{NamespaceID: e.GetNamespaceID(), Priority: unnamed}
		},
		timeSource, log.NewTestLogger(), metrics.NoopMetricsHandler, state,
	)
	r.timerGate = &recordingGate{fireCh: make(chan struct{}, 1)}

	e := newThrottledExecutable(ctrl, apsKey("ns-1"), true)
	e.EXPECT().GetNamespaceID().Return("ns-1").AnyTimes()
	addThrottled(r, e, now)

	scheduler.EXPECT().TrySubmit(gomock.Any()).Return(true).Times(1)
	r.reschedule()

	require.Zero(t, r.Len(), "a priority outside PriorityOrder must still be drained")
}

func TestOutboundCallerRPSBudgetScope(t *testing.T) {
	t.Parallel()
	options := defaultThrottleOverrides()
	options.initialRate = 1
	state, timeSource := newTestThrottleState(options)
	scheduler := NewMockScheduler(gomock.NewController(t))
	rescheduler := NewRescheduler(scheduler, OutboundRescheduleKey, timeSource, log.NewTestLogger(), metrics.NoopMetricsHandler, state)
	for _, identity := range []struct{ source, destination, group string }{
		{"caller", "endpoint", "nexusoperations.Invocation"},
		{"caller", "endpoint", "nexusoperations.Cancelation"},
		{"caller", "endpoint", "nexus"},
		{"caller", "other-endpoint", "nexusoperations.Invocation"},
		{"other-caller", "endpoint", "nexusoperations.Invocation"},
	} {
		executable, _ := newOutboundTestExecutable(t, timeSource, identity.source, identity.destination, identity.group)
		executable.throttleState = state
		if identity.group == "nexus" {
			task := &tasks.ChasmTask{
				WorkflowKey: definition.NewWorkflowKey(identity.source, "workflow", "run"),
				Category:    tasks.CategoryOutbound,
				Destination: identity.destination,
			}
			task.SetOutboundTaskGroup(identity.group)
			executable.Task = task
		}
		executable.reportThrottle(enumspb.RESOURCE_EXHAUSTED_CAUSE_CALLER_RPS_LIMIT, enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE)
		rescheduler.Add(executable, timeSource.Now(), executable.throttleCause)
		if identity.source != "caller" || identity.destination != "endpoint" {
			scheduler.EXPECT().TrySubmit(executable).Return(true)
		}
	}
	require.True(t, admitOK(state, NewThrottleKey("caller", enumspb.RESOURCE_EXHAUSTED_CAUSE_CALLER_RPS_LIMIT, "endpoint")))
	rescheduler.reschedule()
	require.Equal(t, 3, rescheduler.Len())
	for remaining := 2; remaining >= 0; remaining-- {
		timeSource.Advance(time.Second)
		scheduler.EXPECT().TrySubmit(gomock.Any()).Return(true)
		rescheduler.reschedule()
		require.Equal(t, remaining, rescheduler.Len())
	}
}

func TestRescheduleOutboundBudgetScope(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		cause         enumspb.ResourceExhaustedCause
		wantRemaining int
	}{
		{
			name:          "caller RPS budgets are independent across destinations",
			cause:         enumspb.RESOURCE_EXHAUSTED_CAUSE_CALLER_RPS_LIMIT,
			wantRemaining: 1,
		},
		{
			name:          "APS budget is shared across destinations",
			cause:         enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT,
			wantRemaining: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			options := defaultThrottleOverrides()
			options.initialRate = 1
			state, timeSource := newTestThrottleState(options)
			scheduler := NewMockScheduler(gomock.NewController(t))
			r := NewRescheduler(scheduler, OutboundRescheduleKey, timeSource, log.NewTestLogger(), metrics.NoopMetricsHandler, state)
			t.Cleanup(r.timerGate.Close)

			blocked, _ := newOutboundTestExecutable(t, timeSource, "caller", "busy", "invocation")
			other, _ := newOutboundTestExecutable(t, timeSource, "caller", "other", "invocation")
			require.True(t, admitOK(state, NewThrottleKey("caller", tc.cause, "busy")))
			r.Add(blocked, timeSource.Now(), tc.cause)
			r.Add(other, timeSource.Now(), tc.cause)
			scheduler.EXPECT().TrySubmit(other).Return(true).Times(2 - tc.wantRemaining)

			r.reschedule()

			require.Equal(t, tc.wantRemaining, r.Len())
		})
	}
}
