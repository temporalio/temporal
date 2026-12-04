package queues

import (
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
)

type (
	rescheudulerSuite struct {
		suite.Suite
		*require.Assertions

		controller    *gomock.Controller
		mockScheduler *MockScheduler

		timeSource *clock.EventTimeSource

		rescheduler *reschedulerImpl
	}
)

func TestReschdulerSuite(t *testing.T) {
	s := new(rescheudulerSuite)
	suite.Run(t, s)
}

func (s *rescheudulerSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockScheduler = NewMockScheduler(s.controller)
	s.mockScheduler.EXPECT().TaskChannelKeyFn().Return(
		func(_ Executable) TaskChannelKey { return TaskChannelKey{} },
	).AnyTimes()

	s.timeSource = clock.NewEventTimeSource()

	s.rescheduler = NewRescheduler(
		s.mockScheduler,
		s.timeSource,
		log.NewTestLogger(),
		metrics.NoopMetricsHandler,
		nil,
	)
}

func (s *rescheudulerSuite) TearDownTest() {
	s.controller.Finish()
}

func TestDeferredWorkflowTaskTimeoutRetiresAfterCommit(t *testing.T) {
	t.Parallel()
	for _, parkBeforeCommit := range []struct {
		name string
		park bool
	}{{"once parked", true}, {"before parking", false}} {
		t.Run(parkBeforeCommit.name, func(t *testing.T) {
			t.Parallel()
			controller := gomock.NewController(t)
			scheduler := NewMockScheduler(controller)
			scheduler.EXPECT().TaskChannelKeyFn().Return(func(Executable) TaskChannelKey { return TaskChannelKey{} })
			now := time.Unix(1000, 0).UTC()
			r := NewRescheduler(scheduler, clock.NewEventTimeSource().Update(now), log.NewTestLogger(), metrics.NoopMetricsHandler, nil)
			r.Start()
			t.Cleanup(r.Stop)

			const count = 128
			type pending struct {
				deferral   *workflowTaskTimeoutDeferral
				executable *MockExecutable
			}
			key := definition.NewWorkflowKey("namespace", "workflow", "run")
			state := &persistencespb.WorkflowExecutionState{RunId: key.RunID, State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
			info := &persistencespb.WorkflowExecutionInfo{
				NamespaceId: key.NamespaceID, WorkflowId: key.WorkflowID,
				WorkflowTaskScheduledEventId: 2, WorkflowTaskStartedEventId: 3, WorkflowTaskAttempt: 1,
			}
			waiting := make([]pending, 0, count)
			for i := range count {
				task := &tasks.WorkflowTaskTimeoutTask{WorkflowKey: key, EventID: 2, ScheduleAttempt: 1}
				var deferral *workflowTaskTimeoutDeferral
				require.ErrorAs(t, r.DeferWorkflowTaskTimeout(task, 3, now.Add(time.Minute+time.Duration(i)*time.Second)), &deferral)
				e := NewMockExecutable(controller)
				if parkBeforeCommit.park {
					e.EXPECT().State().Return(ctasks.TaskStatePending)
					deferral.park(e)
				}
				waiting = append(waiting, pending{deferral, e})
			}
			wantParked := 0
			if parkBeforeCommit.park {
				wantParked = count
			}
			r.retireWorkflowTaskTimeouts(info, state)
			require.Equal(t, wantParked, r.Len(), "an unrelated commit must not retire the live attempt")

			for _, p := range waiting {
				p.executable.EXPECT().Ack()
			}
			info.WorkflowTaskStartedEventId = 0
			r.retireWorkflowTaskTimeouts(info, state)
			if !parkBeforeCommit.park {
				for _, p := range waiting {
					p.deferral.park(p.executable)
				}
			}
			require.Zero(t, r.Len())
		})
	}
}

func (s *rescheudulerSuite) TestDeferredWorkflowTaskTimeoutDoesNotDelayOtherTasks() {
	r := s.rescheduler
	defer r.timerGate.Close()
	now := time.Unix(1000, 0).UTC()
	s.timeSource.Update(now)

	timeout := &tasks.WorkflowTaskTimeoutTask{WorkflowKey: definition.NewWorkflowKey("namespace", "leased", "run")}
	var deferred *workflowTaskTimeoutDeferral
	s.ErrorAs(r.DeferWorkflowTaskTimeout(timeout, 3, now.Add(time.Minute)), &deferred)
	leased := NewMockExecutable(s.controller)
	leased.EXPECT().State().Return(ctasks.TaskStatePending)
	deferred.park(leased)

	unrelated := NewMockExecutable(s.controller)
	unrelated.EXPECT().State().Return(ctasks.TaskStatePending)
	unrelated.EXPECT().SetScheduledTime(now)
	s.mockScheduler.EXPECT().TrySubmit(unrelated).Return(true)
	r.Add(unrelated, now, ThrottleKey{})
	r.reschedule()
	s.Equal(1, r.Len())

	now = now.Add(time.Minute)
	s.timeSource.Update(now)
	leased.EXPECT().State().Return(ctasks.TaskStatePending).Times(2)
	leased.EXPECT().SetScheduledTime(now)
	s.mockScheduler.EXPECT().TrySubmit(leased).Return(true)
	r.reschedule()
	s.Zero(r.Len())
}

func (s *rescheudulerSuite) TestStartStop() {
	timeSource := clock.NewRealTimeSource()
	rescheduler := NewRescheduler(
		s.mockScheduler,
		timeSource,
		log.NewTestLogger(),
		metrics.NoopMetricsHandler,
		nil,
	)

	rescheduler.Start()

	numTasks := 20
	taskCh := make(chan struct{}, numTasks)
	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(_ Executable) bool {
		taskCh <- struct{}{}
		return true
	}).Times(numTasks)

	for i := 0; i != numTasks; i++ {
		mockExecutable := NewMockExecutable(s.controller)
		mockExecutable.EXPECT().SetScheduledTime(gomock.Any()).Times(1)
		mockExecutable.EXPECT().State().Return(ctasks.TaskStatePending).Times(1)
		rescheduler.Add(
			mockExecutable,
			timeSource.Now().Add(time.Duration(rand.Int63n(300))*time.Millisecond),
			ThrottleKey{},
		)
	}

	for i := 0; i != numTasks; i++ {
		<-taskCh
	}
	rescheduler.Stop()

	s.Equal(0, rescheduler.Len())
}

func (s *rescheudulerSuite) TestDrain() {
	timeSource := clock.NewRealTimeSource()
	rescheduler := NewRescheduler(
		s.mockScheduler,
		timeSource,
		log.NewTestLogger(),
		metrics.NoopMetricsHandler,
		nil,
	)

	rescheduler.Start()
	rescheduler.Stop()

	for i := 0; i != 10; i++ {
		rescheduler.Add(
			NewMockExecutable(s.controller),
			timeSource.Now().Add(time.Duration(rand.Int63n(300))*time.Second),
			ThrottleKey{},
		)
	}

	s.Equal(0, rescheduler.Len())
}

func (s *rescheudulerSuite) TestReschedule_NoRescheduleLimit() {
	now := time.Now()
	s.timeSource.Update(now)
	rescheduleInterval := time.Minute

	numExecutable := 10
	for i := 0; i != numExecutable/2; i++ {
		mockTask := NewMockExecutable(s.controller)
		mockTask.EXPECT().SetScheduledTime(gomock.Any()).Times(1)
		mockTask.EXPECT().State().Return(ctasks.TaskStatePending).Times(1)
		s.rescheduler.Add(
			mockTask,
			now.Add(time.Duration(rand.Int63n(rescheduleInterval.Nanoseconds()))),
			ThrottleKey{},
		)

		s.rescheduler.Add(
			NewMockExecutable(s.controller),
			now.Add(rescheduleInterval+time.Duration(rand.Int63n(time.Minute.Nanoseconds()))),
			ThrottleKey{},
		)
	}
	s.Equal(numExecutable, s.rescheduler.Len())

	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).Return(true).Times(numExecutable / 2)

	s.timeSource.Update(now.Add(rescheduleInterval))
	s.rescheduler.reschedule()
	s.Equal(numExecutable/2, s.rescheduler.Len())
}

func (s *rescheudulerSuite) TestReschedule_TaskChanFull() {
	now := time.Now()
	s.timeSource.Update(now)
	rescheduleInterval := time.Minute

	numExecutable := 10
	for i := 0; i != numExecutable; i++ {
		mockTask := NewMockExecutable(s.controller)
		mockTask.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
		mockTask.EXPECT().State().Return(ctasks.TaskStatePending).MaxTimes(1)
		s.rescheduler.Add(
			mockTask,
			now.Add(time.Duration(rand.Int63n(rescheduleInterval.Nanoseconds()))),
			ThrottleKey{},
		)
	}
	s.Equal(numExecutable, s.rescheduler.Len())

	numSubmitted := 0
	numAllowed := numExecutable / 2
	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(_ Executable) bool {
		if numSubmitted < numAllowed {
			numSubmitted++
			return true
		}

		return false
	}).Times(numAllowed + 1)

	s.timeSource.Update(now.Add(rescheduleInterval))
	s.rescheduler.reschedule()
	s.Equal(numExecutable-numSubmitted, s.rescheduler.Len())
}

func (s *rescheudulerSuite) TestReschedule_DropCancelled() {
	now := time.Now()
	s.timeSource.Update(now)
	rescheduleInterval := time.Minute

	for i := 0; i != 10; i++ {
		mockTask := NewMockExecutable(s.controller)
		mockTask.EXPECT().State().Return(ctasks.TaskStateCancelled).Times(1)
		s.rescheduler.Add(
			mockTask,
			now.Add(time.Duration(rand.Int63n(rescheduleInterval.Nanoseconds()))),
			ThrottleKey{},
		)
	}

	s.timeSource.Update(now.Add(rescheduleInterval))
	s.rescheduler.reschedule()
	s.Equal(0, s.rescheduler.Len())
}

func (s *rescheudulerSuite) TestForceReschedule_ImmediateTask() {
	now := time.Now()
	s.timeSource.Update(now)
	namespaceID := s.mockScheduler.TaskChannelKeyFn()(nil).NamespaceID

	s.rescheduler.Start()
	defer s.rescheduler.Stop()

	numTask := 10
	taskWG := &sync.WaitGroup{}
	taskWG.Add(numTask)
	for i := 0; i != numTask; i++ {
		mockTask := NewMockExecutable(s.controller)
		mockTask.EXPECT().State().Return(ctasks.TaskStatePending).AnyTimes()
		mockTask.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
		mockTask.EXPECT().GetKey().Return(tasks.NewImmediateKey(int64(i))).AnyTimes()
		s.rescheduler.Add(
			mockTask,
			now.Add(time.Minute+time.Duration(rand.Int63n(time.Minute.Nanoseconds()))),
			ThrottleKey{},
		)
	}

	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(_ Executable) bool {
		taskWG.Done()
		return true
	}).Times(numTask)

	s.rescheduler.Reschedule(namespaceID)
	taskWG.Wait()
	s.Equal(0, s.rescheduler.Len())
}

func (s *rescheudulerSuite) TestForceReschedule_ScheduledTask() {
	now := time.Now()
	s.timeSource.Update(now)
	namespaceID := s.mockScheduler.TaskChannelKeyFn()(nil).NamespaceID

	s.rescheduler.Start()
	defer s.rescheduler.Stop()

	taskWG := &sync.WaitGroup{}
	taskWG.Add(1)

	retryingTask := NewMockExecutable(s.controller)
	retryingTask.EXPECT().State().Return(ctasks.TaskStatePending).AnyTimes()
	retryingTask.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
	retryingTask.EXPECT().GetKey().Return(tasks.NewKey(now.Add(-time.Minute), int64(1))).AnyTimes()
	s.rescheduler.Add(
		retryingTask,
		now.Add(time.Minute),
		ThrottleKey{},
	)

	// schedule queue pre-fetches tasks
	futureTaskTimestamp := now.Add(time.Second)
	futureTask := NewMockExecutable(s.controller)
	futureTask.EXPECT().State().Return(ctasks.TaskStatePending).AnyTimes()
	futureTask.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
	futureTask.EXPECT().GetKey().Return(tasks.NewKey(futureTaskTimestamp, int64(2))).AnyTimes()
	s.rescheduler.Add(
		futureTask,
		futureTaskTimestamp,
		ThrottleKey{},
	)

	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(_ Executable) bool {
		taskWG.Done()
		return true
	}).Times(1)

	s.rescheduler.Reschedule(namespaceID)
	taskWG.Wait()
	s.Equal(1, s.rescheduler.Len())
}
