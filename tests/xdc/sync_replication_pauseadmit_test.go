package xdc

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/syncreplication"
)

// pauseAdmit + fifoAdmit (TLA signals model; SURF-W-PAUSEADMIT): a replicated signal that finds the run's next
// workflow task held by the signal barrier waits, uncommitted, in a per-workflow FIFO until that task is dispatched.

func isPauseBusy(err error) bool {
	var re *serviceerror.ResourceExhausted
	return errors.As(err, &re) && strings.Contains(re.Message, syncreplication.BusyPrefix)
}

func (s *SyncReplicationTestSuite) signalOrder(ctx context.Context, ns, wfID, runID string) []string {
	var out []string
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 0, ns, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}) {
		if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
			out = append(out, a.GetSignalName())
		}
	}
	return out
}

// Liveness under continuous replicated-signal traffic from several senders to one run: every sender's signals are
// confirmed and delivered, workflow tasks keep being dispatched, and per-signal latency stays bounded.
func (s *SyncReplicationTestSuite) TestPauseAdmit_ContinuousSignalsFromManySendersAllDelivered() {
	type variant struct{ on, fast bool }
	for _, v := range []variant{{true, true}, {true, false}, {false, false}, {true, true}, {true, false}} {
		on := v.on
		s.Run(fmt.Sprintf("pauseAdmit=%t/fastReschedule=%t", on, v.fast), func() {
			f := s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationSignalPauseFastReschedule, v.fast)
			defer f()
			ctx, cancel := context.WithTimeout(s.T().Context(), 6*time.Minute)
			defer cancel()
			defer s.enableSignals()()
			a := s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationSignalPauseAdmit, on)
			defer a()
			ns := s.createBufferedEventsNamespace(ctx)
			tq := s.newTQ()
			wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "pauseadmit-many-")

			// A worker that keeps completing workflow tasks (no commands).
			var wfts atomic.Int64
			stop := make(chan struct{})
			workerDone := make(chan struct{})
			go func() {
				defer close(workerDone)
				for {
					select {
					case <-stop:
						return
					default:
					}
					t := s.pollWFT(ctx, 0, ns.Name, tq, 5*time.Second)
					if t == nil {
						continue
					}
					if _, err := s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
						TaskToken: t.GetTaskToken(), Identity: "pauseadmit-worker"}); err == nil {
						wfts.Add(1)
					}
				}
			}()

			const senders, perSender = 3, 20
			var mu sync.Mutex
			var lat []time.Duration
			var failures []string
			var busy atomic.Int64
			var wg sync.WaitGroup
			for sn := range senders {
				wg.Go(func() {
					for i := range perSender {
						req := fmt.Sprintf("s%d-%d-%s", sn, i, uuid.NewString()[:6])
						t0 := time.Now()
						var last syncSignalResult
						ok := false
						for att := 0; att < 8 && !ok; att++ {
							last = s.syncSignal(ctx, 0, ns.Name, wfID, req, fmt.Sprintf("s%d", sn), "fail", 5000)
							switch {
							case last.err == nil && last.status == commonsr.StatusConfirmed:
								ok = true
							case isPauseBusy(last.err):
								busy.Add(1)
							}
						}
						mu.Lock()
						if ok {
							lat = append(lat, time.Since(t0))
						} else {
							failures = append(failures, fmt.Sprintf("%s: %v %s", req, last.err, last.status))
						}
						mu.Unlock()
					}
				})
			}
			wg.Wait()
			close(stop)
			<-workerDone
			sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
			p := func(q float64) time.Duration {
				if len(lat) == 0 {
					return 0
				}
				return lat[int(float64(len(lat)-1)*q)]
			}
			s.T().Logf("pauseAdmit=%t fastReschedule=%t: %d/%d signals confirmed, busy retries=%d, WFTs=%d, latency p50=%s p95=%s max=%s",
				on, v.fast, len(lat), senders*perSender, busy.Load(), wfts.Load(), p(.5), p(.95), p(1))
			if !on {
				return // control: measured only (the starvation is probabilistic)
			}
			s.Empty(failures, "every sender's signals must be confirmed")
			s.GreaterOrEqual(wfts.Load(), int64(2), "workflow tasks keep being dispatched")
			s.Less(p(1), 30*time.Second, "bounded per-signal latency")
			await.Require(ctx, s.T(), func(t *await.T) {
				require.EqualValues(t, senders*perSender, s.signalCountOn(ctx, 0, ns.Name, wfID, runID))
			}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
		})
	}
}

// fifoAdmit: three replicated signals that arrive while the run's next workflow task is held are admitted in arrival
// order once that task is dispatched, and reach history in that order.
func (s *SyncReplicationTestSuite) TestPauseAdmit_FIFOOrder() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "pauseadmit-fifo-")
	up := s.passiveDown(1, ns.ID, false)
	r0 := s.syncSignal(ctx, 0, ns.Name, wfID, "s0-"+uuid.NewString(), "s0", "fail", 800)
	s.Require().True(commonsr.IsUnconfirmedError(r0.err), "s0 committed, unconfirmed: %v", r0.err)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 3*time.Second), "the WFT delivering s0 is held by the signal barrier")

	var wg sync.WaitGroup
	results := make([]syncSignalResult, 3)
	for i, name := range []string{"a", "b", "c"} {
		wg.Go(func() { results[i] = s.syncSignal(ctx, 0, ns.Name, wfID, name+"-"+uuid.NewString(), name, "fail", 60_000) })
		await.Require(ctx, s.T(), func(t *await.T) {
			require.Equal(t, i+1, syncreplication.AdmitQueueLen(s.clusters[0].ClusterName(), ns.ID, wfID))
		}, await.Options(await.Timeout(20*time.Second), await.PollFixed(50*time.Millisecond)))
	}
	time.Sleep(2 * time.Second)
	s.EqualValues(1, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "paused signals are NOT committed")

	up()
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute) // dispatch of the held WFT admits the queue
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, 0, syncreplication.AdmitQueueLen(s.clusters[0].ClusterName(), ns.ID, wfID))
		require.EqualValues(t, 4, s.signalCountOn(ctx, 0, ns.Name, wfID, runID))
	}, await.Options(await.Timeout(30*time.Second), await.PollFixed(100*time.Millisecond)))
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: task}) // flushes a, b, c (buffered behind the task)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)})
	wg.Wait()
	for i, r := range results {
		s.NoError(r.err, "signal %d", i)
	}
	s.Equal([]string{"s0", "a", "b", "c"}, s.signalOrder(ctx, ns.Name, wfID, runID), "admitted in arrival order")
}

// A paused signal that is not admitted within its own timeout is rejected BEFORE commit with ReplicationBusy; a
// retry with the same request id after recovery is written exactly once.
func (s *SyncReplicationTestSuite) TestPauseAdmit_TimeoutGivesBusyNotWritten() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "pauseadmit-busy-")
	up := s.passiveDown(1, ns.ID, false)
	r0 := s.syncSignal(ctx, 0, ns.Name, wfID, "s0-"+uuid.NewString(), "s0", "fail", 800)
	s.Require().True(commonsr.IsUnconfirmedError(r0.err), "%v", r0.err)

	req := "s1-" + uuid.NewString()
	t0 := time.Now()
	r1 := s.syncSignal(ctx, 0, ns.Name, wfID, req, "s1", "fail", 1500)
	s.True(isPauseBusy(r1.err), "want ReplicationBusy, got %v", r1.err)
	s.Less(time.Since(t0), 20*time.Second)
	s.EqualValues(1, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "the busy signal was NOT written")
	s.Equal(0, syncreplication.AdmitQueueLen(s.clusters[0].ClusterName(), ns.ID, wfID), "the waiter left the queue")

	up()
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)})
	retry := s.syncSignal(ctx, 0, ns.Name, wfID, req, "s1", "fail", 10_000)
	s.NoError(retry.err)
	s.Equal(commonsr.StatusConfirmed, retry.status)
	again := s.syncSignal(ctx, 0, ns.Name, wfID, req, "s1", "fail", 10_000)
	s.NoError(again.err, "dedupe bypasses the queue")
	s.EqualValues(2, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "written exactly once")
	_ = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED
}

// fifoAdmit requirement 2 (global FIFO): after the pause lifts (the held WFT is dispatched and now in flight) while
// the queue is still non-empty, a NEW replicated arrival queues behind it and must not overtake it.
func (s *SyncReplicationTestSuite) TestPauseAdmit_NewArrivalDoesNotOvertakeQueueAfterPauseLifts() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "pauseadmit-overtake-")
	cluster := s.clusters[0].ClusterName()
	up := s.passiveDown(1, ns.ID, false)
	r0 := s.syncSignal(ctx, 0, ns.Name, wfID, "s0-"+uuid.NewString(), "s0", "fail", 800)
	s.Require().True(commonsr.IsUnconfirmedError(r0.err), "%v", r0.err)

	// a and b queue while the WFT delivering s0 is held.
	var wg sync.WaitGroup
	results := map[string]syncSignalResult{}
	var mu sync.Mutex
	send := func(name string) {
		wg.Go(func() {
			r := s.syncSignal(ctx, 0, ns.Name, wfID, name+"-"+uuid.NewString(), name, "fail", 60_000)
			mu.Lock()
			results[name] = r
			mu.Unlock()
		})
	}
	for i, name := range []string{"a", "b"} {
		send(name)
		await.Require(ctx, s.T(), func(t *await.T) {
			require.Equal(t, i+1, syncreplication.AdmitQueueLen(cluster, ns.ID, wfID))
		}, await.Options(await.Timeout(20*time.Second), await.PollFixed(50*time.Millisecond)))
	}
	// Hold the head (a) at the moment it is admitted, so the queue stays non-empty after the pause lifts.
	fp := injectFP(s, 0, ns.ID, syncreplication.SignalAdmitted)
	blocked := fp.Block()
	up()
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute) // the pause lifts: the WFT is in flight
	s.Require().NoError(blocked(ctx))
	s.Equal(2, syncreplication.AdmitQueueLen(cluster, ns.ID, wfID), "a (admitted, held at the head) and b still queued")

	send("x") // a NEW arrival while the queue is non-empty and nothing pauses any more
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, 3, syncreplication.AdmitQueueLen(cluster, ns.ID, wfID), "x queues behind a and b")
	}, await.Options(await.Timeout(20*time.Second), await.PollFixed(50*time.Millisecond)))
	time.Sleep(time.Second)
	s.EqualValues(1, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "x did not overtake: nothing committed yet")

	fp.Disable()
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, 0, syncreplication.AdmitQueueLen(cluster, ns.ID, wfID))
		require.EqualValues(t, 4, s.signalCountOn(ctx, 0, ns.Name, wfID, runID))
	}, await.Options(await.Timeout(30*time.Second), await.PollFixed(100*time.Millisecond)))
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: task})
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)})
	wg.Wait()
	for n, r := range results {
		s.NoError(r.err, n)
	}
	s.Equal([]string{"s0", "a", "b", "x"}, s.signalOrder(ctx, ns.Name, wfID, runID), "global FIFO: x after the queued a, b")
}
