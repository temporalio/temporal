package syncreplication

import (
	"sync"
	"time"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
)

// DecisionLogMessage is the message of every sync replication decision log line. Each line carries
// syncrepl-event plus the workflow identity, so chaos harnesses can correlate by workflow id:
//
//	msg="sync replication decision" syncrepl-event=<event> wf-namespace-id=<id> wf-id=<id> wf-run-id=<id>
//	  vt=<version:count> purpose=<barrier key> origin=<cluster> latency=<dur> result=<result> detail=<text>
//
// Events: active.barrier, passive.ensure, gate.held, gate.released, start.outcome, start.plan,
// async_released.write, activity.replication_unavailable.
const DecisionLogMessage = "sync replication decision"

// The same (event, run, purpose, result) logs at most once per decisionLogInterval: held tasks retry
// with backoff and must not spam the log.
const decisionLogInterval = 10 * time.Second

var decisionLogLimiter = struct {
	sync.Mutex
	last map[string]time.Time
}{last: make(map[string]time.Time)}

func allowDecisionLog(k string, now time.Time) bool {
	decisionLogLimiter.Lock()
	defer decisionLogLimiter.Unlock()
	if t, ok := decisionLogLimiter.last[k]; ok && now.Sub(t) < decisionLogInterval {
		return false
	}
	if len(decisionLogLimiter.last) > 100_000 {
		decisionLogLimiter.last = make(map[string]time.Time) // bounded; losing the window only costs a repeat line
	}
	decisionLogLimiter.last[k] = now
	return true
}

// decision is one structured decision log line.
type decision struct {
	event   string
	key     definition.WorkflowKey
	vt      *persistencespb.VersionedTransition
	purpose string
	origin  string
	latency time.Duration
	result  string
	detail  string
}

func logDecision(logger log.Logger, d decision) {
	if logger == nil {
		return
	}
	if !allowDecisionLog(d.event+"|"+d.key.RunID+"|"+d.purpose+"|"+d.result, time.Now()) {
		return
	}
	tags := []tag.Tag{
		tag.NewStringTag("syncrepl-event", d.event),
		tag.WorkflowNamespaceID(d.key.NamespaceID),
		tag.WorkflowID(d.key.WorkflowID),
		tag.WorkflowRunID(d.key.RunID),
		tag.NewStringTag("result", d.result),
	}
	if d.vt != nil {
		tags = append(tags, tag.NewStringTag("vt", FormatVT(d.vt)))
	}
	if d.purpose != "" {
		tags = append(tags, tag.NewStringTag("purpose", d.purpose))
	}
	if d.origin != "" {
		tags = append(tags, tag.NewStringTag("origin", d.origin))
	}
	if d.latency > 0 {
		tags = append(tags, tag.NewDurationTag("latency", d.latency))
	}
	if d.detail != "" {
		tags = append(tags, tag.NewStringTag("detail", d.detail))
	}
	logger.Info(DecisionLogMessage, tags...)
}
