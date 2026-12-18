// Package recovery provides an opt-in, process-local recovery recommendation.
// It does not execute, reset or modify workflows or replace Temporal retry policies.
package recovery

import "time"

type Outcome string

const (
	Success   Outcome = "success"
	Transient Outcome = "transient"
	Throttled Outcome = "throttled"
	Permanent Outcome = "permanent"
	Ambiguous Outcome = "ambiguous"
)

type Decision struct {
	Action string
	Reason string
	Delay  time.Duration
}

// Recommend evaluates one trusted observation. Elapsed is total elapsed time,
// including earlier waits; Retries is the number of retries already admitted.
// Idempotent must be established by the application, not inferred from the error.
// The caller owns durable retry accounting, deadlines, and cancellation.
func Recommend(outcome Outcome, idempotent bool, retries, maxRetries int, elapsed, budget time.Duration) Decision {
	escalate := func(reason string) Decision { return Decision{"escalate", reason, 0} }
	if retries < 0 || maxRetries < 0 || maxRetries > 20 || elapsed < 0 || budget <= 0 {
		return escalate("invalid_policy")
	}
	if outcome == Success {
		return Decision{"complete", "observed_success", 0}
	}
	if (outcome != Transient && outcome != Throttled) || !idempotent {
		return escalate("unsafe_to_retry")
	}
	if retries >= maxRetries || elapsed >= budget {
		return escalate("budget_exhausted")
	}
	delay := time.Second << min(retries, 4)
	if outcome == Throttled {
		delay *= 2
	}
	delay = min(delay, 10*time.Second)
	if delay >= budget-elapsed {
		return escalate("budget_exhausted")
	}
	return Decision{"retry", "bounded_recovery", delay}
}
