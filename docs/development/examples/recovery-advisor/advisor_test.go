package recovery

import (
	"testing"
	"time"
)

func TestRecommend(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		outcome    Outcome
		idempotent bool
		retries    int
		elapsed    time.Duration
		want       Decision
	}{
		{"success", Success, false, 0, 0, Decision{"complete", "observed_success", 0}},
		{"retry", Transient, true, 0, time.Second, Decision{"retry", "bounded_recovery", time.Second}},
		{"throttle", Throttled, true, 1, time.Second, Decision{"retry", "bounded_recovery", 4 * time.Second}},
		{"ambiguous", Ambiguous, true, 0, 0, Decision{"escalate", "unsafe_to_retry", 0}},
		{"permanent", Permanent, true, 0, 0, Decision{"escalate", "unsafe_to_retry", 0}},
		{"non_idempotent", Transient, false, 0, 0, Decision{"escalate", "unsafe_to_retry", 0}},
		{"attempt_limit", Transient, true, 3, 0, Decision{"escalate", "budget_exhausted", 0}},
		{"time_limit", Transient, true, 0, 9 * time.Second, Decision{"escalate", "budget_exhausted", 0}},
		{"bad_elapsed", Transient, true, 0, -1, Decision{"escalate", "invalid_policy", 0}},
		{"unknown", Outcome("unknown"), true, 0, 0, Decision{"escalate", "unsafe_to_retry", 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := Recommend(tc.outcome, tc.idempotent, tc.retries, 3, tc.elapsed, 10*time.Second); got != tc.want {
				t.Fatalf("Recommend() = %+v, want %+v", got, tc.want)
			}
		})
	}
}
