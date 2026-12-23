# Deadline partitioning for agent stages

Given a parent deadline, a stage cap and a reserve for later work, StageDeadline computes min(now + cap, parent deadline - reserve). It rejects nonpositive caps, negative reserves, missing timestamps and exhausted remaining budget. WithStageDeadline applies the calculation to a context, propagating cancellation and refusing parents without deadlines. Always defer the returned cancellation function.

Example: a request has 10 seconds remaining; reserve 3 seconds for synthesis and cap a retrieval call at 2 seconds. The derived operation deadline is 2 seconds from now, never later than the parent's deadline minus the reserve.

Use this helper in server-side or activity-side I/O only, not inside replay-sensitive workflow code. It is cooperative cancellation, not hard preemption or a guarantee that future stages actually execute within the reserve. The caller must budget overhead and coordinate parallel work. Existing retry behavior is unchanged.

Test: go test ./common/backoff -run 'TestStageDeadline|TestWithStageDeadline'
