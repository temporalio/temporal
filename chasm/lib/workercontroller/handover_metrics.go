package workercontroller

import "go.temporal.io/server/common/metrics"

var (
	MigrateToWorkflowCount = metrics.NewCounterDef(
		"worker_controller_instance_chasm_migrate_to_workflow_count",
		metrics.WithDescription("CHASM-to-workflow migration attempts by outcome."))
	// A source that never activates leaves its pending target to its deadline; the source has unfrozen by then.
	ActivationDeadlineAbortCount = metrics.NewCounterDef(
		"worker_controller_instance_chasm_activation_deadline_abort_count",
		metrics.WithDescription("Workflow-to-CHASM pending targets aborted unactivated past their activation deadline, by what found them."))
)

// deadlineTriggerTagName says what aborted a pending target past its deadline: its timer, or a newer handover's prepare.
const (
	deadlineTriggerTagName = "trigger"
	deadlineTriggerTimer   = "deadline_timer"
	deadlineTriggerPrepare = "new_prepare"
)

const (
	migrationOutcomeSuccess = "success"
	migrationOutcomeError   = "error"
	migrationOutcomeAborted = "aborted"
)
