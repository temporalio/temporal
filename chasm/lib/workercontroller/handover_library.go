package workercontroller

import "go.temporal.io/server/chasm"

// HandoverTaskHandlers run the handover's side-effect tasks; the nil library has none.
type HandoverTaskHandlers struct {
	MigrateToWorkflow *MigrateToWorkflowTaskHandler
	ForwardTaskAdds   *ForwardTaskAddsTaskHandler
}

func NewHandoverTaskHandlers(opts MigrateToWorkflowTaskHandlerOptions) HandoverTaskHandlers {
	return HandoverTaskHandlers{
		MigrateToWorkflow: NewMigrateToWorkflowTaskHandler(opts),
		ForwardTaskAdds:   NewForwardTaskAddsTaskHandler(opts),
	}
}

// handoverTasks are the handover's task types; a task type's ID comes from its name, not its position.
func (l *Library) handoverTasks() []*chasm.RegistrableTask {
	return []*chasm.RegistrableTask{
		chasm.NewRegistrablePureTask("activationDeadline", &ActivationDeadlineTaskHandler{}),
		chasm.NewRegistrableSideEffectTask("migrateToWorkflow", l.Handover.MigrateToWorkflow,
			chasm.WithSingletonTask(chasm.SingletonTaskModeIgnore)),
		chasm.NewRegistrableSideEffectTask("forwardTaskAdds", l.Handover.ForwardTaskAdds,
			chasm.WithSingletonTask(chasm.SingletonTaskModeIgnore)),
	}
}
