package workercontroller

import (
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"google.golang.org/grpc"
)

const (
	LibraryName       = "workercontroller"
	InstanceComponent = "controller"
)

// Archetype identifies WCI executions, e.g. for visibility queries.
var Archetype = chasm.Archetype(chasm.FullyQualifiedName(LibraryName, InstanceComponent))

type Library struct {
	chasm.UnimplementedLibrary

	handler *handler

	MetricsPollTimerTaskHandler      *MetricsPollTimerTaskHandler
	DeferredDecisionTaskHandler      *DeferredDecisionTaskHandler
	ResizeTaskHandler                *ResizeTaskHandler
	InvokeTaskHandler                *InvokeTaskHandler
	ValidateSpecTaskHandler          *ValidateSpecTaskHandler
	ValidateGroupTaskHandler         *ValidateGroupTaskHandler
	SignalVersionWorkflowTaskHandler *SignalVersionWorkflowTaskHandler
	Handover                         HandoverTaskHandlers
}

// NewNilLibrary has no handlers; non-history services and offline readers (tdbg) use it to
// resolve and decode WCI components and tasks.
func NewNilLibrary() *Library {
	return &Library{}
}

func NewLibrary(
	handler *handler,
	metricsPollTimer *MetricsPollTimerTaskHandler,
	deferredDecision *DeferredDecisionTaskHandler,
	resize *ResizeTaskHandler,
	invoke *InvokeTaskHandler,
	validateSpec *ValidateSpecTaskHandler,
	validateGroup *ValidateGroupTaskHandler,
	signalVersionWorkflow *SignalVersionWorkflowTaskHandler,
	handover HandoverTaskHandlers,
) *Library {
	return &Library{
		handler:                          handler,
		MetricsPollTimerTaskHandler:      metricsPollTimer,
		DeferredDecisionTaskHandler:      deferredDecision,
		ResizeTaskHandler:                resize,
		InvokeTaskHandler:                invoke,
		ValidateSpecTaskHandler:          validateSpec,
		ValidateGroupTaskHandler:         validateGroup,
		SignalVersionWorkflowTaskHandler: signalVersionWorkflow,
		Handover:                         handover,
	}
}

func (l *Library) Name() string {
	return LibraryName
}

func (l *Library) Components() []*chasm.RegistrableComponent {
	var contextValues []chasm.RegistrableComponentOption
	// Context values are registry-wide, so scaling groups see it too. The nil library runs no component logic.
	if l.handler != nil {
		contextValues = append(contextValues, chasm.WithContextValues(map[any]any{metricTagsKey{}: l.handler.metricTags}))
	}
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*WorkerControllerInstance](
			InstanceComponent,
			append([]chasm.RegistrableComponentOption{
				chasm.WithBusinessIDAlias("WorkerControllerInstanceId"),
				chasm.WithSearchAttributes(
					StatusSearchAttribute,
					DeploymentNameSearchAttribute,
					DeploymentVersionSearchAttribute,
					ValidationStatusSearchAttribute,
					ComputeProvidersSearchAttribute,
				),
			}, contextValues...)...,
		),
		chasm.NewRegistrableComponent[*ScalingGroup]("scaling_group"),
	}
}

func (l *Library) Tasks() []*chasm.RegistrableTask {
	return append([]*chasm.RegistrableTask{
		chasm.NewRegistrableSideEffectTask("metricsPollTimer", l.MetricsPollTimerTaskHandler,
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace)),
		chasm.NewRegistrableSideEffectTask("scalingGroupBackoff", &ScalingGroupBackoffTaskHandler{},
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace)),
		chasm.NewRegistrableSideEffectTask("deferredDecision", l.DeferredDecisionTaskHandler,
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace)),
		chasm.NewRegistrableSideEffectTask("validateSpec", l.ValidateSpecTaskHandler,
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace)),
		chasm.NewRegistrableSideEffectTask("validateGroup", l.ValidateGroupTaskHandler,
			chasm.WithTaskGroup(computeTaskGroup), chasm.WithOutboundTimeout(validateGroupTaskTimeout),
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace)),
		chasm.NewRegistrableSideEffectTask("signalVersionWorkflow", l.SignalVersionWorkflowTaskHandler,
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace)),
		chasm.NewRegistrableSideEffectTask("resize", l.ResizeTaskHandler,
			chasm.WithTaskGroup(computeTaskGroup), chasm.WithOutboundTimeout(computeTaskTimeout)),
		chasm.NewRegistrableSideEffectTask("invoke", l.InvokeTaskHandler,
			chasm.WithTaskGroup(computeTaskGroup), chasm.WithSingletonTask(chasm.SingletonTaskModeIgnore),
			chasm.WithOutboundTimeout(computeTaskTimeout)),
		chasm.NewRegistrableSideEffectTask("invokeBackoff", &InvokeBackoffTaskHandler{},
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace)),
	}, l.handoverTasks()...)
}

func (l *Library) RegisterServices(server *grpc.Server) {
	server.RegisterService(&workercontrollerpb.WorkerControllerInstanceService_ServiceDesc, l.handler)
}
