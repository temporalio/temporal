package activity

import (
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/grpc"
)

type ctxKeyActivityContextType struct{}

var ctxKeyActivityContext = ctxKeyActivityContextType{}

// activityContext holds dependencies injected into the chasm.Context for use by Activity methods.
type activityContext struct {
	config *Config
}

// activityContextFromChasm extracts the activityContext from a chasm.Context.
// Panics if the context value is missing, which indicates a library registration bug.
func activityContextFromChasm(ctx chasm.Context) *activityContext {
	//nolint:revive // unchecked-type-assertion: intentional panic on missing context value
	return ctx.Value(ctxKeyActivityContext).(*activityContext)
}

const (
	libraryName   = "activity"
	componentName = "activity"
)

var (
	Archetype   = chasm.FullyQualifiedName(libraryName, componentName)
	ArchetypeID = chasm.GenerateTypeID(Archetype)
)

type componentOnlyLibrary struct {
	chasm.UnimplementedLibrary
	config *Config
}

func newComponentOnlyLibrary(
	config *Config,
) *componentOnlyLibrary {
	return &componentOnlyLibrary{
		config: config,
	}
}

func (l *componentOnlyLibrary) Name() string {
	return libraryName
}

func (l *componentOnlyLibrary) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*Activity](
			componentName,
			chasm.WithExecutionType(enumspb.EXECUTION_TYPE_ACTIVITY),
			chasm.WithSearchAttributes(
				TypeSearchAttribute,
				StatusSearchAttribute,
				chasm.SearchAttributeTaskQueue,
				chasm.SearchAttributeExecutionTime,
			),
			chasm.WithBusinessIDAlias("ActivityId"),
			chasm.WithRecordPrincipals(func(ns *namespace.Namespace) bool {
				return l.config.EnablePrincipalPropagation(ns.Name().String())
			}),
			chasm.WithContextValues(map[any]any{
				ctxKeyActivityContext: &activityContext{
					config: l.config,
				},
			}),
		),
	}
}

// NewNilLibrary creates a Library with all nil handlers. Useful for
// registration-only contexts like tdbg where no task execution is needed.
func NewNilLibrary() chasm.Library {
	return &library{
		componentOnlyLibrary: *newComponentOnlyLibrary(nil),
	}
}

type library struct {
	componentOnlyLibrary

	handler                               *handler
	activityDispatchTaskHandler           *activityDispatchTaskHandler
	scheduleToStartTimeoutTaskHandler     *scheduleToStartTimeoutTaskHandler
	scheduleToCloseTimeoutTaskHandler     *scheduleToCloseTimeoutTaskHandler
	startToCloseTimeoutTaskHandler        *startToCloseTimeoutTaskHandler
	heartbeatTimeoutTaskHandler           *heartbeatTimeoutTaskHandler
	handoffStartToCloseTimeoutTaskHandler *handoffStartToCloseTimeoutTaskHandler
	startToHandoffTimeoutTaskHandler      *startToHandoffTimeoutTaskHandler
	handoffToCloseTimeoutTaskHandler      *handoffToCloseTimeoutTaskHandler
	workerCommandDispatchTaskHandler      *workerCommandDispatchTaskHandler
}

func newLibrary(
	handler *handler,
	activityDispatchTaskHandler *activityDispatchTaskHandler,
	workerCommandDispatchTaskHandler *workerCommandDispatchTaskHandler,
	scheduleToStartTimeoutTaskHandler *scheduleToStartTimeoutTaskHandler,
	scheduleToCloseTimeoutTaskHandler *scheduleToCloseTimeoutTaskHandler,
	startToCloseTimeoutTaskHandler *startToCloseTimeoutTaskHandler,
	heartbeatTimeoutTaskHandler *heartbeatTimeoutTaskHandler,
	handoffStartToCloseTimeoutTaskHandler *handoffStartToCloseTimeoutTaskHandler,
	startToHandoffTimeoutTaskHandler *startToHandoffTimeoutTaskHandler,
	handoffToCloseTimeoutTaskHandler *handoffToCloseTimeoutTaskHandler,
	config *Config,
) *library {
	return &library{
		componentOnlyLibrary:                  *newComponentOnlyLibrary(config),
		handler:                               handler,
		activityDispatchTaskHandler:           activityDispatchTaskHandler,
		scheduleToStartTimeoutTaskHandler:     scheduleToStartTimeoutTaskHandler,
		scheduleToCloseTimeoutTaskHandler:     scheduleToCloseTimeoutTaskHandler,
		startToCloseTimeoutTaskHandler:        startToCloseTimeoutTaskHandler,
		heartbeatTimeoutTaskHandler:           heartbeatTimeoutTaskHandler,
		handoffStartToCloseTimeoutTaskHandler: handoffStartToCloseTimeoutTaskHandler,
		startToHandoffTimeoutTaskHandler:      startToHandoffTimeoutTaskHandler,
		handoffToCloseTimeoutTaskHandler:      handoffToCloseTimeoutTaskHandler,
		workerCommandDispatchTaskHandler:      workerCommandDispatchTaskHandler,
	}
}

func (l *library) RegisterServices(server *grpc.Server) {
	server.RegisterService(&activitypb.ActivityService_ServiceDesc, l.handler)
}

func (l *library) Tasks() []*chasm.RegistrableTask {
	return []*chasm.RegistrableTask{
		chasm.NewRegistrableSideEffectTask(
			"dispatch",
			l.activityDispatchTaskHandler,
		),
		chasm.NewRegistrablePureTask(
			"scheduleToStartTimer",
			l.scheduleToStartTimeoutTaskHandler,
		),
		chasm.NewRegistrablePureTask(
			"scheduleToCloseTimer",
			l.scheduleToCloseTimeoutTaskHandler,
		),
		chasm.NewRegistrablePureTask(
			"startToCloseTimer",
			l.startToCloseTimeoutTaskHandler,
		),
		chasm.NewRegistrablePureTask(
			"heartbeatTimer",
			l.heartbeatTimeoutTaskHandler,
		),
		chasm.NewRegistrableSideEffectTask(
			"workerCommandDispatch",
			l.workerCommandDispatchTaskHandler,
		),
		chasm.NewRegistrablePureTask(
			"handoffStartToCloseTimer",
			l.handoffStartToCloseTimeoutTaskHandler,
		),
		chasm.NewRegistrablePureTask(
			"startToHandoffTimer",
			l.startToHandoffTimeoutTaskHandler,
		),
		chasm.NewRegistrablePureTask(
			"handoffToCloseTimer",
			l.handoffToCloseTimeoutTaskHandler,
		),
	}
}
