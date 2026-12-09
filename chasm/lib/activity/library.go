package activity

import (
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/chasm"
	collectionpb "go.temporal.io/server/chasm/lib/activity/gen/activitycollectionpb/v1"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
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
	libraryName    = "activity"
	componentName  = "activity"
	collectionName = "collection"
)

var (
	Archetype             = chasm.FullyQualifiedName(libraryName, componentName)
	ArchetypeID           = chasm.GenerateTypeID(Archetype)
	CollectionArchetypeID = chasm.GenerateTypeID(chasm.FullyQualifiedName(libraryName, collectionName))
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
			chasm.WithRecordPrincipals(),
			chasm.WithContextValues(map[any]any{
				ctxKeyActivityContext: &activityContext{
					config: l.config,
				},
			}),
		),
		chasm.NewRegistrableComponent[*ActivityCollection](
			collectionName,
			chasm.WithExecutionType(enumspb.EXECUTION_TYPE_ACTIVITY),
			chasm.WithBusinessIDAlias("CollectionId"),
		),
		chasm.NewRegistrableComponent[*ActivityBatchLocator](
			"batchLocator",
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

	handler                           *handler
	activityDispatchTaskHandler       *activityDispatchTaskHandler
	workerCommandDispatchTaskHandler  *workerCommandDispatchTaskHandler
	scheduleToStartTimeoutTaskHandler *scheduleToStartTimeoutTaskHandler
	scheduleToCloseTimeoutTaskHandler *scheduleToCloseTimeoutTaskHandler
	deferredStartTaskHandler          *deferredStartTaskHandler
	startToCloseTimeoutTaskHandler    *startToCloseTimeoutTaskHandler
	heartbeatTimeoutTaskHandler       *heartbeatTimeoutTaskHandler
}

func newLibrary(
	handler *handler,
	activityDispatchTaskHandler *activityDispatchTaskHandler,
	workerCommandDispatchTaskHandler *workerCommandDispatchTaskHandler,
	scheduleToStartTimeoutTaskHandler *scheduleToStartTimeoutTaskHandler,
	scheduleToCloseTimeoutTaskHandler *scheduleToCloseTimeoutTaskHandler,
	deferredStartTaskHandler *deferredStartTaskHandler,
	startToCloseTimeoutTaskHandler *startToCloseTimeoutTaskHandler,
	heartbeatTimeoutTaskHandler *heartbeatTimeoutTaskHandler,
	config *Config,
) *library {
	return &library{
		componentOnlyLibrary:              *newComponentOnlyLibrary(config),
		handler:                           handler,
		activityDispatchTaskHandler:       activityDispatchTaskHandler,
		workerCommandDispatchTaskHandler:  workerCommandDispatchTaskHandler,
		scheduleToStartTimeoutTaskHandler: scheduleToStartTimeoutTaskHandler,
		scheduleToCloseTimeoutTaskHandler: scheduleToCloseTimeoutTaskHandler,
		deferredStartTaskHandler:          deferredStartTaskHandler,
		startToCloseTimeoutTaskHandler:    startToCloseTimeoutTaskHandler,
		heartbeatTimeoutTaskHandler:       heartbeatTimeoutTaskHandler,
	}
}

func (l *library) RegisterServices(server *grpc.Server) {
	server.RegisterService(&activitypb.ActivityService_ServiceDesc, l.handler)
	collectionpb.RegisterActivityCollectionServiceServer(server, l.handler)
	activitypb.RegisterActivityBatchHistoryServiceServer(server, l.handler)
}

func (l *library) Tasks() []*chasm.RegistrableTask {
	return []*chasm.RegistrableTask{
		chasm.NewRegistrablePureTask(
			"batchLocatorExpiry",
			activityBatchLocatorExpiryHandler{},
		),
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
			"deferredStartTimer",
			l.deferredStartTaskHandler,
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
	}
}
