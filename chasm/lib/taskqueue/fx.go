package taskqueue

import (
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/taskqueue/gen/taskqueuepb/v1"
	"go.uber.org/fx"
)

var HistoryModule = fx.Module(
	"chasm.lib.taskqueue.history",
	fx.Provide(newHandler, newLibrary),
	fx.Invoke(func(l *library, registry *chasm.Registry) error {
		return registry.Register(l)
	}),
)

var MatchingModule = fx.Module(
	"chasm.lib.taskqueue.matching",
	fx.Provide(taskqueuepb.NewTaskQueueUserDataServiceLayeredClient),
)

var FrontendModule = fx.Module(
	"chasm.lib.taskqueue.frontend",
	fx.Provide(taskqueuepb.NewTaskQueueUserDataServiceLayeredClient),
	fx.Invoke(func(registry *chasm.Registry) error {
		return registry.Register(&componentOnlyLibrary{})
	}),
)
