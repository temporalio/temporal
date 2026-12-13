package flowcontrol

import (
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/flowcontrol/concurrency"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/grpc"
)

type library struct {
	chasm.UnimplementedLibrary

	concurrencyHandler           *concurrency.Handler
	concurrencyStagedWakeHandler *concurrency.StagedWakeHandler
}

func newLibrary(
	concurrencyHandler *concurrency.Handler,
	concurrencyStagedWakeHandler *concurrency.StagedWakeHandler,
) *library {
	return &library{
		concurrencyHandler:           concurrencyHandler,
		concurrencyStagedWakeHandler: concurrencyStagedWakeHandler,
	}
}

func NewNilLibrary() *library { return &library{} }

func (l *library) Name() string {
	return "flowcontrol"
}

func (l *library) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*concurrency.Component](
			"concurrency_limiter",
			// A speculative config increase can start a staged wake before any caller commits.
			chasm.WithSpeculativeOptions(func(*namespace.Namespace) chasm.SpeculativeOptions {
				return chasm.SpeculativeOptions{EnableTasks: true}
			}),
			// chasm.WithBusinessIDAlias("ConcurrencyLimiterId"), // TODO(fc): enable visibility?
		),
	}
}

func (l *library) Tasks() []*chasm.RegistrableTask {
	return []*chasm.RegistrableTask{
		chasm.NewRegistrablePureTask(
			"concurrency_staged_wake",
			l.concurrencyStagedWakeHandler,
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace),
		),
	}
}

func (l *library) RegisterServices(s *grpc.Server) {
	s.RegisterService(&fcpb.ConcurrencyService_ServiceDesc, l.concurrencyHandler)
}
