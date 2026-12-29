package worker

import (
	"time"

	"go.temporal.io/server/chasm"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/resource"
	"google.golang.org/grpc"
)

type Library struct {
	chasm.UnimplementedLibrary

	config                      *Config
	handler                     *handler
	leaseExpiryTaskExecutor     *leaseExpiryTaskExecutor
	rescheduleBatchTaskExecutor *rescheduleBatchTaskExecutor
}

// NewNilLibrary registers persisted component and task types for offline readers.
func NewNilLibrary() *Library {
	return &Library{}
}

func newLibrary(handler *handler, config *Config, historyClient resource.HistoryClient) *Library {
	return &Library{
		config:                      config,
		handler:                     handler,
		leaseExpiryTaskExecutor:     &leaseExpiryTaskExecutor{numShards: config.NumHistoryShards},
		rescheduleBatchTaskExecutor: &rescheduleBatchTaskExecutor{historyClient: historyClient},
	}
}

func (l *Library) Name() string {
	return libraryName
}

func (l *Library) Components() []*chasm.RegistrableComponent {
	var groupOptions []chasm.RegistrableComponentOption
	if l.config != nil {
		groupOptions = append(groupOptions, chasm.WithContextValues(map[any]any{
			configContextKey{}: l.config,
		}))
		groupOptions = append(groupOptions, chasm.WithRetention(func(ns *namespace.Namespace) time.Duration {
			return l.config.GroupRetention(ns.Name().String())
		}))
	}
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*WorkerGroup](groupComponentName, groupOptions...),
		chasm.NewRegistrableComponent[*rescheduleBatch]("reschedule_batch", chasm.WithDetached()),
	}
}

func (l *Library) Tasks() []*chasm.RegistrableTask {
	return []*chasm.RegistrableTask{
		chasm.NewRegistrablePureTask(
			"expiry",
			l.leaseExpiryTaskExecutor,
			chasm.WithSingletonTask(chasm.SingletonTaskModeReplace),
		),
		chasm.NewRegistrableSideEffectTask(
			"reschedule_batch_task",
			l.rescheduleBatchTaskExecutor,
		),
	}
}

func (l *Library) RegisterServices(server *grpc.Server) {
	workerstatepb.RegisterWorkerServiceServer(server, l.handler)
}
