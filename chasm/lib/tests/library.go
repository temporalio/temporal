package tests

import (
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
)

type (
	library struct {
		chasm.UnimplementedLibrary

		// retention is nil on the shared Library, so only test clusters, which register their own
		// library instance (see Module), set a PayloadStore retention.
		retention dynamicconfig.DurationPropertyFnWithNamespaceFilter
		// autoPersist is nil on the shared Library, so it uses DefaultAutoPersist.
		autoPersist dynamicconfig.TypedPropertyFnWithNamespaceFilter[chasm.AutoPersistOptions]
	}
)

const (
	libraryName   = "tests"
	componentName = "payloadStore"
)

var (
	Archetype   = chasm.FullyQualifiedName(libraryName, componentName)
	ArchetypeID = chasm.GenerateTypeID(Archetype)
)

var Library = &library{}

// DefaultAutoPersist is the PayloadStore auto persist options.
var DefaultAutoPersist = chasm.AutoPersistOptions{MaxUnpersistedDuration: time.Second}

func (l *library) Name() string {
	return libraryName
}

func (l *library) NexusServices() []*nexus.Service {
	return []*nexus.Service{NewTestServiceNexusService()}
}

func (l *library) NexusServiceProcessors() []*chasm.NexusServiceProcessor {
	return []*chasm.NexusServiceProcessor{NewTestServiceNexusServiceProcessor()}
}

func (l *library) Components() []*chasm.RegistrableComponent {
	opts := []chasm.RegistrableComponentOption{
		chasm.WithBusinessIDAlias("PayloadStoreId"),
		chasm.WithRecordPrincipals(func(*namespace.Namespace) bool { return true }),
		chasm.WithSpeculativeOptions(func(ns *namespace.Namespace) chasm.SpeculativeOptions {
			autoPersist := DefaultAutoPersist
			if l.autoPersist != nil {
				autoPersist = l.autoPersist(ns.Name().String())
			}
			return chasm.SpeculativeOptions{AutoPersist: autoPersist}
		}),
		chasm.WithSearchAttributes(
			PayloadTotalCountSearchAttribute,
			PayloadTotalSizeSearchAttribute,
			ExecutionStatusSearchAttribute,
			chasm.SearchAttributeTaskQueue,
		),
		chasm.WithContextValues(map[any]any{
			componentCtxKey: componentCtxVal,
		}),
	}
	if l.retention != nil {
		opts = append(opts, chasm.WithRetention(func(ns *namespace.Namespace) time.Duration {
			return l.retention(ns.Name().String())
		}))
	}
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*PayloadStore](componentName, opts...),
		chasm.NewRegistrableComponent[*NexusCaller](nexusCallerComponentName),
	}
}

func (l *library) Tasks() []*chasm.RegistrableTask {
	return []*chasm.RegistrableTask{
		chasm.NewRegistrablePureTask(
			"payloadTTLPureTask",
			&PayloadTTLPureTaskHandler{},
		),
		chasm.NewRegistrableSideEffectTask(
			"payloadTTLSideEffectTask",
			&PayloadTTLSideEffectTaskHandler{},
		),
	}
}
