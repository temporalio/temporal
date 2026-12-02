package collection

import (
	"go.temporal.io/server/chasm"
	"go.uber.org/fx"
)

type library struct {
	chasm.UnimplementedLibrary
}

var Module = fx.Invoke(func(registry *chasm.Registry) error {
	return registry.Register(NewNilLibrary())
})

func NewNilLibrary() chasm.Library {
	return &library{}
}

func (*library) Name() string {
	return "collection"
}

func (*library) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*Collection]("collection", chasm.WithBusinessIDAlias("CollectionId")),
	}
}
