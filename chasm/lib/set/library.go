package set

import (
	"go.temporal.io/server/chasm"
)

const (
	libraryName            = "set"
	stringSetComponentName = "string_set"
)

type Library struct {
	chasm.UnimplementedLibrary
}

func NewNilLibrary() *Library {
	return &Library{}
}

func (l *Library) Name() string {
	return libraryName
}

func (l *Library) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*set[string]](stringSetComponentName),
	}
}
