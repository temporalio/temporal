package set

import (
	"go.temporal.io/server/chasm"
)

const libraryName = "set"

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
		chasm.NewRegistrableComponent[*set[bool]]("bool_set"),
		chasm.NewRegistrableComponent[*set[string]]("string_set"),
		chasm.NewRegistrableComponent[*set[int]]("int_set"),
		chasm.NewRegistrableComponent[*set[int8]]("int8_set"),
		chasm.NewRegistrableComponent[*set[int16]]("int16_set"),
		chasm.NewRegistrableComponent[*set[int32]]("int32_set"),
		chasm.NewRegistrableComponent[*set[int64]]("int64_set"),
		chasm.NewRegistrableComponent[*set[uint]]("uint_set"),
		chasm.NewRegistrableComponent[*set[uint8]]("uint8_set"),
		chasm.NewRegistrableComponent[*set[uint16]]("uint16_set"),
		chasm.NewRegistrableComponent[*set[uint32]]("uint32_set"),
		chasm.NewRegistrableComponent[*set[uint64]]("uint64_set"),
	}
}
