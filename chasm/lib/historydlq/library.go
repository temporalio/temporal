package historydlq

import "go.temporal.io/server/chasm"

const libraryName = "historydlq"

type Library struct {
	chasm.UnimplementedLibrary
}

func NewNilLibrary() *Library { return &Library{} }

func (l *Library) Name() string { return libraryName }
