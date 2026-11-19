package historydlq

import "go.temporal.io/server/chasm"

const (
	libraryName          = "historydlq"
	segmentComponentName = "segment"
)

type Library struct {
	chasm.UnimplementedLibrary
}

func NewNilLibrary() *Library { return &Library{} }

func (l *Library) Name() string { return libraryName }

func (l *Library) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*Segment](segmentComponentName,
			chasm.WithBusinessIDAlias("HistoryDLQSegmentBusinessId"),
			chasm.WithSearchAttributes(categorySearchAttribute, sourceSearchAttribute, minMessageIDSearchAttribute)),
	}
}

var (
	categorySearchAttribute     = chasm.NewSearchAttributeInt("HistoryDLQCategory", chasm.SearchAttributeFieldInt01)
	sourceSearchAttribute       = chasm.NewSearchAttributeKeyword("HistoryDLQSourceCluster", chasm.SearchAttributeFieldKeyword01)
	minMessageIDSearchAttribute = chasm.NewSearchAttributeInt("HistoryDLQMinMessageID", chasm.SearchAttributeFieldInt02)
)
