package proxy

import "google.golang.org/protobuf/proto"

type chasmFieldKind uint8

const (
	// chasmFieldData is a Field[T] where T is a proto message.
	chasmFieldData chasmFieldKind = iota + 1
	// chasmFieldComponent is a Field[T] where T is a component.
	chasmFieldComponent
	// chasmFieldMapData is a Map[K, T] where T is a proto message.
	chasmFieldMapData
	// chasmFieldMapComponent is a Map[K, T] where T is a component.
	chasmFieldMapComponent
	// chasmFieldUntyped is a Field[T] or Map[K, T] where T is an interface.
	chasmFieldUntyped
)

// chasmField describes one child node of a CHASM component.
type chasmField struct {
	kind chasmFieldKind
	// newData constructs the proto message of a data kind field. Nil for other kinds.
	newData func() proto.Message
	// componentID is the registered ID of a component kind field's component. Zero for other kinds.
	componentID uint32
}

// chasmComponent describes the statically known shape of a registered CHASM component.
type chasmComponent struct {
	fqn     string
	newData func() proto.Message
	// fields is keyed by node name.
	fields map[string]chasmField
}
