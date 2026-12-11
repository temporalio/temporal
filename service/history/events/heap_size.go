package events

import (
	"reflect"
	"unsafe"

	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	ptrSize          = int(unsafe.Sizeof(uintptr(0)))
	stringHeaderSize = int(unsafe.Sizeof(""))
	sliceHeaderSize  = int(unsafe.Sizeof([]byte(nil)))

	// Go 1.24+ SwissTable map layout on 64-bit: 48-byte map header plus
	// 8-slot groups (8-byte control word + 8*(key+val) slots). Small maps
	// hold up to 8 entries in a single group; larger maps use power-of-two
	// groups sized for a 7/8 max load factor.
	mapHeaderSize    = 48
	mapGroupCtrlSize = 8
	mapGroupSlots    = 8

	// Non-key, non-item per-entry overhead in common/cache/lru.go
	// (doubly-linked list.Element, entryImpl, interface header, and SwissTable
	// map slot/metadata overhead; empirically measured at ~269 B/entry total
	// including EventKey and historyEventCacheItemImpl on Go 1.27).
	lruFixedOverhead = 172

	cacheEntryOverhead = int(unsafe.Sizeof(EventKey{})) + int(unsafe.Sizeof(historyEventCacheItemImpl{})) + lruFixedOverhead

	payloadStructSize   = int(unsafe.Sizeof(commonpb.Payload{}))
	payloadsStructSize  = int(unsafe.Sizeof(commonpb.Payloads{}))
	timestampStructSize = int(unsafe.Sizeof(timestamppb.Timestamp{}))
	durationStructSize  = int(unsafe.Sizeof(durationpb.Duration{}))
)

// estimateEventHeapSize estimates the Go heap bytes retained by caching (key, event):
// the LRU entry/map/list overhead, key string backing bytes, and the reachable protobuf
// object graph. NamespaceID, WorkflowID, and RunID are charged per entry to bound
// worst-case distinct-workflow heap (conservatively over-counting multiple events from
// the same run), while ShardUUID is omitted because it references the shared shard
// owner string. Struct sizes and multi-group maps omit Go malloc size-class rounding
// and map table/directory headers.
func estimateEventHeapSize(key EventKey, event *historypb.HistoryEvent) int {
	return cacheEntryOverhead +
		len(key.NamespaceID) +
		len(key.WorkflowID) +
		len(key.RunID) +
		estimateProtoHeap(event.ProtoReflect())
}

func estimateProtoHeap(m protoreflect.Message) int {
	if m == nil || !m.IsValid() {
		return 0
	}
	iface := m.Interface()
	switch v := iface.(type) {
	case *commonpb.Payload:
		return estimatePayloadHeap(v)
	case *commonpb.Payloads:
		return estimatePayloadsHeap(v)
	case *timestamppb.Timestamp:
		return timestampStructSize + cap(m.GetUnknown())
	case *durationpb.Duration:
		return durationStructSize + cap(m.GetUnknown())
	}

	size := msgStructSize(iface) + cap(m.GetUnknown())
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		size += estimateProtoField(fd, v)
		return true
	})
	return size
}

func estimatePayloadHeap(p *commonpb.Payload) int {
	if p == nil {
		return 0
	}
	size := payloadStructSize + cap(p.GetData()) + cap(p.ProtoReflect().GetUnknown())
	metadata := p.GetMetadata()
	if n := len(metadata); n > 0 {
		size += estimateMapSize(n, stringHeaderSize, sliceHeaderSize)
		for k, v := range metadata {
			size += len(k) + cap(v)
		}
	}
	if extPayloads := p.GetExternalPayloads(); cap(extPayloads) > 0 {
		size += cap(extPayloads) * ptrSize
		for _, ep := range extPayloads {
			if ep != nil {
				size += estimateProtoHeap(ep.ProtoReflect())
			}
		}
	}
	return size
}

func estimatePayloadsHeap(ps *commonpb.Payloads) int {
	payloads := ps.GetPayloads()
	size := payloadsStructSize + cap(payloads)*ptrSize + cap(ps.ProtoReflect().GetUnknown())
	for _, p := range payloads {
		size += estimatePayloadHeap(p)
	}
	return size
}

func estimateProtoField(fd protoreflect.FieldDescriptor, v protoreflect.Value) int {
	if fd.IsList() {
		return estimateProtoList(fd, v.List())
	}
	if fd.IsMap() {
		return estimateProtoMap(fd, v.Map())
	}
	return oneofWrapperSize(fd) + estimateProtoValue(fd, v)
}

func estimateProtoList(fd protoreflect.FieldDescriptor, list protoreflect.List) int {
	n := list.Len()
	if n == 0 {
		return 0
	}
	// protoreflect.List exposes Len only; fast paths (Payloads, ExternalPayloads) use cap directly.
	kind := fd.Kind()
	size := n * fieldElemSize(kind)
	if valueHasHeapData(kind) {
		for i := range n {
			size += estimateProtoValue(fd, list.Get(i))
		}
	}
	return size
}

func estimateProtoMap(fd protoreflect.FieldDescriptor, mp protoreflect.Map) int {
	n := mp.Len()
	if n == 0 {
		return 0
	}
	keyDesc := fd.MapKey()
	valDesc := fd.MapValue()
	keyIsString := keyDesc.Kind() == protoreflect.StringKind
	valHasHeap := valueHasHeapData(valDesc.Kind())

	size := estimateMapSize(n, fieldElemSize(keyDesc.Kind()), fieldElemSize(valDesc.Kind()))
	if !keyIsString && !valHasHeap {
		return size
	}
	mp.Range(func(mk protoreflect.MapKey, mv protoreflect.Value) bool {
		if keyIsString {
			size += len(mk.String())
		}
		if valHasHeap {
			size += estimateProtoValue(valDesc, mv)
		}
		return true
	})
	return size
}

func estimateProtoValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) int {
	switch fd.Kind() {
	case protoreflect.StringKind:
		return len(v.String())
	case protoreflect.BytesKind:
		// protoreflect.ValueOfBytes clips cap to len; Payload fast paths and GetUnknown use cap directly.
		return len(v.Bytes())
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return estimateProtoHeap(v.Message())
	default:
		return 0
	}
}

func valueHasHeapData(kind protoreflect.Kind) bool {
	switch kind {
	case protoreflect.StringKind, protoreflect.BytesKind, protoreflect.MessageKind, protoreflect.GroupKind:
		return true
	default:
		return false
	}
}

func oneofWrapperSize(fd protoreflect.FieldDescriptor) int {
	oneof := fd.ContainingOneof()
	if oneof == nil {
		return 0
	}
	if oneof.IsSynthetic() {
		// Proto3 optional fields: messages (*T) and bytes ([]byte) live inline in the struct;
		// strings (*string) and scalars (*T) heap-allocate a pointer target of fieldElemSize bytes.
		switch fd.Kind() {
		case protoreflect.MessageKind, protoreflect.GroupKind, protoreflect.BytesKind:
			return 0
		default:
			return fieldElemSize(fd.Kind())
		}
	}
	// Real protobuf oneof: protoc-gen-go boxes the variant in a single-field wrapper struct.
	return fieldElemSize(fd.Kind())
}

func fieldElemSize(kind protoreflect.Kind) int {
	switch kind {
	case protoreflect.BoolKind:
		return 1
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.FloatKind,
		protoreflect.EnumKind:
		return 4
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind,
		protoreflect.Uint64Kind, protoreflect.Fixed64Kind, protoreflect.DoubleKind:
		return 8
	case protoreflect.StringKind:
		return stringHeaderSize
	case protoreflect.BytesKind:
		return sliceHeaderSize
	default:
		return ptrSize
	}
}

func estimateMapSize(n, keySize, valSize int) int {
	if n <= 0 {
		return 0
	}
	groups := 1
	if n > mapGroupSlots {
		minGroups := (n-1)/7 + 1
		for groups < minGroups {
			groups <<= 1
		}
	}
	return mapHeaderSize + groups*(mapGroupCtrlSize+mapGroupSlots*(keySize+valSize))
}

func msgStructSize(iface any) int {
	t := reflect.TypeOf(iface)
	if t == nil {
		return 0
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return int(t.Size())
}
