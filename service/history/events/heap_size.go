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

	// On 64-bit Go 1.27, maps have a 48-byte header and 8-slot groups with an 8-byte control word.
	// A single group holds up to 8 entries. For larger maps we assume a 7/8 load limit
	// and round the total group count up to a power of two. Go grows individual tables,
	// so the estimate can be high or low.
	mapHeaderSize    = 48
	mapGroupCtrlSize = 8
	mapGroupSlots    = 8

	// On 64-bit Go 1.27, the LRU allocates 80 bytes for entryImpl and 48 for list.Element.
	// We allow about 44 bytes per entry for the byKey index.
	lruFixedOverhead = 172

	cacheEntryOverhead = int(unsafe.Sizeof(EventKey{})) + int(unsafe.Sizeof(historyEventCacheItemImpl{})) + lruFixedOverhead

	payloadStructSize   = int(unsafe.Sizeof(commonpb.Payload{}))
	payloadsStructSize  = int(unsafe.Sizeof(commonpb.Payloads{}))
	timestampStructSize = int(unsafe.Sizeof(timestamppb.Timestamp{}))
	durationStructSize  = int(unsafe.Sizeof(durationpb.Duration{}))
)

// estimateEventHeapSize estimates the heap bytes a cache entry retains at insertion.
// It counts namespace, workflow, and run ID bytes per entry, even when shared.
// Entries from the same shard context share the ShardUUID string. Only its header counts.
// Protobuf structs and map groups use unrounded sizes. The estimate omits map table
// and directory overhead.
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

	size := int(reflect.TypeOf(iface).Elem().Size()) + cap(m.GetUnknown())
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
	extPayloads := p.GetExternalPayloads()
	size += cap(extPayloads) * ptrSize
	for _, ep := range extPayloads {
		if ep != nil {
			size += estimateProtoHeap(ep.ProtoReflect())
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
	return oneofWrapperSize(fd) + estimateProtoValue(fd.Kind(), v)
}

func estimateProtoList(fd protoreflect.FieldDescriptor, list protoreflect.List) int {
	// protoreflect.List exposes Len only; fast paths (Payloads, ExternalPayloads) use cap directly.
	n := list.Len()
	kind := fd.Kind()
	size := n * fieldElemSize(kind)
	if valueHasHeapData(kind) {
		for i := range n {
			size += estimateProtoValue(kind, list.Get(i))
		}
	}
	return size
}

func estimateProtoMap(fd protoreflect.FieldDescriptor, mp protoreflect.Map) int {
	keyKind, valueKind := fd.MapKey().Kind(), fd.MapValue().Kind()
	size := estimateMapSize(mp.Len(), fieldElemSize(keyKind), fieldElemSize(valueKind))
	mp.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		size += estimateProtoValue(keyKind, k.Value()) + estimateProtoValue(valueKind, v)
		return true
	})
	return size
}

func estimateProtoValue(kind protoreflect.Kind, v protoreflect.Value) int {
	switch kind {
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
	// Optional message pointers and byte slice headers already live in the parent struct.
	if oneof.IsSynthetic() && (fd.Message() != nil || fd.Kind() == protoreflect.BytesKind) {
		return 0
	}
	// A real oneof has a single-field wrapper. Other optional fields point to a separate value.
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
