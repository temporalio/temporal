package events

import (
	"reflect"
	"sync"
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
	// power-of-two 8-slot groups (8-byte control word + 8*(key+val) slots),
	// sized for a 7/8 max load factor.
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

	defaultMsgStructSize = 64
	maxProtoDepth        = 64
)

// msgStructSizeCache caches reflect.Type.Size() per protoreflect.MessageDescriptor.
var msgStructSizeCache sync.Map // protoreflect.MessageDescriptor -> int

// estimateEventHeapSize estimates the Go heap bytes retained by caching (key, event):
// the LRU entry/map/list overhead, key string backing bytes, and the reachable protobuf
// object graph. proto.Size only counts wire bytes, which undercounts Go heap retention
// by an order of magnitude for typical small/medium history events.
func estimateEventHeapSize(key EventKey, event *historypb.HistoryEvent) int {
	size := cacheEntryOverhead +
		len(key.NamespaceID) +
		len(key.WorkflowID) +
		len(key.RunID) +
		len(key.ShardUUID)
	if event != nil {
		size += estimateProtoHeap(event.ProtoReflect(), 0)
	}
	return size
}

func estimateProtoHeap(m protoreflect.Message, depth int) int {
	if m == nil || !m.IsValid() || depth >= maxProtoDepth {
		return 0
	}
	switch v := m.Interface().(type) {
	case *commonpb.Payload:
		return estimatePayloadHeap(v)
	case *commonpb.Payloads:
		return estimatePayloadsHeap(v)
	case *timestamppb.Timestamp:
		return timestampStructSize + cap(m.GetUnknown())
	case *durationpb.Duration:
		return durationStructSize + cap(m.GetUnknown())
	}

	size := msgStructSize(m) + cap(m.GetUnknown())
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		size += estimateProtoField(fd, v, depth)
		return true
	})
	return size
}

func estimatePayloadHeap(p *commonpb.Payload) int {
	if p == nil {
		return 0
	}
	size := payloadStructSize + cap(p.Data) + cap(p.ProtoReflect().GetUnknown())
	if n := len(p.Metadata); n > 0 {
		size += estimateMapSize(n, stringHeaderSize, sliceHeaderSize)
		for k, v := range p.Metadata {
			size += len(k) + cap(v)
		}
	}
	return size
}

func estimatePayloadsHeap(ps *commonpb.Payloads) int {
	if ps == nil {
		return 0
	}
	size := payloadsStructSize + cap(ps.Payloads)*ptrSize + cap(ps.ProtoReflect().GetUnknown())
	for _, p := range ps.Payloads {
		size += estimatePayloadHeap(p)
	}
	return size
}

func estimateProtoField(fd protoreflect.FieldDescriptor, v protoreflect.Value, depth int) int {
	if fd.IsList() {
		return estimateProtoList(fd, v.List(), depth)
	}
	if fd.IsMap() {
		return estimateProtoMap(fd, v.Map(), depth)
	}
	return oneofWrapperSize(fd) + estimateProtoValue(fd, v, depth)
}

func estimateProtoList(fd protoreflect.FieldDescriptor, list protoreflect.List, depth int) int {
	n := list.Len()
	if n == 0 {
		return 0
	}
	kind := fd.Kind()
	size := n * fieldElemSize(kind)
	if valueHasHeapData(kind) {
		for i := range n {
			size += estimateProtoValue(fd, list.Get(i), depth)
		}
	}
	return size
}

func estimateProtoMap(fd protoreflect.FieldDescriptor, mp protoreflect.Map, depth int) int {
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
			size += estimateProtoValue(valDesc, mv, depth)
		}
		return true
	})
	return size
}

func estimateProtoValue(fd protoreflect.FieldDescriptor, v protoreflect.Value, depth int) int {
	switch fd.Kind() {
	case protoreflect.StringKind:
		return len(v.String())
	case protoreflect.BytesKind:
		// protoreflect.ValueOfBytes clips cap to len; Payload fast paths and GetUnknown use cap directly.
		return len(v.Bytes())
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return estimateProtoHeap(v.Message(), depth+1)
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
		// strings (*string) heap-allocate a string header; scalars (*T) heap-allocate >= ptrSize.
		switch fd.Kind() {
		case protoreflect.MessageKind, protoreflect.GroupKind, protoreflect.BytesKind:
			return 0
		case protoreflect.StringKind:
			return stringHeaderSize
		default:
			return ptrSize
		}
	}
	// Real protobuf oneof: protoc-gen-go boxes the variant in a single-field wrapper struct.
	switch fd.Kind() {
	case protoreflect.StringKind:
		return stringHeaderSize
	case protoreflect.BytesKind:
		return sliceHeaderSize
	default:
		return ptrSize
	}
}

func fieldElemSize(kind protoreflect.Kind) int {
	switch kind {
	case protoreflect.BoolKind:
		return 1
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.FloatKind,
		protoreflect.EnumKind:
		return 4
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
	minGroups := (n-1)/7 + 1
	groups := 1
	for groups < minGroups {
		groups <<= 1
	}
	return mapHeaderSize + groups*(mapGroupCtrlSize+mapGroupSlots*(keySize+valSize))
}

func msgStructSize(m protoreflect.Message) int {
	desc := m.Descriptor()
	if v, ok := msgStructSizeCache.Load(desc); ok {
		if sz, ok := v.(int); ok {
			return sz
		}
	}
	sz := defaultMsgStructSize
	if t := reflect.TypeOf(m.Interface()); t != nil {
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		sz = int(t.Size())
	}
	msgStructSizeCache.Store(desc, sz)
	return sz
}
