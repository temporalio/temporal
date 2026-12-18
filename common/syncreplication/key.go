package syncreplication

import "strings"

// Typed barrier keys (SRV-KEY). Barriers are persisted in ExecutionInfo.replication_barriers, a
// map<string, ReplicationBarrier> keyed by purpose ("start", "act-dispatch/<id>", "upd/<updateId>",
// ...). The persisted spelling is unchanged (it replicates and is live on running clusters); code
// classifies keys only through ParseKey/Kind, never with ad-hoc prefix checks. The production shape
// (docs/review-oss.md SRV-KEY) replaces the string key with a typed proto key.

// Kind is the purpose of a barrier.
type Kind uint8

const (
	KindUnknown Kind = iota
	KindStart
	KindClose
	KindSignal
	KindActDispatch
	KindActComplete
	KindChildDispatch
	KindChildComplete
	KindSignalDispatch
	KindSignalComplete
	KindCancelDispatch
	KindCancelComplete
	KindUpdateHold
	KindUpdateReply
	// KindMarker: a replicated marker (local activity result, SURF-W-LA) holds the next workflow task.
	KindMarker
)

// BarrierKey is a parsed barrier key: a kind plus, for per-item kinds, the item id.
type BarrierKey struct {
	Kind Kind
	ID   string
}

var kindPrefixes = []struct {
	kind   Kind
	prefix string
}{
	{KindActDispatch, prefixActDispatch},
	{KindActComplete, prefixActComplete},
	{KindChildDispatch, prefixChildDispatch},
	{KindChildComplete, prefixChildComplete},
	{KindSignalDispatch, prefixSignalDispatch},
	{KindSignalComplete, prefixSignalComplete},
	{KindCancelDispatch, prefixCancelDispatch},
	{KindCancelComplete, prefixCancelComplete},
	{KindUpdateHold, prefixUpdateHold},
	{KindUpdateReply, prefixUpdateNoHold},
	{KindMarker, prefixMarker},
}

// ParseKey classifies a persisted barrier key.
func ParseKey(k string) BarrierKey {
	switch k {
	case KeyStart:
		return BarrierKey{Kind: KindStart}
	case KeyClose:
		return BarrierKey{Kind: KindClose}
	case KeySignal:
		return BarrierKey{Kind: KindSignal}
	}
	for _, p := range kindPrefixes {
		if id, ok := strings.CutPrefix(k, p.prefix); ok && id != "" {
			return BarrierKey{Kind: p.kind, ID: id}
		}
	}
	return BarrierKey{}
}

// String is the persisted spelling.
func (k BarrierKey) String() string {
	switch k.Kind {
	case KindStart:
		return KeyStart
	case KindClose:
		return KeyClose
	case KindSignal:
		return KeySignal
	}
	for _, p := range kindPrefixes {
		if p.kind == k.Kind {
			return p.prefix + k.ID
		}
	}
	return ""
}

// HoldsWorkflowTask reports whether barriers of this kind hold the run's next workflow task.
func (k Kind) HoldsWorkflowTask() bool {
	switch k {
	case KindStart, KindActComplete, KindChildComplete, KindSignal, KindSignalComplete, KindCancelComplete, KindUpdateHold, KindMarker:
		return true
	default:
		return false
	}
}

// MetricTag is the bounded metric/log tag of the kind.
func (k Kind) MetricTag() string {
	switch k {
	case KindStart:
		return "start"
	case KindClose:
		return "close"
	case KindSignal:
		return "signal"
	case KindActDispatch:
		return "act-dispatch"
	case KindActComplete:
		return "act-complete"
	case KindChildDispatch:
		return "child-dispatch"
	case KindChildComplete:
		return "child-complete"
	case KindSignalDispatch:
		return "signal-dispatch"
	case KindSignalComplete:
		return "signal-complete"
	case KindCancelDispatch:
		return "cancel-dispatch"
	case KindCancelComplete:
		return "cancel-complete"
	case KindUpdateHold, KindUpdateReply:
		return "update"
	case KindMarker:
		return "marker"
	default:
		return "other"
	}
}
