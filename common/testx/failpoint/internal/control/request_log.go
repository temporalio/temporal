package control

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash/maphash"
	"maps"
	"math"
	"slices"
	"sync"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/failpoint/internal/options"
)

const (
	// maxRequestIDs bounds the request IDs that the controller remembers to ignore retries.
	maxRequestIDs = 1024
	// maxRequestIDBytes bounds the length of each remembered request ID.
	maxRequestIDBytes = 128
)

// requestLog remembers the request IDs that control handled, so that a retry of a request whose response
// was lost does not run it twice. It forgets the oldest IDs beyond maxRequestIDs.
type requestLog struct {
	mu      sync.Mutex
	entries map[string]requestFingerprint
	order   []string
}

// once runs do unless an identical request with the same ID already succeeded, and then reports success
// without running it. A request without an ID always runs. A failure is not remembered, so the client can retry it.
func (l *requestLog) once(ctx context.Context, id string, fingerprint func() requestFingerprint, do func() error) error {
	if id == "" {
		return do()
	}
	if len(id) > maxRequestIDBytes {
		return errorf(failpointcontrol.ErrInvalidArgument, "request_id exceeds %d bytes", maxRequestIDBytes)
	}
	digest := fingerprint()

	// Keep the check and mutation together so concurrent retries see the committed result.
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if previous, ok := l.entries[id]; ok {
		if previous != digest {
			return failpointcontrol.ErrConflict
		}
		return nil
	}
	if err := do(); err != nil {
		return err
	}
	if l.entries == nil {
		l.entries = make(map[string]requestFingerprint)
	}
	l.entries[id] = digest
	l.order = append(l.order, id)
	if len(l.order) > maxRequestIDs {
		delete(l.entries, l.order[0])
		l.order = l.order[1:]
	}
	return nil
}

type requestFingerprint = [sha256.Size]byte

func fingerprintRequest(key string, in injection, settings options.Settings) requestFingerprint {
	data := binary.AppendVarint(nil, int64(in.action))
	data = binary.AppendVarint(data, int64(in.duration))
	data = append(data, 0)
	if settings.Once {
		data[len(data)-1] = 1
	}
	data = appendString(data, key)
	data = appendString(data, in.message)
	switch err := in.returned.(type) {
	case nil:
		data = append(data, 0)
	case failpointcontrol.ErrorName:
		data = appendString(append(data, 1), string(err))
	default:
		data = appendString(append(data, 2), err.Error())
	}
	// Deterministic encoding gives equivalent scope maps the same fingerprint.
	for _, name := range slices.Sorted(maps.Keys(settings.Scope)) {
		data = appendString(data, name)
		data = appendString(data, settings.Scope[name])
	}
	return sha256.Sum256(data)
}

// The request log lives in one process, so resolved errors can be hashed by their Go identity.
var ruleErrorSeed = maphash.MakeSeed()

// fingerprintRules encodes the resolved rule values. Scope dimensions give the resolved matcher
// a canonical representation independent of aliases or map iteration order.
func fingerprintRules(set failpoint.RuleSet, spec failpoint.RuleSetSpec, dimensions map[string]failpoint.Dimension) requestFingerprint {
	data := binary.AppendVarint(nil, int64(actionApplyRules))
	if len(set.Rules) == 0 {
		return sha256.Sum256(data)
	}
	data = binary.AppendUvarint(data, set.Seed)
	for i, rule := range set.Rules {
		data = appendString(data, string(rule.Key))
		source := spec.Rules[i]
		scope := make(map[string]string, len(source.Scope))
		for name, value := range source.Scope {
			scope[dimensions[name].Name()] = value
		}
		data = binary.AppendUvarint(data, uint64(len(scope)))
		for _, name := range slices.Sorted(maps.Keys(scope)) {
			data = appendString(data, name)
			data = appendString(data, scope[name])
		}
		data = binary.AppendUvarint(data, math.Float64bits(rule.ActivationProbability+0))
		data = binary.AppendUvarint(data, math.Float64bits(rule.FireProbability+0))
		data = binary.AppendUvarint(data, uint64(len(rule.Faults)))
		for _, fault := range rule.Faults {
			weight := fault.Weight
			if weight == 0 {
				weight = 1
			}
			data = binary.AppendUvarint(data, math.Float64bits(weight))
			data = binary.AppendVarint(data, int64(fault.Delay.Min))
			data = binary.AppendVarint(data, int64(fault.Delay.Max))
			data = binary.AppendUvarint(data, uint64(len(fault.Errors)))
			for _, err := range fault.Errors {
				data = binary.AppendUvarint(data, maphash.Comparable(ruleErrorSeed, err))
			}
		}
	}
	return sha256.Sum256(data)
}

func appendString(data []byte, value string) []byte {
	return append(binary.AppendUvarint(data, uint64(len(value))), value...)
}
