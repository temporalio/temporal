package control

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"slices"
	"sync"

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
	entries map[string][sha256.Size]byte
	order   []string
}

// once runs do unless an identical request with the same ID already succeeded, and then reports success
// without running it. A request without an ID always runs. A failure is not remembered, so the client can retry it.
func (l *requestLog) once(ctx context.Context, key string, in injection, settings options.Settings, do func() error) error {
	id := settings.RequestID
	if id == "" {
		return do()
	}
	if len(id) > maxRequestIDBytes {
		return errorf(failpointcontrol.ErrInvalidArgument, "request_id exceeds %d bytes", maxRequestIDBytes)
	}
	fingerprint := fingerprintRequest(key, in, settings)

	// Keep the check and installation together so concurrent retries see the committed result.
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if previous, ok := l.entries[id]; ok {
		if previous != fingerprint {
			return failpointcontrol.ErrConflict
		}
		return nil
	}
	if err := do(); err != nil {
		return err
	}
	if l.entries == nil {
		l.entries = make(map[string][sha256.Size]byte)
	}
	l.entries[id] = fingerprint
	l.order = append(l.order, id)
	if len(l.order) > maxRequestIDs {
		delete(l.entries, l.order[0])
		l.order = l.order[1:]
	}
	return nil
}

func fingerprintRequest(key string, in injection, settings options.Settings) [sha256.Size]byte {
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

func appendString(data []byte, value string) []byte {
	return append(binary.AppendUvarint(data, uint64(len(value))), value...)
}
