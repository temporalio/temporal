package failpointservice

import (
	"crypto/sha256"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type injectionRequest interface {
	proto.Message
	GetRequestId() string
}

type requestFingerprint struct {
	method string
	digest [sha256.Size]byte
}

type requestEntry struct {
	fingerprint requestFingerprint
	inFlight    bool
}

// requestLog remembers the request IDs that the service handled, so that a retry of a request whose response
// was lost does not run it twice. It forgets the oldest IDs beyond maxRequestIDs.
type requestLog struct {
	mu      sync.Mutex
	entries map[string]requestEntry
	order   []string
}

// once runs do unless an identical request with the same ID already succeeded, and then reports success
// without running it. A request without an ID always runs. A failure is not remembered, so the client can retry it.
func (l *requestLog) once(method string, request injectionRequest, do func() error) error {
	id := request.GetRequestId()
	if id == "" {
		return do()
	}
	if len(id) > maxRequestIDBytes {
		return status.Errorf(codes.InvalidArgument, "request_id exceeds %d bytes", maxRequestIDBytes)
	}
	// Deterministic encoding gives equivalent scope maps the same fingerprint.
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(request)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	fingerprint := requestFingerprint{method: method, digest: sha256.Sum256(data)}

	l.mu.Lock()
	if entry, ok := l.entries[id]; ok {
		l.mu.Unlock()
		if entry.fingerprint != fingerprint {
			return status.Error(codes.InvalidArgument, "request_id was used for a different injection")
		}
		if entry.inFlight {
			return status.Error(codes.Aborted, "the request is still running; retry it")
		}
		return nil
	}
	if l.entries == nil {
		l.entries = make(map[string]requestEntry)
	}
	l.entries[id] = requestEntry{fingerprint: fingerprint, inFlight: true}
	l.mu.Unlock()

	err = do()

	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		delete(l.entries, id)
		return err
	}
	l.entries[id] = requestEntry{fingerprint: fingerprint}
	l.order = append(l.order, id)
	if len(l.order) > maxRequestIDs {
		delete(l.entries, l.order[0])
		l.order = l.order[1:]
	}
	return nil
}
