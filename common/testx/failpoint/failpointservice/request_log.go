package failpointservice

import (
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// requestLog remembers the request IDs that the service handled, so that a retry of a request whose response
// was lost does not run it twice. It forgets the oldest IDs beyond maxRequestIDs.
type requestLog struct {
	mu       sync.Mutex
	done     map[string]struct{}
	order    []string
	inflight map[string]struct{}
}

// once runs do unless a request with the same ID and method already succeeded, and then reports success without
// running it. A request without an ID always runs. A failure is not remembered, so the client can retry it.
func (l *requestLog) once(method, id string, do func() error) error {
	if id == "" {
		return do()
	}
	key := method + "/" + id
	l.mu.Lock()
	if _, ok := l.done[key]; ok {
		l.mu.Unlock()
		return nil
	}
	if _, ok := l.inflight[key]; ok {
		l.mu.Unlock()
		return status.Error(codes.Aborted, "the request is still running; retry it")
	}
	if l.inflight == nil {
		l.inflight = make(map[string]struct{})
	}
	l.inflight[key] = struct{}{}
	l.mu.Unlock()

	err := do()

	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.inflight, key)
	if err != nil {
		return err
	}
	if l.done == nil {
		l.done = make(map[string]struct{})
	}
	l.done[key] = struct{}{}
	l.order = append(l.order, key)
	if len(l.order) > maxRequestIDs {
		delete(l.done, l.order[0])
		l.order = l.order[1:]
	}
	return nil
}
