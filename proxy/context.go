package proxy

import "context"

type namespaceIDKey struct{}

// WithNamespaceID returns ctx carrying id, the namespace ID of the part of a message being
// visited. One message can carry replication tasks from many namespaces, so the generated walker
// calls this on entering each message with a namespace_id field, and the payloads below it see
// that message's ID. The ID is stored as found, empty included.
func WithNamespaceID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, namespaceIDKey{}, id)
}

// NamespaceIDFromContext returns the namespace ID recorded by WithNamespaceID, and whether there
// was one. Payload and failure visitors can read it from their visit context.
func NamespaceIDFromContext(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(namespaceIDKey{}).(string)
	return id, ok
}
