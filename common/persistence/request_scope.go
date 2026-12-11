package persistence

// RequestScope holds request identifiers for fault injection. Zero values indicate absent IDs.
type RequestScope struct {
	NamespaceID string
	ShardID     int32
}

// ScopedRequest lets generated wrappers enforce request scope coverage at compile time. Each request
// type declares its scope next to its definition. History branch requests omit the namespace because
// only some carry it, in free-form cleanup info.
type ScopedRequest interface {
	RequestScope() RequestScope
}
