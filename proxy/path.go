package proxy

import (
	"fmt"
	"slices"
	"strings"
)

// path locates the message being visited, for reporting through OpaqueFunc. It is a linked list
// from the current node up to the root so that descending costs one small allocation and nothing
// is formatted unless an opaque value is actually found. A nil *path is the root.
type path struct {
	parent *path
	// name is a field name, or a bracketed index or key such as "[2]". Bracketed names attach to
	// the preceding segment instead of starting a new one.
	name string
}

// field returns the path of the named field of p.
func (p *path) field(name string) *path {
	return &path{parent: p, name: name}
}

// index returns the path of the i-th element of the list at p.
func (p *path) index(i int) *path {
	return &path{parent: p, name: fmt.Sprintf("[%d]", i)}
}

// key returns the path of the map entry at p with key k.
func (p *path) key(k any) *path {
	return &path{parent: p, name: fmt.Sprintf("[%v]", k)}
}

// String renders the path as "/"-joined fields with "[i]" suffixes for indexes and keys, for
// example "ReplicationMessages/ReplicationTasks[2]/Data".
func (p *path) String() string {
	var nodes []*path
	for n := p; n != nil; n = n.parent {
		nodes = append(nodes, n)
	}

	var sb strings.Builder
	for _, node := range slices.Backward(nodes) {
		name := node.name
		if sb.Len() > 0 && !strings.HasPrefix(name, "[") {
			sb.WriteByte('/')
		}
		sb.WriteString(name)
	}
	return sb.String()
}
