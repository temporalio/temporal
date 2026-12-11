package proxy

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// path locates the message being visited, for reporting through OpaqueFunc and for callers
// through PathFromContext. It is a linked list from the current node up to the root so that
// descending costs one small allocation and nothing is joined unless the path is rendered. A nil
// *path is the root.
type path struct {
	parent *path
	// name is the Go name of a field segment, as rendered by String.
	name string
	// full is the proto full name of a field segment. Names can repeat across messages, so
	// callers identify a field by this rather than by name.
	full protoreflect.FullName
	// elem is the formatted map key or list index of an element segment.
	elem string
	// element marks a map entry or list element, which attaches to the preceding field.
	element bool
}

// field returns the path of a field of p, with name its Go name and full its proto full name.
func (p *path) field(name string, full protoreflect.FullName) *path {
	return &path{parent: p, name: name, full: full}
}

// index returns the path of the i-th element of the list at p.
func (p *path) index(i int) *path {
	return &path{parent: p, elem: strconv.Itoa(i), element: true}
}

// key returns the path of the map entry at p with key k.
func (p *path) key(k any) *path {
	return &path{parent: p, elem: fmt.Sprint(k), element: true}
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
		if node.element {
			sb.WriteString("[" + node.elem + "]")
			continue
		}
		if sb.Len() > 0 {
			sb.WriteByte('/')
		}
		sb.WriteString(node.name)
	}
	return sb.String()
}

// Path locates what is being visited in the message passed to Visit. Get it from a visit context
// with PathFromContext. The zero Path is the root of the visited message.
type Path struct {
	p *path
}

// String renders the path as "/"-joined Go field names with "[i]" suffixes for indexes and keys,
// for example "ReplicationMessages/ReplicationTasks[2]/Data". It is the same form OpaqueFunc
// receives.
func (p Path) String() string {
	return p.p.String()
}

// FieldName returns the proto full name of the innermost field on the path, for example
// "temporal.server.api.persistence.v1.WorkflowExecutionInfo.memo" for a memo value. Indexes and
// keys after the field are skipped. It is empty at the root. Field names repeat across messages,
// so identify a field by its full name rather than by the last segment of String.
func (p Path) FieldName() protoreflect.FullName {
	for n := p.p; n != nil; n = n.parent {
		if !n.element {
			return n.full
		}
	}
	return ""
}

// Key returns the map key or list index of the last segment of the path, formatted as String
// renders it, and whether the last segment is one. For a memo value, it is the memo key.
func (p Path) Key() (string, bool) {
	if p.p == nil || !p.p.element {
		return "", false
	}
	return p.p.elem, true
}

// fieldFullName returns the full name of the named field of m's message type, for the fields the
// hand-written walk adds to paths. It doesn't check that the field exists; a test does, so a
// renamed proto field fails the build rather than producing a path that names nothing.
func fieldFullName(m proto.Message, name protoreflect.Name) protoreflect.FullName {
	return m.ProtoReflect().Descriptor().FullName().Append(name)
}
