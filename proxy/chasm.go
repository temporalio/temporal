package proxy

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/persistence/serialization"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// chasmNodePathKey turns a decoded node path into a map key. Quoting keeps distinct paths
// distinct whatever characters their segments hold.
func chasmNodePathKey(segments []string) string {
	return fmt.Sprintf("%q", segments)
}

// visitChasmNodes visits a CHASM tree, keyed by encoded node path. Node data is decoded using the
// CHASM schema: a component node by its type ID, a data node by the field of the component that
// owns it. Data that can't be typed goes to Opaque.
func (w *walker) visitChasmNodes(ctx context.Context, p *path, nodes map[string]*persistencespb.ChasmNode) error {
	if len(nodes) == 0 {
		return nil
	}

	archetypeID, hasArchetype := archetypeIDFrom(ctx)
	if !hasArchetype {
		if attrs := nodes[""].GetMetadata().GetComponentAttributes(); attrs != nil {
			archetypeID, hasArchetype = attrs.GetTypeId(), true
		}
	}

	// Component type IDs by decoded node path, for finding the owner of a data node.
	componentTypes := map[string]uint32{}
	for key, node := range nodes {
		attrs := node.GetMetadata().GetComponentAttributes()
		if attrs == nil {
			continue
		}
		segments, err := chasm.DefaultPathEncoder.Decode(key)
		if err != nil {
			continue
		}
		componentTypes[chasmNodePathKey(segments)] = attrs.GetTypeId()
	}

	r := chasmResolver{componentTypes: componentTypes, archetypeID: archetypeID, hasArchetype: hasArchetype}
	for key, node := range nodes {
		if err := w.visitChasmNode(ctx, p.key(key), key, node, r); err != nil {
			return err
		}
	}
	return nil
}

// Full names of the fields the hand-written CHASM walk adds to the path.
var (
	chasmNodeMetadataField        = fieldFullName((*persistencespb.ChasmNode)(nil), "metadata")
	chasmNodeDataField            = fieldFullName((*persistencespb.ChasmNode)(nil), "data")
	chasmComponentAttributesField = fieldFullName((*persistencespb.ChasmNodeMetadata)(nil), "component_attributes")
	chasmSideEffectTasksField     = fieldFullName((*persistencespb.ChasmComponentAttributes)(nil), "side_effect_tasks")
	chasmPureTasksField           = fieldFullName((*persistencespb.ChasmComponentAttributes)(nil), "pure_tasks")
	chasmComponentTaskDataField   = fieldFullName((*persistencespb.ChasmComponentAttributes_Task)(nil), "data")
	chasmTaskInfoDataField        = fieldFullName((*persistencespb.ChasmTaskInfo)(nil), "data")
)

// visitChasmNode visits the data of one node.
func (w *walker) visitChasmNode(
	ctx context.Context,
	np *path,
	key string,
	node *persistencespb.ChasmNode,
	r chasmResolver,
) error {
	// The generated case for the metadata skips task data, which is decoded by type below.
	if err := w.visit(ctx, np.field("Metadata", chasmNodeMetadataField), node.GetMetadata()); err != nil {
		return err
	}

	var newData func() proto.Message
	switch attrs := node.GetMetadata().GetComponentAttributes(); {
	case attrs != nil:
		if c := chasmComponents[attrs.GetTypeId()]; c != nil {
			newData = c.newData
		}
		if err := w.visitChasmTasks(ctx, np, attrs); err != nil {
			return err
		}
	case node.GetMetadata().GetDataAttributes() != nil:
		newData = r.dataType(key)
	default:
		// Collection and pointer nodes hold no data.
		return nil
	}
	return w.visitChasmBlob(ctx, np.field("Data", chasmNodeDataField), node.GetData(), newData)
}

// visitChasmBlob decodes b as the message newData returns, visits it, and re-encodes it with its
// original encoding if the visit changed it. Undecodable data, or data with no known type, goes
// to Opaque. An empty blob is the zero value of its type, so there's nothing to visit.
func (w *walker) visitChasmBlob(ctx context.Context, p *path, b *commonpb.DataBlob, newData func() proto.Message) error {
	if len(b.GetData()) == 0 {
		return nil
	}
	if newData == nil {
		return w.opaque(ctx, p, b.GetData())
	}
	m := newData()
	if err := serialization.Decode(b, m); err != nil {
		return w.opaque(ctx, p, b.GetData())
	}

	if err := w.checkUnknownFields(ctx, p, m); err != nil {
		return err
	}
	changed, err := w.scope(func() error {
		if _, ok := internalTypes[reflect.TypeOf(m)]; ok {
			return w.visit(ctx, p, m)
		}
		return w.visitPublic(ctx, p, m)
	})
	if err != nil || !changed {
		return err
	}

	out, err := reencode(m, b.GetEncodingType())
	if err != nil {
		return fmt.Errorf("proxy: re-encoding CHASM data at %s: %w", p, err)
	}
	b.Data = out.GetData()
	return nil
}

// checkUnknownFields reports the unknown fields of m and of every message inside it to Opaque.
// Data written by a newer schema can hold fields this build doesn't know, and those may carry
// payloads the visitor can't see. They are kept as they are when the data is re-encoded.
func (w *walker) checkUnknownFields(ctx context.Context, p *path, m proto.Message) error {
	return w.checkUnknownReflect(ctx, p, m.ProtoReflect())
}

func (w *walker) checkUnknownReflect(ctx context.Context, p *path, m protoreflect.Message) error {
	if err := w.opaque(ctx, p, m.GetUnknown()); err != nil {
		return err
	}

	var err error
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		fp := p.field(reflectFieldName(fd), fd.FullName())
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() == nil {
				return true
			}
			v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
				err = w.checkUnknownReflect(ctx, fp.key(k.Interface()), mv.Message())
				return err == nil
			})
		case fd.IsList():
			if fd.Message() == nil {
				return true
			}
			l := v.List()
			for i := range l.Len() {
				if err = w.checkUnknownReflect(ctx, fp.index(i), l.Get(i).Message()); err != nil {
					break
				}
			}
		case fd.Message() != nil:
			err = w.checkUnknownReflect(ctx, fp, v.Message())
		default:
			// A scalar field has no unknown fields of its own.
		}
		return err == nil
	})
	return err
}

// reflectFieldName approximates the Go name of fd, to match the paths built by generated code.
func reflectFieldName(fd protoreflect.FieldDescriptor) string {
	name := fd.JSONName()
	if name == "" {
		return string(fd.Name())
	}
	return strings.ToUpper(name[:1]) + name[1:]
}

// chasmResolver finds the type of a data node's data.
type chasmResolver struct {
	componentTypes map[string]uint32
	archetypeID    uint32
	hasArchetype   bool
}

// dataType returns the constructor for the data of the data node at the encoded path key, or nil
// if it can't be resolved.
func (r chasmResolver) dataType(key string) func() proto.Message {
	segments, err := chasm.DefaultPathEncoder.Decode(key)
	if err != nil || len(segments) == 0 {
		return nil
	}

	// The owning component is the parent node, or the grandparent when the parent is the
	// collection node of a map field.
	n := len(segments)
	for _, up := range []int{1, 2} {
		if n < up {
			break
		}
		if typeID, ok := r.componentTypes[chasmNodePathKey(segments[:n-up])]; ok {
			return resolveChasmData(chasmComponents[typeID], segments[n-up:])
		}
	}

	if !r.hasArchetype {
		return nil
	}
	return resolveChasmData(chasmComponents[r.archetypeID], segments)
}

// resolveChasmData walks segments down from component c through the CHASM schema and returns the
// constructor of the data field they end at, or nil if they don't end at a typed data field.
func resolveChasmData(c *chasmComponent, segments []string) func() proto.Message {
	for c != nil && len(segments) > 0 {
		f, ok := c.fields[segments[0]]
		if !ok {
			return nil
		}
		switch f.kind {
		case chasmFieldData:
			if len(segments) == 1 {
				return f.newData
			}
			return nil
		case chasmFieldMapData:
			if len(segments) == 2 {
				return f.newData
			}
			return nil
		case chasmFieldComponent:
			c, segments = chasmComponents[f.componentID], segments[1:]
		case chasmFieldMapComponent:
			if len(segments) < 2 {
				return nil
			}
			c, segments = chasmComponents[f.componentID], segments[2:]
		default:
			return nil
		}
	}
	return nil
}

// visitChasmTasks visits the data of a component node's tasks, at np, the node's path.
func (w *walker) visitChasmTasks(ctx context.Context, np *path, attrs *persistencespb.ChasmComponentAttributes) error {
	ap := np.field("Metadata", chasmNodeMetadataField).field("ComponentAttributes", chasmComponentAttributesField)
	for i, task := range attrs.GetSideEffectTasks() {
		tp := ap.field("SideEffectTasks", chasmSideEffectTasksField).index(i).field("Data", chasmComponentTaskDataField)
		if err := w.visitChasmBlob(ctx, tp, task.GetData(), chasmTasks[task.GetTypeId()]); err != nil {
			return err
		}
	}
	for i, task := range attrs.GetPureTasks() {
		tp := ap.field("PureTasks", chasmPureTasksField).index(i).field("Data", chasmComponentTaskDataField)
		if err := w.visitChasmBlob(ctx, tp, task.GetData(), chasmTasks[task.GetTypeId()]); err != nil {
			return err
		}
	}
	return nil
}

// visitChasmTaskInfo visits a CHASM task whose data is encoded according to its task type. Data
// of an unknown task type, or of a type that carries no data, goes to Opaque.
func (w *walker) visitChasmTaskInfo(ctx context.Context, p *path, t *persistencespb.ChasmTaskInfo) error {
	return w.visitChasmBlob(ctx, p.field("Data", chasmTaskInfoDataField), t.GetData(), chasmTasks[t.GetTypeId()])
}

type archetypeIDKey struct{}

// withArchetypeID records the archetype of the execution being visited, so CHASM nodes further
// down can be typed when their tree has no root node. A zero ID is not an archetype and leaves
// ctx unchanged.
func withArchetypeID(ctx context.Context, id uint32) context.Context {
	if id == 0 {
		return ctx
	}
	return context.WithValue(ctx, archetypeIDKey{}, id)
}

// withExecutionArchetypeID records the archetype_id of a replication task or task info being
// visited. The server reads 0 there as the workflow archetype, for data written before archetypes
// existed (see service/history/replication/executable_sync_versioned_transition_task.go), so 0 is
// recorded as chasm.WorkflowArchetypeID.
func withExecutionArchetypeID(ctx context.Context, id uint32) context.Context {
	if id == chasm.UnspecifiedArchetypeID {
		id = chasm.WorkflowArchetypeID
	}
	return withArchetypeID(ctx, id)
}

// archetypeIDFrom returns the archetype recorded by withArchetypeID.
func archetypeIDFrom(ctx context.Context) (uint32, bool) {
	id, ok := ctx.Value(archetypeIDKey{}).(uint32)
	return id, ok
}
