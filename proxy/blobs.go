package proxy

import (
	"context"
	"fmt"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/proto"
)

// reencode encodes m using the given encoding, so a blob goes back out the way it came in. Map
// fields are written in sorted key order, so equal messages encode to equal bytes. Callers only
// re-encode a blob whose contents the visit changed.
func reencode(m proto.Message, enc enumspb.EncodingType) (*commonpb.DataBlob, error) {
	return serialization.EncodeWithEncoding(m, enc, serialization.WithDeterministicProto3)
}

// visitEventBatch visits a blob holding a batch of history events. A blob that can't be decoded
// goes to the EventBlobFallback when set, and to Opaque otherwise.
func (w *walker) visitEventBatch(ctx context.Context, p *path, b *commonpb.DataBlob) error {
	if len(b.GetData()) == 0 {
		return nil
	}

	// Events from the fallback replace bytes that didn't decode, so they are always re-encoded.
	fromFallback := false
	events, err := serialization.NewSerializer().DeserializeEvents(b)
	if err != nil {
		if w.opts.EventBlobFallback == nil {
			return w.opaque(ctx, p, b.GetData())
		}
		events, err = w.opts.EventBlobFallback(ctx, b, err)
		if err != nil {
			return fmt.Errorf("proxy: event blob fallback at %s: %w", p, err)
		}
		// The blob held bytes, so writing back an empty History would drop its events.
		if len(events) == 0 {
			return fmt.Errorf("proxy: event blob fallback at %s returned no events and no error", p)
		}
		fromFallback = true
	}

	history := &historypb.History{Events: events}
	ctx, err = w.enter(ctx, p, history)
	if err != nil {
		return err
	}
	changed, err := w.scope(func() error { return w.visitPublic(ctx, p, history) })
	if err != nil {
		return err
	}
	if fromFallback {
		w.state.dirty.Store(true)
	} else if !changed {
		return nil
	}

	out, err := reencode(history, b.GetEncodingType())
	if err != nil {
		return fmt.Errorf("proxy: re-encoding event blob at %s: %w", p, err)
	}
	b.Data = out.GetData()
	return nil
}

// taskInfoByCategory returns an empty task info of the type stored for the task category, or nil
// if the category is unknown.
func taskInfoByCategory(category int32) proto.Message {
	switch category {
	case tasks.CategoryIDTransfer:
		return &persistencespb.TransferTaskInfo{}
	case tasks.CategoryIDTimer:
		return &persistencespb.TimerTaskInfo{}
	case tasks.CategoryIDReplication:
		return &persistencespb.ReplicationTaskInfo{}
	case tasks.CategoryIDVisibility:
		return &persistencespb.VisibilityTaskInfo{}
	case tasks.CategoryIDArchival:
		return &persistencespb.ArchivalTaskInfo{}
	case tasks.CategoryIDOutbound:
		return &persistencespb.OutboundTaskInfo{}
	default:
		return nil
	}
}

// addTasksBlobField is the full name of the blob field visitAddTasksTask adds to the path.
var addTasksBlobField = fieldFullName((*adminservice.AddTasksRequest_Task)(nil), "blob")

// visitAddTasksTask visits a task whose blob is encoded according to its category. A task of an
// unknown category, or one that can't be decoded, goes to Opaque.
func (w *walker) visitAddTasksTask(ctx context.Context, p *path, t *adminservice.AddTasksRequest_Task) error {
	b := t.GetBlob()
	if len(b.GetData()) == 0 {
		return nil
	}

	bp := p.field("Blob", addTasksBlobField)
	info := taskInfoByCategory(t.GetCategoryId())
	if info == nil {
		return w.opaque(ctx, bp, b.GetData())
	}
	if err := serialization.Decode(b, info); err != nil {
		return w.opaque(ctx, bp, b.GetData())
	}

	changed, err := w.scope(func() error { return w.visit(ctx, p, info) })
	if err != nil || !changed {
		return err
	}

	out, err := reencode(info, b.GetEncodingType())
	if err != nil {
		return fmt.Errorf("proxy: re-encoding task blob at %s: %w", bp, err)
	}
	b.Data = out.GetData()
	return nil
}
