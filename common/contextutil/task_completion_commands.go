package contextutil

import (
	"context"

	commandpb "go.temporal.io/api/command/v1"
)

type (
	taskCompletionCommandsContextKey struct{}

	// TaskCompletionCommands holds the full list of commands of a successful workflow task
	// completion, including the commands of the intermediate pages of a paginated RespondWorkflowTaskCompleted request.
	// Unlike context metadata, it stays in process and is never sent in a gRPC trailer, since
	// it may potentially exceed the gRPC message size limit.
	// The commands are shared with the request and cached workflow state, so treat them as read-only.
	TaskCompletionCommands struct {
		commands []*commandpb.Command
		set      bool
	}
)

var taskCompletionCommandsCtxKey = taskCompletionCommandsContextKey{}

// WithTaskCompletionCommands returns a context carrying an empty TaskCompletionCommands
// and the holder itself, so whoever installed it can read what the handler set.
func WithTaskCompletionCommands(ctx context.Context) (context.Context, *TaskCompletionCommands) {
	holder := &TaskCompletionCommands{}
	return context.WithValue(ctx, taskCompletionCommandsCtxKey, holder), holder
}

// SetTaskCompletionCommands records the commands of a successful workflow task completion
// in the holder installed by WithTaskCompletionCommands. It returns false and does nothing
// when no holder is installed.
func SetTaskCompletionCommands(ctx context.Context, commands []*commandpb.Command) bool {
	holder, ok := ctx.Value(taskCompletionCommandsCtxKey).(*TaskCompletionCommands)
	if !ok {
		return false
	}
	holder.commands = commands
	holder.set = true
	return true
}

// Get returns the recorded commands. ok is false when the handler did not record them:
// an intermediate page of a paginated completion, or a completion that failed.
// A successful completion with no commands returns an empty list and true.
func (h *TaskCompletionCommands) Get() (commands []*commandpb.Command, ok bool) {
	return h.commands, h.set
}
