package contextutil

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
)

func TestTaskCompletionCommands(t *testing.T) {
	commands := []*commandpb.Command{
		{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK},
		{CommandType: enumspb.COMMAND_TYPE_START_TIMER},
	}

	t.Run("set without holder is a no-op", func(t *testing.T) {
		require.False(t, SetTaskCompletionCommands(context.Background(), commands))
	})

	t.Run("get before set", func(t *testing.T) {
		_, holder := WithTaskCompletionCommands(context.Background())

		got, ok := holder.Get()
		require.False(t, ok)
		require.Nil(t, got)
	})

	t.Run("set and get", func(t *testing.T) {
		ctx, holder := WithTaskCompletionCommands(context.Background())

		require.True(t, SetTaskCompletionCommands(ctx, commands))
		got, ok := holder.Get()
		require.True(t, ok)
		require.Equal(t, commands, got)
	})

	t.Run("set with no commands", func(t *testing.T) {
		ctx, holder := WithTaskCompletionCommands(context.Background())

		require.True(t, SetTaskCompletionCommands(ctx, nil))
		got, ok := holder.Get()
		require.True(t, ok)
		require.Empty(t, got)
	})

	t.Run("visible through derived contexts", func(t *testing.T) {
		ctx, holder := WithTaskCompletionCommands(context.Background())
		ctx = WithMetadataContext(ctx)

		require.True(t, SetTaskCompletionCommands(ctx, commands))
		got, ok := holder.Get()
		require.True(t, ok)
		require.Equal(t, commands, got)
	})

	t.Run("not part of context metadata", func(t *testing.T) {
		ctx, _ := WithTaskCompletionCommands(context.Background())
		ctx = WithMetadataContext(ctx)

		require.True(t, SetTaskCompletionCommands(ctx, commands))
		require.Empty(t, ContextMetadataGetAll(ctx))
	})
}
