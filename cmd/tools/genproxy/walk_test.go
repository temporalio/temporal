package main

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm/lib/all"
	"go.temporal.io/server/common/log"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// testRoots returns the roots the generator walks.
func testRoots(t *testing.T) []protoreflect.MessageDescriptor {
	t.Helper()
	registry, err := all.NewNilRegistry(log.NewNoopLogger())
	require.NoError(t, err)
	roots, err := walkRoots(registry)
	require.NoError(t, err)
	return roots
}

// cloneConfig returns a copy of the default config whose tables can be changed freely.
func cloneConfig() walkConfig {
	cfg := defaultWalkConfig()
	cfg.blobs = maps.Clone(cfg.blobs)
	cfg.opaqueBytes = slices.Clone(cfg.opaqueBytes)
	cfg.ignoredBytes = maps.Clone(cfg.ignoredBytes)
	cfg.fieldOverrides = maps.Clone(cfg.fieldOverrides)
	cfg.messageOverrides = maps.Clone(cfg.messageOverrides)
	cfg.hookRoots = slices.Clone(cfg.hookRoots)
	cfg.anyRoots = slices.Clone(cfg.anyRoots)
	cfg.nestedPackages = slices.Clone(cfg.nestedPackages)
	return cfg
}

func TestGenerate_DefaultConfigBuilds(t *testing.T) {
	_, err := buildWalk(testRoots(t), defaultWalkConfig())
	require.NoError(t, err)
}

func TestGenerate_NestedPackageMessagesGetCases(t *testing.T) {
	msgs, err := buildWalk(testRoots(t), defaultWalkConfig())
	require.NoError(t, err)
	names := map[protoreflect.FullName]bool{}
	for _, wm := range msgs {
		names[wm.desc.FullName()] = true
	}
	// One payload-carrying message from each nested package. Nothing else reaches them, so
	// without nestedPackages Visit would reject them.
	for _, name := range []protoreflect.FullName{
		"temporal.server.api.batch.v1.BatchOperationInput",
		"temporal.server.api.deployment.v1.VersionLocalState",
		"temporal.server.api.schedule.v1.StartScheduleArgs",
	} {
		require.True(t, names[name], "%s has no walker case", name)
	}
}

func TestGenerate_UnroutedBlobFails(t *testing.T) {
	const removed protoreflect.FullName = "temporal.server.api.common.v1.HistoryTask.blob"

	cfg := cloneConfig()
	require.Contains(t, cfg.blobs, removed)
	delete(cfg.blobs, removed)

	_, err := buildWalk(testRoots(t), cfg)
	require.EqualError(t, err,
		"unrouted DataBlob field "+string(removed)+": add it to cmd/tools/genproxy/blobs.go")
}

func TestGenerate_UnclassifiedBytesFails(t *testing.T) {
	const removed protoreflect.FullName = "temporal.server.api.persistence.v1.Checksum.value"

	cfg := cloneConfig()
	require.Contains(t, cfg.ignoredBytes, removed)
	delete(cfg.ignoredBytes, removed)

	_, err := buildWalk(testRoots(t), cfg)
	require.EqualError(t, err, "unclassified bytes field "+string(removed)+
		": add it to opaqueBytes or ignoredBytes in cmd/tools/genproxy/blobs.go")
}

func TestGenerate_StaleTableEntryFails(t *testing.T) {
	// A field that exists but that no walk root reaches.
	const unreached protoreflect.FullName = "temporal.server.api.token.v1.HistoryContinuation.persistence_token"
	// A renamed StateMachineNode.data, which would otherwise stop HSM state reaching Opaque.
	const renamed protoreflect.FullName = "temporal.server.api.persistence.v1.StateMachineNode.state"
	const missingMessage protoreflect.FullName = "temporal.server.api.persistence.v1.NoSuchMessage"

	tests := []struct {
		name    string
		mutate  func(*walkConfig)
		wantErr string
	}{
		{
			name:    "opaqueBytes renamed",
			mutate:  func(c *walkConfig) { c.opaqueBytes = append(c.opaqueBytes, renamed) },
			wantErr: `opaqueBytes entry: finding ` + string(renamed),
		},
		{
			name:    "opaqueBytes unreached",
			mutate:  func(c *walkConfig) { c.opaqueBytes = append(c.opaqueBytes, unreached) },
			wantErr: `opaqueBytes entry ` + string(unreached) + ` is not reached by the walk`,
		},
		{
			name:    "ignoredBytes unreached",
			mutate:  func(c *walkConfig) { c.ignoredBytes[unreached] = "cursor" },
			wantErr: `ignoredBytes entry ` + string(unreached) + ` is not reached by the walk`,
		},
		{
			name:    "blobRoutes renamed",
			mutate:  func(c *walkConfig) { c.blobs[renamed] = routeOpaque },
			wantErr: `blobRoutes entry: finding ` + string(renamed),
		},
		{
			name:    "fieldOverrides renamed",
			mutate:  func(c *walkConfig) { c.fieldOverrides[renamed] = "visitChasmNodes" },
			wantErr: `fieldOverrides entry: finding ` + string(renamed),
		},
		{
			name:    "messageOverrides missing",
			mutate:  func(c *walkConfig) { c.messageOverrides[missingMessage] = "visitNothing" },
			wantErr: `messageOverrides entry: finding ` + string(missingMessage),
		},
		{
			name:    "hookRoots missing",
			mutate:  func(c *walkConfig) { c.hookRoots = append(c.hookRoots, missingMessage) },
			wantErr: `finding ` + string(missingMessage),
		},
		{
			name:    "anyRoots missing",
			mutate:  func(c *walkConfig) { c.anyRoots = append(c.anyRoots, missingMessage) },
			wantErr: `finding ` + string(missingMessage),
		},
		{
			name: "nestedPackages missing",
			mutate: func(c *walkConfig) {
				c.nestedPackages = append(c.nestedPackages, "temporal.server.api.nosuch.v1")
			},
			wantErr: `nested package temporal.server.api.nosuch.v1 has no registered messages`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := cloneConfig()
			tt.mutate(&cfg)
			_, err := buildWalk(testRoots(t), cfg)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
