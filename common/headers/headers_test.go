package headers

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/grpc/metadata"
)

func TestPrincipalRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		principal *commonpb.Principal
		expected  *commonpb.Principal
	}{
		{name: "absent principal"},
		{name: "empty principal", principal: &commonpb.Principal{}},
		{
			name:      "principal without auth context",
			principal: &commonpb.Principal{Type: "user", Name: "alice"},
			expected:  &commonpb.Principal{Type: "user", Name: "alice"},
		},
		{
			name:      "principal with binary auth context",
			principal: &commonpb.Principal{Type: "user", Name: "alice", AuthContext: []byte{0xff, 0x00, 0x80}},
			expected:  &commonpb.Principal{Type: "user", Name: "alice", AuthContext: []byte{0xff, 0x00, 0x80}},
		},
		{
			name:      "auth context only",
			principal: &commonpb.Principal{AuthContext: []byte{0xff, 0x00, 0x80}},
			expected:  &commonpb.Principal{AuthContext: []byte{0xff, 0x00, 0x80}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := SetPrincipal(t.Context(), tt.principal)
			protorequire.ProtoEqual(t, tt.expected, GetPrincipal(ctx))
		})
	}
	ctx := SetPrincipal(t.Context(), nil)
	require.Nil(t, GetPrincipal(ctx))
	_, ok := metadata.FromIncomingContext(ctx)
	require.False(t, ok)

	_, ok = metadata.FromOutgoingContext(Propagate(t.Context()))
	require.False(t, ok)
}

func TestStripIncomingPrincipal(t *testing.T) {
	t.Parallel()

	principal := &commonpb.Principal{Type: "user", Name: "alice", AuthContext: []byte{0xff, 0x00, 0x80}}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(ClientNameHeaderName, "sdk"))
	ctx = SetPrincipal(ctx, principal)

	stripped := StripIncomingPrincipal(ctx)
	require.Nil(t, GetPrincipal(stripped))
	md, ok := metadata.FromIncomingContext(stripped)
	require.True(t, ok)
	require.Equal(t, metadata.Pairs(ClientNameHeaderName, "sdk"), md)
	protorequire.ProtoEqual(t, principal, GetPrincipal(ctx))
}

func TestSetPrincipalReplacesExisting(t *testing.T) {
	t.Parallel()

	existing := &commonpb.Principal{Type: "user", Name: "alice", AuthContext: []byte("alice-id")}
	tests := []struct {
		name      string
		principal *commonpb.Principal
	}{
		{name: "nil principal"},
		{name: "principal without auth context", principal: &commonpb.Principal{Type: "service-account", Name: "bot"}},
		{name: "principal with auth context", principal: &commonpb.Principal{Type: "service-account", Name: "bot", AuthContext: []byte("bot-id")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(ClientNameHeaderName, "sdk"))
			ctx = Propagate(SetPrincipal(ctx, existing))
			ctx = SetPrincipal(ctx, tt.principal)
			protorequire.ProtoEqual(t, tt.principal, GetPrincipal(ctx))
			require.Equal(t, "sdk", GetValues(ctx, ClientNameHeaderName)[0])

			md, ok := metadata.FromOutgoingContext(Propagate(ctx))
			require.True(t, ok)
			require.Equal(t, []string{"sdk"}, md.Get(ClientNameHeaderName))
			protorequire.ProtoEqual(t, tt.principal, GetPrincipal(metadata.NewIncomingContext(t.Context(), md)))
		})
	}
}

func TestPropagatePrincipal(t *testing.T) {
	t.Parallel()

	alicePrincipal := &commonpb.Principal{Type: "user", Name: "alice", AuthContext: []byte{0xff, 0x00, 0x80}}

	tests := []struct {
		name     string
		outgoing metadata.MD
		expected *commonpb.Principal
	}{
		{
			name:     "new outgoing metadata",
			expected: alicePrincipal,
		},
		{
			name:     "existing outgoing metadata without principal",
			outgoing: metadata.Pairs(ClientNameHeaderName, "sdk"),
			expected: alicePrincipal,
		},
		{
			name:     "existing outgoing principal is not merged with incoming",
			outgoing: metadata.Pairs(PrincipalAuthContextHeaderName, "other-id"),
			expected: &commonpb.Principal{AuthContext: []byte("other-id")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := SetPrincipal(t.Context(), alicePrincipal)
			if tt.outgoing != nil {
				ctx = metadata.NewOutgoingContext(ctx, tt.outgoing)
			}
			md, ok := metadata.FromOutgoingContext(Propagate(ctx))
			require.True(t, ok)
			ctx = metadata.NewIncomingContext(t.Context(), md)
			protorequire.ProtoEqual(t, tt.expected, GetPrincipal(ctx))
		})
	}
}

func TestPropagate_CreateNewOutgoingContext(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ctx = metadata.NewIncomingContext(ctx, metadata.New(map[string]string{
		ClientVersionHeaderName:           "22.08.78",
		SupportedServerVersionsHeaderName: ">21.04.16",
		ClientNameHeaderName:              "28.08.14",
		SupportedFeaturesHeaderName:       "my-feature",
	}))

	ctx = Propagate(ctx)

	md, ok := metadata.FromOutgoingContext(ctx)
	require.True(t, ok)

	require.Equal(t, "22.08.78", md.Get(ClientVersionHeaderName)[0])
	require.Equal(t, ">21.04.16", md.Get(SupportedServerVersionsHeaderName)[0])
	require.Equal(t, "28.08.14", md.Get(ClientNameHeaderName)[0])
	require.Equal(t, "my-feature", md.Get(SupportedFeaturesHeaderName)[0])
}

func TestPropagate_CreateNewOutgoingContext_SomeMissing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ctx = metadata.NewIncomingContext(ctx, metadata.New(map[string]string{
		ClientVersionHeaderName: "22.08.78",
		ClientNameHeaderName:    "28.08.14",
	}))

	ctx = Propagate(ctx)

	md, ok := metadata.FromOutgoingContext(ctx)
	require.True(t, ok)

	require.Equal(t, "22.08.78", md.Get(ClientVersionHeaderName)[0])
	require.Empty(t, md.Get(SupportedServerVersionsHeaderName))
	require.Equal(t, "28.08.14", md.Get(ClientNameHeaderName)[0])
	require.Empty(t, md.Get(SupportedFeaturesHeaderName))
}

func TestPropagate_UpdateExistingEmptyOutgoingContext(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ctx = metadata.NewIncomingContext(ctx, metadata.New(map[string]string{
		ClientVersionHeaderName:           "22.08.78",
		SupportedServerVersionsHeaderName: "<21.04.16",
		ClientNameHeaderName:              "28.08.14",
		SupportedFeaturesHeaderName:       "my-feature",
	}))

	ctx = metadata.NewOutgoingContext(ctx, metadata.MD{})

	ctx = Propagate(ctx)

	md, ok := metadata.FromOutgoingContext(ctx)
	require.True(t, ok)

	require.Equal(t, "22.08.78", md.Get(ClientVersionHeaderName)[0])
	require.Equal(t, "<21.04.16", md.Get(SupportedServerVersionsHeaderName)[0])
	require.Equal(t, "28.08.14", md.Get(ClientNameHeaderName)[0])
	require.Equal(t, "my-feature", md.Get(SupportedFeaturesHeaderName)[0])
}

func TestPropagate_UpdateExistingNonEmptyOutgoingContext(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ctx = metadata.NewIncomingContext(ctx, metadata.New(map[string]string{
		ClientVersionHeaderName:           "07.08.78",   // Must be ignored
		SupportedServerVersionsHeaderName: "<07.04.16",  // Must be ignored
		SupportedFeaturesHeaderName:       "my-feature", // Passed through
	}))

	ctx = metadata.NewOutgoingContext(ctx, metadata.New(map[string]string{
		ClientVersionHeaderName:           "22.08.78",
		SupportedServerVersionsHeaderName: "<21.04.16",
		ClientNameHeaderName:              "28.08.14",
	}))

	ctx = Propagate(ctx)

	md, ok := metadata.FromOutgoingContext(ctx)
	require.True(t, ok)

	require.Equal(t, "22.08.78", md.Get(ClientVersionHeaderName)[0])
	require.Equal(t, "<21.04.16", md.Get(SupportedServerVersionsHeaderName)[0])
	require.Equal(t, "28.08.14", md.Get(ClientNameHeaderName)[0])
	require.Equal(t, "my-feature", md.Get(SupportedFeaturesHeaderName)[0])
}

func TestPropagate_EmptyIncomingContext(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	ctx = metadata.NewOutgoingContext(ctx, metadata.New(map[string]string{
		ClientVersionHeaderName:           "22.08.78",
		SupportedServerVersionsHeaderName: "<21.04.16",
		ClientNameHeaderName:              "28.08.14",
	}))

	ctx = Propagate(ctx)

	md, ok := metadata.FromOutgoingContext(ctx)
	require.True(t, ok)

	require.Equal(t, "22.08.78", md.Get(ClientVersionHeaderName)[0])
	require.Equal(t, "<21.04.16", md.Get(SupportedServerVersionsHeaderName)[0])
	require.Equal(t, "28.08.14", md.Get(ClientNameHeaderName)[0])
}

func TestIsExperimentRequested(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		headerValues    []string
		checkExperiment string
		expected        bool
	}{
		{
			name:            "no header returns false",
			headerValues:    nil,
			checkExperiment: "chasm-scheduler",
			expected:        false,
		},
		{
			name:            "exact match returns true",
			headerValues:    []string{"chasm-scheduler"},
			checkExperiment: "chasm-scheduler",
			expected:        true,
		},
		{
			name:            "comma separated list finds match",
			headerValues:    []string{"chasm-scheduler, other-exp, third-exp"},
			checkExperiment: "other-exp",
			expected:        true,
		},
		{
			name:            "wildcard matches any experiment",
			headerValues:    []string{"*"},
			checkExperiment: "any-experiment",
			expected:        true,
		},
		{
			name:            "wildcard in list matches",
			headerValues:    []string{"chasm-scheduler,*,other-exp"},
			checkExperiment: "random-experiment",
			expected:        true,
		},
		{
			name:            "multiple header values finds match",
			headerValues:    []string{"chasm-scheduler", "other-exp,third-exp"},
			checkExperiment: "third-exp",
			expected:        true,
		},
		{
			name:            "max experiment size limit match",
			headerValues:    []string{strings.Repeat("a,", 49)},
			checkExperiment: "a",
			expected:        true, // 98 chars, under 100 char limit
		},
		{
			name:            "at max experiment size limit no match",
			headerValues:    []string{strings.Repeat("a,", 51)},
			checkExperiment: "a",
			expected:        false, // exceeds 100 char limit, should be skipped
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			md := metadata.MD{}
			for _, val := range tt.headerValues {
				md.Append(ExperimentHeaderName, val)
			}
			ctx = metadata.NewIncomingContext(ctx, md)

			result := IsExperimentRequested(ctx, tt.checkExperiment)
			require.Equal(t, tt.expected, result)
		})
	}
}
