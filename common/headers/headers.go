package headers

import (
	"context"
	"slices"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	"google.golang.org/grpc/metadata"
)

// Note the nexusoperations component references these headers and adds them to a list of disallowed headers for users to set.
// If any other headers are added for internal use, they should be added to the disallowed headers list.
const (
	ClientNameHeaderName              = "client-name"
	ClientVersionHeaderName           = "client-version"
	SupportedServerVersionsHeaderName = "supported-server-versions"
	SupportedFeaturesHeaderName       = "supported-features"
	SupportedFeaturesHeaderDelim      = ","

	CallerNameHeaderName = "caller-name"
	CallerTypeHeaderName = "caller-type"
	CallOriginHeaderName = "call-initiation"

	PrincipalTypeHeaderName        = "temporal-principal-type"
	PrincipalNameHeaderName        = "temporal-principal-name"
	PrincipalAuthContextHeaderName = "temporal-principal-auth-context-bin"

	ExperimentHeaderName = "temporal-experiment"

	// ReplicationHeaderName asks for sync replication of a client write whose request has no
	// Header (prototype transport; value: JSON options). Same value as
	// common/syncreplication.RequestHeaderName.
	ReplicationHeaderName = "temporal-replication"
)

var (
	// propagateHeaders are the headers to propagate from the frontend to other services.
	propagateHeaders = []string{
		ClientNameHeaderName,
		ClientVersionHeaderName,
		SupportedServerVersionsHeaderName,
		SupportedFeaturesHeaderName,
		CallerNameHeaderName,
		CallerTypeHeaderName,
		CallOriginHeaderName,
		PrincipalTypeHeaderName,
		PrincipalNameHeaderName,
		PrincipalAuthContextHeaderName,
		ReplicationHeaderName,
	}

	// principalHeaders together describe one principal, so they are always set, stripped, and propagated as a unit.
	principalHeaders = []string{
		PrincipalTypeHeaderName,
		PrincipalNameHeaderName,
		PrincipalAuthContextHeaderName,
	}
)

// GetValues returns header values for passed header names.
// It always returns slice of the same size as number of passed header names.
func GetValues(ctx context.Context, headerNames ...string) []string {
	headerValues := make([]string, len(headerNames))

	for i, headerName := range headerNames {
		if values := metadata.ValueFromIncomingContext(ctx, headerName); len(values) > 0 {
			headerValues[i] = values[0]
		}
	}

	return headerValues
}

// Propagate propagates headers from incoming context to outgoing context.
// It copies all headers to outgoing context only if they exist in incoming context
// and don't already exist in outgoing context. The principal headers are copied only if
// none of them exist in outgoing context, so a principal is never assembled from two identities.
func Propagate(ctx context.Context) context.Context {
	headersToAppend := make([]string, 0, len(propagateHeaders)*2)
	mdOutgoing, mdOutgoingExist := metadata.FromOutgoingContext(ctx)
	outgoingHasPrincipal := slices.ContainsFunc(principalHeaders, func(headerName string) bool {
		return len(mdOutgoing.Get(headerName)) > 0
	})
	for _, headerName := range propagateHeaders {
		if outgoingHasPrincipal && slices.Contains(principalHeaders, headerName) {
			continue
		}
		if incomingValue := metadata.ValueFromIncomingContext(ctx, headerName); len(incomingValue) > 0 && len(mdOutgoing.Get(headerName)) == 0 {
			headersToAppend = append(headersToAppend, headerName, incomingValue[0])
		}
	}
	if len(headersToAppend) > 0 {
		if mdOutgoingExist {
			ctx = metadata.AppendToOutgoingContext(ctx, headersToAppend...)
		} else {
			ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(headersToAppend...))
		}
	}
	return ctx
}

// HeaderGetter is an interface for getting a single header value from a case insensitive key.
type HeaderGetter interface {
	Get(string) string
}

// Wrapper for gRPC metadata that exposes a helper to extract a single metadata value.
type GRPCHeaderGetter struct {
	ctx context.Context
}

func NewGRPCHeaderGetter(ctx context.Context) GRPCHeaderGetter {
	return GRPCHeaderGetter{ctx: ctx}
}

// Get a single value from the underlying gRPC metadata.
// Returns an empty string if the metadata key is unset.
func (h GRPCHeaderGetter) Get(key string) string {
	if values := metadata.ValueFromIncomingContext(h.ctx, key); len(values) > 0 {
		return values[0]
	}
	return ""
}

// IsExperimentRequested checks if a specific experiment is present in the temporal-experiment header.
// Returns true if the experiment is explicitly listed or if "*" (wildcard) is present.
// Headers exceeding a length of 100 will be skipped.
func IsExperimentRequested(ctx context.Context, experiment string) bool {
	experimentalValues := metadata.ValueFromIncomingContext(ctx, ExperimentHeaderName)

	for _, headerValue := range experimentalValues {
		// limit value size to prevent misuse
		if len(headerValue) > 100 {
			continue
		}
		for requested := range strings.SplitSeq(headerValue, ",") {
			requested = strings.TrimSpace(requested)
			if requested == "*" || requested == experiment {
				return true
			}
		}
	}

	return false
}

// StripIncomingPrincipal removes principal headers from incoming metadata to prevent
// external callers from spoofing principal identity.
func StripIncomingPrincipal(ctx context.Context) context.Context {
	mdIncoming, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ctx
	}
	for _, headerName := range principalHeaders {
		mdIncoming.Delete(headerName)
	}
	return metadata.NewIncomingContext(ctx, mdIncoming)
}

func stripOutgoingPrincipal(ctx context.Context) context.Context {
	mdOutgoing, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		return ctx
	}
	for _, headerName := range principalHeaders {
		mdOutgoing.Delete(headerName)
	}
	return metadata.NewOutgoingContext(ctx, mdOutgoing)
}

// SetPrincipal clears any principal in incoming and outgoing gRPC metadata, then sets principal
// in incoming metadata for Propagate to forward. A nil principal clears both without setting a new one.
func SetPrincipal(ctx context.Context, principal *commonpb.Principal) context.Context {
	ctx = stripOutgoingPrincipal(StripIncomingPrincipal(ctx))
	if principal == nil {
		return ctx
	}
	return setIncomingMD(ctx, map[string]string{
		PrincipalTypeHeaderName:        principal.GetType(),
		PrincipalNameHeaderName:        principal.GetName(),
		PrincipalAuthContextHeaderName: string(principal.GetAuthContext()),
	})
}

// GetPrincipal retrieves the principal from the context headers. Returns nil if principal is not set.
func GetPrincipal(ctx context.Context) *commonpb.Principal {
	values := GetValues(ctx, PrincipalTypeHeaderName, PrincipalNameHeaderName, PrincipalAuthContextHeaderName)
	if values[0] == "" && values[1] == "" && values[2] == "" {
		return nil
	}
	principal := &commonpb.Principal{Type: values[0], Name: values[1]}
	if values[2] != "" {
		principal.AuthContext = []byte(values[2])
	}
	return principal
}

// setIncomingMD sets the key-value pairs in the incoming metadata.
// Empty values are ignored.
func setIncomingMD(ctx context.Context, kv map[string]string) context.Context {
	mdIncoming, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		mdIncoming = metadata.MD{}
	}
	for k, v := range kv {
		if v != "" {
			mdIncoming.Set(k, v)
		}
	}
	return metadata.NewIncomingContext(ctx, mdIncoming)
}
