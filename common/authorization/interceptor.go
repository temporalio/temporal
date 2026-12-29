package authorization

import (
	"cmp"
	"context"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/api"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/rpc/interceptor/logtags"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

type (
	contextKeyMappedClaims struct{}
	contextKeyAuthHeader   struct{}
)

type (
	// JWTAudienceMapper returns JWT audience for a given request. req and info are nil from streaming RPCs.
	JWTAudienceMapper interface {
		Audience(ctx context.Context, req any, info *grpc.UnaryServerInfo) string
	}

	NamespaceChecker interface {
		// Exists returns nil if the namespace exists, otherwise an error.
		Exists(name namespace.Name) error
	}
)

const (
	RequestUnauthorized = "Request unauthorized."

	maxLoggedNamespaceLength = 255

	defaultAuthHeaderName      = "authorization"
	defaultAuthExtraHeaderName = "authorization-extras"
)

var (
	errUnauthorized = serviceerror.NewPermissionDenied(RequestUnauthorized, "")

	MappedClaims contextKeyMappedClaims
	AuthHeader   contextKeyAuthHeader
)

// TLSInfoFromContext extracts TLS information from the context's peer value.
func TLSInfoFromContext(ctx context.Context) *credentials.TLSInfo {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil
	}
	if tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo); ok {
		return &tlsInfo
	}
	return nil
}

// PeerCert extracts an x509 certificate from given tlsInfo.
func PeerCert(tlsInfo *credentials.TLSInfo) *x509.Certificate {
	if tlsInfo == nil || len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return nil
	}
	// The assumption here is that we only expect a single verified chain of certs (first[0]).
	// It's unclear how we should handle a situation when more than one chain is presented,
	// which subject to use. It's okay for us to limit ourselves to one chain.
	// We can always extend this logic later.
	// We take the first element in the chain ([0]) because that's the client cert
	// (at the beginning of the chain), not intermediary CAs or the root CA (at the end of the chain).
	return tlsInfo.State.VerifiedChains[0][0]
}

type Interceptor struct {
	claimMapper                  ClaimMapper
	authorizer                   Authorizer
	metricsHandler               metrics.Handler
	logger                       log.Logger
	namespaceChecker             NamespaceChecker
	audienceGetter               JWTAudienceMapper
	authHeaderName               string
	authExtraHeaderName          string
	exposeAuthorizerErrors       dynamicconfig.BoolPropertyFn
	enableCrossNamespaceCommands dynamicconfig.BoolPropertyFn
	enablePrincipalHeader        dynamicconfig.BoolPropertyFnWithNamespaceFilter
	disableStreamingAuthorizer   dynamicconfig.BoolPropertyFn
}

// NewInterceptor creates an authorization interceptor.
func NewInterceptor(
	claimMapper ClaimMapper,
	authorizer Authorizer,
	metricsHandler metrics.Handler,
	logger log.Logger,
	namespaceChecker NamespaceChecker,
	audienceGetter JWTAudienceMapper,
	authHeaderName string,
	authExtraHeaderName string,
	exposeAuthorizerErrors dynamicconfig.BoolPropertyFn,
	enableCrossNamespaceCommands dynamicconfig.BoolPropertyFn,
	enablePrincipalHeader dynamicconfig.BoolPropertyFnWithNamespaceFilter,
	disableStreamingAuthorizer dynamicconfig.BoolPropertyFn,
) *Interceptor {
	return &Interceptor{
		claimMapper:                  claimMapper,
		authorizer:                   authorizer,
		logger:                       logger,
		namespaceChecker:             namespaceChecker,
		metricsHandler:               metricsHandler,
		authHeaderName:               cmp.Or(authHeaderName, defaultAuthHeaderName),
		authExtraHeaderName:          cmp.Or(authExtraHeaderName, defaultAuthExtraHeaderName),
		audienceGetter:               audienceGetter,
		exposeAuthorizerErrors:       exposeAuthorizerErrors,
		enableCrossNamespaceCommands: enableCrossNamespaceCommands,
		enablePrincipalHeader:        enablePrincipalHeader,
		disableStreamingAuthorizer:   disableStreamingAuthorizer,
	}
}

func (a *Interceptor) Intercept(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	tlsConnection := TLSInfoFromContext(ctx)

	authInfo := a.GetAuthInfo(tlsConnection, headers.NewGRPCHeaderGetter(ctx), func() string {
		if a.audienceGetter != nil {
			return a.audienceGetter.Audience(ctx, req, info)
		}
		return ""
	})

	var claims *Claims
	if authInfo != nil {
		var err error
		claims, err = a.GetClaims(authInfo)
		if err != nil {
			a.logger.Error("Authorization error", append(
				logtags.NexusStage(req, info.FullMethod),
				tag.Error(err))...)
			// return a generic error to the caller without disclosing details
			return nil, errUnauthorized
		}
		ctx = a.EnhanceContext(ctx, authInfo, claims)
	}

	// Always strip inbound principal headers to prevent external callers from
	// spoofing principal identity, regardless of whether the authorizer is enabled.
	ctx = headers.StripIncomingPrincipal(ctx)

	if a.authorizer != nil {
		var namespace string
		requestWithNamespace, ok := req.(hasNamespace)
		if ok {
			namespace = requestWithNamespace.GetNamespace()
		}
		ct := &CallTarget{
			Namespace: namespace,
			APIName:   info.FullMethod,
			Request:   req,
		}
		principal, err := a.Authorize(ctx, claims, ct)
		if err != nil {
			return nil, err
		}
		if a.enablePrincipalHeader != nil && a.enablePrincipalHeader(namespace) && principal != nil {
			ctx = headers.SetPrincipal(ctx, principal)
		}

		// Authorize target namespaces in cross-namespace commands
		if err := a.authorizeTargetNamespaces(ctx, claims, namespace, req); err != nil {
			return nil, err
		}
	}
	return handler(ctx, req)
}

// InterceptStream is a gRPC stream server interceptor that enforces authorization.
func (a *Interceptor) InterceptStream(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	ctx := ss.Context()
	bypassAuth := a.disableStreamingAuthorizer()
	if !bypassAuth {
		tlsConnection := TLSInfoFromContext(ctx)
		headerGetter := headers.NewGRPCHeaderGetter(ctx)

		authInfo := a.GetAuthInfo(tlsConnection, headerGetter, func() string {
			// Skip the mapper for tokenless streams; calling custom impls with nil req/info would be a behavior change.
			if a.audienceGetter == nil || headerGetter.Get(a.authHeaderName) == "" {
				return ""
			}
			return a.audienceGetter.Audience(ctx, nil, nil)
		})

		var claims *Claims
		if authInfo != nil {
			var err error
			claims, err = a.GetClaims(authInfo)
			if err != nil {
				a.logger.Error("Authorization error", tag.Error(err))
				return errUnauthorized
			}
			ctx = a.EnhanceContext(ctx, authInfo, claims)
		}

		// Always strip inbound principal headers to prevent external callers from
		// spoofing principal identity, regardless of whether the authorizer is enabled.
		ctx = headers.StripIncomingPrincipal(ctx)

		if a.authorizer != nil {
			// Namespace is not available in the stream handshake (no initial request body).
			ct := &CallTarget{
				Namespace: "",
				APIName:   info.FullMethod,
				Request:   nil,
			}
			if _, err := a.Authorize(ctx, claims, ct); err != nil {
				a.logger.Error("Authorization error", tag.Error(err))
				return err
			}
		}
	}

	return handler(srv, &wrappedServerStream{ServerStream: ss, ctx: ctx})
}

// wrappedServerStream wraps grpc.ServerStream to allow replacing the context.
type wrappedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedServerStream) Context() context.Context { return w.ctx }

// GetAuthInfo extracts auth info from TLS info and headers.
// Returns nil if either the policy's claimMapper or authorizer are nil or when there is no auth information in the
// provided TLS info or headers.
func (a *Interceptor) GetAuthInfo(tlsConnection *credentials.TLSInfo, header headers.HeaderGetter, audienceGetter func() string) *AuthInfo {
	if a.claimMapper == nil || a.authorizer == nil {
		return nil
	}
	var tlsSubject *pkix.Name
	var authHeader string
	var authExtraHeader string

	if header != nil {
		authHeader = header.Get(a.authHeaderName)
		authExtraHeader = header.Get(a.authExtraHeaderName)
	}
	clientCert := PeerCert(tlsConnection)
	if clientCert != nil {
		tlsSubject = &clientCert.Subject
	}

	authInfoRequired := true
	if cm, ok := a.claimMapper.(ClaimMapperWithAuthInfoRequired); ok {
		authInfoRequired = cm.AuthInfoRequired()
	}

	// Add auth info to context only if there's some auth info
	if tlsSubject == nil && authHeader == "" && authInfoRequired {
		return nil
	}

	return &AuthInfo{
		AuthToken:     authHeader,
		TLSSubject:    tlsSubject,
		TLSConnection: tlsConnection,
		ExtraData:     authExtraHeader,
		Audience:      audienceGetter(),
	}
}

// HTTPAudience returns the JWT audience the server expects for a non-gRPC (HTTP) request, or "" if no audience
// mapper is configured or the request carries no auth token. As with streaming RPCs, the mapper is called with nil req
// and info; it is skipped for tokenless requests so that custom implementations which don't nil-check those arguments
// are not invoked on mTLS-only traffic.
func (a *Interceptor) HTTPAudience(ctx context.Context, header headers.HeaderGetter) string {
	if a.audienceGetter == nil || header == nil || header.Get(a.authHeaderName) == "" {
		return ""
	}
	return a.audienceGetter.Audience(ctx, nil, nil)
}

// GetClaims uses the policy's claimMapper to map the provided authInfo to claims.
func (a *Interceptor) GetClaims(authInfo *AuthInfo) (*Claims, error) {
	return a.claimMapper.GetClaims(authInfo)
}

// EnhanceContext returns a new context with [MappedClaims] and [AuthHeader] values.
func (a *Interceptor) EnhanceContext(ctx context.Context, authInfo *AuthInfo, claims *Claims) context.Context {
	ctx = context.WithValue(ctx, MappedClaims, claims)
	if authInfo.AuthToken != "" {
		ctx = context.WithValue(ctx, AuthHeader, authInfo.AuthToken)
	}
	return ctx
}

// Authorize uses the policy's authorizer to authorize a request based on provided claims and call target.
// Logs and emits metrics when unauthorized.
// Returns the principal identity and any authorization error.
func (a *Interceptor) Authorize(ctx context.Context, claims *Claims, ct *CallTarget) (*commonpb.Principal, error) {
	if a.authorizer == nil {
		return nil, nil
	}

	mh := a.getMetricsHandler(ct.Namespace)

	startTime := time.Now().UTC()
	result, err := a.authorizer.Authorize(ctx, claims, ct)
	metrics.ServiceAuthorizationLatency.With(mh).Record(time.Since(startTime))
	if err != nil {
		if nfErr, ok := errors.AsType[*notFoundError](err); ok {
			// A NotFound rejection is the authorizer's decision, not an error in authorizing.
			metrics.ServiceErrUnauthorizedCounter.With(mh).Record(1)
			a.logUnauthorized(claims, ct)
			return nil, nfErr
		}
		metrics.ServiceErrAuthorizeFailedCounter.With(mh).Record(1)
		a.logger.Error("Authorization error", append(
			logtags.NexusStage(ct.Request, ct.APIName),
			tag.Error(err))...)
		if a.exposeAuthorizerErrors() {
			return nil, err
		}
		return nil, errUnauthorized // return a generic error to the caller without disclosing details
	}
	if result.Decision != DecisionAllow {
		metrics.ServiceErrUnauthorizedCounter.With(mh).Record(1)
		a.logUnauthorized(claims, ct)
		// if a reason is included in the result, include it in the error message
		if result.Reason != "" {
			return nil, serviceerror.NewPermissionDenied(RequestUnauthorized, result.Reason)
		}
		return nil, errUnauthorized // return a generic error to the caller without disclosing details
	}
	return result.Principal, nil
}

// logUnauthorized records who was denied what. The namespace comes from the request and has not been
// validated yet, so its length is bounded.
func (a *Interceptor) logUnauthorized(claims *Claims, ct *CallTarget) {
	subject := ""
	if claims != nil {
		subject = claims.Subject
	}
	a.logger.Warn("Request unauthorized",
		tag.Operation(ct.APIName),
		tag.WorkflowNamespace(ct.Namespace[:min(len(ct.Namespace), maxLoggedNamespaceLength)]),
		tag.NewStringTag("subject", subject),
	)
}

// getMetricsHandler returns a metrics handler with a namespace tag
func (a *Interceptor) getMetricsHandler(nsName string) metrics.Handler {
	nsTag := metrics.NamespaceUnknownTag()
	if nsName != "" {
		// Note that this is before the namespace state validation interceptor, so this
		// namespace name is not validated. We should only use it as a metric tag if it's a
		// real namespace, to avoid unbounded cardinality issues.
		if a.namespaceChecker.Exists(namespace.Name(nsName)) == nil {
			nsTag = metrics.NamespaceTag(nsName)
		}
	}
	return a.metricsHandler.WithTags(metrics.OperationTag(metrics.AuthorizationScope), nsTag)
}

// authorizeTargetNamespaces authorizes cross-namespace commands in RespondWorkflowTaskCompleted.
// Commands like SignalExternalWorkflow, StartChildWorkflow, and CancelExternalWorkflow can target
// workflows in different namespaces. This method ensures the caller has permission in those target
// namespaces as well.
func (a *Interceptor) authorizeTargetNamespaces(
	ctx context.Context,
	claims *Claims,
	sourceNamespace string,
	req any,
) error {
	// Skip if cross-namespace commands are not enabled
	if !a.enableCrossNamespaceCommands() {
		return nil
	}

	// Cross-namespace commands can only be initiated via RespondWorkflowTaskCompletedRequest.
	// Here we handle authorization for all such commands: SignalExternalWorkflow,
	// StartChildWorkflow, and RequestCancelExternalWorkflow targeting a different namespace.
	wftRequest, ok := req.(*workflowservice.RespondWorkflowTaskCompletedRequest)
	if !ok {
		return nil
	}

	// Track namespace+API combinations we've already authorized to avoid duplicate checks
	authorizedNamespaceAPIs := make(map[string]struct{})

	for _, cmd := range wftRequest.GetCommands() {
		var targetNamespace string
		var apiName string

		switch cmd.GetCommandType() {
		case enumspb.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION:
			if attr := cmd.GetSignalExternalWorkflowExecutionCommandAttributes(); attr != nil {
				targetNamespace = attr.GetNamespace()
				apiName = "SignalWorkflowExecution"
			}
		case enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION:
			if attr := cmd.GetStartChildWorkflowExecutionCommandAttributes(); attr != nil {
				targetNamespace = attr.GetNamespace()
				apiName = "StartWorkflowExecution"
			}
		case enumspb.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION:
			if attr := cmd.GetRequestCancelExternalWorkflowExecutionCommandAttributes(); attr != nil {
				targetNamespace = attr.GetNamespace()
				apiName = "RequestCancelWorkflowExecution"
			}
		default:
			// Other command types don't target external namespaces
		}

		// Skip if empty, same as source, or already authorized
		if targetNamespace == "" || targetNamespace == sourceNamespace {
			continue
		}
		key := targetNamespace + ":" + apiName
		if _, ok := authorizedNamespaceAPIs[key]; ok {
			continue
		}

		// Authorize access to target namespace for this specific API
		if _, err := a.Authorize(ctx, claims, &CallTarget{
			APIName:   api.WorkflowServicePrefix + apiName,
			Namespace: targetNamespace,
			Request:   req,
		}); err != nil {
			return err
		}
		authorizedNamespaceAPIs[key] = struct{}{}
	}
	return nil
}
