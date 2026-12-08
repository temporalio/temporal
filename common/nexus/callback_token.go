package nexus

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/tokensign"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	// TokenVersion is the version of an unsigned callback token: Data is the encoded
	// [tokenspb.NexusOperationCompletion].
	TokenVersion = 1
	// TokenVersionSigned is the version of a signed callback token: Data is a tokensign token
	// whose payload is the encoded [tokenspb.NexusOperationCompletion]. Servers older than
	// tokensign reject this version, so it is minted only once the token kind's rollout mode
	// reaches tokensign.ModeSign.
	TokenVersionSigned = 2
	// Header key for the callback token in StartOperation requests.
	CallbackTokenHeader = "Temporal-Callback-Token"
)

// CallbackTokenKind is the tokensign kind of a Nexus callback token. Its rollout mode is set
// under this name in the tokensign.mode dynamic config setting.
const CallbackTokenKind tokensign.Kind = "nexus-callback"

// CallbackToken contains an encoded NexusOperationCompletion message.
type CallbackToken struct {
	// Token version: [TokenVersion] or [TokenVersionSigned].
	Version int `json:"v"`
	// Encoded token data; see the version constants.
	Data string `json:"d"`
}

// CallbackTokenGenerator mints and decodes Nexus callback tokens, signing and verifying them
// with a [tokensign.Signer]. Whether a minted token is signed, and whether an unsigned one is
// accepted, depends on the [CallbackTokenKind] rollout mode of the caller's namespace.
type CallbackTokenGenerator struct {
	signer tokensign.Signer
}

func NewCallbackTokenGenerator(signer tokensign.Signer) *CallbackTokenGenerator {
	return &CallbackTokenGenerator{signer: signer}
}

// Tokenize mints a callback token for a completion. The token is bound to the completion's
// target namespace, the caller's, which is the namespace that later verifies it.
func (g *CallbackTokenGenerator) Tokenize(ctx context.Context, completion *tokenspb.NexusOperationCompletion) (string, error) {
	namespaceID, _, _, err := CompletionTarget(completion)
	if err != nil {
		return "", fmt.Errorf("callback token completion has an invalid component ref: %w", err)
	}
	if namespaceID == "" {
		return "", serviceerror.NewInvalidArgument("callback token completion has no target namespace")
	}
	b, err := proto.Marshal(completion)
	if err != nil {
		return "", err
	}
	// Callback tokens do not expire. A token must stay valid until its operation completes,
	// and the operation's own state already rejects a completion once the operation has
	// closed, for example after its schedule-to-close timeout. Whether to also bound the
	// token's lifetime, and so how long a retired signing key must keep verifying, is still
	// being discussed.
	signed, err := g.signer.Sign(ctx, CallbackTokenKind, namespaceID, b, tokensign.Lifetime{})
	if err != nil {
		return "", err
	}
	version := TokenVersion
	if tokensign.IsSigned(signed) {
		version = TokenVersionSigned
	}
	b, err = json.Marshal(CallbackToken{
		Version: version,
		Data:    base64.URLEncoding.EncodeToString(signed),
	})
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// DecodeCompletion verifies a callback token and returns the completion it contains.
//
// A signed token is verified before anything in it is used, under the namespace it was minted
// for, and that namespace must be the completion's target. An unsigned token is accepted only
// while the target namespace's rollout mode allows unsigned tokens.
//
// Errors from verification wrap the tokensign errors: [tokensign.ErrUnknownKey] is retryable,
// and the others mean the token must be rejected. Malformed tokens return InvalidArgument.
func (g *CallbackTokenGenerator) DecodeCompletion(ctx context.Context, token *CallbackToken) (*tokenspb.NexusOperationCompletion, error) {
	data, err := base64.URLEncoding.DecodeString(token.Data)
	if err != nil {
		return nil, serviceerror.NewInvalidArgument("callback token data is not valid base64")
	}
	switch token.Version {
	case TokenVersionSigned:
		return g.decodeSigned(ctx, data)
	case TokenVersion:
		return g.decodeUnsigned(ctx, data)
	default:
		return nil, serviceerror.NewInvalidArgumentf("unsupported token version: %d", token.Version)
	}
}

func (g *CallbackTokenGenerator) decodeSigned(ctx context.Context, data []byte) (*tokenspb.NexusOperationCompletion, error) {
	if !tokensign.IsSigned(data) {
		return nil, fmt.Errorf("callback token version %d is not signed: %w", TokenVersionSigned, tokensign.ErrInvalidToken)
	}
	// The namespace read here is unverified. Verify checks it against the signature, so a
	// token edited to name another namespace fails.
	claims, err := tokensign.InspectUnverified(data)
	if err != nil {
		return nil, fmt.Errorf("invalid callback token: %w", err)
	}
	namespaceID := claims.RoutingNamespaceID
	payload, err := g.signer.Verify(ctx, CallbackTokenKind, namespaceID, data)
	if err != nil {
		return nil, fmt.Errorf("invalid callback token: %w", err)
	}
	completion := &tokenspb.NexusOperationCompletion{}
	if err := proto.Unmarshal(payload.Bytes(), completion); err != nil {
		return nil, serviceerror.NewInvalidArgument("callback token completion is not valid")
	}
	if err := validateCompletion(completion); err != nil {
		return nil, err
	}
	// The server signed this completion for namespaceID, so a mismatch means a server bug,
	// not an edit. Reject it anyway: the completion's target must be the namespace verified.
	target, _, _, err := CompletionTarget(completion)
	if err != nil || target != namespaceID {
		return nil, fmt.Errorf("callback token completion does not target its signed namespace: %w", tokensign.ErrInvalidToken)
	}
	return completion, nil
}

func (g *CallbackTokenGenerator) decodeUnsigned(ctx context.Context, data []byte) (*tokenspb.NexusOperationCompletion, error) {
	if tokensign.IsSigned(data) {
		return nil, fmt.Errorf("callback token version %d is signed: %w", TokenVersion, tokensign.ErrInvalidToken)
	}
	// An unsigned token has nothing to verify, but its target namespace is needed to look up
	// whether that namespace's rollout mode still accepts unsigned tokens.
	completion := &tokenspb.NexusOperationCompletion{}
	if err := proto.Unmarshal(data, completion); err != nil {
		return nil, serviceerror.NewInvalidArgument("callback token completion is not valid")
	}
	if err := validateCompletion(completion); err != nil {
		return nil, err
	}
	namespaceID, _, _, err := CompletionTarget(completion)
	if err != nil {
		return nil, serviceerror.NewInvalidArgument("callback token has an invalid component ref")
	}
	if _, err := g.signer.Verify(ctx, CallbackTokenKind, namespaceID, data); err != nil {
		return nil, fmt.Errorf("invalid callback token: %w", err)
	}
	return completion, nil
}

// CallbackTokenHandlerError maps an error from decoding or verifying a callback token to the
// Nexus handler error its sender sees. A key that has not reached this process yet, or a
// transient failure, is Unavailable so the sender retries. A target namespace this cluster does
// not know is NotFound, as it was before tokens were verified. Everything else is the same
// BadRequest a malformed token gets, so the reply does not say which check failed.
func CallbackTokenHandlerError(err error) error {
	if nsNotFound, ok := errors.AsType[*serviceerror.NamespaceNotFound](err); ok {
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeNotFound, "namespace %q not found", nsNotFound.Namespace)
	}
	if errors.Is(err, tokensign.ErrUnknownKey) {
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "callback token cannot be verified yet")
	}
	if _, ok := errors.AsType[*serviceerror.Unavailable](err); ok {
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "callback token cannot be verified yet")
	}
	return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid callback token")
}

// CallbackTokenNamespace returns the namespace ID a callback token targets, without verifying
// the token, so a caller can route the token to a process that holds that namespace's signing
// key. It is for routing only: never act on a token before [CallbackTokenGenerator.DecodeCompletion]
// has verified it.
func CallbackTokenNamespace(encoded string) (string, error) {
	token, err := DecodeCallbackToken(encoded)
	if err != nil {
		return "", err
	}
	data, err := base64.URLEncoding.DecodeString(token.Data)
	if err != nil {
		return "", serviceerror.NewInvalidArgument("callback token data is not valid base64")
	}
	if token.Version == TokenVersionSigned {
		claims, err := tokensign.InspectUnverified(data)
		if err != nil {
			return "", err
		}
		return claims.RoutingNamespaceID, nil
	}
	completion := &tokenspb.NexusOperationCompletion{}
	if err := proto.Unmarshal(data, completion); err != nil {
		return "", serviceerror.NewInvalidArgument("callback token completion is not valid")
	}
	namespaceID, _, _, err := CompletionTarget(completion)
	return namespaceID, err
}

func validateCompletion(completion *tokenspb.NexusOperationCompletion) error {
	hasCHASMRef := len(completion.GetComponentRef()) > 0
	hasHSMRef := completion.GetNamespaceId() != "" ||
		completion.GetWorkflowId() != "" ||
		completion.GetRunId() != "" ||
		completion.GetRef() != nil
	isCompleteHSM := completion.GetNamespaceId() != "" &&
		completion.GetWorkflowId() != "" &&
		completion.GetRunId() != "" &&
		completion.GetRef() != nil

	switch {
	case hasCHASMRef && hasHSMRef:
		return serviceerror.NewInvalidArgument("callback token contains both HSM and CHASM fields")
	case hasCHASMRef:
		return nil
	case isCompleteHSM:
		return nil
	default:
		return serviceerror.NewInvalidArgument("callback token must contain either all HSM fields or a component ref")
	}
}

// CompletionTarget resolves the target namespace ID, business (workflow) ID, and run ID from a
// completion token. For CHASM completions the ComponentRef is canonical and embeds all three; for
// HSM/workflow completions the top-level fields are used. The system-callback router and the
// frontend completion handler must resolve these identically, so they share this helper rather than
// each cracking the ComponentRef on their own (which is how the router previously missed the
// namespace and dropped standalone-operation completions).
func CompletionTarget(completion *tokenspb.NexusOperationCompletion) (namespaceID, businessID, runID string, err error) {
	namespaceID = completion.GetNamespaceId()
	businessID = completion.GetWorkflowId()
	runID = completion.GetRunId()
	if len(completion.GetComponentRef()) > 0 {
		ref := &persistencespb.ChasmComponentRef{}
		if err := ref.Unmarshal(completion.GetComponentRef()); err != nil {
			return "", "", "", err
		}
		namespaceID = ref.GetNamespaceId()
		businessID = ref.GetBusinessId()
		runID = ref.GetRunId()
	}
	return namespaceID, businessID, runID, nil
}

// DecodeCallbackToken unmarshals the given token applying minimal data verification.
func DecodeCallbackToken(encoded string) (token *CallbackToken, err error) {
	err = json.Unmarshal([]byte(encoded), &token)
	if err != nil {
		return nil, err
	}
	if token.Version != TokenVersion && token.Version != TokenVersionSigned {
		return nil, status.Errorf(codes.InvalidArgument, "unsupported token version: %d", token.Version)
	}
	return
}
