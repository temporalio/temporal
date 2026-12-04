# Token Signing (`tokensign`)

Temporal server hands out tokens that callers send back later: task tokens, page tokens, Nexus
callback tokens, and others. Today most of these are plain serialized protobufs, so a holder
can edit one (change the namespace, workflow ID, or other fields) and the server will act on
the edited copy. The [`tokensign`](../../common/tokensign) package lets the server sign a token
when it mints it and verify that signature when the token returns, so an edited token is
rejected.

This page explains how the package works and how a feature adopts it. For configuring the
built-in OSS key source, see [`common/tokensign/localfile`](../../common/tokensign/localfile/README.md).

## Where it runs

Each server process signs and verifies in-process, with its own `tokensign.Signer`, and never
makes a network call per token. Keys are loaded into memory by a `KeyProvider`:

- **OSS:** the operator gives every cluster the same key file, read by
  [`tokensign/localfile`](../../common/tokensign/localfile). Every cluster that can receive a
  token (including standby clusters in a multi-cluster setup) needs the same keys, because a
  standby Frontend verifies a token before it forwards it.
- **Temporal Cloud:** supplies its own KMS-backed `KeyProvider`. Nothing in feature code
  changes.

If no key source is configured, nothing is signed.

## The API features use

Feature code depends on one interface:

```go
type Signer interface {
	Sign(ctx context.Context, kind Kind, namespaceID string, payload []byte, life Lifetime) (token []byte, err error)
	Verify(ctx context.Context, kind Kind, namespaceID string, token []byte) (Payload, error)
}
```

- `kind` names the token kind, such as `"nexus-callback"`. It is bound into the signature, so a
  token of one kind never verifies as another.
- `namespaceID` is the namespace the server is about to act in. It selects the key and the
  rollout mode, and is bound into the signature, so a token never verifies under a different
  namespace.
- `payload` is today's token bytes, unchanged. Signing wraps them; it does not change what a
  feature stores in its token.
- `Lifetime` optionally bounds when the token is valid. The zero value never expires.
  `Verify` allows one minute of clock skew on both bounds.
- `Verify` returns a `Payload`, which only `Verify` can create. A decoder that takes a
  `Payload` instead of `[]byte` cannot be handed unverified bytes by accident.

`InspectUnverified` is the one exception to "verify before reading". It returns
`UnverifiedClaims`, the complete list of what a caller may read from a token before verifying
it. Today that is only `RoutingNamespaceID`, the namespace a token claims, so a caller can
route the token to a process that holds that namespace's key. Nothing in `UnverifiedClaims` is
authenticated, so each field must only be used for its stated purpose. It lives in
`envelope_util.go`, which is reserved for this deliberate exception; a new need becomes a new
field there, not a new function.

### Errors

| Error | Meaning | Map to |
| --- | --- | --- |
| `ErrUnknownKey` | The key has not reached this process yet | Retryable: gRPC `Unavailable`, HTTP 503 |
| `ErrInvalidToken` | Malformed, edited, signed for another kind or namespace, or names a namespace this process does not know | One generic rejection: gRPC `InvalidArgument`, HTTP 400 |
| `ErrExpired` | Outside the token's `Lifetime` | Same generic rejection |
| `ErrKeyRevoked` | The signing key was revoked | Same generic rejection |

The three rejections share one reply on purpose, so a caller cannot learn which check failed.
`tokensign.ToServiceError` does this mapping for gRPC.

## Token format

A signed token is the byte `0x00` followed by a serialized `SignedToken`
([`proto/internal/temporal/server/api/token/v1/message.proto`](../../proto/internal/temporal/server/api/token/v1/message.proto)):

```proto
message SignedToken {
  bytes body = 1;       // serialized Body; the signature covers these exact bytes
  bytes signature = 2;

  message Body {
    int32 version = 1;                         // format version; unknown values are rejected
    string key_id = 2;                         // which key signed it, never the key itself
    google.protobuf.Timestamp start_time = 3;  // unset: valid now
    google.protobuf.Timestamp expire_time = 4; // unset: never expires
    bytes payload = 5;                         // the feature's token, unchanged
    string namespace_id = 6;                   // minted for; read unverified only to route
  }
}
```

- **The leading `0x00`** tells a signed token from an unsigned one without trying to parse it.
  No serialized protobuf message can start with that byte. Tokens that travel as text (such as
  Nexus callback tokens) add their own marker, for example a version number.
- **The signature input** is a fixed context string, then the kind, the namespace ID, and the
  body bytes, each length-prefixed so no two inputs encode alike.
- **The algorithm belongs to the key**, never to the token, so a holder has nothing to
  downgrade. The first release uses HMAC-SHA256.
- **The envelope must be canonical.** `Verify` rejects unknown fields or re-ordered encodings
  in the envelope, so a holder cannot produce a second byte string that also verifies.
- **Format changes bump `version`.** Every new or changed field in `SignedToken` or `Body`
  comes with a version bump, so a verifier knows exactly which fields the minting server
  understood and never silently ignores a restriction it was meant to enforce.

## Rollout modes

Signing is turned on per token kind and per namespace through the `tokensign.mode` dynamic
config setting, which maps each kind to a mode:

```yaml
tokensign.mode:
  - value:
      nexus-callback: verify
```

| Mode | Mints | Accepts | Move on when |
| --- | --- | --- | --- |
| `off` (default) | Unsigned | Unsigned, and any well-formed signed token (failures counted, not rejected) | Every cluster runs a release with `tokensign` |
| `verify` | Unsigned | Unsigned, and signed tokens that verify | Every cluster the namespace can reach is in `verify`, and **`tokensign_signing_key_missing` holds at zero** |
| `sign` | Signed | Unsigned (counted), and signed tokens that verify | The `unsigned` outcome in `tokensign_verify_requests` holds at zero, and **`tokensign_signing_key_missing` holds at zero** |
| `enforce` | Signed | Only signed tokens that verify | |

- **Every mode accepts a valid signed token**, so moving a kind back to any earlier mode never
  rejects a token a later mode minted. Moving forward is safe only once every cluster that can
  receive the token is ready for the next mode.
- **`off` is the escape hatch.** It still checks signed tokens, but accepts a well-formed one
  that fails verification (bad signature, or unknown, revoked, or expired key), counting it as
  an `accepted_*` outcome. It accepts unsigned tokens anyway, so rejecting these would protect
  nothing, and it gives operators a way out of a key problem. A malformed token is still
  rejected, since there is no payload to accept.
- **The mode is read for the namespace the server is acting in**, so a holder cannot borrow a
  laxer namespace's mode.
- **Keys come before tokens.** With no active key, `sign` mints unsigned tokens rather than
  fail, favoring reliability, and `enforce` fails to mint rather than mint an unsigned token.
  Both report the missing key. Because `sign` does not fail loudly, **no missing-key errors
  (`tokensign_signing_key_missing` at zero) is an explicit gate** before moving a kind to
  `sign`, and again before `enforce`. A key file reload that leaves no active key takes effect
  at once; no process keeps signing with a stale copy.
- **An invalid setting value** (an unknown mode name) makes the whole value invalid, and every
  kind falls back to `off`.

## Keys

A `KeyProvider` answers key lookups from memory. Lookups take the token kind and namespace, so
a deployment can start with one shared key and later move to per-kind or per-namespace keys
without a format change. Most providers build a `tokensign.Keyring`, an immutable set of keys in
one of three states:

- **active:** signs and verifies. At most one per keyring.
- **verify-only:** verifies only. Used for a new key being delivered before it signs, and for a
  retired key whose tokens are still in use.
- **revoked:** verifies nothing. Its tokens fail with `ErrKeyRevoked`, permanently. A revoked
  key stays in the keyring, because removing it would turn a permanent rejection into a
  retryable `ErrUnknownKey`.

A token's lifetime and its key's lifetime are separate. Each token names the key that signed
it, and a retired key keeps verifying until the last token it signed is done. Rotation never
rejects a valid token as long as every process can verify the new key before any process
signs with it.

`tokensigntest.RunProviderSuite` is a shared test suite every `KeyProvider` implementation
should pass.

## Adopting signing for a token kind

1. Define a `tokensign.Kind` constant and choose a `Lifetime`, no later than the end of the
   work the token is for.
2. Call `Sign` where the token is minted. Treat `ErrUnknownKey` from `Sign` as retryable.
3. Call `Verify` where the token returns, before reading anything in it, and keep the existing
   payload checks.
4. Map errors as in the table above.
5. Move the kind through the rollout modes.

Nexus callback tokens (kind `nexus-callback`) are the first user and the reference example; see
[`common/nexus/callback_token.go`](../../common/nexus/callback_token.go).

## Metrics

| Metric | Tags | Use |
| --- | --- | --- |
| `tokensign_sign_requests` | namespace, `token_kind`, `token_signing_mode`, outcome | Tokens minted, signed or unsigned |
| `tokensign_verify_requests` | namespace, `token_kind`, `token_signing_mode`, outcome | Tokens checked. In `sign`, the `unsigned` outcome must hold at zero before `enforce`. In `off`, `accepted_*` outcomes are signed tokens that failed verification but were accepted |
| `tokensign_signing_key_missing` | namespace, `token_kind`, `token_signing_mode`, outcome | `Sign` found no active key while the kind is past `off`. Must hold at zero before `sign` and before `enforce` |
