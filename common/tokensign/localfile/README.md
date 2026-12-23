# tokensign/localfile

`localfile` is the built-in OSS key source for [token signing](../../../docs/architecture/token-signing.md).
It reads a keyring from a file on local disk and rereads it on a timer, so an operator rotates
or revokes keys by editing the file. Temporal Cloud uses its own KMS-backed provider instead.

Token signing is off by default. Configuring a key file only loads keys; tokens are signed once
a token kind is moved past `off` with the `tokensign.mode` dynamic config setting (see
[Rollout modes](../../../docs/architecture/token-signing.md#rollout-modes)).

## Configuration

In the server's static config:

```yaml
global:
  tokenSigning:
    keyFile: /etc/temporal/token-signing-keys.yaml
    refreshInterval: 5m   # optional; default 5m
```

The embedded config template reads these from `TEMPORAL_TOKEN_SIGNING_KEY_FILE` and
`TEMPORAL_TOKEN_SIGNING_KEY_REFRESH`.

- With no `keyFile`, no keys are loaded and nothing is signed.
- If `keyFile` is set but the file cannot be loaded, the server does not start. It never falls
  back to running unsigned.
- After startup, a reread that fails (a bad edit, a missing file) is logged as an error and the
  keys already loaded stay in use.

## Key file format

```yaml
keys:
  - id: 3f9a1c0d2b7e4a51        # random, never derived from the secret
    secret: <base64 secret>     # at least 32 random bytes
    state: active               # active, verify-only, or revoked
```

- Generate an ID with `openssl rand -hex 8` and a secret with `openssl rand -base64 32`.
- At most one key may be `active`. IDs must be unique. Unknown fields are rejected.
- `state` is required. See [Keys](../../../docs/architecture/token-signing.md#keys) for what
  each state means.

## Deploying

**Every cluster gets the same file.** Any cluster that can receive a token must be able to
verify it, including standby clusters in a multi-cluster setup, because a standby Frontend
verifies a token before forwarding it. Distribute the file the same way you distribute TLS
private keys.

**Protect the file.** The secrets are plaintext at rest. The server refuses to load the file
unless it is a regular file (symlinks to one are followed) that neither group nor others can
read or write: use mode `0600` or `0400`. For a Kubernetes Secret volume, set `defaultMode: 0400`.
The secret is never logged; only key IDs and states are.

**Change one step at a time, and wait between steps.** Each process rereads the file once per
refresh interval, so wait at least one interval, across every cluster, after each edit below
before making the next.

### First setup

1. Add one key as `active` to every cluster's file.
2. Move token kinds through the rollout modes. Before moving a kind to `sign`, and again
   before `enforce`, check that `tokensign_signing_key_missing` holds at zero for it on every
   cluster. Without an active key, `sign` quietly mints unsigned tokens and `enforce` cannot
   mint at all.

### Rotating a key

1. Add the new key as `verify-only`. Wait.
2. Make the new key `active` and the old key `verify-only`. Wait.
3. Remove the old key once nothing it signed is still in use. For token kinds that never
   expire, that may be never; keeping a `verify-only` key costs nothing.

### Revoking a key

1. Rotate as above, but mark the old key `revoked` in step 2, without waiting for its tokens to
   finish.
2. **Keep the revoked key in the file.** Tokens it signed then fail permanently. A revoked key
   stops verifying within one refresh interval.

### The sharp edge: removing keys

A reread replaces the whole keyring. A key that is missing from the new file is forgotten, and
tokens it signed now fail as signed by an *unknown* key. That error is retryable, so callers
keep retrying until the key comes back or the token is abandoned. A reread that drops keys logs
a warning naming them.

- To stop a key from being used, mark it `revoked`. Don't delete it.
- Delete a key only when it is `verify-only` and nothing it signed is still in use.
- Never replace the whole file with an unrelated set of keys while tokens are in use.

A reread takes effect at once, including one that leaves **no active key**: the old active key
is not kept in memory. Token kinds in `sign` then mint unsigned tokens and those in `enforce`
fail to mint, right away rather than at the next restart. The reread logs a warning, and every
mint without a key logs an error and counts `tokensign_signing_key_missing`.
