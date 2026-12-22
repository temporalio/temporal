# Using draft APIs

Draft annotations drive stable proto projection, explicit usage acknowledgments,
and generated request/response omission. The root `go.temporal.io/api` module
contains stable (`//go:build !temporal_draft_unstable`) and draft
(`//go:build temporal_draft_unstable`) generated bindings. SDKs and external
consumers build untagged against the stable API. The server and downstream
embedders build with `-tags temporal_draft_unstable`.

## Annotating fields, messages, and methods

Edit sources under `api/temporal/api_next`, importing
`temporal/api_next/protometa/v1/draft.proto`. A field can name one feature:

```proto
string debug_text = 42 [(temporal.api.protometa.v1.draft) = "feature-a"];
```

A whole message can also name a feature:

```proto
message DraftDetails {
  option (temporal.api.protometa.v1.draft_message) = "feature-a";
  string text = 1;
}
```

A unary RPC on `WorkflowService` or `OperatorService` can also name a feature:

```proto
rpc StartDraftOperation(StartDraftOperationRequest) returns (StartDraftOperationResponse) {
  option (temporal.api.protometa.v1.draft_method) = "feature-a";
}
```

Every field referencing `DraftDetails` automatically requires `feature-a`.
Projection removes the message and those references. Runtime omission removes
an entire referencing field, repeated/map container, or active oneof branch when
its type's gate is disabled. Stable containing messages and siblings remain,
even if a containing message becomes empty. Map value types determine the gate.

A field tagged B and typed as a message tagged A requires **both A and B**.
Declarations nested inside a draft message inherit its gate, including nested
enums referenced elsewhere. A nested message tagged B inside an outer message
tagged A requires both gates. Keep a shared type stable and annotate its reference
fields when only some uses should be draft. An annotation on a type cannot be
overridden at a reference.

Only field (`draft`), message (`draft_message`), and unary RPC method
(`draft_method` on `WorkflowService` and `OperatorService`) annotations are
supported. `draft.proto` only declares those three extensions, so unsupported
options (`draft_service`, standalone enum annotations, enum values, whole
oneofs, files, and extensions) cannot even be written in `.proto` files; all
validators (`generate-stable-protos`, `protoc-gen-go-helpers`, and `draftapi`)
also defensively reject unsupported placements (`ServiceOptions`,
`EnumOptions`, `EnumValueOptions`, `OneofOptions`, `FileOptions`, and
extensions). A `draft_method` RPC is allowed to
reference `draft_message` request/response types when their `draft_message`
feature (including any lexically enclosing `draft_message` gates) matches the
`draft_method` feature name. A stable RPC cannot directly use a draft message or
nested type as its request or response: projection and `common/draft` coverage
tests report that dangling signature. Extension references to draft types are
rejected too; extensions are not a supported omission path. Feature names are
case-sensitive, nonempty whitespace-free tokens.

## Acknowledging references in Go

The `draftapi` analyzer reports direct references to draft fields, getters, types,
contained declarations, oneof branches, and draft RPC symbols (client calls,
server interface/unimplemented calls, and `*_FullMethodName` constants), including
otherwise unannotated fields/getters whose type is draft. It reads the descriptors
in the API module selected by `go.mod` under `-tags temporal_draft_unstable`; no
separate API inventory needs updating. Invalid API annotation, descriptor and
generated-symbol mapping errors propagate through package facts, including
intervening imports, so dependency-mode `go vet` fails closed instead of silently
losing usage diagnostics. If run untagged, `draftapi` also fails closed by
rejecting `"temporal/api/"` stable descriptors and zero-option
`temporal.api.protometa.v1`.

Use an exact feature acknowledgment:

```go
value := req.GetDraftField() // temporal:allow-draft-api feature-a
```

A directive immediately before a statement or declaration covers that node and
its body. A trailing directive covers its line. A file-leading directive applies
to the file. Multiple required gates must all be acknowledged, either together
or through applicable directives:

```go
// temporal:allow-draft-api feature-a feature-b // Both behaviors are gated here.
func applyDraftFeature(req *Request) {
    use(req.GetDraftField())
}
```

Names match exactly; there is no wildcard. A missing, misspelled or wrong-case
feature still produces a diagnostic. `//nolint:draftapi`, `//nolint:all` and
blanket `//nolint` do not acknowledge draft usage. Acknowledgment is a review
signal, not static proof of a dynamic behavior guard.

Generated files, `_test.go` files, and packages under `tests/` and
`common/testing/` are exempt. Go type information covers aliases and promoted
fields. Reflection, dynamic field names, serialization and references hidden
behind an acknowledged wrapper remain outside the check. Indirect access through
interfaces, ad-hoc type assertions or generic constraints, and naming a draft
type through an alias declared in another package, are not checked, because the
analyzer reports direct references only. Implementing a server method is not
itself a reference to a generated RPC declaration (though referencing a
`draft_message` request/response type in its signature or body still requires
acknowledgment).

Run the same analyzer used by normal lint/CI:

```sh
make lint-draft-api
make lint-draft-api LINT_CODE_TARGETS=./service/frontend
```

The analyzer fixtures use real generated output. Regenerate after editing their
schemas, from `tools/draftapi/testdata/api/`:

```sh
protoc -I proto --go_out=. --go_opt=module=go.temporal.io/api \
  --go-grpc_out=. --go-grpc_opt=module=go.temporal.io/api \
  draft.proto message.proto references.proto
```

## Exposure and runtime boundaries

Enable exposure through existing namespace dynamic-config constraints:

```yaml
frontend.enabledDraftFeatureAPIs:
  - value: [feature-a, feature-b]
    constraints:
      namespace: early-access-ns
  - value: [feature-a]
```

The default empty list hides every draft field. Unknown names have no effect;
there is no caller opt-in. Bare strings, null, non-list values and lists containing
null or nonstrings select the empty default with a throttled warning. A malformed
namespace entry does not fall back to an enabling unconstrained entry. Separate
behavior flags control feature execution and creation of draft values.

WorkflowService and OperatorService unary calls on frontend/internal-frontend
omit disabled request fields immediately after existing namespace normalization,
before authorization, routing, ordinary validation and handlers — except for
`draft_method` RPCs, where request omission is deferred from `IncomingIntercept`
to `MethodIntercept` (after `Authorization` and the method gate). Deferring
request omission for `draft_method` RPCs keeps `req.Namespace` on `draft_message`
requests intact for namespace logging, metrics, and authorization, and avoids
reading dynamic config before authorization. Immediately after authorization —
and before `NamespaceHandover`, `Redirection`, `Telemetry` and handler
execution — `DraftFieldsInterceptor.MethodIntercept` gates unary `draft_method`
RPCs against the same per-invocation selection: disabled draft methods return a
generic gRPC `codes.Unimplemented` error (`unknown method <FullMethod>`, without
revealing the feature name), which `HTTPAPIServer` maps to HTTP `501 Not
Implemented`. Once a `draft_method` RPC passes the gate, `MethodIntercept` runs
the deferred request omission so any nested disabled draft fields are stripped
before handover, redirection, and handler execution. Placing `MethodIntercept`
after authorization prevents unauthenticated callers from probing whether a draft
RPC is enabled. The outermost response wrapper filters successful responses,
including inner early returns. Generated HTTP operations use that same chain.
Unary authorizers see omitted requests for non-`draft_method` RPCs; for enabled
`draft_method` RPCs, custom authorizers run before secondary nested draft fields
are stripped.

One lazy selection reads configuration at most once per invocation and shares it
across incoming omission, `MethodIntercept`, and outgoing omission. Non-draft
RPCs with unaffected roots never read the list. Existing task-token
normalization supplies namespaces, including query tokens; omission parses no
tokens. Remaining namespace IDs resolve through the registry; an unresolved
supplied ID selects an empty list. Namespace-less requests (including
namespace-less `draft_method` RPCs) use the unconstrained value (`enabled("")`).
Namespace-less exposure therefore requires that unconstrained setting.

Unary redirection filters every decoded hop. Keep exposure lists aligned across
clusters serving a namespace.

Direct Nexus HTTP handlers are excluded from runtime draft omission. Instead,
draft fields and messages are forbidden from being reachable from the following
excluded channels (enforced across `api`, `api-go`, and
`temporal/common/draft/coverage_test.go`):

- `temporal.api.errordetails.v1.*` — travels through gRPC status details, which
  are excluded from unary payload draft omission.
- `temporal.api.nexus.v1.*` — Nexus protocol messages that cross direct Nexus
  HTTP handlers, bypassing `DraftFieldsInterceptor`.
- `temporal.api.common.v1.Link` — converted directly to/from HTTP `Link` headers
  across inbound and outbound Nexus HTTP boundaries.
- `temporal.api.common.v1.Payload` — serialized/deserialized directly via
  `commonnexus.PayloadSerializer` on Nexus HTTP boundaries (also reachable from
  `errordetails.v1`).
- `temporal.api.failure.v1.Failure` — serialized/deserialized directly via
  `protojson` inside Nexus HTTP failure details (also reachable from
  `errordetails.v1`).

Standard gRPC Nexus RPCs on `WorkflowService` and `OperatorService` remain
covered by `DraftFieldsInterceptor` for non-excluded messages (for example,
`temporal.api.nexusoperation.v1.*`).

Generated `OmitDraftFields(enabled func(string) bool)` methods mutate affected
graphs in place. Disabled optional/oneof fields lose presence, including present
zero values. Stable siblings, unaffected containers, unknown fields and opaque
bytes remain. A directly supplied draft root cannot nil its caller's pointer;
when its type gate is disabled, its method resets the entire message, including
unknown fields. Recursive schemas are supported; cyclic runtime object graphs
are not. Repeated omission is idempotent.

Handlers returning borrowed registry/cached/stored data must copy affected
subgraphs first, including shared nested pointers, maps and slices. A new root
alone does not establish ownership. Handler errors and non-protobuf values pass
through. Omission/config panics yield a generic Internal error without payload
details; existing handler panic recovery remains unchanged.

Admin/internode services, streaming, custom HTTP routes (including direct Nexus
HTTP handlers) and gRPC error details are excluded. Encoded Any contents,
application payload bytes and raw history remain opaque. Annotating their
containing field removes it whole; no encoded contents are decoded. Raw history
may retain previously stored draft values after exposure is disabled. Structured
HistoryEvent-reachable fields are supported. Older frontends cannot classify
unknown fields from newer binaries.

## Build tags, `go.mod`, and local editor setup

`go.temporal.io/server` requires `-tags temporal_draft_unstable`. Core API choke
points (`common/draft/methods.go`, `cmd/tools/getproto/main.go`, and the four
API-reflecting `cmd/tools/gen*` tools) blank-import
`go.temporal.io/server/common/draft/requiretag`, so bare `go build` or `go test`
invocations fail closed at compile time with
`"go.temporal.io/server must be built with -tags temporal_draft_unstable"`.
`-tags temporal_draft_unstable` is unsupported for external API consumers and
carries no Go SemVer guarantee.

### Local `Makefile` workflow

The Temporal `Makefile` passes `temporal_draft_unstable` to build, test,
codegen, and lint targets through `ALL_BUILD_TAGS` and `ALL_TEST_TAGS`.
For direct invocations, use `go build -tags temporal_draft_unstable` or
`go test -tags disable_grpc_modules,temporal_draft_unstable,test_dep`.

In `api-go/`, use `make proto-go` to regenerate both stable and draft Go files,
proxies, and mocks without Node/`pnpm` Nexus tooling (or `make proto` when Nexus
schemas also changed), `make check test` for untagged stable verification
(including `cmd/prototag verify` and `proxy/draft_isolation_test.go`), and
`make test BUILD_TAGS=protolegacy,temporal_draft_unstable` for tagged tests.

### `go.mod` rules and Go MVS contract

- Do **not** commit a `replace go.temporal.io/api => ...` directive in
  `temporal/go.mod` or downstream embedders (`temporalio/cli`, `saas-temporal`,
  `saas-control-plane`).
- Once the `api-go` change is published, update `go.temporal.io/api` to the same
  version in `temporal/go.mod` and `temporal/tests/mixedbrain/go.mod`.
- **Go MVS contract for tagged embedders:** Without a `replace` directive, Go
  Minimal Version Selection (MVS) chooses the highest required version of
  `go.temporal.io/api` across `go.temporal.io/server` and `go.temporal.io/sdk`.
  Because draft symbols exposed under `-tags temporal_draft_unstable` have no Go
  SemVer guarantee, tagged embedders must keep `go.temporal.io/server`'s
  `go.temporal.io/api` requirement `>=` `go.temporal.io/sdk`'s (upgrade
  `go.temporal.io/server` alongside or ahead of `go.temporal.io/sdk`, or pin an
  SDK patch release whose `go.temporal.io/api` requirement does not exceed the
  server's).

Before the `api-go` change is published, point Temporal at the local API-Go
checkout with a temporary workspace. Run this from `temporal/` with `api-go/`
next to it.

```sh
draft_workspace=$(mktemp -d)
(
  set -e
  trap 'rm -rf "$draft_workspace"' EXIT
  "$(go env GOROOT)/bin/go" -C "$draft_workspace" work init "$PWD" "$PWD/../api-go"
  GOWORK="$draft_workspace/go.work" make proto build-tests lint-draft-api
)
```

For `make mixed-brain-test`, use a separate workspace that also includes
`$PWD/tests/mixedbrain`. In that workspace, override the nested module's SDK
replacement with the server's SDK version so the test can build the current
server. From `temporal/`, run:

```sh
mixed_workspace=$(mktemp -d)
(
  set -e
  trap 'rm -rf "$mixed_workspace"' EXIT
  sdk_version=$(GOWORK=off go list -m -f '{{.Version}}' go.temporal.io/sdk)
  "$(go env GOROOT)/bin/go" -C "$mixed_workspace" work init "$PWD" "$PWD/../api-go" "$PWD/tests/mixedbrain"
  go work edit -replace "go.temporal.io/sdk=go.temporal.io/sdk@$sdk_version" "$mixed_workspace/go.work"
  GOWORK="$mixed_workspace/go.work" make mixed-brain-test
)
```

Use `GOWORK=off` for independent API-Go generation and tests.

### User-local editor settings

Configure build tags per repository in user-local, uncommitted editor settings:

- **VS Code / Cursor** (uncommitted `.vscode/settings.json` inside `temporal/`):

  ```json
  {
    "gopls": {
      "buildFlags": ["-tags=temporal_draft_unstable"]
    },
    "go.buildFlags": ["-tags=temporal_draft_unstable"],
    "go.testFlags": ["-tags=disable_grpc_modules,temporal_draft_unstable,test_dep"]
  }
  ```

- **GoLand:** Set `temporal_draft_unstable` (and `test_dep` if needed) in
  GoLand's native Go Build Tags setting
  (**Settings -> Go -> Build Tags & Vendoring -> Custom tags**).

**Important warnings:**

- Do **not** add `GOFLAGS=-tags=temporal_draft_unstable` to `mise.toml` or shell
  profiles (`~/.zshrc`, `~/.bashrc`). Any explicit CLI `-tags` flag (such as
  `test_dep`, `temporal_minimal`, or `protolegacy`) replaces `-tags` from
  `GOFLAGS` instead of merging with it, and a global `GOFLAGS` leaks into
  sibling repositories (`api-go`, `sdk-go`) where untagged builds are required.
- Do **not** set workspace-wide `gopls` `buildFlags` in a multi-repo `go.work`
  workspace containing `sdk-go` or `api-go`: doing so causes `gopls` to
  typecheck `sdk-go` against draft symbols and conflicts with untagged `api-go`
  checks. Open `sdk-go` and `api-go` in separate editor windows (or keep `gopls`
  `buildFlags` scoped strictly to `temporal/`).

## Regeneration, retirement and promotion

Run commands in dependency order from the indicated repositories:

```sh
# api/
make stable-api-test stable-api
# api-go/: use matching local schemas, without updating remote submodule refs.
make go-plugins-install mockgen-install goimports-install
make helper-test-protos
make proto-go PROTO_ROOT=../api   # or `make proto PROTO_ROOT=../api` if Nexus schemas changed
make check test PROTO_ROOT=../api
make test BUILD_TAGS=protolegacy,temporal_draft_unstable PROTO_ROOT=../api
# temporal/
make proto
make lint-draft-api
make build-tests
```

Install `nexus-rpc-gen` with `make nexus-rpc-gen-install` when regenerating Nexus
schemas. Use the temporary workspace above for the server commands before the
matching API-Go version is published.
The `draft_omission=true` helper parameter is enabled only for
`temporal/api_next` codegen and compiled fixtures. `cmd/prototag` merges stable
(`//go:build !temporal_draft_unstable`) and draft
(`//go:build temporal_draft_unstable`, `*_draft.*` twins, `*.draft.pb.go`, and
`protometa/v1/draft.pb.go`) outputs into the single root `go.temporal.io/api`
module so untagged builds compile zero draft symbols or omission methods.
Both proxy visitors, services, and request headers (`proxy/*_draft.go`) and
service mocks (`*_draft.pb.mock.go`) are regenerated against `temporal/api_next`
descriptors and tagged Go types; copying stable proxy output misses draft
payload-bearing subtrees.
CI regeneration detects stale fixtures/companions; independent registry coverage
requires methods on affected linked types, rejects stale methods, and rejects
draft reachability from excluded channels (`temporal.api.errordetails.v1.*`,
`temporal.api.nexus.v1.*`, `temporal.api.common.v1.Link`,
`temporal.api.common.v1.Payload`, and `temporal.api.failure.v1.Failure`).

Before annotating a feature, record behavior flags and affected transports,
including encoded exclusions; confirm omission preserves safe request meaning;
audit borrowed response subgraphs; document preserve/delete semantics for update
or replace RPCs (no generic merge); deploy annotation-aware frontends before
creating values; review transitive generated roots and benchmark large collections.
Add focused feature tests, aiming at useful coverage rather than artificial cases.

To promote, remove the annotation and regenerate; retain the declaration/field
in `api_next`. To abandon a field, remove it and reserve **both its number and
name** in the source schema. The next-to-next Buf check enforces this even for
fields never present in stable protos. Normal breaking checks still protect the
stable API. Never overwrite independently authored expected fixture trees with
actual generator output.

## Omission benchmark

`go test -tags disable_grpc_modules,temporal_draft_unstable,test_dep ./common/draft -run '^$' -bench BenchmarkOmit -benchmem`
measures interface dispatch and omission, not end-to-end frontend latency.
The earlier implementation baseline on Apple M5 Pro measured 1.821 ns/op with
zero allocations for an unaffected message, 84.47 ns/op and one 16-byte allocation
for a small affected graph, and 31.86 ns/op and one 16-byte allocation for a root
with opaque 2 MiB bytes. Those bytes are neither decoded nor copied. These are
historical baseline measurements, not a new whole-message benchmark claim.
