# Building the local activity handoff branch

Use the [`codex/local-activity-handoff` API branch](https://github.com/mfateev/temporal-api/tree/codex/local-activity-handoff) alongside the server branch of the same name. The API worktree contains protobuf sources, not the `go.temporal.io/api` Go module. Until generated bindings are published, build a local Go workspace from the API worktree:

```sh
workspace=$(sh cmd/tools/getproto/local-activity-handoff.sh /path/to/temporal-api)
GOWORK="$workspace" go test -tags test_dep ./service/history/api/respondworkflowtaskcompleted
```

The script requires `protoc`, `protogen`, `protoc-gen-go`, and `protoc-gen-go-helpers` on `PATH`. It regenerates the affected bindings on top of the pinned Go module under `.tmp/local-activity-handoff/`, without changing `go.mod`. Rerun it after changing the API protos. Set `GOWORK="$workspace"` for other server build and test commands that need the local bindings.
