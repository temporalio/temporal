#!/bin/sh

set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: sh $0 <temporal-api worktree>" >&2
    exit 1
fi

api_src=$(cd "$1" && pwd)
cd "$(dirname "$0")/../../.."
export GOWORK=off

out="$PWD/.tmp/speculative-activities-and-timers"
api_go="$out/api-go"
mkdir -p "$out" "$api_go"
stage=$(mktemp -d "$out/proto.XXXXXX")
trap 'rm -rf "$stage"' EXIT
src="$stage/src"
generated="$stage/generated"
mkdir -p "$generated"

# Build on the pinned api-go module because the proto repository is not a Go module.
go mod download go.temporal.io/api
base=$(go list -m -f '{{.Dir}}' go.temporal.io/api)

# Regenerate the speculative execution protos and their standalone Nexus batch dependency.
protos='batch/v1/message enums/v1/workflow history/v1/message worker/v1/message workflowservice/v1/request_response'
for proto in $protos; do
    mkdir -p "$src/temporal/api/$(dirname "$proto")"
    cp "$api_src/temporal/api/$proto.proto" "$src/temporal/api/$proto.proto"
done
(
    cd "$src"
    protogen --root=temporal/api -I . -I "$api_src" --output="$generated" \
        -p "go-helpers_out=paths=source_relative:$generated"
)

cp -R "$base/." "$api_go/"
chmod -R u+w "$api_go"
cp -R "$generated/temporal/api/." "$api_go/"
if [ ! -f "$out/go.work" ]; then
    (cd "$out" && go work init ../.. ./api-go)
fi

printf '%s\n' "$out/go.work"
