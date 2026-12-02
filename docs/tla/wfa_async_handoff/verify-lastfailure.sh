#!/usr/bin/env bash
set -euo pipefail

# Verify W3 with a temporary matcher change in a disposable source copy.
repo_root=$(git rev-parse --show-toplevel)
go_bin="$(go env GOROOT)/bin/go"
verify_dir=$(mktemp -d "${TMPDIR:-/tmp}/w3-lastfailure.XXXXXX")
cleanup() {
  case "$verify_dir" in
    */w3-lastfailure.*) rm -rf -- "$verify_dir" ;;
    *) printf 'Unexpected temporary path; not removing it: %s\n' "$verify_dir" >&2 ;;
  esac
}
trap cleanup EXIT

git -C "$repo_root" archive HEAD | tar -x -C "$verify_dir"
git -C "$repo_root" diff --binary HEAD > "$verify_dir/w3-working.diff"
if [ -s "$verify_dir/w3-working.diff" ]; then
  git -C "$verify_dir" apply "$verify_dir/w3-working.diff"
fi
git -C "$verify_dir" apply "$repo_root/docs/tla/wfa_async_handoff/lastfailure-verification.patch"
cd "$verify_dir"
TEMPORAL_TEST_LOG_LEVEL=error "$go_bin" test -tags test_dep ./tests \
  -run '^TestActivityApiRulesClientTestSuite/TestChasmWorkflowRulePauseCommitsBeforeReject' \
  -count=1 -timeout=5m -v
