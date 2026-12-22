#!/bin/sh

set -e

# files.go only ever grows when left in place, so start from scratch to
# drop stale entries and let CI detect drift.
rm -f cmd/tools/getproto/files.go

# Run getproto (go) in a loop until it successfully resolves all imports
while :; do
	out=$(go run -tags temporal_draft_unstable ./cmd/tools/getproto "$@")
	ret=$?
	if [ "$out" != "<rerun>" ]; then
		exit $ret
	fi
done
