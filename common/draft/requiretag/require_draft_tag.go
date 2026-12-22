//go:build !temporal_draft_unstable

package requiretag

const _ int = "go.temporal.io/server must be built with -tags temporal_draft_unstable"
