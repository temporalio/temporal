// Barrier helpers for the workflow-side command surface (surface-wf): replicated local activities
// (marker-tagged workflow task completions) and the implicit replication of header-less commands.
package syncreplication

import (
	"strconv"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
)

const (
	// prefixMarker holds the NEXT workflow task after a workflow task completion that recorded a
	// replicated marker (a replicated local activity's result, SURF-W-LA). The same completion's
	// dispatches are held through their own dispatch barriers (act-dispatch/, child-dispatch/, ...).
	prefixMarker = "marker/"
)

// MarkerKey holds the workflow task that follows the completion recording a replicated marker.
func MarkerKey(markerEventID int64) string {
	return prefixMarker + strconv.FormatInt(markerEventID, 10)
}

func isSurfaceWorkflowTaskKey(k string) bool {
	return strings.HasPrefix(k, prefixMarker)
}

// WithHeaderOptions returns a copy of header carrying opts under HeaderKey, unless the header already
// mentions replication in any mode (an explicit choice, including an opt-out, is never overridden).
// ok=false: nothing changed.
func WithHeaderOptions(header *commonpb.Header, opts Options) (*commonpb.Header, bool) {
	if _, present := header.GetFields()[HeaderKey]; present {
		return header, false
	}
	fields := make(map[string]*commonpb.Payload, len(header.GetFields())+1)
	for k, v := range header.GetFields() {
		fields[k] = v
	}
	o := opts
	o.Mode = modeSync
	o.FailDispatchAfterMs = 0
	fields[HeaderKey] = NewHeaderPayload(o)
	return &commonpb.Header{Fields: fields}, true
}

// OptionsForMode returns header Options for an OnUnavailable mode (FAIL unless ASYNC).
func OptionsForMode(mode enumsspb.SyncReplicationOnUnavailable) Options {
	if mode == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
		return Options{Mode: modeSync, OnUnavailable: "async"}
	}
	return Options{Mode: modeSync, OnUnavailable: "fail"}
}
