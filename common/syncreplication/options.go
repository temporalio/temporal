// Package syncreplication holds the wire contract of synchronous ("sync + hold") replication:
// the request header that asks for it and the error / status conventions callers rely on.
//
// Prototype transport: options travel in the existing Header of the request or command
// (key HeaderKey, json/plain payload). A first-class proto field replaces this after API review.
package syncreplication

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	serviceerrors "go.temporal.io/server/common/serviceerror"

	commonpb "go.temporal.io/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// HeaderKey is the reserved header key that carries Options.
	HeaderKey = "__temporal_replication"
	// ResponseStatusHeader is the gRPC response header the frontend sets on a sync start. The DC
	// redirection interceptor forwards it (interceptor.SyncReplicationStatusHeader, same value).
	ResponseStatusHeader = "temporal-replication-status"
	// CapabilityHeader is the GetSystemInfo response header that advertises sync replication support
	// (prototype stand-in for GetSystemInfoResponse.Capabilities.sync_replication; SURF-C-SDK1).
	CapabilityHeader = "temporal-capability-sync-replication"
	// StatusConfirmed and StatusAsyncFallback are the ResponseStatusHeader values.
	StatusConfirmed     = "confirmed"
	StatusAsyncFallback = "async_fallback"

	// UnavailablePrefix prefixes the FailedPrecondition message of a pre-commit rejection:
	// the request was not committed (definitely not started by THIS attempt).
	UnavailablePrefix = serviceerrors.SyncReplicationUnavailablePrefix
	// UnconfirmedPrefix prefixes the Unavailable message of a post-commit unconfirmed result:
	// the outcome is unknown; retry with the same request id to resolve it.
	UnconfirmedPrefix = serviceerrors.SyncReplicationUnconfirmedPrefix

	// ActivityUnavailableFailureType is the ApplicationFailure type of a replicated activity that was
	// never dispatched because the passive could not confirm its scheduling (OnUnavailable=FAIL).
	ActivityUnavailableFailureType = "ReplicationUnavailable"

	modeSync = "sync"
)

// Options is the decoded HeaderKey payload.
type Options struct {
	Mode          string `json:"mode"`
	OnUnavailable string `json:"onUnavailable"`
	TimeoutMs     int64  `json:"timeoutMs,omitempty"`
	// FailDispatchAfterMs (activities only, opt-in): fail an activity whose scheduling the passive has
	// not confirmed this long after scheduling. Zero (default): hold the dispatch until confirmation.
	FailDispatchAfterMs int64 `json:"failDispatchAfterMs,omitempty"`
}

// ErrInvalidOptions is returned (wrapped) for a malformed HeaderKey payload.
var ErrInvalidOptions = errors.New("invalid sync replication options")

// FromHeader decodes Options from a header. ok is false when the header does not ask for sync
// replication.
func FromHeader(header *commonpb.Header) (opts Options, ok bool, err error) {
	payload := header.GetFields()[HeaderKey]
	if payload == nil {
		return Options{}, false, nil
	}
	if err := json.Unmarshal(payload.GetData(), &opts); err != nil {
		return Options{}, false, fmt.Errorf("%w: %v", ErrInvalidOptions, err)
	}
	switch strings.ToLower(opts.Mode) {
	case modeSync:
	case "", "async":
		return opts, false, nil
	default:
		return Options{}, false, fmt.Errorf("%w: unknown mode %q", ErrInvalidOptions, opts.Mode)
	}
	switch strings.ToLower(opts.OnUnavailable) {
	case "", "fail", "async":
	default:
		return Options{}, false, fmt.Errorf("%w: unknown onUnavailable %q", ErrInvalidOptions, opts.OnUnavailable)
	}
	if opts.TimeoutMs < 0 || opts.FailDispatchAfterMs < 0 {
		return Options{}, false, fmt.Errorf("%w: negative timeoutMs/failDispatchAfterMs", ErrInvalidOptions)
	}
	return opts, true, nil
}

// HeaderFromJSON wraps a raw JSON Options value (the RequestHeaderName metadata, or the internal
// history-to-history metadata) as a header, so FromHeader decodes it.
func HeaderFromJSON(data []byte) *commonpb.Header {
	return &commonpb.Header{Fields: map[string]*commonpb.Payload{HeaderKey: {Data: data}}}
}

// NewHeaderPayload encodes Options as the HeaderKey payload (used by tests and tools).
func NewHeaderPayload(opts Options) *commonpb.Payload {
	if opts.Mode == "" {
		opts.Mode = modeSync
	}
	data, _ := json.Marshal(opts)
	return &commonpb.Payload{
		Metadata: map[string][]byte{"encoding": []byte("json/plain")},
		Data:     data,
	}
}

// OnUnavailableEnum maps the option to its persisted enum (FAIL is the default).
func (o Options) OnUnavailableEnum() enumsspb.SyncReplicationOnUnavailable {
	if strings.EqualFold(o.OnUnavailable, "async") {
		return enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC
	}
	return enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL
}

// Timeout returns the requested barrier timeout, or def when unset.
func (o Options) Timeout(def time.Duration) time.Duration {
	if o.TimeoutMs > 0 {
		return time.Duration(o.TimeoutMs) * time.Millisecond
	}
	return def
}

// NewUnavailableError is the pre-commit rejection (passive degraded, OnUnavailable=FAIL).
func NewUnavailableError(detail string) error {
	return serviceerrors.NewSyncReplicationUnavailable(detail)
}

// NewUnconfirmedError is the post-commit "outcome unknown" error (OnUnavailable=FAIL).
func NewUnconfirmedError(detail string) error {
	return serviceerrors.NewSyncReplicationUnconfirmed(detail)
}

// NotEnabledMarker follows UnavailablePrefix in the message of a fail-closed rejection (SURF-C-SDK1):
// sync replication does not apply to the namespace (feature off, or the namespace is not replicated
// to another cluster), so a FAIL-mode request is refused before anything is written.
const NotEnabledMarker = "NOT_ENABLED:"

// NewNotEnabledError is the definitive fail-closed rejection of a FAIL-mode request on a namespace
// where sync replication does not apply.
func NewNotEnabledError(what string) error {
	return NewUnavailableError(NotEnabledMarker + " sync replication is not enabled for " +
		"this namespace (feature off, or the namespace is not replicated to another cluster); the " + what +
		" was not applied. Use OnUnavailable=ASYNC to proceed without sync replication.")
}

// IsNotEnabledError reports whether err is a fail-closed NOT_ENABLED rejection.
func IsNotEnabledError(err error) bool {
	return IsUnavailableError(err) && strings.Contains(err.Error(), UnavailablePrefix+" "+NotEnabledMarker)
}

// IsUnavailableError reports whether err is a pre-commit rejection (typed; SRV-ERR).
func IsUnavailableError(err error) bool {
	_, ok := errors.AsType[*serviceerrors.SyncReplicationUnavailable](err)
	return ok
}

// IsUnconfirmedError reports whether err is a post-commit unconfirmed result (typed; SRV-ERR).
func IsUnconfirmedError(err error) bool {
	_, ok := errors.AsType[*serviceerrors.SyncReplicationUnconfirmed](err)
	return ok
}

// IsBusyError reports whether err is an in-flight "reject" of a replicated signal (typed; SRV-ERR).
func IsBusyError(err error) bool {
	return serviceerrors.IsSyncReplicationBusy(err)
}

// StatusHeaderValue maps a status enum to its response header value ("" when unset).
func StatusHeaderValue(s enumsspb.SyncReplicationStatus) string {
	switch s {
	case enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED:
		return StatusConfirmed
	case enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK:
		return StatusAsyncFallback
	default:
		return ""
	}
}

// FailDispatchAfter returns the opt-in fail-fast duration for an activity dispatch (zero = hold).
func (o Options) FailDispatchAfter() time.Duration {
	return time.Duration(o.FailDispatchAfterMs) * time.Millisecond
}

// OptionsFromInternal converts the internal (history-to-history) options to Options.
func OptionsFromInternal(o interface {
	GetOnUnavailable() enumsspb.SyncReplicationOnUnavailable
	GetTimeout() *durationpb.Duration
}) Options {
	opts := Options{Mode: modeSync, OnUnavailable: "fail"}
	if o.GetOnUnavailable() == enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC {
		opts.OnUnavailable = "async"
	}
	if d := o.GetTimeout(); d != nil {
		opts.TimeoutMs = d.AsDuration().Milliseconds()
	}
	return opts
}
