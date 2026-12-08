//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination interfaces_mock.go

package membership

import (
	"context"
	"errors"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/primitives"
)

// ErrUnknownService is thrown for a service that is not tracked by this instance
var ErrUnknownService = errors.New("service not tracked by Monitor")

// ErrInsufficientHosts is thrown when there are not enough hosts to serve the request
var ErrInsufficientHosts = serviceerror.NewUnavailable("Not enough hosts to serve the request")

// ErrListenerAlreadyExist is thrown on a duplicate AddListener call from the same listener
var ErrListenerAlreadyExist = errors.New("listener already exist for the service")

// ErrIncorrectAddressFormat is thrown on incorrect address format
var ErrIncorrectAddressFormat = errors.New("incorrect address format")

type (
	// ChangedEvent describes a change in membership
	ChangedEvent struct {
		HostsAdded   []HostInfo
		HostsRemoved []HostInfo
		HostsChanged []HostInfo
	}

	// Monitor provides membership information for all temporal services.
	// It can be used to query which member host of a service is responsible for serving a given key.
	Monitor interface {
		// Start causes this service to join the membership ring. Services
		// should not call Start until they are ready to receive requests from
		// other cluster members.
		Start()
		// EvictSelf evicts this member from the membership ring. After this method is
		// called, other members will discover that this node is no longer part of the
		// ring. This primitive is useful to carry out graceful host shutdown during deployments.
		// If called before this member has joined the ring (including concurrently with or
		// before Start), the member will never join. Implementations also evict when stopped,
		// but callers should evict and drain before they stop serving requests, so that peers
		// stop routing to this member while it can still serve them.
		EvictSelf() error
		// EvictSelfAt is similar to EvictSelf but causes the change to take effect on all
		// hosts at that absolute time (assuming it's in the future). If window is non-zero,
		// the change takes effect gradually: each key moves away from this host at a different
		// time between asOf and asOf+window. This process should stay alive for at least the
		// returned duration after calling this, so that all membership information can be
		// propagated correctly. The resolution of asOf and window is whole seconds.
		EvictSelfAt(asOf time.Time, window time.Duration) (time.Duration, error)
		// GetResolver returns the service resolver for a service in the cluster.
		GetResolver(service primitives.ServiceName) (ServiceResolver, error)
		// GetReachableMembers returns addresses of all members of the ring.
		GetReachableMembers() ([]string, error)
		// WaitUntilInitialized blocks until initialization is completed and returns the result
		// of initialization. The current implementation does log.Fatal if it can't initialize,
		// so currently this will never return non-nil, except for context cancel/timeout. A
		// future implementation might return more errors.
		WaitUntilInitialized(context.Context) error
		// SetDraining sets the draining state (synchronized through ringpop)
		SetDraining(draining bool) error
		// ApproximateMaxPropagationTime returns an approximate upper bound on propagation time
		// for updates to membership information. This is _not_ a guarantee! This value is only
		// provided to help with startup/shutdown timing as a best-effort.
		ApproximateMaxPropagationTime() time.Duration
	}

	// ServiceResolver provides membership information for a specific temporal service.
	// It can also be used to determine the placement of resources across hosts.
	ServiceResolver interface {
		// Lookup looks up the host that currently owns the resource identified by the given key.
		Lookup(key string) (HostInfo, error)
		// LookupN looks up n hosts that owns the resource identified by the given key, if n is
		// greater than total number of hosts, all hosts will be returned in some order.
		// The result of Lookup(key) must be equal to LookupN(key, n)[0] for any n, i.e.
		// LookupN must be an extension of Lookup.
		LookupN(key string, n int) []HostInfo
		// AddListener adds a listener which will get notified on the given channel whenever membership changes.
		AddListener(name string, notifyChannel chan<- *ChangedEvent) error
		// RemoveListener removes a listener for this service.
		RemoveListener(name string) error
		// MemberCount returns the number of known hosts running this service.
		MemberCount() int
		// AvailableMemberCount returns the number of hosts running this service that are accepting requests (not draining).
		AvailableMemberCount() int
		// Members returns all known hosts available for this service.
		Members() []HostInfo
		// AvailableMembers returns all hosts available for this service that are accepting requests (not draining).
		AvailableMembers() []HostInfo
		// RequestRefresh requests that the membership information be refreshed.
		RequestRefresh()
		// NextLookupChange returns the earliest time after now at which the result of
		// LookupN(key, n) may change without a ChangedEvent being sent to listeners (due to a
		// gradual membership change), or the zero time if there is none. Listeners that care
		// about ownership of specific keys should re-check them at that time. The result may
		// not actually change at that time, in which case the caller should call
		// NextLookupChange again.
		NextLookupChange(key string, n int) time.Time
	}

	// OwnershipHistory is an optional resolver capability for services with process-local state.
	// It reports the current owner and when it acquired the key, if that occurred after since.
	OwnershipHistory interface {
		LookupOwnershipChange(key string, since, now time.Time) (address string, changedAt time.Time)
	}

	HostInfoProvider interface {
		HostInfo() HostInfo
	}
)
