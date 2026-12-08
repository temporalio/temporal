package inner

import "go.temporal.io/testx/failpoint"

var key failpoint.Switch

func unguardedInsideFailpointPackage(r *failpoint.Registry) bool {
	return key.Trip(r)
}
