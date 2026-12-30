package inner

import (
	"context"

	"go.temporal.io/testx/failpoint"
)

var key failpoint.Switch

func unguardedInsideFailpointPackage(r *failpoint.Registry) bool {
	return key.Trip(context.Background(), r)
}

func declareInSubpackage() {
	failpoint.NewSwitch("inner.switch", "subpackage declaration") // want `declare failpoint keys at package level`
}
