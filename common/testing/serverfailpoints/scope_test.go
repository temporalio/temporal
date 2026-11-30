package serverfailpoints_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/serverfailpoints"
	"go.temporal.io/testx/failpoint"
)

func TestScope(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   namespace.ID
		ns   namespace.Name
		want failpoint.Scope
	}{
		{name: "both", id: "id-1", ns: "ns-1", want: failpoint.Scope{
			serverfailpoints.NamespaceID.Is("id-1"), serverfailpoints.Namespace.Is("ns-1")}},
		{name: "ID only", id: "id-1", want: failpoint.Scope{serverfailpoints.NamespaceID.Is("id-1")}},
		{name: "name only", ns: "ns-1", want: failpoint.Scope{serverfailpoints.Namespace.Is("ns-1")}},
		{name: "neither", want: failpoint.Scope{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, serverfailpoints.Scope(tc.id, tc.ns))
		})
	}
}
