package failpointscope_test

import (
	"testing"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type scopeSuite struct {
	parallelsuite.Suite[*scopeSuite]
}

func TestScopeSuite(t *testing.T) {
	parallelsuite.Run(t, &scopeSuite{})
}

func (s *scopeSuite) TestScope() {
	for _, tc := range []struct {
		name string
		id   namespace.ID
		want failpoint.Scope
	}{
		{name: "known ID", id: "id-1", want: failpoint.Scope{failpointscope.NamespaceID.Is("id-1")}},
		{name: "empty ID"},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, failpointscope.NamespaceScope(tc.id))
		})
	}
}
