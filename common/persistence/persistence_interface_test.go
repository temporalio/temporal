package persistence_test

import (
	"testing"

	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/parallelsuite"
)

type persistenceInterfaceSuite struct {
	parallelsuite.Suite[*persistenceInterfaceSuite]
}

func TestPersistenceInterfaceSuite(t *testing.T) {
	parallelsuite.Run(t, &persistenceInterfaceSuite{})
}

func (s *persistenceInterfaceSuite) TestRequestScope() {
	for _, tc := range []struct {
		name    string
		request persistence.ScopedRequest
		want    persistence.RequestScope
	}{
		{"shard request", &persistence.InternalUpdateShardRequest{ShardID: 7}, persistence.RequestScope{ShardID: 7}},
		{
			"rename uses the update request's ID",
			&persistence.InternalRenameNamespaceRequest{
				InternalUpdateNamespaceRequest: &persistence.InternalUpdateNamespaceRequest{Id: "ns", Name: "new"},
				PreviousName:                   "old",
			},
			persistence.RequestScope{NamespaceID: "ns"},
		},
		{"rename without update request", &persistence.InternalRenameNamespaceRequest{PreviousName: "old"}, persistence.RequestScope{}},
	} {
		s.Run(tc.name, func(s *persistenceInterfaceSuite) {
			s.Equal(tc.want, tc.request.RequestScope())
		})
	}
}
