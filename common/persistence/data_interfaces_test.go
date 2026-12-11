package persistence_test

import (
	"testing"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/parallelsuite"
)

type dataInterfacesSuite struct {
	parallelsuite.Suite[*dataInterfacesSuite]
}

func TestDataInterfacesSuite(t *testing.T) {
	parallelsuite.Run(t, &dataInterfacesSuite{})
}

func (s *dataInterfacesSuite) TestRequestScope() {
	for _, tc := range []struct {
		name    string
		request persistence.ScopedRequest
		want    persistence.RequestScope
	}{
		{"workflow request", &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns", ShardID: 7}, persistence.RequestScope{NamespaceID: "ns", ShardID: 7}},
		{"namespace-less request has none", &persistence.GetClusterMembersRequest{}, persistence.RequestScope{}},
		{"get namespace by ID", &persistence.GetNamespaceRequest{ID: "ns"}, persistence.RequestScope{NamespaceID: "ns"}},
		{"get namespace by name has no ID", &persistence.GetNamespaceRequest{Name: "name"}, persistence.RequestScope{}},
		{"delete namespace by name has no ID", &persistence.DeleteNamespaceByNameRequest{Name: "name"}, persistence.RequestScope{}},
		{
			"replication task to DLQ uses the task",
			&persistence.PutReplicationTaskToDLQRequest{TaskInfo: &persistencespb.ReplicationTaskInfo{NamespaceId: "ns"}},
			persistence.RequestScope{NamespaceID: "ns"},
		},
		{"delete task queue without task queue", &persistence.DeleteTaskQueueRequest{}, persistence.RequestScope{}},
	} {
		s.Run(tc.name, func(s *dataInterfacesSuite) {
			s.Equal(tc.want, tc.request.RequestScope())
		})
	}
}
