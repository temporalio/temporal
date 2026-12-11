package persistence_test

import (
	"testing"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/parallelsuite"
)

type requestScopeSuite struct {
	parallelsuite.Suite[*requestScopeSuite]
}

func TestRequestScopeSuite(t *testing.T) {
	parallelsuite.Run(t, &requestScopeSuite{})
}

func (s *requestScopeSuite) TestRequestScope() {
	for _, tc := range []struct {
		name    string
		request persistence.ScopedRequest
		want    persistence.RequestScope
	}{
		{"workflow request", &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns", ShardID: 7}, persistence.RequestScope{NamespaceID: "ns", ShardID: 7}},
		{"shard request", &persistence.InternalUpdateShardRequest{ShardID: 7}, persistence.RequestScope{ShardID: 7}},
		{"namespace-less request has none", &persistence.GetClusterMembersRequest{}, persistence.RequestScope{}},
		{
			"rename uses the update request's ID",
			&persistence.InternalRenameNamespaceRequest{
				InternalUpdateNamespaceRequest: &persistence.InternalUpdateNamespaceRequest{Id: "ns", Name: "new"},
				PreviousName:                   "old",
			},
			persistence.RequestScope{NamespaceID: "ns"},
		},
		{"rename without update request", &persistence.InternalRenameNamespaceRequest{PreviousName: "old"}, persistence.RequestScope{}},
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
		s.Run(tc.name, func(s *requestScopeSuite) {
			s.Equal(tc.want, tc.request.RequestScope())
		})
	}
}
