package persistence_test

import (
	"testing"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/parallelsuite"
)

type requestNamespaceSuite struct {
	parallelsuite.Suite[*requestNamespaceSuite]
}

func TestRequestNamespaceSuite(t *testing.T) {
	parallelsuite.Run(t, &requestNamespaceSuite{})
}

func (s *requestNamespaceSuite) TestRequestNamespace() {
	for _, tc := range []struct {
		name     string
		request  persistence.RequestNamespace
		wantID   string
		wantName string
	}{
		{"normal request", &persistence.GetWorkflowExecutionRequest{NamespaceID: "ns"}, "ns", ""},
		{"shard request has none", &persistence.InternalUpdateShardRequest{}, "", ""},
		{
			"rename carries the new name",
			&persistence.InternalRenameNamespaceRequest{
				InternalUpdateNamespaceRequest: &persistence.InternalUpdateNamespaceRequest{Id: "ns", Name: "new"},
				PreviousName:                   "old",
			},
			"ns", "new",
		},
		{"rename without update request", &persistence.InternalRenameNamespaceRequest{PreviousName: "old"}, "", ""},
		{"get namespace by ID", &persistence.GetNamespaceRequest{ID: "ns"}, "ns", ""},
		{"get namespace by name", &persistence.GetNamespaceRequest{Name: "name"}, "", "name"},
		{"delete namespace by name has no ID", &persistence.DeleteNamespaceByNameRequest{Name: "name"}, "", "name"},
		{
			"replication task to DLQ uses the task",
			&persistence.PutReplicationTaskToDLQRequest{TaskInfo: &persistencespb.ReplicationTaskInfo{NamespaceId: "ns"}},
			"ns", "",
		},
	} {
		s.Run(tc.name, func(s *requestNamespaceSuite) {
			s.Equal(tc.wantID, tc.request.RequestNamespaceID())
			s.Equal(tc.wantName, tc.request.RequestNamespaceName())
		})
	}
}
