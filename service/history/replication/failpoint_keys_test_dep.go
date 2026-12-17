//go:build test_dep

package replication

import (
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	testonlyfailpoint "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

var (
	HistoryReplicationTaskInterceptor     = testonlyfailpoint.NewValueKey[func(*replicationspb.ReplicationTask, func() error) error]("history.replication.task_interceptor", "Intercept execution of a history replication task.")
	HistoryReplicationDLQWriteInterceptor = testonlyfailpoint.NewValueKey[func(*persistencespb.ReplicationTaskInfo, func() error) error]("history.replication.dlq_write_interceptor", "Intercept a write to the history replication DLQ.")
)
