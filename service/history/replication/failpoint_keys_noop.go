//go:build !test_dep

package replication

import (
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	testonlyfailpoint "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

var (
	HistoryReplicationTaskInterceptor     testonlyfailpoint.ValueKey[func(*replicationspb.ReplicationTask, func() error) error]
	HistoryReplicationDLQWriteInterceptor testonlyfailpoint.ValueKey[func(*persistencespb.ReplicationTaskInfo, func() error) error]
)
