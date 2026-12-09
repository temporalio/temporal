package history

import (
	"context"
	"errors"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/cache"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/resource"
	"go.temporal.io/server/common/testing/testhooks"
	"golang.org/x/sync/singleflight"
)

const workflowTaskLeaseLookupTimeout = taskTimeout / 2

type workflowTaskLeaseLookup struct {
	matchingClient resource.MatchingRawClient
	timeSource     clock.TimeSource
	cache          cache.Cache
	inFlight       singleflight.Group
	testHooks      testhooks.TestHooks
}

// A zero deadline means the worker is missing or expired.
// A nonzero deadline means the lease must be checked again before timing out.
func (l *workflowTaskLeaseLookup) lookup(ctx context.Context, namespaceID, workerInstanceKey string) (time.Time, error) {
	key := namespaceID + "/" + workerInstanceKey
	if expiration, ok := l.cachedExpiration(key); ok {
		return expiration, nil
	}
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}

	result := l.inFlight.DoChan(key, func() (any, error) {
		// Another lookup may have filled the cache after our first check.
		if expiration, ok := l.cachedExpiration(key); ok {
			return expiration, nil
		}
		// A timed-out caller must not cancel the lookup for other waiting tasks.
		rpcCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), workflowTaskLeaseLookupTimeout)
		defer cancel()
		response, err := l.matchingClient.DescribeWorker(rpcCtx, &matchingservice.DescribeWorkerRequest{
			NamespaceId:            namespaceID,
			Request:                &workflowservice.DescribeWorkerRequest{WorkerInstanceKey: workerInstanceKey},
			CheckWorkflowTaskLease: true,
		})
		if err != nil {
			_, workerMissing := errors.AsType[*serviceerror.NotFound](err)
			_, namespaceMissing := errors.AsType[*serviceerror.NamespaceNotFound](err)
			if workerMissing || namespaceMissing {
				return time.Time{}, nil
			}
			return time.Time{}, err
		}
		if deadline := response.GetWorkerLeaseRecoveryDeadline(); deadline != nil {
			return deadline.AsTime(), nil
		}
		expiration := timestamp.TimeValue(response.GetWorkerLeaseExpiration())
		if !expiration.After(l.timeSource.Now()) {
			return time.Time{}, nil
		}
		if l.cache != nil {
			l.cache.Put(key, expiration)
		}
		return expiration, nil
	})
	testhooks.Call(l.testHooks, testhooks.HistoryWorkflowTaskLeaseLookupJoined, namespace.ID(namespaceID))
	select {
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	case reply := <-result:
		if reply.Err != nil {
			return time.Time{}, reply.Err
		}
		return reply.Val.(time.Time), nil
	}
}

func (l *workflowTaskLeaseLookup) cachedExpiration(key string) (time.Time, bool) {
	if l.cache == nil {
		return time.Time{}, false
	}
	expiration, ok := l.cache.Get(key).(time.Time)
	return expiration, ok && expiration.After(l.timeSource.Now())
}
