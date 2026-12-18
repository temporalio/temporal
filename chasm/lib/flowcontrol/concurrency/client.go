package concurrency

import (
	"context"
	"slices"

	"go.temporal.io/api/serviceerror"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/streambatcher"
	"google.golang.org/grpc"
)

type clientBatchKey struct {
	namespaceID string
	key         string
}

type clientBatchItem struct {
	ctx context.Context
	req *fcpb.ConcurrencyServiceBatchRequest
}

type clientBatchResult struct {
	res *fcpb.ConcurrencyServiceBatchResponse
	err error
}

// HintHandler is called with the limiter state (generation and available slots) from a Batch response. RunID is the limiter run that produced the state.
type HintHandler func(namespaceID, key string, generation int64, availableSlots int32, runID string)

// BatchingClient batches calls to ConcurrencyService.Batch by limiter.
//
// Limiter state in Batch responses is passed to the HintHandler once per rpc, before any caller
// receives its result, so callers see the updated state as soon as their call returns. The
// responses returned to callers contain only their own results, plus the limiter run id.
type BatchingClient struct {
	fcpb.ConcurrencyServiceClient

	hintHandler HintHandler
	batchers    *streambatcher.KeyedBatcher[clientBatchKey, clientBatchItem, clientBatchResult]
}

// NewBatchingClient returns a BatchingClient. hintHandler may be nil.
func NewBatchingClient(
	client fcpb.ConcurrencyServiceClient,
	opts streambatcher.BatcherOptions,
	timeSource clock.TimeSource,
	hintHandler HintHandler,
) *BatchingClient {
	c := &BatchingClient{ConcurrencyServiceClient: client, hintHandler: hintHandler}
	c.batchers = streambatcher.NewKeyedBatcherWithPerItemResults(c.applyBatch, opts, timeSource)
	return c
}

func (c *BatchingClient) Batch(
	ctx context.Context,
	req *fcpb.ConcurrencyServiceBatchRequest,
	opts ...grpc.CallOption,
) (*fcpb.ConcurrencyServiceBatchResponse, error) {
	if len(opts) > 0 {
		res, err := c.ConcurrencyServiceClient.Batch(ctx, req, opts...)
		if err != nil {
			return nil, err
		} else if res == nil {
			return nil, serviceerror.NewInternal("nil response")
		}
		c.reportHint(req.GetNamespaceId(), req.GetKey(), res)
		return &fcpb.ConcurrencyServiceBatchResponse{
			ReserveSuccess: res.ReserveSuccess,
			CommitSuccess:  res.CommitSuccess,
			RunId:          res.GetRunId(),
		}, nil
	}
	res, err := c.batchers.Add(ctx, clientBatchKey{
		namespaceID: req.GetNamespaceId(),
		key:         req.GetKey(),
	}, clientBatchItem{ctx: ctx, req: req})
	if err != nil {
		return nil, err
	}
	if res.res == nil && res.err == nil {
		res.err = serviceerror.NewInternal("nil response")
	}
	return res.res, res.err
}

func (c *BatchingClient) applyBatch(key clientBatchKey, items []clientBatchItem) []clientBatchResult {
	var reserveCount, cancelCount, commitCount, releaseCount int
	var runID string
	var configItem *clientBatchItem
	for i := range items {
		item := &items[i]
		reserveCount += len(item.req.GetReserveSlots())
		cancelCount += len(item.req.GetCancelReservationSlots())
		commitCount += len(item.req.GetCommitSlots())
		releaseCount += len(item.req.GetReleaseSlots())
		if runID == "" {
			runID = item.req.GetRunId()
		}
		if item.req.GetConfigUpdate() != nil &&
			(configItem == nil || item.req.GetConfigUpdateVersion() > configItem.req.GetConfigUpdateVersion()) {
			configItem = item
		}
	}

	req := &fcpb.ConcurrencyServiceBatchRequest{
		NamespaceId: key.namespaceID,
		Key:         key.key,
		RunId:       runID,
	}
	if reserveCount > 0 {
		req.ReserveSlots = make([]string, 0, reserveCount)
		req.ReserveSlotOwners = make([]*taskqueuespb.SlotOwner, 0, reserveCount)
	}
	if cancelCount > 0 {
		req.CancelReservationSlots = make([]string, 0, cancelCount)
	}
	if commitCount > 0 {
		req.CommitSlots = make([]string, 0, commitCount)
	}
	if releaseCount > 0 {
		req.ReleaseSlots = make([]string, 0, releaseCount)
	}
	if configItem != nil {
		req.ConfigUpdate = configItem.req.GetConfigUpdate()
		req.ConfigUpdateVersion = configItem.req.GetConfigUpdateVersion()
	}
	for _, item := range items {
		// TODO(fc): if this item's context is already canceled, then we should omit its
		// Reserve/Commit requests, since the client won't get the response and they'll
		// just time out. Cancel/Release are still worth doing for canceled clients.
		// Owners pair with reserve_slots by index. Drop extra owners and pad with empty ones
		// (which the server ignores) to keep the next item's owners lined up with its slots.
		slots := item.req.GetReserveSlots()
		owners := item.req.GetReserveSlotOwners()
		owners = owners[:min(len(owners), len(slots))]       // drop
		owners = slices.Grow(owners, len(slots)-len(owners)) // pad
		for len(owners) < len(slots) {
			owners = append(owners, &taskqueuespb.SlotOwner{})
		}
		req.ReserveSlots = append(req.ReserveSlots, slots...)
		req.ReserveSlotOwners = append(req.ReserveSlotOwners, owners...)
		req.CancelReservationSlots = append(req.CancelReservationSlots, item.req.GetCancelReservationSlots()...)
		req.CommitSlots = append(req.CommitSlots, item.req.GetCommitSlots()...)
		req.ReleaseSlots = append(req.ReleaseSlots, item.req.GetReleaseSlots()...)
	}

	ctx, cancel := contextutil.WithLatestDeadline(func(yield func(context.Context) bool) {
		for _, it := range items {
			if !yield(it.ctx) {
				return
			}
		}
	})
	defer cancel()
	res, err := c.ConcurrencyServiceClient.Batch(ctx, req)
	if err == nil && (res == nil || len(res.ReserveSuccess) != reserveCount || len(res.CommitSuccess) != commitCount) {
		err = serviceerror.NewInternal("invalid concurrency batch response")
	}
	if err != nil {
		return slices.Repeat([]clientBatchResult{{err: err}}, len(items))
	}

	// Report state once for the whole batch, before any caller sees its result.
	c.reportHint(key.namespaceID, key.key, res)

	results := make([]clientBatchResult, len(items))
	reserveOff := 0
	commitOff := 0
	for i, item := range items {
		reserveLen := len(item.req.GetReserveSlots())
		commitLen := len(item.req.GetCommitSlots())
		results[i].res = &fcpb.ConcurrencyServiceBatchResponse{
			ReserveSuccess: res.ReserveSuccess[reserveOff : reserveOff+reserveLen],
			CommitSuccess:  res.CommitSuccess[commitOff : commitOff+commitLen],
			RunId:          res.GetRunId(),
		}
		reserveOff += reserveLen
		commitOff += commitLen
	}
	return results
}

func (c *BatchingClient) reportHint(namespaceID, key string, res *fcpb.ConcurrencyServiceBatchResponse) {
	// no run id means the limiter doesn't exist, so there's no state to report
	if c.hintHandler != nil && res.GetRunId() != "" {
		c.hintHandler(namespaceID, key, res.GetGeneration(), res.GetAvailableSlotsHint(), res.GetRunId())
	}
}
