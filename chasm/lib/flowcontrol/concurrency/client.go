package concurrency

import (
	"context"
	"slices"

	"go.temporal.io/api/serviceerror"
	flowcontrolspb "go.temporal.io/server/api/flowcontrol/v1"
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

// HintHandler is called with the limiter state (generation and available slots) from a Batch response.
type HintHandler func(namespaceID, key string, generation int64, availableSlots int32)

// BatchingClient batches calls to ConcurrencyService.Batch by limiter.
//
// Limiter state in Batch responses is passed to the HintHandler once per rpc, before any caller
// receives its result, so callers see the updated state as soon as their call returns. The
// responses returned to callers contain only their own results.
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
	var hasOwners bool
	var configItem *clientBatchItem
	for i := range items {
		item := &items[i]
		reserveCount += len(item.req.GetReserveSlots())
		hasOwners = hasOwners || len(item.req.GetReserveSlotOwners()) > 0
		cancelCount += len(item.req.GetCancelReservationSlots())
		commitCount += len(item.req.GetCommitSlots())
		releaseCount += len(item.req.GetReleaseSlots())
		if item.req.GetConfigUpdate() != nil &&
			(configItem == nil || item.req.GetConfigUpdateVersion() > configItem.req.GetConfigUpdateVersion()) {
			configItem = item
		}
	}

	req := &fcpb.ConcurrencyServiceBatchRequest{
		NamespaceId: key.namespaceID,
		Key:         key.key,
	}
	if reserveCount > 0 {
		req.ReserveSlots = make([]string, 0, reserveCount)
	}
	if hasOwners {
		req.ReserveSlotOwners = make([]*flowcontrolspb.SlotOwner, 0, reserveCount)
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
		req.ReserveSlots = append(req.ReserveSlots, item.req.GetReserveSlots()...)
		if hasOwners {
			req.ReserveSlotOwners = appendReserveOwners(req.ReserveSlotOwners, item.req)
		}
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
		}
		reserveOff += reserveLen
		commitOff += commitLen
	}
	return results
}

// appendReserveOwners appends one owner per reserve slot in req. Owners pair with reserve_slots
// by index, so slots without an owner get an empty one to keep merged lists aligned; the server
// ignores empty owners.
func appendReserveOwners(dst []*flowcontrolspb.SlotOwner, req *fcpb.ConcurrencyServiceBatchRequest) []*flowcontrolspb.SlotOwner {
	owners := req.GetReserveSlotOwners()
	for j := range req.GetReserveSlots() {
		if j < len(owners) && owners[j] != nil {
			dst = append(dst, owners[j])
		} else {
			dst = append(dst, &flowcontrolspb.SlotOwner{})
		}
	}
	return dst
}

func (c *BatchingClient) reportHint(namespaceID, key string, res *fcpb.ConcurrencyServiceBatchResponse) {
	if c.hintHandler != nil {
		c.hintHandler(namespaceID, key, res.GetGeneration(), res.GetAvailableSlotsHint())
	}
}
