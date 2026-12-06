package historydlq

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	commonspb "go.temporal.io/server/api/common/v1"
	"go.temporal.io/server/chasm"
)

func metadataFixture(t *testing.T) (*Segment, *chasm.MockMutableContext, SegmentRef, []int64) {
	t.Helper()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	var refs []int64
	for range 2 {
		result, err := segment.Append(ctx, req)
		require.NoError(t, err)
		refs = append(refs, result.MessageID)
	}
	return segment, ctx, testSegmentRef(ctx), refs
}

func TestSegmentListMetadataOnly(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"existing", "deleted", "empty", "corrupt child"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			segment, ctx, ref, refs := metadataFixture(t)
			for key, field := range segment.Entries {
				field.Get(ctx).Blob = nil
				if key == refs[0] {
					switch name {
					case "corrupt child":
						segment.Entries[key] = chasm.Field[*commonspb.HistoryTask]{}
					case "existing", "deleted", "empty":
					default:
						t.Fatalf("unknown test case: %s", name)
					}
				}
			}
			switch name {
			case "deleted":
				require.NoError(t, segment.DeleteEntry(ctx, ref, refs[0]))
				refs = refs[1:]
			case "empty":
				clear(segment.Entries)
				refs = nil
			case "existing", "corrupt child":
			default:
				t.Fatalf("unknown test case: %s", name)
			}
			got, err := segment.ListEntries(ctx, ListEntriesRequest{Segment: ref, PageSize: 10, InclusiveMaxMessageID: math.MaxInt64})
			require.NoError(t, err)
			require.Equal(t, EntryPage{MessageIDs: refs}, got)
		})
	}
}

func TestSegmentSummary(t *testing.T) {
	t.Parallel()
	for _, remaining := range []int{0, 1, 2} {
		t.Run(string(rune('0'+remaining)), func(t *testing.T) {
			t.Parallel()
			segment, ctx, ref, refs := metadataFixture(t)
			for _, r := range refs[remaining:] {
				require.NoError(t, segment.DeleteEntry(ctx, ref, r))
			}
			want := SegmentStats{PendingCount: int64(remaining)}
			if remaining > 0 {
				want.LastMessageID = refs[remaining-1]
			}
			got, err := segment.DescribeSegment(ctx, ref)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestSegmentListEntriesPages(t *testing.T) {
	t.Parallel()
	segment, ctx, ref, refs := metadataFixture(t)
	req := ListEntriesRequest{Segment: ref, PageSize: 1, InclusiveMaxMessageID: refs[1]}
	first, err := segment.ListEntries(ctx, req)
	require.NoError(t, err)
	require.Equal(t, refs[:1], first.MessageIDs)
	require.True(t, first.HasMore)
	newEntry, err := segment.Append(ctx, testEnqueueRequest())
	require.NoError(t, err)

	req.AfterMessageID = first.MessageIDs[0]
	req.PageSize = 10
	second, err := segment.ListEntries(ctx, req)
	require.NoError(t, err)
	require.Equal(t, EntryPage{MessageIDs: refs[1:]}, second)

	req.InclusiveMaxMessageID = refs[0] - 1
	empty, err := segment.ListEntries(ctx, req)
	require.NoError(t, err)
	require.Equal(t, EntryPage{}, empty)

	req.InclusiveMaxMessageID = newEntry.MessageID
	widerPage, err := segment.ListEntries(ctx, req)
	require.NoError(t, err)
	require.Equal(t, EntryPage{MessageIDs: []int64{refs[1], newEntry.MessageID}}, widerPage)
}

func TestSegmentListEntriesRejectsInvalidRequest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*ListEntriesRequest)
	}{
		{"wrong queue", func(req *ListEntriesRequest) { req.Segment.Queue.SourceCluster = "other-source" }},
		{"wrong business ID", func(req *ListEntriesRequest) { req.Segment.BusinessID = "other-business" }},
		{"wrong run ID", func(req *ListEntriesRequest) { req.Segment.RunID = "other-run" }},
		{"missing business ID", func(req *ListEntriesRequest) { req.Segment.BusinessID = "" }},
		{"missing run ID", func(req *ListEntriesRequest) { req.Segment.RunID = "" }},
		{"negative bound", func(req *ListEntriesRequest) { req.InclusiveMaxMessageID = -1 }},
		{"negative after ID", func(req *ListEntriesRequest) { req.AfterMessageID = -1 }},
		{"zero page size", func(req *ListEntriesRequest) { req.PageSize = 0 }},
		{"negative page size", func(req *ListEntriesRequest) { req.PageSize = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			segment, ctx, ref, _ := metadataFixture(t)
			req := ListEntriesRequest{Segment: ref, PageSize: 1, InclusiveMaxMessageID: math.MaxInt64}
			tc.change(&req)
			page, err := segment.ListEntries(ctx, req)
			switch tc.name {
			case "wrong queue":
				require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
			case "wrong business ID", "wrong run ID":
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
			default:
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			}
			require.Equal(t, EntryPage{}, page)
		})
	}
}

func TestSegmentSummaryDropsDeletedMaximum(t *testing.T) {
	t.Parallel()
	segment, ctx, ref, refs := metadataFixture(t)
	for _, field := range segment.Entries {
		field.Get(ctx).Blob = nil
	}
	stats, err := segment.DescribeSegment(ctx, ref)
	require.NoError(t, err)
	require.Equal(t, SegmentStats{PendingCount: 2, LastMessageID: refs[1]}, stats)
	require.NoError(t, segment.DeleteEntry(ctx, ref, refs[1]))
	stats, err = segment.DescribeSegment(ctx, ref)
	require.NoError(t, err)
	require.Equal(t, SegmentStats{PendingCount: 1, LastMessageID: refs[0]}, stats)
}

func TestSegmentListEntriesSortedAndDistinct(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		pageSize int
	}{
		{name: "single entry pages", pageSize: 1},
		{name: "two entry pages", pageSize: 2},
		{name: "one page", pageSize: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
			ctx := newSegmentContext(&now)
			req := testEnqueueRequest()
			segment, err := NewSegment(ctx, req.Queue)
			require.NoError(t, err)

			var want []int64
			for range 4 {
				result, err := segment.Append(ctx, req)
				require.NoError(t, err)
				want = append(want, result.MessageID)
			}

			request := ListEntriesRequest{
				Segment:               testSegmentRef(ctx),
				InclusiveMaxMessageID: math.MaxInt64,
				PageSize:              tc.pageSize,
			}
			var got []int64
			for range len(want) {
				page, err := segment.ListEntries(ctx, request)
				require.NoError(t, err)
				got = append(got, page.MessageIDs...)
				if !page.HasMore {
					break
				}
				request.AfterMessageID = page.MessageIDs[len(page.MessageIDs)-1]
			}
			require.Equal(t, want, got)
		})
	}
}
