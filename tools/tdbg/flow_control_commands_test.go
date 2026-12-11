package tdbg_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	flowcontrolspb "go.temporal.io/server/api/flowcontrol/v1"
	"go.temporal.io/server/tools/tdbg"
	"go.temporal.io/server/tools/tdbg/tdbgtest"
	"google.golang.org/grpc"
)

type flowControlAdminClient struct {
	adminservice.AdminServiceClient

	describeResponses []*adminservice.DescribeConcurrencyLimiterResponse
	describeRequests  []*adminservice.DescribeConcurrencyLimiterRequest
	describeErr       error

	releaseResponse *adminservice.ReleaseConcurrencySlotsResponse
	releaseRequests []*adminservice.ReleaseConcurrencySlotsRequest
	releaseErr      error
}

func (c *flowControlAdminClient) DescribeConcurrencyLimiter(
	_ context.Context,
	req *adminservice.DescribeConcurrencyLimiterRequest,
	_ ...grpc.CallOption,
) (*adminservice.DescribeConcurrencyLimiterResponse, error) {
	c.describeRequests = append(c.describeRequests, req)
	if c.describeErr != nil {
		return nil, c.describeErr
	}
	// return responses in order, repeating the last one
	i := min(len(c.describeRequests), len(c.describeResponses)) - 1
	return c.describeResponses[i], nil
}

func (c *flowControlAdminClient) ReleaseConcurrencySlots(
	_ context.Context,
	req *adminservice.ReleaseConcurrencySlotsRequest,
	_ ...grpc.CallOption,
) (*adminservice.ReleaseConcurrencySlotsResponse, error) {
	c.releaseRequests = append(c.releaseRequests, req)
	if c.releaseErr != nil {
		return nil, c.releaseErr
	}
	return c.releaseResponse, nil
}

func runFlowControl(
	t *testing.T,
	admin adminservice.AdminServiceClient,
	args ...string,
) (stdoutStr string, err error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	app := tdbgtest.NewCliApp(func(params *tdbg.Params) {
		params.ClientFactory = migrateClientFactory{admin: admin}
		params.Writer = &stdout
		params.ErrWriter = &stderr
	})
	err = app.Run(append([]string{"tdbg"}, args...))
	return stdout.String(), err
}

func limiterState(available int32, slots ...*flowcontrolspb.ConcurrencyLimiterDescription_Slot) *adminservice.DescribeConcurrencyLimiterResponse {
	return &adminservice.DescribeConcurrencyLimiterResponse{Limiter: &flowcontrolspb.ConcurrencyLimiterDescription{
		Config:         &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 3},
		ConfigVersion:  1,
		AvailableSlots: available,
		Slots:          slots,
	}}
}

func TestAdminDescribeConcurrencyLimiter(t *testing.T) {
	admin := &flowControlAdminClient{
		describeResponses: []*adminservice.DescribeConcurrencyLimiterResponse{
			limiterState(2, &flowcontrolspb.ConcurrencyLimiterDescription_Slot{
				SlotId:    "slot-a",
				Committed: true,
				Owner: &flowcontrolspb.SlotOwner{
					BusinessId: "owner-wf", RunId: "owner-run", ScheduledEventId: 5,
					Kind: enumsspb.SLOT_OWNER_KIND_WORKFLOW_ACTIVITY,
				},
			}),
		},
	}

	stdout, err := runFlowControl(t, admin,
		"-n", "my-ns", "flow-control", "describe-concurrency-limiter", "--key", "my-limiter")
	require.NoError(t, err)
	require.Len(t, admin.describeRequests, 1)
	require.Equal(t, "my-ns", admin.describeRequests[0].GetNamespace())
	require.Equal(t, "my-limiter", admin.describeRequests[0].GetKey())
	require.Contains(t, stdout, "slot-a")
	require.Contains(t, stdout, "owner-wf")
	require.Regexp(t, `"scheduledEventId":\s+"5"`, stdout)
	require.Regexp(t, `"availableSlots":\s+2`, stdout)
}

func TestAdminDescribeConcurrencyLimiter_RequiresKey(t *testing.T) {
	admin := &flowControlAdminClient{}
	_, err := runFlowControl(t, admin, "-n", "my-ns", "fc", "describe-concurrency-limiter")
	require.Error(t, err)
	require.Empty(t, admin.describeRequests)
}

func TestAdminDescribeConcurrencyLimiter_Error(t *testing.T) {
	admin := &flowControlAdminClient{describeErr: errors.New("not found")}
	_, err := runFlowControl(t, admin,
		"-n", "my-ns", "fc", "describe-concurrency-limiter", "--key", "missing")
	require.ErrorContains(t, err, "unable to describe concurrency limiter")
}

func TestAdminReleaseConcurrencySlots(t *testing.T) {
	admin := &flowControlAdminClient{
		describeResponses: []*adminservice.DescribeConcurrencyLimiterResponse{
			limiterState(0,
				&flowcontrolspb.ConcurrencyLimiterDescription_Slot{SlotId: "leaked", Committed: true},
				&flowcontrolspb.ConcurrencyLimiterDescription_Slot{SlotId: "reserved"},
			),
			limiterState(1,
				&flowcontrolspb.ConcurrencyLimiterDescription_Slot{SlotId: "reserved"},
			),
		},
		releaseResponse: &adminservice.ReleaseConcurrencySlotsResponse{AvailableSlots: 1},
	}

	stdout, err := runFlowControl(t, admin,
		"-n", "my-ns", "--yes", "fc", "release-concurrency-slots",
		"--key", "my-limiter", "--slot-id", "leaked", "--slot-id", "reserved")
	require.NoError(t, err)

	require.Len(t, admin.releaseRequests, 1)
	require.Equal(t, "my-ns", admin.releaseRequests[0].GetNamespace())
	require.Equal(t, "my-limiter", admin.releaseRequests[0].GetKey())
	require.Equal(t, []string{"leaked", "reserved"}, admin.releaseRequests[0].GetSlotIds())

	// describes before and after
	require.Len(t, admin.describeRequests, 2)
	require.Contains(t, stdout, "not committed and will not be released: reserved")
	require.Less(t, strings.Index(stdout, "before release"), strings.Index(stdout, "Released. Available slots: 1"))
	require.Less(t, strings.Index(stdout, "Released."), strings.Index(stdout, "after release"))
}

func TestAdminReleaseConcurrencySlots_RequiresSlotID(t *testing.T) {
	admin := &flowControlAdminClient{}
	_, err := runFlowControl(t, admin,
		"-n", "my-ns", "--yes", "fc", "release-concurrency-slots", "--key", "my-limiter")
	require.Error(t, err)
	require.Empty(t, admin.releaseRequests)
}

func TestAdminReleaseConcurrencySlots_DescribeFails(t *testing.T) {
	// describe failing (e.g. lock timeout on a hot limiter) must not block the release
	admin := &flowControlAdminClient{
		describeErr:     errors.New("deadline exceeded"),
		releaseResponse: &adminservice.ReleaseConcurrencySlotsResponse{AvailableSlots: 1},
	}
	stdout, err := runFlowControl(t, admin,
		"-n", "my-ns", "--yes", "fc", "release-concurrency-slots",
		"--key", "my-limiter", "--slot-id", "leaked")
	require.NoError(t, err)
	require.Len(t, admin.releaseRequests, 1)
	require.Equal(t, []string{"leaked"}, admin.releaseRequests[0].GetSlotIds())
	require.Contains(t, stdout, "continuing without current limiter state")
	require.Contains(t, stdout, "Released. Available slots: 1")
	require.NotContains(t, stdout, "before release")
}

func TestAdminReleaseConcurrencySlots_ReleaseFails(t *testing.T) {
	admin := &flowControlAdminClient{
		describeResponses: []*adminservice.DescribeConcurrencyLimiterResponse{limiterState(0)},
		releaseErr:        errors.New("unavailable"),
	}
	_, err := runFlowControl(t, admin,
		"-n", "my-ns", "--yes", "fc", "release-concurrency-slots",
		"--key", "my-limiter", "--slot-id", "leaked")
	require.ErrorContains(t, err, "unable to release concurrency slots")
	require.Len(t, admin.describeRequests, 1)
}
