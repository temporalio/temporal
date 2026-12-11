package tdbg

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/urfave/cli/v2"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	flowcontrolspb "go.temporal.io/server/api/flowcontrol/v1"
	"google.golang.org/grpc"
)

type (
	flowControlTestClient struct {
		adminservice.AdminServiceClient
		describeConcurrencyLimiterFn func(request *adminservice.DescribeConcurrencyLimiterRequest) (*adminservice.DescribeConcurrencyLimiterResponse, error)
		releaseConcurrencySlotsFn    func(request *adminservice.ReleaseConcurrencySlotsRequest) (*adminservice.ReleaseConcurrencySlotsResponse, error)
	}

	flowControlCommandTestSuite struct {
		*require.Assertions
		suite.Suite
		client *flowControlTestClient
		app    *cli.App
		output bytes.Buffer
	}
)

func (t *flowControlTestClient) AdminClient(*cli.Context) adminservice.AdminServiceClient {
	return t
}

func (t *flowControlTestClient) WorkflowClient(*cli.Context) workflowservice.WorkflowServiceClient {
	panic("unimplemented")
}

func (t *flowControlTestClient) DescribeConcurrencyLimiter(_ context.Context, request *adminservice.DescribeConcurrencyLimiterRequest, _ ...grpc.CallOption) (*adminservice.DescribeConcurrencyLimiterResponse, error) {
	return t.describeConcurrencyLimiterFn(request)
}

func (t *flowControlTestClient) ReleaseConcurrencySlots(_ context.Context, request *adminservice.ReleaseConcurrencySlotsRequest, _ ...grpc.CallOption) (*adminservice.ReleaseConcurrencySlotsResponse, error) {
	return t.releaseConcurrencySlotsFn(request)
}

func TestFlowControlCommandSuite(t *testing.T) {
	suite.Run(t, new(flowControlCommandTestSuite))
}

func (s *flowControlCommandTestSuite) SetupTest() {
	s.Assertions = require.New(s.T())
	s.output.Reset()
	s.client = &flowControlTestClient{}
	s.app = NewCliApp(func(params *Params) {
		params.ClientFactory = s.client
		params.Writer = &s.output
	})
	s.app.ExitErrHandler = func(context *cli.Context, err error) {}
}

func limiterState(available int32, slots ...*flowcontrolspb.ConcurrencyLimiterDescription_Slot) *adminservice.DescribeConcurrencyLimiterResponse {
	return &adminservice.DescribeConcurrencyLimiterResponse{Limiter: &flowcontrolspb.ConcurrencyLimiterDescription{
		Config:         &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 3},
		ConfigVersion:  1,
		TotalSlots:     3,
		AvailableSlots: available,
		Slots:          slots,
	}}
}

func (s *flowControlCommandTestSuite) TestDescribeConcurrencyLimiter() {
	var got *adminservice.DescribeConcurrencyLimiterRequest
	s.client.describeConcurrencyLimiterFn = func(request *adminservice.DescribeConcurrencyLimiterRequest) (*adminservice.DescribeConcurrencyLimiterResponse, error) {
		got = request
		return limiterState(2, &flowcontrolspb.ConcurrencyLimiterDescription_Slot{
			SlotId:    "slot-a",
			Committed: true,
			Owner: &flowcontrolspb.SlotOwner{
				BusinessId: "owner-wf", RunId: "owner-run", ScheduledEventId: 5,
				Kind: enumsspb.SLOT_OWNER_KIND_WORKFLOW_ACTIVITY,
			},
		}), nil
	}

	s.NoError(s.app.Run([]string{"tdbg", "-n", "my-ns", "flow-control", "describe-concurrency-limiter", "--key", "my-limiter"}))
	s.Equal("my-ns", got.GetNamespace())
	s.Equal("my-limiter", got.GetKey())
	out := s.output.String()
	s.Contains(out, "slot-a")
	s.Contains(out, "owner-wf")
	s.Regexp(`"availableSlots":\s+2`, out)
}

func (s *flowControlCommandTestSuite) TestReleaseConcurrencySlots() {
	describes := []*adminservice.DescribeConcurrencyLimiterResponse{
		limiterState(0,
			&flowcontrolspb.ConcurrencyLimiterDescription_Slot{SlotId: "leaked", Committed: true},
			&flowcontrolspb.ConcurrencyLimiterDescription_Slot{SlotId: "reserved"},
		),
		limiterState(1, &flowcontrolspb.ConcurrencyLimiterDescription_Slot{SlotId: "reserved"}),
	}
	describeCalls := 0
	s.client.describeConcurrencyLimiterFn = func(*adminservice.DescribeConcurrencyLimiterRequest) (*adminservice.DescribeConcurrencyLimiterResponse, error) {
		describeCalls++
		return describes[describeCalls-1], nil
	}
	var got *adminservice.ReleaseConcurrencySlotsRequest
	s.client.releaseConcurrencySlotsFn = func(request *adminservice.ReleaseConcurrencySlotsRequest) (*adminservice.ReleaseConcurrencySlotsResponse, error) {
		got = request
		return &adminservice.ReleaseConcurrencySlotsResponse{AvailableSlots: 1}, nil
	}

	s.NoError(s.app.Run([]string{"tdbg", "-n", "my-ns", "--yes", "fc", "release-concurrency-slots",
		"--key", "my-limiter", "--slot-id", "leaked", "--slot-id", "reserved"}))
	s.Equal("my-ns", got.GetNamespace())
	s.Equal("my-limiter", got.GetKey())
	s.Equal([]string{"leaked", "reserved"}, got.GetSlotIds())

	// describes before and after, and warns about the slot that release won't free
	s.Equal(2, describeCalls)
	out := s.output.String()
	s.Contains(out, "not committed and will not be released: reserved")
	s.Less(strings.Index(out, "before release"), strings.Index(out, "Released. Available slots: 1"))
	s.Less(strings.Index(out, "Released."), strings.Index(out, "after release"))
}

func (s *flowControlCommandTestSuite) TestReleaseConcurrencySlots_DescribeFails() {
	// describe failing (e.g. a lock timeout on a hot limiter) must not block the release
	s.client.describeConcurrencyLimiterFn = func(*adminservice.DescribeConcurrencyLimiterRequest) (*adminservice.DescribeConcurrencyLimiterResponse, error) {
		return nil, errors.New("deadline exceeded")
	}
	var got *adminservice.ReleaseConcurrencySlotsRequest
	s.client.releaseConcurrencySlotsFn = func(request *adminservice.ReleaseConcurrencySlotsRequest) (*adminservice.ReleaseConcurrencySlotsResponse, error) {
		got = request
		return &adminservice.ReleaseConcurrencySlotsResponse{AvailableSlots: 1}, nil
	}

	s.NoError(s.app.Run([]string{"tdbg", "-n", "my-ns", "--yes", "fc", "release-concurrency-slots",
		"--key", "my-limiter", "--slot-id", "leaked"}))
	s.Equal([]string{"leaked"}, got.GetSlotIds())
	out := s.output.String()
	s.Contains(out, "continuing without current limiter state")
	s.Contains(out, "Released. Available slots: 1")
	s.NotContains(out, "before release")
}

func TestDescribeSlotsForPrompt(t *testing.T) {
	slots := []*flowcontrolspb.ConcurrencyLimiterDescription_Slot{
		{
			SlotId:    "activity",
			Committed: true,
			Owner: &flowcontrolspb.SlotOwner{
				BusinessId: "wf", RunId: "run", ScheduledEventId: 5, Kind: enumsspb.SLOT_OWNER_KIND_WORKFLOW_ACTIVITY,
			},
		},
		{
			SlotId:    "saa",
			Committed: true,
			Owner: &flowcontrolspb.SlotOwner{
				BusinessId: "act", RunId: "act-run", Kind: enumsspb.SLOT_OWNER_KIND_STANDALONE_ACTIVITY,
			},
		},
		{SlotId: "unowned", Committed: true},
	}
	require.Equal(t,
		"  activity (workflow activity: workflow wf, run run, scheduled event 5)\n"+
			"  saa (standalone activity: activity act, run act-run)\n"+
			"  unowned\n"+
			"  missing",
		describeSlotsForPrompt(slots, []string{"activity", "saa", "unowned", "missing"}))
}
