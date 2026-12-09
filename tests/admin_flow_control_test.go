package tests

import (
	"testing"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
)

type AdminFlowControlSuite struct {
	parallelsuite.Suite[*AdminFlowControlSuite]
}

func TestAdminFlowControlSuite(t *testing.T) {
	parallelsuite.Run(t, &AdminFlowControlSuite{})
}

// TestMissingLimiter checks that the admin flow control RPCs reach the history concurrency
// handler. A missing limiter must return NotFound, and release must not create the limiter.
func (s *AdminFlowControlSuite) TestMissingLimiter() {
	env := testcore.NewEnv(s.T())
	tv := testvars.New(s.T())
	ctx := s.Context()
	key := tv.Any().String()

	_, err := env.AdminClient().DescribeConcurrencyLimiter(ctx, &adminservice.DescribeConcurrencyLimiterRequest{
		Namespace: env.Namespace().String(),
		Key:       key,
	})
	s.ErrorAs(err, new(*serviceerror.NotFound))

	_, err = env.AdminClient().ReleaseConcurrencySlots(ctx, &adminservice.ReleaseConcurrencySlotsRequest{
		Namespace: env.Namespace().String(),
		Key:       key,
		SlotIds:   []string{"leaked"},
	})
	s.ErrorAs(err, new(*serviceerror.NotFound))

	_, err = env.AdminClient().DescribeConcurrencyLimiter(ctx, &adminservice.DescribeConcurrencyLimiterRequest{
		Namespace: env.Namespace().String(),
		Key:       key,
	})
	s.ErrorAs(err, new(*serviceerror.NotFound))
}
