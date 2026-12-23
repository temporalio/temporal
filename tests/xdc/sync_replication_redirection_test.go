package xdc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/tests/testcore"
)

// SyncReplicationRedirectionTestSuite runs with frontend DC redirection: a sync start sent to the
// NON-active cluster is forwarded, and the replication status header must come back with it.
type SyncReplicationRedirectionTestSuite struct {
	SyncReplicationTestSuite
}

func TestSyncReplicationRedirectionTestSuite(t *testing.T) {
	t.Parallel()
	s := &SyncReplicationRedirectionTestSuite{}
	s.enableTransitionHistory = true
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableSyncReplication.Key():           true,
		dynamicconfig.SyncReplicationEnsureRPCTimeout.Key(): 2 * time.Second,
	}
	suite.Run(t, s)
}

func (s *SyncReplicationRedirectionTestSuite) SetupSuite() {
	s.setupSuite(testcore.WithDCRedirectionPolicy(config.DCRedirectionPolicy{Policy: "selected-apis-forwarding"}))
}

// SetupTest skips the embedded suite's tests: they run (without redirection) in
// TestSyncReplicationTestSuite; this suite only runs the forwarding cases.
func (s *SyncReplicationRedirectionTestSuite) SetupTest() {
	if !strings.Contains(s.T().Name(), "/TestForwarded") {
		s.T().Skip("runs in TestSyncReplicationTestSuite")
	}
	s.setupTest()
}

func (s *SyncReplicationRedirectionTestSuite) TestForwardedSyncStartCarriesStatus() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-forwarded-" + uuid.NewString()

	// Cluster 1 is passive: its frontend forwards the start to cluster 0.
	r := s.syncStart(ctx, 1, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status, "the forwarded call must carry the replication status header")
	s.requireConfirmedSafe(ctx, ns.ID, wfID, r.runID)

	sws := s.syncSignalWithStart(ctx, 1, ns.Name, "sync-forwarded-sws-"+uuid.NewString(), uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(sws.err)
	s.Equal(commonsr.StatusConfirmed, sws.status, "forwarded SignalWithStart carries the status header")

	// And the async-fallback status too.
	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationPassiveHealthy, false)()
	a := s.syncStart(ctx, 1, ns.Name, "sync-forwarded-async-"+uuid.NewString(), uuid.NewString(), tq, "async", 2000)
	s.Require().NoError(a.err)
	s.Equal(commonsr.StatusAsyncFallback, a.status)
}
