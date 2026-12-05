package failpoint_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type keySuite struct {
	parallelsuite.Suite[*keySuite]
}

func TestKeySuite(t *testing.T) {
	parallelsuite.Run(t, &keySuite{})
}

func (s *keySuite) TestKey() {
	s.Equal("test.switch", testSwitch.Name())
	s.Equal("test.switch", testSwitch.String())
	s.Equal("test key", testSwitch.Description())
	s.Empty(failpoint.UndeclaredSwitch("test.undeclared").Description())
}

func (s *keySuite) TestNewHookKey() {
	s.Equal("test.int", intKey.Name())
	s.Equal("test.int", intKey.String())
}

func (s *keySuite) TestNewFaultKey() {
	s.Equal("test.error", faultKey.Name())
	s.Equal("test.error", faultKey.String())
	s.Equal("test key", faultKey.Description())
}

func (s *keySuite) TestDeclaredKeyPanics() {
	for _, tc := range []struct {
		name        string
		key         string
		description string
	}{
		{name: "duplicate switch name", key: "test.switch", description: "test key"},
		{name: "duplicate fault key name", key: "test.error", description: "test key"},
		{name: "empty name", description: "test key"},
		{name: "wildcard in the name", key: "test.*", description: "test key"},
		{name: "empty description", key: "test.undescribed"},
	} {
		s.Run(tc.name, func(s *keySuite) {
			s.Panics(func() { failpoint.NewSwitch(tc.key, tc.description) })
			s.Panics(func() { failpoint.NewFaultKey(tc.key, tc.description) })
		})
	}
}

func (s *keySuite) TestFaultDelayCancellation() {
	for _, tc := range []struct {
		name  string
		pause bool
	}{
		{name: "pause", pause: true},
		{name: "rule"},
	} {
		s.Run(tc.name, func(s *keySuite) {
			s.Synctest(func(s *keySuite) {
				registry := failpoint.NewRegistry()
				if tc.pause {
					fp := faultKey.NewFailpoint()
					fp.Pause(time.Hour)
					registry.Set(fp, failpoint.AnyScope)
				} else {
					s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
						Key: failpoint.KeyPattern(faultKey.Name()), ActivationProbability: 1, Probability: 1,
						Delay: &failpoint.DelayRange{Min: time.Hour, Max: time.Hour},
					}}}))
				}
				ctx, cancel := context.WithCancel(s.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- faultKey.FailWith(ctx, registry, nil) }()
				synctest.Wait()
				s.Empty(done)

				cancel()
				synctest.Wait()
				s.Len(done, 1)
				s.ErrorIs(s.Rcv(done), context.Canceled)
			})
		})
	}
}
