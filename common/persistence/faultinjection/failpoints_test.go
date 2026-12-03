package faultinjection_test

import (
	"errors"
	"testing"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
)

type injectorSuite struct {
	parallelsuite.Suite[*injectorSuite]
}

func TestInjectorSuite(t *testing.T) {
	parallelsuite.Run(t, &injectorSuite{})
}

func getTarget(namespaceID string) config.FaultInjectionTarget {
	return config.FaultInjectionTarget{
		Store:   config.ExecutionStoreName,
		Method:  "GetWorkflowExecution",
		Request: &persistence.GetWorkflowExecutionRequest{NamespaceID: namespaceID},
	}
}

func (s *injectorSuite) TestNilRegistry() {
	s.Nil(faultinjection.NewFailpointInjector(nil))
}

func (s *injectorSuite) TestUnconfiguredRegistry() {
	injector := faultinjection.NewFailpointInjector(failpoint.NewRegistry())
	s.NoError(injector(getTarget("ns-1")))
}

func (s *injectorSuite) TestScopedToNamespace() {
	registry := failpoint.NewRegistry()
	injector := faultinjection.NewFailpointInjector(registry)
	errInjected := errors.New("injected")
	key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
	failpointtest.Inject(s.T(), registry, key, failpointtest.Scoped(failpointscope.NamespaceID.Matches("ns-1"))).Return(errInjected)

	s.ErrorIs(injector(getTarget("ns-1")), errInjected)
	s.NoError(injector(getTarget("ns-2")))
	other := getTarget("ns-1")
	other.Method = "UpdateWorkflowExecution"
	s.NoError(injector(other))
}

func (s *injectorSuite) TestUnknownTargetIsIgnored() {
	registry := failpoint.NewRegistry()
	injector := faultinjection.NewFailpointInjector(registry)
	key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
	failpointtest.Inject(s.T(), registry, key, failpointtest.MayNotFire()).Return(errors.New("injected"))

	unknown := getTarget("ns-1")
	unknown.Method = "NoSuchMethod"
	s.NoError(injector(unknown), "a server must not fail on a method that has no key")
}

func (s *injectorSuite) TestUnknownKeyPanics() {
	s.Panics(func() { faultinjection.FailpointKey("NoSuchStore", "GetWorkflowExecution") })
	s.Panics(func() { faultinjection.FailpointKey(config.ExecutionStoreName, "NoSuchMethod") })
}
