package failpointscope_test

import (
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsregistry"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
)

var moduleKey = failpoint.NewSwitch("failpointscope.module", "test key")

// fakeRegistry holds namespaces in memory, as the namespace registry does. Of the methods of
// namespace.Registry it has only the ones that the derivers and the module use, and it records a
// lookup that would read through to persistence.
type fakeRegistry struct {
	namespace.Registry
	byID        map[namespace.ID]*namespace.Namespace
	byName      map[namespace.Name]*namespace.Namespace
	readThrough atomic.Bool
}

func newFakeRegistry(id namespace.ID, name namespace.Name) *fakeRegistry {
	ns := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Id: id.String(), Name: name.String()}, nil, "")
	return &fakeRegistry{
		byID:   map[namespace.ID]*namespace.Namespace{id: ns},
		byName: map[namespace.Name]*namespace.Namespace{name: ns},
	}
}

func (r *fakeRegistry) Start() {}

func (r *fakeRegistry) Stop() {}

func (r *fakeRegistry) GetNamespaceByIDWithOptions(id namespace.ID, opts namespace.GetNamespaceOptions) (*namespace.Namespace, error) {
	if !opts.DisableReadthrough {
		r.readThrough.Store(true)
	}
	if ns, ok := r.byID[id]; ok {
		return ns, nil
	}
	return nil, errors.New("not found")
}

func (r *fakeRegistry) GetNamespaceWithOptions(name namespace.Name, opts namespace.GetNamespaceOptions) (*namespace.Namespace, error) {
	if !opts.DisableReadthrough {
		r.readThrough.Store(true)
	}
	if ns, ok := r.byName[name]; ok {
		return ns, nil
	}
	return nil, errors.New("not found")
}

type scopeSuite struct {
	parallelsuite.Suite[*scopeSuite]
}

func TestScopeSuite(t *testing.T) {
	parallelsuite.Run(t, &scopeSuite{})
}

// deriveAll applies the derivers in order, as the registry does.
func deriveAll(derivers []failpoint.Deriver) func(failpoint.Scope) failpoint.Scope {
	return func(scope failpoint.Scope) failpoint.Scope {
		for _, d := range derivers {
			scope = d.Derive(scope)
		}
		return scope
	}
}

func (s *scopeSuite) TestScope() {
	for _, tc := range []struct {
		name string
		id   namespace.ID
		ns   namespace.Name
		want failpoint.Scope
	}{
		{name: "both", id: "id-1", ns: "ns-1", want: failpoint.Scope{
			failpointscope.NamespaceID.Is("id-1"), failpointscope.Namespace.Is("ns-1")}},
		{name: "ID only", id: "id-1", want: failpoint.Scope{failpointscope.NamespaceID.Is("id-1")}},
		{name: "name only", ns: "ns-1", want: failpoint.Scope{failpointscope.Namespace.Is("ns-1")}},
		{name: "neither", want: failpoint.Scope{}},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, failpointscope.Scope(tc.id, tc.ns))
		})
	}
}

func (s *scopeSuite) TestNamespaceDerivers() {
	registry := newFakeRegistry("id-1", "ns-1")
	derive := deriveAll(failpointscope.NamespaceDerivers(registry))

	idOnly := failpoint.Scope{failpointscope.NamespaceID.Is("id-1")}
	s.Equal(append(slices.Clone(idOnly), failpointscope.Namespace.Is("ns-1")), derive(slices.Clone(idOnly)), "adds the name")
	nameOnly := failpoint.Scope{failpointscope.Namespace.Is("ns-1")}
	s.Equal(append(slices.Clone(nameOnly), failpointscope.NamespaceID.Is("id-1")), derive(slices.Clone(nameOnly)), "adds the ID")
	unknownID := failpoint.Scope{failpointscope.NamespaceID.Is("id-2")}
	s.Equal(unknownID, derive(slices.Clone(unknownID)), "an ID that is not in memory stays as it is")
	unknownName := failpoint.Scope{failpointscope.Namespace.Is("ns-2")}
	s.Equal(unknownName, derive(slices.Clone(unknownName)), "a name that is not in memory stays as it is")
	full := failpointscope.Scope("id-1", "ns-1")
	s.Equal(full, derive(slices.Clone(full)))

	// A read through would cache a namespace that doesn't exist yet as missing.
	s.False(registry.readThrough.Load(), "never reads through to persistence")
}

func (s *scopeSuite) TestModuleDerivesWhileTheServiceRuns() {
	failpoints := failpoint.NewRegistry()
	fp := failpoint.New(moduleKey)
	fp.On()
	failpoints.Set(fp, failpointscope.Namespace.Matches("ns-1"))
	idOnly := failpointscope.Scope("id-1", "")

	app := fxtest.New(s.T(),
		fx.Supply(failpoints, fx.Annotate(newFakeRegistry("id-1", "ns-1"), fx.As(new(namespace.Registry)))),
		// The module of the namespace registry comes first, as in a service graph.
		nsregistry.RegistryLifetimeHooksModule,
		failpointscope.Module,
	)
	s.False(moduleKey.Trip(failpoints, idOnly...), "no deriver before the service starts")
	app.RequireStart()
	s.True(moduleKey.Trip(failpoints, idOnly...))
	app.RequireStop()
	s.False(moduleKey.Trip(failpoints, idOnly...), "the deriver is removed when the service stops")
}
