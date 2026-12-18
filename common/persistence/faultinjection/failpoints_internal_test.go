package faultinjection

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/testx/failpoint"
)

type scopeCountingRequest struct {
	scopeReads int
}

func (r *scopeCountingRequest) RequestScope() persistence.RequestScope {
	r.scopeReads++
	return persistence.RequestScope{}
}

func TestScopeExtractionRequiresKeyCandidate(t *testing.T) {
	t.Parallel()
	registry := failpoint.NewRegistry()
	const store = config.ExecutionStoreName
	const method = "GetWorkflowExecution"
	hooks := storeFailpoints{registry: registry, store: store}
	request := &scopeCountingRequest{}
	unrelated := failpoint.New(FailpointWrapper(store, "CreateWorkflowExecution").Before())
	registry.Set(unrelated, failpoint.AnyScope)

	op := func() error { return nil }
	response := func() any { return nil }
	replaced, err := hooks.invoke(t.Context(), method, request, op, response)
	require.NoError(t, err)
	require.False(t, replaced)
	require.Zero(t, request.scopeReads)

	after := failpoint.New(FailpointWrapper(store, method).After())
	injected := errors.New("after error")
	after.Return(injected)
	registry.Set(after, failpoint.AnyScope)

	replaced, err = hooks.invoke(t.Context(), method, request, op, response)
	require.ErrorIs(t, err, injected)
	require.True(t, replaced)
	require.Equal(t, 1, request.scopeReads)
}
