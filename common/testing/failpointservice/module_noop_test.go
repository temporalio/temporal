//go:build !test_dep

package failpointservice

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/failpointservice/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/testx/failpoint"
)

func TestRegistrationWithoutTestDep(t *testing.T) {
	t.Parallel()

	for _, service := range controlServiceNames {
		t.Run(string(service), func(t *testing.T) {
			t.Parallel()
			server := newRegistrationTestServer(t, service, failpoint.NewRegistry(), nil, authorization.NewDefaultAuthorizer())
			require.NotContains(t, server.GetServiceInfo(), failpointservice.FailpointService_ServiceDesc.ServiceName)
		})
	}
}
