package nexusoperations

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
)

func TestDisallowedOperationHeaders(t *testing.T) {
	configured := []string{"X-Header"}
	collection := dynamicconfig.NewCollection(
		dynamicconfig.StaticClient{DisallowedOperationHeaders.Key(): configured},
		log.NewNoopLogger(),
	)

	require.Equal(t, []string{"x-header"}, DisallowedOperationHeaders.Get(collection)())
	require.Equal(t, []string{"X-Header"}, configured)
}
