//go:build test_dep

package tests

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
)

func TestAutoPersistSetting(t *testing.T) {
	require.Equal(t, DefaultAutoPersist, AutoPersist.Get(dynamicconfig.NewNoopCollection())("ns"))

	// Dynamic config files hold the options as a map with a duration string.
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		AutoPersist.Key(): map[string]any{"MaxUnpersistedDuration": "5s"},
	}, log.NewNoopLogger())
	require.Equal(t, chasm.AutoPersistOptions{MaxUnpersistedDuration: 5 * time.Second}, AutoPersist.Get(dc)("ns"))
}
