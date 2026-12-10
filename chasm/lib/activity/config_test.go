package activity

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
)

func TestPrincipalPropagationConfig(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		overrides dynamicconfig.StaticClient
		wantSAA   bool
		wantWFA   bool
	}{
		{name: "defaults", wantSAA: true},
		{name: "workflow enabled", overrides: dynamicconfig.StaticClient{dynamicconfig.EnablePrincipalPropagation.Key(): true}, wantSAA: true, wantWFA: true},
		{name: "standalone disabled", overrides: dynamicconfig.StaticClient{dynamicconfig.EnableStandaloneActivityPrincipalPropagation.Key(): false}},
		{name: "workflow enabled and standalone disabled", overrides: dynamicconfig.StaticClient{dynamicconfig.EnablePrincipalPropagation.Key(): true, dynamicconfig.EnableStandaloneActivityPrincipalPropagation.Key(): false}, wantWFA: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			collection := dynamicconfig.NewCollection(tc.overrides, log.NewNoopLogger())
			require.Equal(t, tc.wantSAA, ConfigProvider(collection).EnablePrincipalPropagation("namespace"))
			require.Equal(t, tc.wantWFA, dynamicconfig.EnablePrincipalPropagation.Get(collection)("namespace"))
		})
	}
}
