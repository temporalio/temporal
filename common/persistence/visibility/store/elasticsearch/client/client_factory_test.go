package client

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
)

func TestNewClientVersion(t *testing.T) {
	t.Parallel()
	constructors := map[string]func(*esconfig.Config) error{
		"NewClient": func(cfg *esconfig.Config) error {
			_, err := NewClient(cfg, nil, log.NewNoopLogger())
			return err
		},
		"NewCLIClient": func(cfg *esconfig.Config) error {
			_, err := NewCLIClient(cfg, log.NewNoopLogger())
			return err
		},
		"NewFunctionalTestsClient": func(cfg *esconfig.Config) error {
			_, err := NewFunctionalTestsClient(cfg, log.NewNoopLogger())
			return err
		},
	}
	for name, newClient := range constructors {
		for _, tc := range []struct {
			version string
			wantErr bool
		}{
			{version: "", wantErr: false},
			{version: "v7", wantErr: false},
			{version: "v8", wantErr: false},
			{version: "v9", wantErr: false},
			{version: "v6", wantErr: true},
			{version: "v10", wantErr: true},
		} {
			t.Run(name+"/version="+tc.version, func(t *testing.T) {
				t.Parallel()
				err := newClient(&esconfig.Config{
					Version: tc.version,
					URL:     url.URL{Scheme: "http", Host: "127.0.0.1:1"},
				})
				if tc.wantErr {
					require.ErrorContains(t, err, "not supported Elasticsearch version")
					return
				}
				require.NoError(t, err)
			})
		}
	}
}
