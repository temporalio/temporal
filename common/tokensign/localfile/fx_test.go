package localfile_test

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/tokensign"
	"go.temporal.io/server/common/tokensign/localfile"
	"go.temporal.io/server/common/tokensign/tokensigntest"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
)

type registry struct {
	namespace.Registry
}

func (registry) GetNamespaceName(id namespace.ID) (namespace.Name, error) {
	return namespace.Name(id.String()), nil
}

func newApp(t *testing.T, cfg *localfile.Config, signer *tokensign.Signer) *fxtest.App {
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		tokensign.ModeSetting.Key(): map[string]any{"kind": "enforce"},
	}, log.NewNoopLogger())
	opts := []fx.Option{
		localfile.Module,
		tokensign.Module,
		fx.Supply(
			fx.Annotate(log.NewTestLogger(), fx.As(new(log.Logger))),
			fx.Annotate(registry{}, fx.As(new(namespace.Registry))),
			dc,
			fx.Annotate(clock.NewRealTimeSource(), fx.As(new(clock.TimeSource))),
			fx.Annotate(metrics.NoopMetricsHandler, fx.As(new(metrics.Handler))),
		),
		fx.Populate(signer),
	}
	if cfg != nil {
		opts = append(opts, fx.Supply(*cfg))
	}
	return fxtest.New(t, opts...)
}

func TestModule_WithKeyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.yaml")
	secret := base64.StdEncoding.EncodeToString(tokensigntest.RandomSecret(t))
	require.NoError(t, os.WriteFile(path, []byte("keys:\n  - id: k1\n    secret: "+secret+"\n    state: active\n"), 0o600))

	var s tokensign.Signer
	app := newApp(t, &localfile.Config{KeyFile: path}, &s)
	app.RequireStart()
	defer app.RequireStop()

	token, err := s.Sign(t.Context(), "kind", "ns", []byte("payload"), tokensign.Lifetime{})
	require.NoError(t, err)
	require.True(t, tokensign.IsSigned(token))
	p, err := s.Verify(t.Context(), "kind", "ns", token)
	require.NoError(t, err)
	require.Equal(t, "payload", string(p.Bytes()))
}

func TestModule_NoKeyFile(t *testing.T) {
	var s tokensign.Signer
	app := newApp(t, nil, &s)
	app.RequireStart()
	defer app.RequireStop()

	// With no keys, enforce fails rather than mint an unsigned token.
	_, err := s.Sign(t.Context(), "kind", "ns", []byte("payload"), tokensign.Lifetime{})
	require.ErrorIs(t, err, tokensign.ErrUnknownKey)
}

func TestModule_BadKeyFileStopsStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.yaml")
	require.NoError(t, os.WriteFile(path, []byte("keys: ["), 0o600))

	var s tokensign.Signer
	app := fx.New(
		localfile.Module,
		tokensign.Module,
		fx.Supply(
			localfile.Config{KeyFile: path},
			fx.Annotate(log.NewTestLogger(), fx.As(new(log.Logger))),
			fx.Annotate(registry{}, fx.As(new(namespace.Registry))),
			dynamicconfig.NewNoopCollection(),
			fx.Annotate(clock.NewRealTimeSource(), fx.As(new(clock.TimeSource))),
			fx.Annotate(metrics.NoopMetricsHandler, fx.As(new(metrics.Handler))),
		),
		fx.Populate(&s),
		fx.NopLogger,
	)
	require.ErrorContains(t, app.Err(), "not valid YAML")
}
