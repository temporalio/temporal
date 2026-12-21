package session

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/auth"
	"go.temporal.io/server/common/config"
)

func TestBuildDSNAttr_NoTLS_NoConnectAttributes(t *testing.T) {
	cfg := &config.SQL{}
	result, err := buildDSNAttr(cfg)
	require.NoError(t, err)
	require.Equal(t, "disable", result.Get(sslMode), "should default to sslmode=disable when no TLS and no connect attributes")
}

func TestBuildDSNAttr_TLSEnabled_NoHostVerification(t *testing.T) {
	cfg := &config.SQL{
		TLS: &auth.TLS{
			Enabled:                true,
			EnableHostVerification: false,
		},
	}
	result, err := buildDSNAttr(cfg)
	require.NoError(t, err)
	require.Equal(t, "require", result.Get(sslMode), "should set sslmode=require when TLS enabled without host verification")
}

func TestBuildDSNAttr_TLSEnabled_WithHostVerification(t *testing.T) {
	cfg := &config.SQL{
		TLS: &auth.TLS{
			Enabled:                true,
			EnableHostVerification: true,
		},
	}
	result, err := buildDSNAttr(cfg)
	require.NoError(t, err)
	require.Equal(t, "verify-full", result.Get(sslMode), "should set sslmode=verify-full when TLS enabled with host verification")
}

func TestBuildDSNAttr_TLSEnabled_WithCertificates(t *testing.T) {
	cfg := &config.SQL{
		TLS: &auth.TLS{
			Enabled:                true,
			EnableHostVerification: true,
			CaFile:                 "/path/to/ca.crt",
			CertFile:               "/path/to/client.crt",
			KeyFile:                "/path/to/client.key",
		},
	}
	result, err := buildDSNAttr(cfg)
	require.NoError(t, err)
	require.Equal(t, "verify-full", result.Get(sslMode))
	require.Equal(t, "/path/to/ca.crt", result.Get(sslCA))
	require.Equal(t, "/path/to/client.crt", result.Get(sslCert))
	require.Equal(t, "/path/to/client.key", result.Get(sslKey))
}

func TestBuildDSNAttr_CustomSSLMode_PreferredOverDisable(t *testing.T) {
	cfg := &config.SQL{
		ConnectAttributes: map[string]string{
			"sslmode": "verify-ca",
		},
	}
	result, err := buildDSNAttr(cfg)
	require.NoError(t, err)
	require.Equal(t, "verify-ca", result.Get(sslMode), "should use custom sslmode instead of default disable")
}

func TestBuildDSNAttr_TLSEnabledButCustomSSLModeInAttributes_PreferredOverDisable(t *testing.T) {
	cfg := &config.SQL{
		TLS: &auth.TLS{
			Enabled:                true,
			EnableHostVerification: true,
		},
		ConnectAttributes: map[string]string{
			"sslmode": "verify-ca",
		},
	}
	result, err := buildDSNAttr(cfg)
	require.NoError(t, err)
	require.Equal(t, "verify-ca", result.Get(sslMode), "should use custom sslmode instead of default disable")
}

func TestBuildDSNAttr_ConnectAttributes(t *testing.T) {
	cfg := &config.SQL{
		ConnectAttributes: map[string]string{
			"connect_timeout":  "10",
			"application_name": "temporal",
		},
	}
	result, err := buildDSNAttr(cfg)
	require.NoError(t, err)
	require.Equal(t, "10", result.Get("connect_timeout"))
	require.Equal(t, "temporal", result.Get("application_name"))
	require.Equal(t, "disable", result.Get(sslMode), "should still set default sslmode")
}

func TestBuildDSNAttr_ConnectAttributesWithSpaces(t *testing.T) {
	cfg := &config.SQL{
		ConnectAttributes: map[string]string{
			"  application_name  ": "  temporal  ",
		},
	}
	result, err := buildDSNAttr(cfg)
	require.NoError(t, err)
	require.Equal(t, "temporal", result.Get("application_name"), "should trim spaces from key and value")
}

func TestBuildDSNAttr_DuplicateConnectAttribute_Panics(t *testing.T) {
	cfg := &config.SQL{
		TLS: &auth.TLS{
			Enabled:                true,
			EnableHostVerification: true,
		},
		ConnectAttributes: map[string]string{
			"sslmode":  "require",
			"sslmode ": "verify-full",
		},
	}
	require.Panics(t, func() {
		// nolint: errcheck
		buildDSNAttr(cfg)
	}, "Should panic when duplicate keys are detected")
}

func TestBuildDSN(t *testing.T) {
	cfg := &config.SQL{
		User:         "testuser",
		Password:     "testpass",
		ConnectAddr:  "localhost:5432",
		DatabaseName: "testdb",
		ConnectAttributes: map[string]string{
			"connect_timeout": "10",
		},
	}
	mockResolver := &mockServiceResolver{addr: "localhost:5432"}
	result, err := buildDSN(cfg, mockResolver)
	require.NoError(t, err)
	u, err := url.Parse(result)
	require.NoError(t, err)
	require.Equal(t, "postgres", u.Scheme)
	require.Equal(t, "testuser:testpass", u.User.String())
	require.Equal(t, "localhost:5432", u.Host)
	require.Equal(t, "/testdb", u.Path)
	require.Equal(t, "10", u.Query().Get("connect_timeout"))
	require.Equal(t, "disable", u.Query().Get("sslmode"))
}

func TestBuildDSNUnixSocket(t *testing.T) {
	for _, tc := range []struct {
		name       string
		addr       string
		attributes map[string]string
		wantHost   string
	}{
		{name: "SocketDirectory", addr: "/run/postgresql", wantHost: "/run/postgresql"},
		{name: "CustomDirectory", addr: "/srv/postgres + sockets", wantHost: "/srv/postgres + sockets"},
		{name: "OverrideDirectory", addr: "/run/postgresql", attributes: map[string]string{"host": "/srv/postgres"}, wantHost: "/srv/postgres"},
		{name: "LegacyAtWithExplicitHost", addr: "@", attributes: map[string]string{"host": "/srv/postgres"}, wantHost: "/srv/postgres"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.SQL{
				User:              "temporal",
				DatabaseName:      "temporal",
				ConnectProtocol:   "unix",
				ConnectAddr:       tc.addr,
				ConnectAttributes: tc.attributes,
			}
			dsn, err := buildDSN(cfg, &mockServiceResolver{addr: tc.addr})
			require.NoError(t, err)
			parsed, err := pgx.ParseConfig(dsn)
			require.NoError(t, err)
			require.Equal(t, tc.wantHost, parsed.Host)
			require.Equal(t, "temporal", parsed.Database)
		})
	}
}

func TestBuildDSNUnixSocketRequiresDirectory(t *testing.T) {
	cfg := &config.SQL{ConnectProtocol: "unix", ConnectAddr: "@"}
	_, err := buildDSN(cfg, &mockServiceResolver{addr: cfg.ConnectAddr})
	require.ErrorContains(t, err, "set connectAddr to the absolute PostgreSQL socket directory, for example /run/postgresql")
}

func TestBuildDSNUnixSocketHostOverridePreservesPort(t *testing.T) {
	cfg := &config.SQL{
		User:              "temporal",
		DatabaseName:      "temporal",
		ConnectProtocol:   "unix",
		ConnectAddr:       "localhost:5433",
		ConnectAttributes: map[string]string{"host": "/srv/postgres"},
	}
	dsn, err := buildDSN(cfg, &mockServiceResolver{addr: cfg.ConnectAddr})
	require.NoError(t, err)
	parsed, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	require.Equal(t, "/srv/postgres", parsed.Host)
	require.Equal(t, uint16(5433), parsed.Port)
}

func TestBuildDSNPreservesPGXPassword(t *testing.T) {
	t.Parallel()

	const password = "p@ss:w/rd& +special"
	cfg := &config.SQL{
		User:         "testuser",
		Password:     password,
		ConnectAddr:  "localhost:5432",
		DatabaseName: "testdb",
	}
	dsn, err := buildDSN(cfg, &mockServiceResolver{addr: cfg.ConnectAddr})
	require.NoError(t, err)

	parsed, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	require.Equal(t, password, parsed.Password)
}

func TestBuildDSNPreservesPGXDatabaseName(t *testing.T) {
	t.Parallel()

	const databaseName = " temporal db "
	for _, tc := range []struct {
		name  string
		input string
	}{
		{name: "LiteralSpaces", input: databaseName},
		{name: "PercentEncodedSpaces", input: "%20temporal%20db%20"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := &config.SQL{
				User:         "testuser",
				ConnectAddr:  "localhost:5432",
				DatabaseName: tc.input,
			}
			dsn, err := buildDSN(cfg, &mockServiceResolver{addr: cfg.ConnectAddr})
			require.NoError(t, err)

			parsed, err := pgx.ParseConfig(dsn)
			require.NoError(t, err)
			require.Equal(t, databaseName, parsed.Database)
		})
	}
}

func TestBuildDSNPreservesPGXConnectAttributes(t *testing.T) {
	t.Parallel()

	const options = "-c statement_timeout=5000"
	const applicationName = "Temporal + PostgreSQL"
	cfg := &config.SQL{
		User:         "testuser",
		DatabaseName: "testdb",
		ConnectAddr:  "localhost:5432",
		ConnectAttributes: map[string]string{
			"application_name": applicationName,
			"options":          options,
		},
	}
	dsn, err := buildDSN(cfg, &mockServiceResolver{addr: cfg.ConnectAddr})
	require.NoError(t, err)

	parsed, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	require.Equal(t, options, parsed.RuntimeParams["options"])
	require.Equal(t, applicationName, parsed.RuntimeParams["application_name"])
}

func TestBuildDSNPreservesPGXTLSCAFile(t *testing.T) {
	t.Parallel()

	ca, err := os.ReadFile("../../../../../auth/testdata/ca.crt")
	require.NoError(t, err)
	caFile := filepath.Join(t.TempDir(), "root + ca.crt")
	require.NoError(t, os.WriteFile(caFile, ca, 0600))

	cfg := &config.SQL{
		User:         "testuser",
		ConnectAddr:  "localhost:5432",
		DatabaseName: "testdb",
		TLS: &auth.TLS{
			Enabled:                true,
			EnableHostVerification: true,
			CaFile:                 caFile,
		},
	}
	dsn, err := buildDSN(cfg, &mockServiceResolver{addr: cfg.ConnectAddr})
	require.NoError(t, err)

	parsed, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	require.NotNil(t, parsed.TLSConfig)
	require.NotNil(t, parsed.TLSConfig.RootCAs)
}

func TestBuildDSNAttr_TLSKeyFileWithoutCertFile_ReturnsError(t *testing.T) {
	cfg := &config.SQL{
		TLS: &auth.TLS{
			Enabled: true,
			KeyFile: "/path/to/client.key",
		},
	}
	_, err := buildDSNAttr(cfg)
	require.ErrorContains(t, err, "TLS keyFile is set but TLS certFile is not set")
}

func TestBuildDSNAttr_TLSCertFileWithoutKeyFile_ReturnsError(t *testing.T) {
	cfg := &config.SQL{
		TLS: &auth.TLS{
			Enabled:  true,
			CertFile: "/path/to/client.crt",
		},
	}
	_, err := buildDSNAttr(cfg)
	require.ErrorContains(t, err, "TLS certFile is set but TLS keyFile is not set")
}

func TestBuildDSNAttr_SSLCertAttributeWithoutSSLKey_ReturnsError(t *testing.T) {
	cfg := &config.SQL{
		TLS: &auth.TLS{
			Enabled: true,
		},
		ConnectAttributes: map[string]string{
			"sslcert": "/path/to/client.crt",
		},
	}
	_, err := buildDSNAttr(cfg)
	require.ErrorContains(t, err, "sslcert connectAttribute is set but sslkey is not set")
}

func TestBuildDSNAttr_SSLKeyAttributeWithoutSSLCert_ReturnsError(t *testing.T) {
	cfg := &config.SQL{
		TLS: &auth.TLS{
			Enabled: true,
		},
		ConnectAttributes: map[string]string{
			"sslkey": "/path/to/client.key",
		},
	}
	_, err := buildDSNAttr(cfg)
	require.ErrorContains(t, err, "sslkey connectAttribute is set but sslcert is not set")
}

func TestBuildDSN_PropagatesErrorFromBuildDSNAttr(t *testing.T) {
	cfg := &config.SQL{
		User:         "testuser",
		Password:     "testpass",
		ConnectAddr:  "localhost:5432",
		DatabaseName: "testdb",
		TLS: &auth.TLS{
			Enabled: true,
			KeyFile: "/path/to/client.key",
		},
	}
	mockResolver := &mockServiceResolver{addr: "localhost:5432"}
	_, err := buildDSN(cfg, mockResolver)
	require.ErrorContains(t, err, "TLS keyFile is set but TLS certFile is not set")
}

func TestBuildDSN_UsernameEscaping(t *testing.T) {
	for _, username := range []string{"entity:serv-abcd", "entity:serv +abcd"} {
		t.Run(username, func(t *testing.T) {
			cfg := &config.SQL{
				User:         username,
				Password:     "testpass",
				ConnectAddr:  "localhost:5432",
				DatabaseName: "testdb",
			}
			mockResolver := &mockServiceResolver{addr: "localhost:5432"}
			result, err := buildDSN(cfg, mockResolver)
			require.NoError(t, err)

			parsedURL, err := url.Parse(result)
			require.NoError(t, err)
			require.Equal(t, username, parsedURL.User.Username(), "username should be properly escaped and parsed")

			parsedPGX, err := pgx.ParseConfig(result)
			require.NoError(t, err)
			require.Equal(t, username, parsedPGX.User, "username should round-trip through pgx.ParseConfig")
		})
	}
}

func TestBuildDSN_DatabaseNameEscaping(t *testing.T) {
	for _, databaseName := range []string{"temporal?x", "temporal#1"} {
		t.Run(databaseName, func(t *testing.T) {
			cfg := &config.SQL{
				User:         "testuser",
				Password:     "testpass",
				ConnectAddr:  "localhost:5432",
				DatabaseName: databaseName,
				TLS: &auth.TLS{
					Enabled: true,
				},
			}
			mockResolver := &mockServiceResolver{addr: "localhost:5432"}
			result, err := buildDSN(cfg, mockResolver)
			require.NoError(t, err)

			parsedURL, err := url.Parse(result)
			require.NoError(t, err)
			require.Equal(t, "/"+databaseName, parsedURL.Path)
			require.Equal(t, "require", parsedURL.Query().Get("sslmode"))
			require.Empty(t, parsedURL.Fragment)

			parsedPGX, err := pgx.ParseConfig(result)
			require.NoError(t, err)
			require.Equal(t, databaseName, parsedPGX.Database)
		})
	}
}

type mockServiceResolver struct {
	addr string
}

func (m *mockServiceResolver) Resolve(addr string) []string {
	return []string{m.addr}
}
