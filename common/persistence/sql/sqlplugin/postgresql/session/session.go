package session

import (
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"

	"github.com/iancoleman/strcase"
	"github.com/jmoiron/sqlx"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql/driver"
	"go.temporal.io/server/common/resolver"
)

const (
	dsnFmt = "postgres://%v:%v@%v/%v?%v"
)

const (
	sslMode        = "sslmode"
	sslModeNoop    = "disable"
	sslModeRequire = "require"
	sslModeFull    = "verify-full"

	sslCA   = "sslrootcert"
	sslKey  = "sslkey"
	sslCert = "sslcert"
)

type Session struct {
	*sqlx.DB
}

func NewSession(
	cfg *config.SQL,
	d driver.Driver,
	resolver resolver.ServiceResolver,
) (*Session, error) {
	db, err := createConnection(cfg, d, resolver)
	if err != nil {
		return nil, err
	}
	return &Session{DB: db}, nil
}

func (s *Session) Close() {
	if s.DB != nil {
		_ = s.DB.Close()
	}
}

func createConnection(
	cfg *config.SQL,
	d driver.Driver,
	resolver resolver.ServiceResolver,
) (*sqlx.DB, error) {
	var db *sqlx.DB
	var err error

	if cfg.PasswordCommand != nil {
		db, err = d.CreateRefreshableConnection(func() (string, error) {
			return buildDSN(cfg, resolver)
		})
	} else {
		var dsn string
		dsn, err = buildDSN(cfg, resolver)
		if err != nil {
			return nil, err
		}
		db, err = d.CreateConnection(dsn)
	}
	if err != nil {
		return nil, err
	}
	if cfg.MaxConns > 0 {
		db.SetMaxOpenConns(cfg.MaxConns)
	}
	if cfg.MaxIdleConns > 0 {
		db.SetMaxIdleConns(cfg.MaxIdleConns)
	}
	if cfg.MaxConnLifetime > 0 {
		db.SetConnMaxLifetime(cfg.MaxConnLifetime)
	}

	// Maps struct names in CamelCase to snake without need for db struct tags.
	db.MapperFunc(strcase.ToSnake)
	return db, nil
}

func buildDSN(
	cfg *config.SQL,
	r resolver.ServiceResolver,
) (string, error) {
	password, err := cfg.ResolvePassword()
	if err != nil {
		return "", err
	}
	attributes, err := buildDSNAttr(cfg)
	if err != nil {
		return "", err
	}
	urlHostPort, err := configureDSNHost(cfg, r, attributes)
	if err != nil {
		return "", err
	}
	// pgx follows libpq and requires spaces to be encoded as %20 in connection URIs.
	escapedPassword := strings.ReplaceAll(url.QueryEscape(password), "+", "%20")
	databaseName := strings.ReplaceAll(cfg.DatabaseName, " ", "%20")
	query := strings.ReplaceAll(attributes.Encode(), "+", "%20")
	return fmt.Sprintf(
		dsnFmt,
		cfg.User,
		escapedPassword,
		urlHostPort,
		databaseName,
		query,
	), nil
}

// resolveConnectAddr returns the first address the resolver gives for connectAddr. See the
// MySQL session: a custom ServiceResolver may return no addresses, and indexing [0]
// panicked instead of returning this error.
func resolveConnectAddr(cfg *config.SQL, r resolver.ServiceResolver) (string, error) {
	addrs := r.Resolve(cfg.ConnectAddr)
	if len(addrs) == 0 {
		return "", fmt.Errorf("persistence service resolver returned no addresses for %q", cfg.ConnectAddr)
	}
	return addrs[0], nil
}

// configureDSNHost sets the socket host when needed and returns the URL's host:port field.
func configureDSNHost(cfg *config.SQL, r resolver.ServiceResolver, attributes url.Values) (string, error) {
	if cfg.ConnectProtocol != "unix" {
		return resolveConnectAddr(cfg, r)
	}

	hasHostOverride := attributes.Has("host")
	switch {
	case path.IsAbs(cfg.ConnectAddr):
		if !hasHostOverride {
			attributes.Set("host", cfg.ConnectAddr)
		}
		return "", nil
	case cfg.ConnectAddr == "@" && hasHostOverride:
		// The explicit host supplies the socket directory for the legacy @ placeholder.
		return "", nil
	case hasHostOverride:
		// The socket can use the port from the resolved address.
		return resolveConnectAddr(cfg, r)
	default:
		return "", errors.New("for a Unix connection, set connectAddr to the absolute PostgreSQL socket directory, for example /run/postgresql")
	}
}

// nolint: revive
func buildDSNAttr(cfg *config.SQL) (url.Values, error) {
	parameters := make(url.Values, len(cfg.ConnectAttributes))
	for k, v := range cfg.ConnectAttributes {
		key := strings.TrimSpace(k)
		value := strings.TrimSpace(v)
		if parameters.Get(key) != "" {
			panic(fmt.Sprintf("duplicate connection attr: %v:%v, %v:%v",
				key,
				parameters.Get(key),
				key, value,
			))
		}
		parameters.Set(key, value)
	}

	if cfg.TLS != nil && cfg.TLS.Enabled {
		if parameters.Get(sslMode) == "" {
			if cfg.TLS.EnableHostVerification {
				parameters.Set(sslMode, sslModeFull)
			} else {
				parameters.Set(sslMode, sslModeRequire)
			}
		}

		if parameters.Get(sslCA) == "" && cfg.TLS.CaFile != "" {
			parameters.Set(sslCA, cfg.TLS.CaFile)
		}

		if parameters.Get(sslKey) == "" {
			if parameters.Get(sslCert) != "" {
				return nil, errors.New("failed to build postgresql DSN: sslcert connectAttribute is set but sslkey is not set")
			}
			if cfg.TLS.KeyFile != "" {
				if cfg.TLS.CertFile == "" {
					return nil, errors.New("failed to build postgresql DSN: TLS keyFile is set but TLS certFile is not set")
				}
				parameters.Set(sslKey, cfg.TLS.KeyFile)
				parameters.Set(sslCert, cfg.TLS.CertFile)
			} else if cfg.TLS.CertFile != "" {
				return nil, errors.New("failed to build postgresql DSN: TLS certFile is set but TLS keyFile is not set")
			}
		} else if parameters.Get(sslCert) == "" {
			return nil, errors.New("failed to build postgresql DSN: sslkey connectAttribute is set but sslcert is not set")
		}
	} else if parameters.Get(sslMode) == "" {
		parameters.Set(sslMode, sslModeNoop)
	}

	return parameters, nil
}
