// Package localfile is the built-in OSS [tokensign.KeyProvider]: it reads a keyring from a
// local file and rereads it on a timer, so an operator rotates or revokes keys by editing the
// file.
//
// The file is YAML. Each key has a random ID (never derived from the secret), a base64 secret
// of at least 32 bytes from a cryptographically secure source, and a state:
//
//	keys:
//	  - id: 3f9a1c0d2b7e4a51      # for example: openssl rand -hex 8
//	    secret: <base64 secret>   # for example: openssl rand -base64 32
//	    state: active             # active, verify-only, or revoked
//
// At most one key is active. To rotate, add the new key as verify-only and wait until every
// process has reread the file; then make it active and the old key verify-only; and remove the
// old key once nothing it signed is still in use. To revoke a key, mark it revoked and keep it
// in the file: removing it would turn a permanent rejection into a retryable one.
//
// The secrets are plaintext at rest, like TLS private keys. The file must be a regular local
// file that neither group nor others can read (for example mode 0600; for a Kubernetes secret
// volume, set defaultMode to 0400).
package localfile

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/tokensign"
	"gopkg.in/yaml.v3"
)

// DefaultRefreshInterval is how often the key file is reread when [Config.RefreshInterval] is
// unset. A revoked key stops verifying within one interval.
const DefaultRefreshInterval = time.Minute

// Config configures the key file.
type Config struct {
	// KeyFile is the path to the keyring file. Empty means no key source: nothing is signed.
	KeyFile string `yaml:"keyFile"`
	// RefreshInterval is how often the file is reread. Zero means [DefaultRefreshInterval].
	RefreshInterval time.Duration `yaml:"refreshInterval"`
}

type (
	fileFormat struct {
		Keys []fileKey `yaml:"keys"`
	}
	fileKey struct {
		ID     string `yaml:"id"`
		Secret string `yaml:"secret"`
		State  string `yaml:"state"`
	}
)

// Provider is a [tokensign.KeyProvider] backed by a key file. It holds one keyring for every
// kind and namespace.
type Provider struct {
	path     string
	interval time.Duration
	logger   log.Logger

	keyring atomic.Pointer[tokensign.Keyring]

	startOnce sync.Once
	stopOnce  sync.Once
	stopCh    chan struct{}
	doneCh    chan struct{}
}

var _ tokensign.KeyProvider = (*Provider)(nil)

// New loads the key file. It fails if the file cannot be read or is invalid, so a server with
// a configured key file never starts without its keys. Call Start to begin rereading it.
func New(cfg Config, logger log.Logger) (*Provider, error) {
	if cfg.KeyFile == "" {
		return nil, errors.New("tokensign/localfile: key file path is empty")
	}
	interval := cfg.RefreshInterval
	if interval <= 0 {
		interval = DefaultRefreshInterval
	}
	p := &Provider{
		path:     cfg.KeyFile,
		interval: interval,
		logger:   logger,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	kr, err := load(p.path)
	if err != nil {
		return nil, err
	}
	p.keyring.Store(kr)
	p.logger.Info("Loaded token signing keys", tag.String("key-file", p.path), tag.Value(stateNames(kr)))
	return p, nil
}

// Start rereads the key file every refresh interval until Stop.
func (p *Provider) Start() {
	p.startOnce.Do(func() { go p.refreshLoop() })
}

// Stop ends the reread loop. The keys already loaded stay in use.
func (p *Provider) Stop() {
	p.stopOnce.Do(func() {
		close(p.stopCh)
		started := true
		p.startOnce.Do(func() { started = false })
		if started {
			<-p.doneCh
		}
	})
}

func (p *Provider) refreshLoop() {
	defer close(p.doneCh)
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			_ = p.reload()
		}
	}
}

// reload rereads the file. On failure it keeps the keys it has, so a bad edit never removes
// keys from a running process.
func (p *Provider) reload() error {
	kr, err := load(p.path)
	if err != nil {
		p.logger.Error("Failed to reload token signing keys; keeping the keys already loaded",
			tag.String("key-file", p.path), tag.Error(err))
		return err
	}
	old := p.keyring.Swap(kr)
	if !maps.Equal(old.States(), kr.States()) {
		p.logger.Info("Token signing keys changed", tag.String("key-file", p.path), tag.Value(stateNames(kr)))
	}
	return nil
}

func (p *Provider) SigningKey(_ context.Context, _ tokensign.Kind, _ string) (tokensign.SigningKey, error) {
	return p.keyring.Load().SigningKey()
}

func (p *Provider) VerifyingKey(_ context.Context, _ tokensign.Kind, _, keyID string) (tokensign.VerifyingKey, error) {
	return p.keyring.Load().VerifyingKey(keyID)
}

func load(path string) (*tokensign.Keyring, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("tokensign/localfile: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("tokensign/localfile: %s is not a regular file", path)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("tokensign/localfile: %s has mode %v; it must not be readable or writable by group or others (use 0600 or 0400)",
			path, info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("tokensign/localfile: %w", err)
	}
	return parse(data)
}

func parse(data []byte) (*tokensign.Keyring, error) {
	var f fileFormat
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		// The yaml error can quote file contents, which here are secrets; report only that
		// parsing failed.
		return nil, errors.New("tokensign/localfile: key file is not valid YAML in the expected format")
	}
	entries := make([]tokensign.KeyringEntry, 0, len(f.Keys))
	for i, k := range f.Keys {
		if k.ID == "" {
			return nil, fmt.Errorf("tokensign/localfile: key %d has no id", i)
		}
		state, err := tokensign.ParseKeyState(k.State)
		if err != nil {
			return nil, fmt.Errorf("tokensign/localfile: key %q: %w", k.ID, err)
		}
		secret, err := base64.StdEncoding.DecodeString(k.Secret)
		if err != nil {
			return nil, fmt.Errorf("tokensign/localfile: key %q: secret is not valid base64", k.ID)
		}
		key, err := tokensign.NewHMACKey(k.ID, secret)
		clear(secret)
		if err != nil {
			return nil, fmt.Errorf("tokensign/localfile: %w", err)
		}
		entries = append(entries, tokensign.KeyringEntry{Key: key, State: state})
	}
	kr, err := tokensign.NewKeyring(entries...)
	if err != nil {
		return nil, fmt.Errorf("tokensign/localfile: %w", err)
	}
	return kr, nil
}

func stateNames(kr *tokensign.Keyring) map[string]string {
	out := make(map[string]string)
	for id, s := range kr.States() {
		out[id] = s.String()
	}
	return out
}
