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
// Each reread replaces the whole keyring. A key missing from the new file is forgotten, and
// tokens it signed fail as signed by an unknown key, which is retryable, until the key comes
// back. A reread that drops keys logs a warning naming them.
//
// The keyring is replaced, never merged, so the active key is always the one the file names
// now. A reread that leaves no active key takes effect at once: signing stops (and fails in
// enforce mode) right away, rather than working from a stale copy until the next restart.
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
	"slices"
	"sync/atomic"
	"time"

	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/tokensign"
	"gopkg.in/yaml.v3"
)

// DefaultRefreshInterval is how often the key file is reread when [Config.RefreshInterval] is
// unset. A revoked key stops verifying within one interval. Rotation does not depend on it
// beyond waiting one interval between steps.
const DefaultRefreshInterval = 5 * time.Minute

// Config configures the key file.
type Config struct {
	// KeyFile is the path to the keyring file. Empty means no key source: nothing is signed.
	KeyFile string `yaml:"keyFile"`
	// RefreshInterval is how often the file is reread. Zero means [DefaultRefreshInterval].
	RefreshInterval time.Duration `yaml:"refreshInterval"`
}

type fileFormat struct {
	Keys []fileKey `yaml:"keys"`
}

type fileKey struct {
	ID     string `yaml:"id"`
	Secret string `yaml:"secret"`
	State  string `yaml:"state"`
}

// Provider is a [tokensign.KeyProvider] backed by a key file. It holds one keyring for every
// token kind and namespace.
type Provider struct {
	path     string
	interval time.Duration
	logger   log.Logger

	keyring atomic.Pointer[tokensign.Keyring]

	// status is a common.DaemonStatus value. It moves only forward, so Start runs the reread
	// loop at most once and never after Stop.
	status atomic.Int32
	stopCh chan struct{} // closed by Stop to end the reread loop
	doneCh chan struct{} // closed by the reread loop when it returns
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

// Start rereads the key file every refresh interval until Stop. Calls after the first, or
// after Stop, do nothing.
func (p *Provider) Start() {
	if p.status.CompareAndSwap(common.DaemonStatusInitialized, common.DaemonStatusStarted) {
		go p.refreshLoop()
	}
}

// Stop ends the reread loop and waits for it to return. The keys already loaded stay in use.
// Calls after the first do nothing.
func (p *Provider) Stop() {
	prev := p.status.Swap(common.DaemonStatusStopped)
	if prev == common.DaemonStatusStopped {
		return
	}
	close(p.stopCh)
	if prev == common.DaemonStatusStarted {
		<-p.doneCh
	}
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
//
// A valid file replaces the keyring outright, including when it drops keys the old one had.
// That is how a fully retired key is removed, so it is allowed, but it is the sharp edge of
// this provider: a key dropped while tokens it signed are still in use makes those tokens fail
// as unknown-key (retryable) until the key returns. Such a reload logs a warning.
func (p *Provider) reload() error {
	kr, err := load(p.path)
	if err != nil {
		p.logger.Error("Failed to reload token signing keys; keeping the keys already loaded",
			tag.String("key-file", p.path), tag.Error(err))
		return err
	}
	old := p.keyring.Swap(kr)
	oldStates, newStates := old.States(), kr.States()
	if maps.Equal(oldStates, newStates) {
		return nil
	}
	var removed []string
	for id := range oldStates {
		if _, ok := newStates[id]; !ok {
			removed = append(removed, id)
		}
	}
	if len(removed) > 0 {
		slices.Sort(removed)
		p.logger.Warn("Token signing keys removed from the key file; tokens they signed no longer verify",
			tag.String("key-file", p.path), tag.Strings("removed-key-ids", removed))
	}
	// The old active key is not kept: from now on, token kinds in sign mode mint unsigned
	// tokens and those in enforce mode fail to mint, until a key is made active again.
	if hasActive(oldStates) && !hasActive(newStates) {
		p.logger.Warn("The key file no longer has an active token signing key; tokens are no longer signed, and token kinds in enforce mode cannot mint tokens",
			tag.String("key-file", p.path))
	}
	p.logger.Info("Token signing keys changed", tag.String("key-file", p.path), tag.Value(stateNames(kr)))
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

func hasActive(states map[string]tokensign.KeyState) bool {
	for _, s := range states {
		if s == tokensign.KeyStateActive {
			return true
		}
	}
	return false
}

func stateNames(kr *tokensign.Keyring) map[string]string {
	out := make(map[string]string)
	for id, s := range kr.States() {
		out[id] = s.String()
	}
	return out
}
