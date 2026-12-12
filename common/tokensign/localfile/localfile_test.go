package localfile

import (
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/tokensign"
	"go.temporal.io/server/common/tokensign/tokensigntest"
)

func writeKeyFile(t *testing.T, path string, specs []tokensigntest.KeySpec) {
	var b strings.Builder
	b.WriteString("keys:\n")
	for _, s := range specs {
		fmt.Fprintf(&b, "  - id: %q\n    secret: %s\n    state: %s\n", s.ID, base64.StdEncoding.EncodeToString(s.Secret), s.State)
	}
	writeFile(t, path, b.String())
}

func writeFile(t *testing.T, path, content string) {
	require.NoError(t, os.WriteFile(path+".tmp", []byte(content), 0o600))
	require.NoError(t, os.Rename(path+".tmp", path))
}

func keyFilePath(t *testing.T) string {
	return filepath.Join(t.TempDir(), "keys.yaml")
}

func spec(t *testing.T, state tokensign.KeyState) tokensigntest.KeySpec {
	return tokensigntest.KeySpec{ID: tokensigntest.RandomKeyID(t), Secret: tokensigntest.RandomSecret(t), State: state}
}

func TestProviderSuite(t *testing.T) {
	tokensigntest.RunProviderSuite(t, func(t *testing.T, specs []tokensigntest.KeySpec) tokensign.KeyProvider {
		path := keyFilePath(t)
		writeKeyFile(t, path, specs)
		p, err := New(Config{KeyFile: path}, log.NewTestLogger())
		require.NoError(t, err)
		return p
	})
}

func TestNew_RejectsUnsafeFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("file mode bits are not checked on Windows")
	}
	path := keyFilePath(t)
	writeKeyFile(t, path, []tokensigntest.KeySpec{spec(t, tokensign.KeyStateActive)})

	for _, mode := range []os.FileMode{0o640, 0o604, 0o660, 0o644} {
		require.NoError(t, os.Chmod(path, mode))
		_, err := New(Config{KeyFile: path}, log.NewTestLogger())
		require.ErrorContains(t, err, "group or others", "mode %v", mode)
	}
	for _, mode := range []os.FileMode{0o600, 0o400} {
		require.NoError(t, os.Chmod(path, mode))
		_, err := New(Config{KeyFile: path}, log.NewTestLogger())
		require.NoError(t, err, "mode %v", mode)
	}

	_, err := New(Config{KeyFile: t.TempDir()}, log.NewTestLogger())
	require.ErrorContains(t, err, "not a regular file")
	_, err = New(Config{KeyFile: filepath.Join(t.TempDir(), "missing")}, log.NewTestLogger())
	require.Error(t, err)
	_, err = New(Config{}, log.NewTestLogger())
	require.Error(t, err)
}

// A symlink to a private file is fine; Kubernetes secret volumes mount files that way.
func TestNew_FollowsSymlink(t *testing.T) {
	path := keyFilePath(t)
	writeKeyFile(t, path, []tokensigntest.KeySpec{spec(t, tokensign.KeyStateActive)})
	link := filepath.Join(t.TempDir(), "link.yaml")
	require.NoError(t, os.Symlink(path, link))
	_, err := New(Config{KeyFile: link}, log.NewTestLogger())
	require.NoError(t, err)
}

func TestParse_Errors(t *testing.T) {
	secret := base64.StdEncoding.EncodeToString(make([]byte, 32))
	short := base64.StdEncoding.EncodeToString(make([]byte, 31))
	for name, tc := range map[string]struct {
		content string
		err     string
	}{
		"not yaml":      {"keys: [", "not valid YAML"},
		"unknown field": {"keys:\n  - id: a\n    secret: " + secret + "\n    state: active\n    algorithm: none\n", "not valid YAML"},
		"no id":         {"keys:\n  - secret: " + secret + "\n    state: active\n", "has no id"},
		"bad state":     {"keys:\n  - id: a\n    secret: " + secret + "\n    state: retired\n", "unknown key state"},
		"no state":      {"keys:\n  - id: a\n    secret: " + secret + "\n", "unknown key state"},
		"bad base64":    {"keys:\n  - id: a\n    secret: '!!!'\n    state: active\n", "not valid base64"},
		"short secret":  {"keys:\n  - id: a\n    secret: " + short + "\n    state: active\n", "need at least 32"},
		"two active": {"keys:\n  - id: a\n    secret: " + secret + "\n    state: active\n" +
			"  - id: b\n    secret: " + secret + "\n    state: active\n", "both active"},
		"duplicate id": {"keys:\n  - id: a\n    secret: " + secret + "\n    state: active\n" +
			"  - id: a\n    secret: " + secret + "\n    state: revoked\n", "duplicate"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parse([]byte(tc.content))
			require.ErrorContains(t, err, tc.err)
		})
	}
}

// A YAML error must not echo the file, which holds secrets.
func TestParse_ErrorDoesNotLeakSecret(t *testing.T) {
	_, err := parse([]byte("keys:\n  - id: a\n    secret: c2VjcmV0LXNlY3JldA==\n    state: active\n  bogus"))
	require.Error(t, err)
	require.NotContains(t, err.Error(), "c2VjcmV0")
}

func TestParse_EmptyFileHasNoKeys(t *testing.T) {
	kr, err := parse([]byte("keys: []\n"))
	require.NoError(t, err)
	_, err = kr.SigningKey()
	require.ErrorIs(t, err, tokensign.ErrUnknownKey)
}

func TestReload(t *testing.T) {
	path := keyFilePath(t)
	k1 := spec(t, tokensign.KeyStateActive)
	writeKeyFile(t, path, []tokensigntest.KeySpec{k1})
	p, err := New(Config{KeyFile: path}, log.NewTestLogger())
	require.NoError(t, err)

	activeID := func() string {
		key, err := p.SigningKey(t.Context(), "kind", "ns")
		require.NoError(t, err)
		return key.ID()
	}
	require.Equal(t, k1.ID, activeID())

	// Rotate: K2 active, K1 verify-only.
	k2 := spec(t, tokensign.KeyStateActive)
	k1.State = tokensign.KeyStateVerifyOnly
	writeKeyFile(t, path, []tokensigntest.KeySpec{k1, k2})
	require.NoError(t, p.reload())
	require.Equal(t, k2.ID, activeID())
	_, err = p.VerifyingKey(t.Context(), "kind", "ns", k1.ID)
	require.NoError(t, err)

	// A bad edit keeps the keys already loaded.
	writeFile(t, path, "keys: [")
	require.ErrorContains(t, p.reload(), "key file is not valid YAML")
	require.Equal(t, k2.ID, activeID())

	// Revoke K1.
	k1.State = tokensign.KeyStateRevoked
	writeKeyFile(t, path, []tokensigntest.KeySpec{k1, k2})
	require.NoError(t, p.reload())
	_, err = p.VerifyingKey(t.Context(), "kind", "ns", k1.ID)
	require.ErrorIs(t, err, tokensign.ErrKeyRevoked)

	// Dropping K1 from the file is allowed: its tokens now fail as unknown-key, not revoked.
	writeKeyFile(t, path, []tokensigntest.KeySpec{k2})
	require.NoError(t, p.reload())
	_, err = p.VerifyingKey(t.Context(), "kind", "ns", k1.ID)
	require.ErrorIs(t, err, tokensign.ErrUnknownKey)
	require.Equal(t, k2.ID, activeID())

	// Leaving no active key takes effect at once; the old active key is not kept.
	k2.State = tokensign.KeyStateVerifyOnly
	writeKeyFile(t, path, []tokensigntest.KeySpec{k2})
	require.NoError(t, p.reload())
	_, err = p.SigningKey(t.Context(), "kind", "ns")
	require.ErrorIs(t, err, tokensign.ErrUnknownKey)
	_, err = p.VerifyingKey(t.Context(), "kind", "ns", k2.ID)
	require.NoError(t, err)
}

func TestStartStop(t *testing.T) {
	path := keyFilePath(t)
	writeKeyFile(t, path, []tokensigntest.KeySpec{spec(t, tokensign.KeyStateActive)})

	p, err := New(Config{KeyFile: path}, log.NewTestLogger())
	require.NoError(t, err)
	p.Start()
	p.Start()
	p.Stop()
	p.Stop()

	// Stop without Start must not block, and Start after Stop must not start the loop.
	p, err = New(Config{KeyFile: path}, log.NewTestLogger())
	require.NoError(t, err)
	p.Stop()
	p.Start()
	require.Equal(t, common.DaemonStatusStopped, p.status.Load())
}
