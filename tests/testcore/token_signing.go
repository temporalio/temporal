package testcore

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"go.temporal.io/server/common/tokensign"
	"go.temporal.io/server/common/tokensign/localfile"
)

// tokenSigningKeyFile writes one signing key file for the whole test process and returns its path.
// Every test cluster loads it, so clusters that replicate to each other share keys, as a real
// deployment's clusters must before any token kind leaves [tokensign.ModeOff]. Clusters outlive
// individual tests, so the file cannot live in a test's temp dir.
var tokenSigningKeyFile = sync.OnceValues(func() (string, error) {
	secret := make([]byte, tokensign.MinHMACSecretLen)
	if _, err := rand.Read(secret); err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp("", "temporal-test-token-signing-")
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, "keys.yaml")
	contents := fmt.Sprintf("keys:\n  - id: functional-test\n    secret: %s\n    state: active\n",
		base64.StdEncoding.EncodeToString(secret))
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		return "", err
	}
	return path, nil
})

func tokenSigningConfig() (localfile.Config, error) {
	path, err := tokenSigningKeyFile()
	if err != nil {
		return localfile.Config{}, fmt.Errorf("write token signing key file: %w", err)
	}
	return localfile.Config{KeyFile: path}, nil
}
