//go:build integration

package testutil

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// BuildRsyncBridge builds the same standalone command that is installed
// in the private test runtime. It needs no loader or shared libraries.
func BuildRsyncBridge(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bridge")
	cmd := exec.CommandContext(t.Context(), "go", "build", // #nosec G204 -- fixed test package and output beneath t.TempDir
		"-mod=readonly", "-buildvcs=false", "-trimpath",
		"-o", path, "github.com/manifest-network/fred/internal/backend/shared/cmd/fred-rsync-bridge")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	body, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", body)
	return path
}
