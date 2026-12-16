package testutil

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// The wider backend still depends on Linux-only filesystem identity
// operations. Exercise the actual fallback sources and tests with those
// dependencies intact. The overlay removes Linux implementations from
// the worker, shared and stream packages and drops only the !linux constraint on the fallbacks.
func TestMigrationFallbacks(t *testing.T) {
	root, tmp := repoRoot(t), t.TempDir()
	replace := map[string]string{}
	packages := []string{"./internal/backend/shared", "./internal/backend/shared/internal/stream"}
	// On unsupported platforms the worker package contains only doc.go.
	// Do not let the host worker definitions satisfy a fallback import.
	for _, pkg := range append(packages, "./internal/backend/shared/internal/worker") {
		linux, err := filepath.Glob(filepath.Join(root, pkg, "*_linux*.go"))
		require.NoError(t, err)
		for _, path := range linux {
			replace[path] = ""
		}
		fallback, err := filepath.Glob(filepath.Join(root, pkg, "*_nonlinux*.go"))
		require.NoError(t, err)
		for _, path := range fallback {
			src, err := os.ReadFile(path)
			require.NoError(t, err)
			body, ok := bytes.CutPrefix(src, []byte("//go:build !linux\n"))
			require.True(t, ok, "unexpected build constraint on %s", path)
			replace[path] = filepath.Join(tmp, filepath.Base(pkg)+"_"+filepath.Base(path))
			require.NoError(t, os.WriteFile(replace[path], body, 0600))
		}
	}
	data, err := json.Marshal(map[string]map[string]string{"Replace": replace})
	require.NoError(t, err)
	overlay := filepath.Join(tmp, "overlay.json")
	require.NoError(t, os.WriteFile(overlay, data, 0600))
	args := []string{"test", "-mod=readonly", "-overlay=" + overlay, "-count=1", "-v", "-run", "^TestUnsupported(WorkerCannotConfirmDrain|MonitorAbortsAndReaps)$"}
	cmd := exec.CommandContext(t.Context(), "go", append(args, packages...)...)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	require.Contains(t, string(out), "--- PASS: TestUnsupportedWorkerCannotConfirmDrain")
	require.Contains(t, string(out), "--- PASS: TestUnsupportedMonitorAbortsAndReaps")
}
