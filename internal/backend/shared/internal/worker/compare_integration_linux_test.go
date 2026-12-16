//go:build integration

package worker

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Characterize the installed binary on synthetic local trees. Nothing
// here is a production launch adapter. The source includes invalid UTF-8,
// a default ACL, nested marker and scratch names, links crossing the two
// declared roots, absolute and relative symlinks, nanosecond times, user
// attributes and a sparse file.
func TestIntegration_TreeComparisonAfterRsync(t *testing.T) {
	from := comparableFixture(t, "930")
	to := t.TempDir()
	marker := filepath.Join(to, ".fred-project-id")
	require.NoError(t, os.WriteFile(marker, []byte("126"), 0600))
	require.NoError(t, os.Mkdir(filepath.Join(from, "_wp"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(from, "_wp", "ephemeral"), []byte("temporary"), 0600))
	require.NoError(t, unix.Setxattr(filepath.Join(from, "data", "alias"), "system.posix_acl_access", fixtureACL(4), 0))
	scope := sampleTransfer(t)
	source, err := observeAnchor(t, from).observeStopped(t.Context(), scope)
	require.NoError(t, err)

	cmd := exec.CommandContext(t.Context(), "rsync", "--recursive", "--links", "--perms", "--times", "--owner", "--group", "--numeric-ids", "--modify-window=-1", "--acls", "--xattrs", "--hard-links", "--sparse", "--one-file-system", "--exclude=/.fred-project-id", "--exclude=/_wp", "--", from+"/", to+"/")
	cmd.Env = []string{"LC_ALL=C"}
	cmd.WaitDelay = 5 * time.Second
	body, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", body)
	got, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "126", string(got))
	require.NoDirExists(t, filepath.Join(to, "_wp"))
	require.DirExists(t, filepath.Join(to, "data", "_wp"))
	require.FileExists(t, filepath.Join(to, "data", ".fred-project-id"))
	stage, err := observeAnchor(t, to).observeReceived(t.Context(), scope)
	require.NoError(t, err)
	require.True(t, source.matches(stage, scope))
	proof, err := observeAnchor(t, to).compareReceived(t.Context(), scope, source)
	require.NoError(t, err)
	facts, err := proof.Facts(scope)
	require.NoError(t, err)
	recheck := func() error {
		return observeAnchor(t, to).recheckReceived(t.Context(), scope, facts.RootInode, facts.MarkerInode, facts.TreeSHA256)
	}
	require.NoError(t, recheck())

	// A successful rsync exit is only transport status. Detect a
	// subsequent same-size write even with the original times restored.
	require.NoError(t, os.WriteFile(filepath.Join(to, "var", "db", "x"), []byte("392"), 0600))
	normalizeTimes(t, to)
	corrupt, err := observeAnchor(t, to).observeReceived(t.Context(), scope)
	require.NoError(t, err)
	require.False(t, source.matches(corrupt, scope))
	require.ErrorIs(t, recheck(), errTree)
}
