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

	"github.com/manifest-network/fred/internal/testutil"
)

// Characterize the installed binary on synthetic local trees. Nothing
// here is a production launch adapter. The source includes invalid UTF-8,
// a default ACL, nested marker and scratch names, links crossing the two
// declared roots, absolute and relative symlinks, nanosecond times, user
// attributes and a sparse file.
func TestIntegration_TreeComparisonAfterRsync(t *testing.T) {
	// Linux 5.15 tmpfs can reject user.* attributes. Use the same
	// filesystem type as the source and destination volume owners.
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "930")
	to := filepath.Join(testutil.SetupXFSLoopback(t), "stage")
	require.NoError(t, os.Mkdir(to, 0o700))
	marker := filepath.Join(to, ".fred-project-id")
	require.NoError(t, os.WriteFile(marker, []byte("126"), 0600))
	require.NoError(t, os.Mkdir(filepath.Join(from, "_wp"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(from, "_wp", "ephemeral"), []byte("temporary"), 0600))
	require.NoError(t, unix.Setxattr(filepath.Join(from, "data", "alias"), "system.posix_acl_access", fixtureACL(4), 0))
	scope := sampleTransfer(t)
	source, err := observeAnchor(t, from).observeStopped(t.Context(), scope)
	require.NoError(t, err)

	// Transfer POSIX ACLs via -A. A privileged sender with -X alone
	// may also send the filesystem's private trusted.SGI_ACL_* aliases.
	cmd := exec.CommandContext(t.Context(), "rsync",
		"--recursive", "--links", "--perms", "--times", "--owner", "--group",
		"--numeric-ids", "--modify-window=-1", "--acls", "--xattrs",
		"--filter=+x user.*", "--filter=-x *",
		"--hard-links", "--sparse", "--one-file-system", "--fsync",
		"--exclude=/.fred-project-id", "--exclude=/_wp", "--", from+"/", to+"/")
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
	description, err := source.encodeDescription(scope)
	require.NoError(t, err)
	expected, err := parseDescription(scope, description)
	require.NoError(t, err)
	require.True(t, expected.matches(stage, scope))
	proof, err := observeAnchor(t, to).compareReceived(t.Context(), scope, source)
	require.NoError(t, err)
	facts, err := proof.Facts(scope)
	require.NoError(t, err)
	recheck := func() error {
		_, err := observeAnchor(t, to).recheckReceived(t.Context(), scope, facts.RootInode, facts.MarkerInode, facts.TreeSHA256)
		return err
	}
	require.NoError(t, recheck())

	// A successful rsync exit is only transport status. Detect a
	// subsequent same-size write even with the original times restored.
	require.NoError(t, os.WriteFile(filepath.Join(to, "var", "db", "x"), []byte("392"), 0600))
	normalizeTimes(t, to)
	corrupt, err := observeAnchor(t, to).observeReceived(t.Context(), scope)
	require.NoError(t, err)
	require.False(t, source.matches(corrupt, scope))
	require.False(t, expected.matches(corrupt, scope))
	require.ErrorIs(t, recheck(), errTree)
}

// A privileged inspector must reject a trusted attribute on the symlink
// itself. There is deliberately no referent for a following lookup to open.
func TestIntegration_TreeComparisonRejectsSymlinkAttribute(t *testing.T) {
	dir := filepath.Join(testutil.SetupXFSLoopback(t), "tree")
	for _, name := range []string{"data", "var/db", "var/shared/cache"} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, name), 0o700))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".fred-project-id"), []byte("17"), 0o600))
	link := filepath.Join(dir, "data", "link")
	require.NoError(t, os.Symlink("absent", link))
	scope := sampleTransfer(t)
	_, err := observeAnchor(t, dir).observeStopped(t.Context(), scope)
	require.NoError(t, err)
	require.NoError(t, unix.Lsetxattr(link, "trusted.fred_test", []byte("x"), unix.XATTR_CREATE))
	src, err := observeAnchor(t, dir).observeStopped(t.Context(), scope)
	require.ErrorIs(t, err, errMetadata)
	require.Zero(t, src)
	dst, err := observeAnchor(t, dir).observeReceived(t.Context(), scope)
	require.ErrorIs(t, err, errMetadata)
	require.Zero(t, dst)
}
