//go:build integration

package docker

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/testutil"
)

func TestIntegration_XFS_ImportQuotaObservation(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	p := selectedQuotaInstance(t)
	ctx := t.Context()
	const id uint32 = 0x8000ff01
	child := filepath.Join(mount, "stage")
	require.NoError(t, os.Mkdir(child, 0o700))
	root, err := os.OpenRoot(child)
	require.NoError(t, err)
	defer func() { _ = root.Close() }()
	dir, err := root.Open(".")
	require.NoError(t, err)
	defer func() { _ = dir.Close() }()
	_, err = readImportQuota(ctx, dir, id)
	require.ErrorIs(t, err, errAbsentProject)
	// Independent setup through the ordinary test tooling on this
	// disposable filesystem. This PR adds no quota writer.
	run := func(cmd string) {
		t.Helper()
		body, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(cmd, mount)...).CombinedOutput()
		require.NoError(t, err, "%s", body)
	}
	run(xfsLimitCmd(id, "30g", inodeHardFloor))
	q, err := readImportQuota(ctx, dir, id)
	require.NoError(t, err)
	require.Zero(t, q.inodeCount)
	require.Equal(t, uint64(30*(1<<30)/512), q.blockHard)
	require.ErrorIs(t, p.checkImportQuota(id, q), errImportQuota)
	require.NoError(t, (linuxXFSProjectAttributes{}).SetProjectID(root, id))
	require.NoError(t, writeProjectIDFileInVolumeRoot(root, id))
	require.NoError(t, dir.Sync())
	require.NoError(t, os.Rename(child, child+"-moved"))
	q, err = readImportQuota(ctx, dir, id)
	require.NoError(t, err)
	require.Equal(t, uint64(2), q.inodeCount)
	require.NoError(t, p.checkImportQuota(id, q))
	marker, err := root.Open(projectIDFile)
	require.NoError(t, err)
	defer func() { _ = marker.Close() }()
	_, err = readImportQuota(ctx, marker, id)
	require.ErrorIs(t, err, errImportQuota)

	// Exercise the kernel's basic block unit with actual charged data.
	f, err := root.Create("tenant")
	require.NoError(t, err)
	_, err = f.Write(make([]byte, 2<<20))
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
	after, err := readImportQuota(ctx, dir, id)
	require.NoError(t, err)
	require.GreaterOrEqual(t, after.blockCount, q.blockCount+4096)
	require.Equal(t, uint64(3), after.inodeCount)
	require.NoError(t, p.checkImportQuota(id, after))

	run(xfsLimitCmd(id, "31g", inodeHardFloor))
	changed, err := readImportQuota(ctx, dir, id)
	require.NoError(t, err)
	require.ErrorIs(t, p.checkImportQuota(id, changed), errImportQuota)
	run("disable -p")
	_, err = readImportQuota(ctx, dir, id)
	require.Error(t, err)
	require.NotErrorIs(t, err, errAbsentProject)
	_, err = readImportQuota(ctx, dir, id+1)
	require.Error(t, err)
	require.NotErrorIs(t, err, errAbsentProject)
}
