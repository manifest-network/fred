//go:build integration

package e2e

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file are about a volume that is hard or impossible to
// delete: a tree a tenant can shape to break the removal, usage that outlives
// the volume, and an entry nothing can remove. The guarantee (G35) is the same
// in each: such a deletion never stops the backend or another lease, and its
// bytes stay counted until they are gone (ENG-1117).
//
// Each test therefore checks the same four outcomes. The backend keeps
// serving: the other leases run, and it closes one and deploys another. A
// restart succeeds. The disk of the volume is given to nobody else while any
// of it is left. And once the deletion can finish, the volume and its quota
// entry go, its lease is closed, and the next volume starts empty.
//
// The trees and files are made on the host. What the backend deletes is the
// same whoever made it.
//
// Each test names its guard, and was shown to fail against a docker-backend
// built without it and to pass against one built without the others'
// (CONTRIBUTING.md, "Proving a regression test"). If you change a guard, run
// that proof again.

// reasonVolumeDeletionInProgress is why a lease reports itself failed while
// its close waits for its volume to be deleted.
const reasonVolumeDeletionInProgress = "VolumeDeletionInProgress"

// fullDisk starts as many leases with a volume as the backend's disk holds:
// the fixture's total_disk_mb is 256, and a volume reserves 64.
func fullDisk(t *testing.T, b *Backend) []Spec {
	t.Helper()
	leases := make([]Spec, 4)
	for i := range leases {
		leases[i] = stateful("tenant-a")
		require.NoError(t, b.Client.Apply(t.Context(), leases[i]))
		requireStatus(t, b, leases[i].LeaseUUID, statusReady)
	}
	return leases
}

// dataOf returns the host directory of a lease's volume that its workload
// mounts at /data, and the XFS project that directory belongs to.
func dataOf(t *testing.T, b *Backend, lease Spec) (dir string, project int) {
	t.Helper()
	dir = volumeSource(t, requireOneRunningContainer(t, b, lease.LeaseUUID), "/data")
	project = ProjectID(t, dir)
	require.NotZero(t, project, "a volume belongs to a project")
	return dir, project
}

// buildChain makes a chain of directories, each inside the one before, depth
// levels deep in dir. Every level belongs to the account that owns dir, as it
// would if the workload had made it. It holds one directory open at a time:
// a path that long has no name the kernel accepts.
func buildChain(t *testing.T, dir string, depth int) {
	t.Helper()
	const flags = syscall.O_RDONLY | syscall.O_DIRECTORY | syscall.O_NOFOLLOW | syscall.O_CLOEXEC
	fd, err := syscall.Open(dir, flags, 0)
	require.NoError(t, err)
	var owner syscall.Stat_t
	require.NoError(t, syscall.Fstat(fd, &owner))
	for level := range depth {
		require.NoError(t, syscall.Mkdirat(fd, "d", 0o755), "level %d", level)
		next, err := syscall.Openat(fd, "d", flags, 0)
		require.NoError(t, err, "level %d", level)
		require.NoError(t, syscall.Fchown(next, int(owner.Uid), int(owner.Gid)), "level %d", level)
		require.NoError(t, syscall.Close(fd))
		fd = next
	}
	require.NoError(t, syscall.Close(fd))
}

// chargeOutsideFile writes a file of the given size beside the backend's
// volume path, outside every volume, and charges it to an XFS project. The
// project keeps that usage until the file is removed.
func chargeOutsideFile(t *testing.T, b *Backend, project, megabytes int) string {
	t.Helper()
	path := filepath.Join(filepath.Dir(b.VolumePath), "charged-to-"+strconv.Itoa(project))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // G304: a path on the fixture's mount
	require.NoError(t, err)
	_, err = file.Write(make([]byte, megabytes<<20))
	require.NoError(t, err)
	require.NoError(t, file.Sync())
	require.NoError(t, file.Close())
	xfsIO(t, path, fmt.Sprintf("chproj %d", project))
	require.Equal(t, project, ProjectID(t, path), "the file must be in the volume's project")
	return path
}

// plantUndeletable puts a file in dir that no account can remove, root
// included, until release is called: the file is immutable. The directory
// that holds it cannot be removed either.
func plantUndeletable(t *testing.T, dir string) (path string, release func()) {
	t.Helper()
	path = filepath.Join(dir, "undeletable")
	require.NoError(t, os.WriteFile(path, []byte("kept"), 0o600))
	// Read-only: an immutable file cannot be opened for writing, by anyone.
	xfsIO(t, path, "-r", "chattr +i")
	_, err := os.OpenFile(path, os.O_WRONLY, 0) //nolint:gosec // G304: a path under the fixture's volume directory
	require.ErrorIs(t, err, syscall.EPERM, "the file must be immutable")
	released := false
	release = func() {
		t.Helper()
		released = true
		xfsIO(t, path, "-r", "chattr -i")
		file, err := os.OpenFile(path, os.O_WRONLY, 0) //nolint:gosec // G304: a path under the fixture's volume directory
		if err == nil {
			require.NoError(t, file.Close())
			return
		}
		// The backend may have removed it already.
		require.ErrorIs(t, err, os.ErrNotExist, "the file must no longer be immutable")
	}
	t.Cleanup(func() {
		if !released {
			// Not the test's context: that one is canceled before cleanup runs.
			_ = exec.CommandContext(context.Background(), "xfs_io", "-r", "-c", "chattr -i", path).Run() //nolint:gosec // G204: a fixed tool on a fixture-built path
		}
	})
	return path, release
}

// xfsIO runs one xfs_io command on a host path. The last argument is the
// command; the ones before it are options of xfs_io itself. The caller
// checks what the command changed.
func xfsIO(t *testing.T, path string, args ...string) {
	t.Helper()
	command := args[len(args)-1]
	argv := append(append([]string{}, args[:len(args)-1]...), "-c", command, path)
	out, err := exec.CommandContext(t.Context(), "xfs_io", argv...).CombinedOutput() //nolint:gosec // G204: a fixed tool on a fixture-built path
	require.NoError(t, err, "xfs_io %s %s: %s", command, path, out)
}

// openFileLimit reads the soft and the hard limit on open files of the
// backend's process.
func openFileLimit(t *testing.T, b *Backend) (soft, hard int) {
	t.Helper()
	limits, err := os.ReadFile(fmt.Sprintf("/proc/%d/limits", b.process.cmd.Process.Pid))
	require.NoError(t, err)
	for _, line := range strings.Split(string(limits), "\n") {
		if rest, found := strings.CutPrefix(line, "Max open files"); found {
			fields := strings.Fields(rest)
			require.GreaterOrEqual(t, len(fields), 2, "limits line: %s", line)
			soft, err = strconv.Atoi(fields[0])
			require.NoError(t, err, "limits line: %s", line)
			hard, err = strconv.Atoi(fields[1])
			require.NoError(t, err, "limits line: %s", line)
			return soft, hard
		}
	}
	require.Failf(t, "no limit on open files", "%s", limits)
	return 0, 0
}

// startClose sends a close until the backend answers that it is done or that
// it is pending. A pending close goes on in the backend; the lease's
// containers going away shows that it has reached the lease.
func startClose(t *testing.T, b *Backend, leaseUUID string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		err := b.Client.Close(t.Context(), leaseUUID)
		var status *StatusError
		if errors.As(err, &status) && status.Code == CodeLifecyclePending {
			return
		}
		assert.NoError(collect, err)
	}, 2*time.Minute, time.Second)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		containers, err := b.TryContainers(leaseUUID)
		if assert.NoError(collect, err) {
			assert.Empty(collect, containers, "the close must remove the lease's containers")
		}
	}, 2*time.Minute, time.Second)
}

// listed reports whether the backend lists the lease.
func listed(t *testing.T, b *Backend, leaseUUID string) (bool, error) {
	t.Helper()
	leases, err := b.Client.List(t.Context())
	for _, lease := range leases {
		if lease.UUID == leaseUUID {
			return true, err
		}
	}
	return false, err
}

// requireClosed waits until the backend no longer lists the lease and its
// volumes are gone from disk. A lease that reported a failure goes on
// answering for itself after its close
// (TestBackend_FailedDeployStaysExplained), so a lease the backend still
// answers for may be closed all the same.
func requireClosed(t *testing.T, b *Backend, leaseUUID string, within time.Duration) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		open, err := listed(t, b, leaseUUID)
		if assert.NoError(collect, err) {
			assert.False(collect, open, "the backend still lists lease %s", leaseUUID)
		}
		roots, err := volumeRoots(b, leaseUUID)
		assert.NoError(collect, err)
		assert.Empty(collect, roots, "the lease's volumes must be gone")
	}, within, 2*time.Second)
}

// finishClose sends a close, as providerd goes on doing, until the backend
// accepts it or no longer lists the lease, and then waits until the lease is
// closed and its volumes are gone.
func finishClose(t *testing.T, b *Backend, leaseUUID string, within time.Duration) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		closeErr := b.Client.Close(t.Context(), leaseUUID)
		if closeErr == nil {
			return
		}
		open, err := listed(t, b, leaseUUID)
		if assert.NoError(collect, err) {
			assert.False(collect, open, "the close of lease %s must finish: %v", leaseUUID, closeErr)
		}
	}, within, 2*time.Second)
	requireClosed(t, b, leaseUUID, 2*time.Minute)
}

// requireCloseWaitsForItsDeletion is what 0.14 shows while a lease's volume
// cannot be deleted: the close is taken and stays pending, and the lease
// reports itself failed because its volume is still being deleted. The other
// assertions in this file are about what a stuck deletion costs. This one is
// about how it is reported, and is the only one a backend that settles the
// close before the bytes are gone would change.
func requireCloseWaitsForItsDeletion(t *testing.T, b *Backend, leaseUUID string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		err := b.Client.Close(t.Context(), leaseUUID)
		var status *StatusError
		if assert.True(collect, errors.As(err, &status), "the close must stay pending: %v", err) {
			assert.Equal(collect, CodeLifecyclePending, status.Code, "%v", err)
		}
		lease, err := b.Client.Get(t.Context(), leaseUUID)
		if assert.NoError(collect, err, "the backend must still know the lease") {
			assert.Equal(collect, statusFailed, lease.Status)
			assert.Equal(collect, reasonVolumeDeletionInProgress, lease.Reason, "%s", lease.Message)
		}
	}, 2*time.Minute, time.Second)
}

// requireRunning checks that each lease is ready and runs its workload.
func requireRunning(t *testing.T, b *Backend, leases ...Spec) {
	t.Helper()
	for _, lease := range leases {
		requireStatus(t, b, lease.LeaseUUID, statusReady)
		requireOneRunningContainer(t, b, lease.LeaseUUID)
	}
}

// requireServes checks that the backend still does its work. Every given
// lease is ready and runs. The backend then closes the first of them,
// destroys its volume, and deploys a new lease in the disk that frees: on a
// full disk no lease can be deployed otherwise, and a lease without a volume
// reserves disk too. It returns the leases that run afterwards.
func requireServes(t *testing.T, b *Backend, running ...Spec) []Spec {
	t.Helper()
	requireRunning(t, b, running...)
	closeLease(t, b, running[0].LeaseUUID)
	requireDestroyed(t, b, running[0].LeaseUUID)
	replacement, _ := requireFits(t, b, 2*time.Minute)
	return append([]Spec{replacement}, running[1:]...)
}

// requireFits deploys a new lease with a volume, as soon as the backend has
// the disk for it, and checks that its volume starts empty in a project of
// its own with the SKU's whole disk. It returns the lease and its project.
func requireFits(t *testing.T, b *Backend, within time.Duration) (Spec, int) {
	t.Helper()
	var lease Spec
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		// A refused lease is not sent again: each attempt is a new lease.
		lease = stateful("tenant-b")
		assert.NoError(collect, b.Client.Apply(t.Context(), lease))
	}, within, 2*time.Second)
	requireStatus(t, b, lease.LeaseUUID, statusReady)
	dir, project := dataOf(t, b, lease)
	require.Less(t, b.QuotaUsedKB(t, project), 1024, "a new volume must start empty")
	require.Equal(t, statefulDiskMB*1024, b.QuotaLimitKB(t, dir), "a new volume has the SKU's whole disk")
	return lease, project
}

// TestBackend_TreeDeeperThanTheFileLimitIsDeleted closes a lease whose volume
// holds a chain of directories deeper than the number of files the backend
// may hold open. A removal that keeps every level open runs out of files on
// such a tree, and a tenant can build one at will. Before 0.14.0 a deletion
// that failed stopped the backend, and every start ran the same deletion
// again, so one lease stopped the backend for good (ENG-1117). The volume
// must be deleted like any other.
//
// Guard: the removal of a volume's content holds a bounded number of
// directories open, whatever the depth of the tree.
func TestBackend_TreeDeeperThanTheFileLimitIsDeleted(t *testing.T) {
	const (
		fileLimit = 512
		depth     = 4096
	)
	b := StartBackendWithConfig(t, destroysOnClose)
	b.Stop()
	b.OpenFiles = fileLimit
	b.Start()
	// Without this the backend has the limit of the test binary, and the
	// test would show nothing.
	soft, hard := openFileLimit(t, b)
	require.Equal(t, fileLimit, soft, "the backend's soft limit on open files")
	require.Equal(t, fileLimit, hard, "the backend's hard limit on open files")

	bystander := stateful("tenant-b")
	require.NoError(t, b.Client.Apply(t.Context(), bystander))
	requireStatus(t, b, bystander.LeaseUUID, statusReady)
	victim := stateful("tenant-a")
	require.NoError(t, b.Client.Apply(t.Context(), victim))
	requireStatus(t, b, victim.LeaseUUID, statusReady)
	data, project := dataOf(t, b, victim)
	buildChain(t, data, depth)

	finishClose(t, b, victim.LeaseUUID, 2*time.Minute)
	requireNoQuotaLeft(t, b, 1, project)
	running := requireServes(t, b, bystander)

	b.Stop()
	b.Start()
	requireServes(t, b, running...)
}

// TestBackend_TreeDeeperThanTheRemovalBoundIsDeleted closes a lease whose
// volume holds a chain of directories deeper than the removal follows in one
// descent: 65,536 levels. The removal must cut such a tree into pieces it can
// follow, and delete all of it. The chain takes 70,000 of the 262,144 inodes
// a volume may hold.
//
// Guard: the removal cuts a tree past its bound instead of refusing it.
func TestBackend_TreeDeeperThanTheRemovalBoundIsDeleted(t *testing.T) {
	const depth = 70_000
	b := StartBackendWithConfig(t, destroysOnClose)
	bystander := stateful("tenant-b")
	require.NoError(t, b.Client.Apply(t.Context(), bystander))
	requireStatus(t, b, bystander.LeaseUUID, statusReady)
	victim := stateful("tenant-a")
	require.NoError(t, b.Client.Apply(t.Context(), victim))
	requireStatus(t, b, victim.LeaseUUID, statusReady)
	data, project := dataOf(t, b, victim)
	buildChain(t, data, depth)
	used, limit := b.InodeQuota(t, data)
	require.Greater(t, used, depth, "every level of the chain must be in the volume's project")
	require.Greater(t, limit, used)

	// A tree this deep can outlast the attempt a close makes itself. The
	// backend then goes on in the background, a slice at a time.
	startClose(t, b, victim.LeaseUUID)
	running := requireServes(t, b, bystander)
	finishClose(t, b, victim.LeaseUUID, 10*time.Minute)
	requireNoQuotaLeft(t, b, 1, project)

	b.Stop()
	b.Start()
	requireServes(t, b, running...)
}

// TestBackend_UsageLeftOnADestroyedVolumesProjectStaysCounted destroys a
// volume while a file outside it is charged to its XFS project, as a tenant
// could arrange before workloads lost the means to (ENG-1118). The volume's
// directory goes and its lease closes, but the project still has usage, and
// its limit is all that bounds that usage. So the volume's disk stays counted:
// with the rest of the disk in use, a new lease is refused, also after a
// restart. A lease that fits elsewhere gets a project of its own and starts
// empty. Once the file is removed, the project's quota entry goes and the
// disk is free again.
//
// Guard: admission counts the footprint of a destroyed volume whose project
// still has usage.
func TestBackend_UsageLeftOnADestroyedVolumesProjectStaysCounted(t *testing.T) {
	const leftMB = 1
	b := StartBackendWithConfig(t, destroysOnClose)
	leases := fullDisk(t, b)
	victim, freed, others := leases[0], leases[1], leases[2:]
	data, project := dataOf(t, b, victim)
	outside := chargeOutsideFile(t, b, project, leftMB)

	closeLease(t, b, victim.LeaseUUID)
	requireGone(t, b, victim.LeaseUUID)
	require.NoDirExists(t, data, "the volume's directory must be gone")
	require.GreaterOrEqual(t, b.QuotaUsedKB(t, project), leftMB*1024, "the file must still be charged to the destroyed volume's project")
	requireRefusedForCapacity(t, b, "while the destroyed volume's project has usage")

	// Another volume's disk is free for the taking. The one lease it has
	// room for must not be given the project that still has usage.
	closeLease(t, b, freed.LeaseUUID)
	requireDestroyed(t, b, freed.LeaseUUID)
	next, nextProject := requireFits(t, b, 2*time.Minute)
	require.NotEqual(t, project, nextProject, "a new volume must not share the project that still has usage")
	require.GreaterOrEqual(t, b.QuotaUsedKB(t, project), leftMB*1024, "the leftover usage stays with the destroyed volume's project")
	requireRefusedForCapacity(t, b, "with the freed disk taken")

	b.Stop()
	b.Start()
	requireRefusedForCapacity(t, b, "after a restart")
	running := append([]Spec{next}, others...)
	requireRunning(t, b, running...)

	// The backend looks again at a deletion it could not finish about every
	// half minute, and less often the longer it has failed.
	require.NoError(t, os.Remove(outside))
	_, lastProject := requireFits(t, b, 5*time.Minute)
	// The project is free again, so the new volume may have been given it.
	var cleared []int
	if lastProject != project {
		cleared = append(cleared, project)
	}
	requireNoQuotaLeft(t, b, 4, cleared...)
	requireRunning(t, b, running...)
}

// TestBackend_VolumeThatCannotBeDeletedHoldsOnlyItsOwnLease closes a lease
// whose volume holds a file the backend cannot remove. The deletion cannot
// finish, and that must cost the one lease only: its close stays pending and
// its disk stays counted, while the backend serves every other lease and
// starts again after a crash. When the file can be removed, the backend
// finishes the deletion by itself and the close completes.
//
// Guard: an entry that cannot be removed holds the deletion of its own
// volume, and is not a failure of the backend's storage.
func TestBackend_VolumeThatCannotBeDeletedHoldsOnlyItsOwnLease(t *testing.T) {
	b := StartBackendWithConfig(t, destroysOnClose)
	leases := fullDisk(t, b)
	victim, others := leases[0], leases[1:]
	data, project := dataOf(t, b, victim)
	stuck, release := plantUndeletable(t, data)

	requireCloseWaitsForItsDeletion(t, b, victim.LeaseUUID)
	require.Empty(t, b.Containers(t, victim.LeaseUUID), "a pending close has stopped the workload")
	require.FileExists(t, stuck)
	requireRefusedForCapacity(t, b, "while the deletion is stuck")
	others = requireServes(t, b, others...)
	requireRefusedForCapacity(t, b, "with the freed disk taken")

	b.Kill()
	b.Start()
	require.FileExists(t, stuck)
	requireRefusedForCapacity(t, b, "after a crash with the deletion stuck")
	others = requireServes(t, b, others...)

	// The backend looks again at a deletion it could not finish about every
	// half minute, and less often the longer it has failed.
	release()
	finishClose(t, b, victim.LeaseUUID, 5*time.Minute)
	requireNoQuotaLeft(t, b, 3, project)
	requireFits(t, b, 2*time.Minute)
	requireRunning(t, b, others...)
}

// TestBackend_StuckDeletionsDoNotDelayAnother closes four leases whose
// volumes cannot be deleted, more than the backend retries at once, and then
// lets one of them go. That one must be finished while the other three stay
// stuck, the backend must serve and restart meanwhile, and the three must
// keep their disk counted until they can be deleted too.
//
// Guard: the one of TestBackend_VolumeThatCannotBeDeletedHoldsOnlyItsOwnLease.
// This test has none of its own: no single change was found that breaks it
// alone.
func TestBackend_StuckDeletionsDoNotDelayAnother(t *testing.T) {
	b := StartBackendWithConfig(t, destroysOnClose)
	leases := fullDisk(t, b)
	projects := make([]int, len(leases))
	files := make([]string, len(leases))
	releases := make([]func(), len(leases))
	for i, lease := range leases {
		var data string
		data, projects[i] = dataOf(t, b, lease)
		files[i], releases[i] = plantUndeletable(t, data)
	}
	for i, lease := range leases {
		startClose(t, b, lease.LeaseUUID)
		require.FileExists(t, files[i])
	}
	requireRefusedForCapacity(t, b, "with four deletions stuck")

	// The last one can now be deleted. Nothing sends its close again here:
	// the backend must come back to it by itself, past the three it cannot
	// finish.
	const freed = 3
	releases[freed]()
	requireClosed(t, b, leases[freed].LeaseUUID, 5*time.Minute)
	requireNoQuotaLeft(t, b, 3, projects[freed])
	for _, file := range files[:freed] {
		require.FileExists(t, file, "the other deletions are still stuck")
	}
	next, _ := requireFits(t, b, 2*time.Minute)
	requireRefusedForCapacity(t, b, "with three deletions stuck")
	running := requireServes(t, b, next)

	b.Stop()
	b.Start()
	for _, file := range files[:freed] {
		require.FileExists(t, file)
	}
	requireRefusedForCapacity(t, b, "after a restart with three deletions stuck")
	running = requireServes(t, b, running...)

	for _, release := range releases[:freed] {
		release()
	}
	for _, lease := range leases[:freed] {
		finishClose(t, b, lease.LeaseUUID, 5*time.Minute)
	}
	requireNoQuotaLeft(t, b, 1, projects[:freed]...)
	requireRunning(t, b, running...)
}
