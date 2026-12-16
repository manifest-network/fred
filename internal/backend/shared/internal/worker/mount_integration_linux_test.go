//go:build integration

package worker

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/testutil"
)

func testRuntimeRoot(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"volume", "empty-dir"} {
		require.NoError(t, os.Mkdir(filepath.Join(dir, name), 0755))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "empty-file"), nil, 0444))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "runtime"), []byte("trusted"), 0444))
	return dir
}

// Only the mount and credential tests need to inject deliberately
// malformed directory layouts after the image builder's checks.
func mockRuntime(t *testing.T, space loaderSpace, role treeSide) privateRuntime {
	t.Helper()
	raw := os.NewFile(4, "runtime")
	fd, err := unix.OpenTree(int(raw.Fd()), "", mountClone)
	require.NoError(t, err)
	require.NoError(t, raw.Close())
	require.NoError(t, unix.MountSetattr(fd, "", unix.AT_EMPTY_PATH, &unix.MountAttr{Attr_set: mountRuntime, Propagation: unix.MS_PRIVATE}))
	space.loaderThread.imageSpent.Store(true)
	return privateRuntime{imageRoot: os.NewFile(uintptr(fd), "fixture"), imageOwner: space.loaderThread, imageRole: role}
}

// Keep refusal coverage independent of the host's test directory.
func nonXFSFixture(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	var stat unix.Statfs_t
	require.NoError(t, unix.Statfs(base, &stat))
	if stat.Type == unix.XFS_SUPER_MAGIC {
		ram, err := os.MkdirTemp("/dev/shm", "fred-mount-")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, os.RemoveAll(ram)) })
		base = ram
		require.NoError(t, unix.Statfs(base, &stat))
		require.NotEqualValues(t, unix.XFS_SUPER_MAGIC, stat.Type)
	}
	return filepath.Join(base, "volume")
}

func TestIntegration_WorkerMountBoundary(t *testing.T) {
	// The parent never changes namespaces or mount propagation. Nested
	// work happens only in a new PID namespace inside an isolated child.
	if unix.Getpid() == 1 {
		t.Skip("test parent must run outside the loader's PID namespace")
	}
	_, err := enterLoaderSpace()
	require.ErrorIs(t, err, errIsolation)
	fs := testutil.SetupXFSLoopback(t)
	t.Run("failed entry", checkFailedLoaderEntry)
	for _, tc := range []struct {
		name string
		side treeSide
	}{
		{"read-only", stoppedTree}, {"writable", stagedTree}, {"rejected loan", stoppedTree},
		{"source pipe", stoppedTree}, {"stage report", stagedTree},
		{"unexpected workspace", stagedTree}, {"changed marker", stoppedTree},
		{"bad mask", stoppedTree}, {"missing runtime mountpoint", stagedTree},
		{"non-xfs", stoppedTree}, {"noexec image", stoppedTree}, {"nonempty workspace mask", stoppedTree},
	} {
		t.Run(tc.name, func(t *testing.T) {
			image := testRuntimeRoot(t)
			dir := filepath.Join(fs, tc.name)
			if tc.name == "non-xfs" {
				dir = nonXFSFixture(t)
			}
			require.NoError(t, os.Mkdir(dir, 0700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, volumetree.ProjectMarker), []byte("17"), 0600))
			require.NoError(t, os.Mkdir(filepath.Join(dir, "data"), 0700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "data", "object"), []byte("tenant"), 0600))
			require.NoError(t, os.Symlink("/runtime", filepath.Join(dir, "data", "escape")))
			if tc.side == stoppedTree || tc.name == "unexpected workspace" {
				require.NoError(t, os.Mkdir(filepath.Join(dir, volumetree.WritablePaths), 0700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, volumetree.WritablePaths, "private"), []byte("hidden"), 0600))
			}
			switch tc.name {
			case "source pipe":
				comparableFixtureIn(t, dir, "17")
			case "nonempty workspace mask":
				require.NoError(t, os.WriteFile(filepath.Join(image, "empty-dir", "secret"), []byte("hidden"), 0400))
			case "bad mask":
				require.NoError(t, os.WriteFile(filepath.Join(image, "empty-file"), []byte("bad"), 0600))
			case "missing runtime mountpoint":
				require.NoError(t, os.Remove(filepath.Join(image, "volume")))
				require.NoError(t, os.Symlink("/tmp", filepath.Join(image, "volume")))
			}
			a := observeAnchor(t, dir)
			sender, endpoint, err := a.prepareLoan(sampleTransfer(t), tc.side)
			require.NoError(t, err)
			defer sender.abandonLoan()
			defer endpoint.Close()
			want := sender.pendingLoan.loanExpected
			runtimeRoot, err := os.Open(image)
			require.NoError(t, err)
			defer runtimeRoot.Close()
			exe, err := os.Executable()
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, exe, "-test.run=^TestWorkerMountChild$", "-test.v")
			cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWPID | unix.CLONE_NEWNET}
			cmd.ExtraFiles = []*os.File{endpoint, runtimeRoot}
			cmd.Env = []string{"FRED_TEST_MOUNT=" + tc.name,
				"FRED_TEST_MOUNT_ROLE=" + strconv.Itoa(int(want.loanRole)),
				"FRED_TEST_MOUNT_EXPECT=" + hex.EncodeToString(want.loanDigest[:]), "GORACE=atexit_sleep_ms=0"}
			var output bytes.Buffer
			cmd.Stdout, cmd.Stderr = &output, &output
			require.NoError(t, cmd.Start())
			require.NoError(t, endpoint.Close())
			if _, submitErr := sender.submitLoan(want); submitErr != nil {
				cancel()
				_ = cmd.Wait()
				t.Fatalf("loan failed: %v, %s", submitErr, output.String())
			}
			err = cmd.Wait()
			require.NoError(t, err, "%s", output.String())
			require.Contains(t, output.String(), "--- PASS: TestWorkerMountChild ")
			body, err := os.ReadFile(filepath.Join(dir, volumetree.ProjectMarker))
			require.NoError(t, err)
			require.Equal(t, "17", string(body))
			if tc.side == stoppedTree {
				data, err := os.ReadFile(filepath.Join(dir, volumetree.WritablePaths, "private"))
				require.NoError(t, err)
				require.Equal(t, "hidden", string(data))
			}
			body, err = os.ReadFile(filepath.Join(dir, "data", "object"))
			require.NoError(t, err)
			if tc.name == "writable" {
				require.Equal(t, "updated", string(body))
			} else {
				require.Equal(t, "tenant", string(body))
			}
			require.NoFileExists(t, filepath.Join(image, "volume", "data", "object"))
		})
	}
}

func checkFailedLoaderEntry(t *testing.T) {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestWorkerMountChild$", "-test.v")
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWPID | unix.CLONE_NEWNET}
	cmd.Env = []string{"FRED_TEST_MOUNT=failed entry", "GORACE=atexit_sleep_ms=0"}
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "--- PASS: TestWorkerMountChild ")
}

// This child is the only process under test that can acquire a loader
// thread. Always exit on setup failure. Never resume ordinary tests here.
func TestWorkerMountChild(t *testing.T) {
	scenario := os.Getenv("FRED_TEST_MOUNT")
	if scenario == "" {
		return
	}
	if scenario == "failed entry" {
		// Force the namespace switch to fail on this disposable PID 1
		// thread. A later call must refuse even with its rights restored.
		runtime.LockOSThread()
		require.Equal(t, 1, unix.Getpid())
		caps, err := callingRights()
		require.NoError(t, err)
		require.NotZero(t, caps[0].Effective&(1<<unix.CAP_SYS_ADMIN))
		less := caps
		less[0].Effective &^= 1 << unix.CAP_SYS_ADMIN
		header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
		require.NoError(t, unix.Capset(&header, &less[0]))
		first, err := enterLoaderSpace()
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, first)
		require.True(t, loaderEntered.Load())
		require.NoError(t, unix.Capset(&header, &caps[0]))
		repeat, err := enterLoaderSpace()
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, repeat)
		return
	}
	space, err := enterLoaderSpace()
	require.NoError(t, err)
	second, err := enterLoaderSpace()
	require.ErrorIs(t, err, errIsolation)
	require.Zero(t, second)
	l := space.loaderThread
	forged := loaderSpace{loaderThread: &isolatedThread{loaderTID: l.loaderTID, loaderMount: l.loaderMount, loaderNSDevice: l.loaderNSDevice ^ 1}}
	require.False(t, forged.onLoaderThread())
	encoded, err := hex.DecodeString(os.Getenv("FRED_TEST_MOUNT_EXPECT"))
	require.NoError(t, err)
	role, err := strconv.ParseUint(os.Getenv("FRED_TEST_MOUNT_ROLE"), 10, 8)
	require.NoError(t, err)
	expect := rootExpectation{loanRole: treeSide(role), loanDigest: [32]byte(encoded)}
	image := mockRuntime(t, space, expect.loanRole)
	wrong := image
	if expect.loanRole == stoppedTree {
		wrong.imageRole = stagedTree
	} else {
		wrong.imageRole = stoppedTree
	}
	dup, err := unix.FcntlInt(3, unix.F_DUPFD_CLOEXEC, 5)
	require.NoError(t, err)
	rejected, err := space.acceptVolume(wrong, os.NewFile(uintptr(dup), "other role"), expect, time.Now().Add(time.Second))
	require.ErrorIs(t, err, errIsolation)
	require.Zero(t, rejected)
	require.False(t, space.loaderThread.volumeSpent.Load())
	_, err = unix.FcntlInt(uintptr(dup), unix.F_GETFD, 0)
	require.ErrorIs(t, err, unix.EBADF)
	_, err = space.acceptVolume(privateRuntime{}, nil, expect, time.Now().Add(time.Second))
	require.ErrorIs(t, err, errIsolation)
	require.False(t, space.loaderThread.volumeSpent.Load())
	if scenario == "rejected loan" {
		// Keep the real packet queued and valid. Reject a bad digest on
		// a duplicate endpoint before the first receive.
		queue := []unix.PollFd{{Fd: 3, Events: unix.POLLIN}}
		n, err := unix.Poll(queue, 10000)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.NotZero(t, queue[0].Revents&unix.POLLIN)
		fd, err := unix.FcntlInt(3, unix.F_DUPFD_CLOEXEC, 5)
		require.NoError(t, err)
		empty := expect
		empty.loanDigest = [32]byte{}
		bad, err := space.acceptVolume(image, os.NewFile(uintptr(fd), "empty digest"), empty, time.Now().Add(time.Second))
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, bad)
		require.True(t, space.loaderThread.volumeSpent.Load())
		queue[0].Revents = 0
		n, err = unix.Poll(queue, 0)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.NotZero(t, queue[0].Revents&unix.POLLIN)
		// POLLIN can also mean EOF. Prove real data remains queued.
		n, _, err = unix.Recvfrom(3, make([]byte, 1), unix.MSG_PEEK|unix.MSG_DONTWAIT)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		retry, err := space.acceptVolume(image, os.NewFile(3, "original"), expect, time.Now().Add(10*time.Second))
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, retry)
		require.Nil(t, space.loaderThread.receivedRoot)
		return
	}
	v, err := space.acceptVolume(image, os.NewFile(3, "received"), expect, time.Now().Add(10*time.Second))
	require.NoError(t, err)
	_, err = space.acceptVolume(image, nil, expect, time.Now().Add(time.Second))
	require.ErrorIs(t, err, errIsolation)
	// A real accepted loan alone still cannot cross the mount boundary.
	_, err = space.mountVolume(image, inspectedVolume{forMount: v})
	require.ErrorIs(t, err, errIsolation)
	require.False(t, l.viewSpent.Load())
	if scenario == "source pipe" || scenario == "stage report" {
		if expect.loanRole == stoppedTree {
			// Make sure the tree itself is eligible before substituting a pipe.
			_, err = v.loaderAnchor.observeStopped(t.Context(), v.loaderTransfer)
			require.NoError(t, err)
			_, err = space.inspectVolume(t.Context(), image, v, nil)
			require.ErrorIs(t, err, errIsolation)
			require.Nil(t, l.inspectionResult.Load())
		}
		reader, writer, err := os.Pipe()
		require.NoError(t, err)
		defer reader.Close()
		checked, err := space.inspectVolume(t.Context(), image, v, writer)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, checked)
		require.False(t, l.viewSpent.Load())
		// A stage rejects any report port before admission. A source
		// spends its inspection and refuses to send over a data pipe.
		require.Equal(t, expect.loanRole == stoppedTree, l.inspectionResult.Load() != nil)
		_, err = space.mountVolume(image, inspectedVolume{forMount: v})
		require.ErrorIs(t, err, errIsolation)
		require.False(t, l.viewSpent.Load())
		_, err = writer.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
		buf, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.Empty(t, buf)
		return
	}
	// The remaining cases deliberately exercise malformed mount layouts.
	l.inspectionResult.Store(&inspectedVolume{forMount: v})
	if scenario == "changed marker" {
		require.NoError(t, unix.Fchmodat(int(v.loaderAnchor.volume.Fd()), volumetree.ProjectMarker, 0400, 0))
	}
	_, err = (loaderSpace{}).mountVolume(image, inspectedVolume{forMount: v})
	require.ErrorIs(t, err, errIsolation)
	other := *v.acceptedRoot
	other.loaderCommitment.loanRole = stagedTree
	_, err = space.mountVolume(image, inspectedVolume{forMount: loaderVolume{&other}})
	require.ErrorIs(t, err, errIsolation)
	foreign := image
	foreign.imageOwner = new(isolatedThread)
	_, err = space.mountVolume(foreign, inspectedVolume{forMount: v})
	require.ErrorIs(t, err, errIsolation)
	foreign = image
	foreign.imageRole = 0
	_, err = space.mountVolume(foreign, inspectedVolume{forMount: v})
	require.ErrorIs(t, err, errIsolation)
	if scenario == "noexec image" {
		require.NoError(t, unix.MountSetattr(int(image.imageRoot.Fd()), "", unix.AT_EMPTY_PATH, &unix.MountAttr{Attr_set: unix.MOUNT_ATTR_NOEXEC}))
	}
	mounted, err := space.mountVolume(image, inspectedVolume{forMount: v})
	if scenario == "non-xfs" || scenario == "noexec image" {
		require.True(t, space.onLoaderThread())
		require.True(t, space.loaderThread.viewSpent.Load())
		_, repeat := space.mountVolume(image, inspectedVolume{forMount: v})
		require.ErrorIs(t, repeat, errIsolation)
	}
	require.NoError(t, image.imageRoot.Close())
	require.NoError(t, v.loaderAnchor.volume.Close())
	if scenario != "read-only" && scenario != "writable" {
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, mounted)
		require.False(t, space.loaderThread.stillMounted())
		return
	}
	require.NoError(t, err)
	require.Same(t, space.loaderThread, mounted.viewThread)
	require.True(t, space.loaderThread.stillMounted())
	require.Same(t, v.acceptedRoot, mounted.viewThread.receivedRoot)
	require.Equal(t, expect.loanRole, mounted.viewThread.receivedRoot.loaderCommitment.loanRole)
	_, err = space.mountVolume(image, inspectedVolume{forMount: v})
	require.ErrorIs(t, err, errIsolation)
	require.NoDirExists(t, "/proc")
	require.NoDirExists(t, "/tmp")
	pwd, err := os.Getwd()
	require.NoError(t, err)
	require.Equal(t, "/", pwd)
	require.ErrorIs(t, os.WriteFile("/tamper", nil, 0600), unix.EROFS)
	body, err := os.ReadFile("/volume/data/object")
	require.NoError(t, err)
	require.Equal(t, "tenant", string(body))
	_, err = os.ReadFile("/volume/data/escape")
	require.ErrorIs(t, err, unix.ELOOP)
	const marker = "/volume/.fred-project-id"
	content, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Empty(t, content)
	require.ErrorIs(t, os.WriteFile(marker, nil, 0600), unix.EROFS)
	err = os.Remove(marker)
	require.True(t, errors.Is(err, unix.EBUSY) || errors.Is(err, unix.EROFS), "%v", err)
	var stat unix.Statfs_t
	require.NoError(t, unix.Statfs("/volume", &stat))
	require.EqualValues(t, unix.XFS_SUPER_MAGIC, stat.Type)
	const base = unix.ST_NODEV | unix.ST_NOSUID
	const data = base | unix.ST_NOEXEC | statNoSymFollow
	const mask = data | unix.ST_RDONLY
	assertFlags := func(path string, flags int64) {
		t.Helper()
		var f unix.Statfs_t
		require.NoError(t, unix.Statfs(path, &f))
		require.EqualValues(t, flags, f.Flags&mask, path)
	}
	assertFlags("/", base|unix.ST_RDONLY)
	assertFlags(marker, mask)
	if scenario == "read-only" {
		assertFlags("/volume", mask)
		assertFlags("/volume/_wp", mask)
	} else {
		assertFlags("/volume", data)
	}
	err = os.WriteFile("/volume/data/object", []byte("updated"), 0600)
	if scenario == "writable" {
		require.NoError(t, err)
		require.NoDirExists(t, "/volume/_wp")
	} else {
		require.ErrorIs(t, err, unix.EROFS)
		names, err := os.ReadDir("/volume/_wp")
		require.NoError(t, err)
		require.Empty(t, names)
	}
}

// A separate disposable process covers a directory with tmpfs before
// cloning. A recursive clone would import the cover and hide the XFS
// object. No mount or propagation change occurs in the test parent.
func TestIntegration_WorkerMountOmitsNested(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	require.NoError(t, os.Mkdir(filepath.Join(fs, "covered"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(fs, "covered", "object"), []byte("xfs"), 0600))
	exe, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, exe, "-test.run=^TestWorkerNestedMountChild$", "-test.v")
	child.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWPID | unix.CLONE_NEWNET | unix.CLONE_NEWNS}
	child.Dir = fs
	child.Env = []string{"FRED_TEST_NESTED=1"}
	output, err := child.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "--- PASS: TestWorkerNestedMountChild ")
}

func TestWorkerNestedMountChild(t *testing.T) {
	if os.Getenv("FRED_TEST_NESTED") != "1" {
		return
	}
	_, err := enterLoaderSpace()
	require.NoError(t, err)
	require.NoError(t, unix.Unshare(unix.CLONE_NEWNS))
	require.NoError(t, unix.Mount("", "/", "", unix.MS_PRIVATE|unix.MS_REC, ""))
	require.NoError(t, unix.Mount("tmpfs", "covered", "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "size=1m"))
	defer unix.Unmount("covered", 0)
	_, err = os.Stat("covered/object")
	require.ErrorIs(t, err, os.ErrNotExist)
	root, err := os.Open(".")
	require.NoError(t, err)
	defer root.Close()
	fd, err := cloneRestricted(int(root.Fd()), mountMask)
	require.NoError(t, err)
	defer unix.Close(fd)
	obj, err := unix.Openat(fd, "covered/object", unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	require.NoError(t, err)
	defer unix.Close(obj)
	var body [3]byte
	n, err := unix.Read(obj, body[:])
	require.NoError(t, err)
	require.Equal(t, len(body), n)
	require.Equal(t, "xfs", string(body[:]))
}
