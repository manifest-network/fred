//go:build integration

package docker

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/testutil"
)

func importTestManager(t *testing.T, mount, dir string) *xfsVolumeManager {
	t.Helper()
	x := newXFSVolumeManager(dir, mount, 0, slog.Default())
	require.NoError(t, x.PinIdentityRoot())
	require.NoError(t, x.loadProjectIDs())
	return x
}

// Exercise the disk protocol below the one-use StagePermit. The production
// constructor is separately exercised with an inert permit. A synthetic
// guard lets these tests revoke permission between synchronous operations.
func importTestWork(t *testing.T, mount string) *xfsImportWork {
	t.Helper()
	dir, err := os.MkdirTemp(mount, "imports-")
	require.NoError(t, err)
	x := importTestManager(t, mount, dir)
	base, err := x.openTransferParent()
	require.NoError(t, err)
	t.Cleanup(base.closeTransferParent)
	pins := new(importFiles)
	t.Cleanup(pins.releaseImportFiles)
	return &xfsImportWork{pendingFiles: pins, importBase: base,
		selectedImport: selectedQuotaInstance(t), recheckGrant: func() error { return nil }}
}

func importCandidate(t *testing.T, w *xfsImportWork) xfsImportName {
	t.Helper()
	sum, err := w.selectedImport.instanceScope.Digest()
	require.NoError(t, err)
	id := crc32.ChecksumIEEE([]byte(importAllocation(sum)))
	require.NotZero(t, id)
	require.NotEqual(t, uint32(math.MaxUint32), id)
	n, err := parseXFSImportName(fmt.Sprintf("%s%d-%x", xfsImportPrefix, id, sum))
	require.NoError(t, err)
	return n
}

func TestIntegration_XFS_ImportSetup(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	w := importTestWork(t, mount)
	x := w.importBase.transferManager
	ctx := t.Context()
	selected := w.selectedImport
	var permit shared.StagePermit
	got, err := x.prepareImport(ctx, &shared.RetentionStore{}, selected, permit, w.pendingFiles)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.Zero(t, got)
	require.Empty(t, x.activeIDs)
	entries, err := os.ReadDir(x.dataPath)
	require.NoError(t, err)
	require.Empty(t, entries)

	// A kernel-only project has no directory or allocator entry. Probe
	// past it without updating even one of its limits.
	initial := importCandidate(t, w)
	output, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(xfsLimitCmd(initial.importID, "11m", 77), mount)...).CombinedOutput()
	require.NoError(t, err, "%s", output)
	prior, err := readImportQuota(ctx, w.importBase.transferDevice, initial.importID)
	require.NoError(t, err)
	require.Equal(t, uint64(77), prior.inodeHard)
	stage, err := w.makeStage(ctx)
	require.NoError(t, err)
	n := stage.freshName
	require.NotEqual(t, initial.importID, n.importID)
	require.Equal(t, initial.attemptHash, n.attemptHash)
	after, err := readImportQuota(ctx, w.importBase.transferDevice, initial.importID)
	require.NoError(t, err)
	require.Equal(t, prior, after)
	require.Equal(t, n, x.liveImports[n.attemptHash])
	require.Equal(t, n, x.importNames[n.attemptHash])
	require.Equal(t, importAllocation(n.attemptHash), x.activeIDs[n.importID])
	require.Equal(t, n.importID, x.volumeToID[importAllocation(n.attemptHash)])
	dir, err := w.importBase.transferRoot.OpenRoot(n.value())
	require.NoError(t, err)
	defer func() { _ = dir.Close() }()
	st, err := importEntryStat(w.importBase.transferDevice, n.importEntry)
	require.NoError(t, err)
	require.Equal(t, stage.freshRoot.Inode, st.Ino)
	require.Equal(t, stage.freshRoot.Device, st.Dev)
	require.Equal(t, uint32(unix.S_IFDIR|0o700), st.Mode)
	attr, err := (linuxXFSProjectAttributes{}).ReadProjectAttributes(dir)
	require.NoError(t, err)
	require.Equal(t, n.importID, attr.ProjectID)
	require.NotZero(t, attr.XFlags&linuxFSXFlagProjInherit)
	entry, err := dir.Open(projectIDFile)
	require.NoError(t, err)
	var marker unix.Stat_t
	require.NoError(t, unix.Fstat(int(entry.Fd()), &marker))
	require.Equal(t, stage.freshMarker, marker.Ino)
	require.Equal(t, uint32(unix.S_IFREG|0o600), marker.Mode)
	attr, err = readXFSProjectAttributes(entry)
	require.NoError(t, err)
	require.NoError(t, entry.Close())
	require.Equal(t, n.importID, attr.ProjectID)
	data, err := dir.ReadFile(projectIDFile)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(uint64(n.importID), 10), string(data))
	q, err := readImportQuota(ctx, w.importBase.transferDevice, n.importID)
	require.NoError(t, err)
	require.NoError(t, selected.checkImportQuota(n.importID, q))
	require.Equal(t, uint64(2), q.inodeCount)
	require.Equal(t, uint64(inodeHardFloor), q.inodeHard)
	require.Equal(t, uint64(30*(1<<30)/512), q.blockHard)

	names, err := x.List()
	require.NoError(t, err)
	require.Empty(t, names)
	require.Error(t, x.RequireNoInterruptedVolumeMutations(ctx))
	require.Error(t, x.loadProjectIDs())
	again, err := w.makeStage(ctx)
	require.ErrorIs(t, err, shared.ErrTransferBusy)
	require.Zero(t, again)
	fresh := importTestManager(t, mount, x.dataPath)
	require.Equal(t, n, fresh.importNames[n.attemptHash])
	require.Empty(t, fresh.liveImports)
	w.importBase.transferManager = fresh
	again, err = w.makeStage(ctx)
	require.ErrorIs(t, err, shared.ErrTransferBusy)
	require.Zero(t, again)
	require.Error(t, w.checkAllocation(ctx, n))
	entries, err = os.ReadDir(x.dataPath)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestIntegration_XFS_ImportLosesGrant(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	for _, tc := range []struct {
		phase              string
		quota, tag, marker bool
	}{
		{"mkdir", false, false, false},
		{"limits", true, false, false},
		{"tag", true, true, false},
		{"empty-marker", true, true, true},
		{"written-marker", true, true, true},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			ctx := t.Context()
			w := importTestWork(t, mount)
			x := w.importBase.transferManager
			expected := importCandidate(t, w)
			dir := filepath.Join(x.dataPath, expected.value())
			revoked := errors.New("lost receiver grant")
			w.recheckGrant = func() error {
				if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
					return nil
				} else if err != nil {
					return err
				}
				if !tc.quota {
					return revoked
				}
				q, err := readImportQuota(ctx, w.importBase.transferDevice, expected.importID)
				if errors.Is(err, errAbsentProject) {
					return nil
				}
				if err != nil {
					return err
				}
				if tc.phase == "written-marker" && q.inodeCount >= 2 {
					info, err := os.Stat(filepath.Join(dir, projectIDFile))
					if err != nil {
						return err
					}
					if info.Size() == 0 {
						return nil
					}
				}
				if !tc.tag || (!tc.marker && q.inodeCount >= 1) || q.inodeCount >= 2 {
					return revoked
				}
				return nil
			}
			stage, err := w.makeStage(ctx)
			require.ErrorIs(t, err, revoked)
			require.Zero(t, stage)
			require.Equal(t, expected, x.liveImports[expected.attemptHash])
			require.Error(t, x.loadProjectIDs())
			restarted := importTestManager(t, mount, x.dataPath)
			require.Equal(t, expected, restarted.importNames[expected.attemptHash])
			require.Equal(t, expected.importID, restarted.volumeToID[importAllocation(expected.attemptHash)])
			require.Error(t, restarted.RequireNoInterruptedVolumeMutations(ctx))
			names, err := os.ReadDir(dir)
			require.NoError(t, err)
			if tc.marker {
				require.Len(t, names, 1)
				require.Equal(t, projectIDFile, names[0].Name())
				contents, err := os.ReadFile(filepath.Join(dir, projectIDFile))
				require.NoError(t, err)
				if tc.phase == "empty-marker" {
					require.Empty(t, contents)
				} else {
					require.Equal(t, strconv.FormatUint(uint64(expected.importID), 10), string(contents))
				}
			} else {
				require.Empty(t, names)
			}
			root, err := os.OpenRoot(dir)
			require.NoError(t, err)
			attr, err := (linuxXFSProjectAttributes{}).ReadProjectAttributes(root)
			require.NoError(t, err)
			require.NoError(t, root.Close())
			if tc.tag {
				require.Equal(t, expected.importID, attr.ProjectID)
			} else {
				require.Zero(t, attr.ProjectID)
			}
			row, err := readImportQuota(ctx, w.importBase.transferDevice, expected.importID)
			if !tc.quota {
				require.ErrorIs(t, err, errAbsentProject)
				return
			}
			require.NoError(t, err)
			limits, err := w.selectedImport.importLimits(expected.importID)
			require.NoError(t, err)
			require.True(t, row.matchesLimits(limits))
			count := uint64(0)
			if tc.tag {
				count++
			}
			if tc.marker {
				count++
			}
			require.Equal(t, count, row.inodeCount)
		})
	}
}

func TestIntegration_XFS_ImportBeforeFirstEffect(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	for _, special := range []string{"canceled", "stale parent", "parent bind", "preexisting parent bind", "wrong device file", "inheriting parent", "setgid parent", "parent default ACL", "invalid sizing", "no grant", "existing directory", "symlink"} {
		t.Run(special, func(t *testing.T) {
			w := importTestWork(t, mount)
			x := w.importBase.transferManager
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			expected := importCandidate(t, w)
			dir := filepath.Join(x.dataPath, expected.value())
			other, err := os.MkdirTemp(mount, "other-")
			require.NoError(t, err)
			switch special {
			case "canceled":
				cancel()
			case "stale parent":
				require.NoError(t, os.Rename(x.dataPath, x.dataPath+"-old"))
				require.NoError(t, os.Mkdir(x.dataPath, 0o700))
			case "parent bind":
				require.NoError(t, unix.Mount(x.dataPath, x.dataPath, "", unix.MS_BIND, ""))
				t.Cleanup(func() { require.NoError(t, unix.Unmount(x.dataPath, 0)) })
			case "preexisting parent bind":
				require.NoError(t, unix.Mount(x.dataPath, x.dataPath, "", unix.MS_BIND, ""))
				t.Cleanup(func() { require.NoError(t, unix.Unmount(x.dataPath, 0)) })
				root, parent, err := openXFSRootCapabilities(x.dataPath)
				require.NoError(t, err)
				t.Cleanup(func() { _ = root.Close(); _ = parent.Close() })
				file, err := openXFSRootDirectory(root)
				require.NoError(t, err)
				t.Cleanup(func() { _ = file.Close() })
				w.importBase = &transferParent{transferManager: x, transferRoot: root, transferWitness: parent, transferDevice: file}
			case "wrong device file":
				alt, err := os.Open(other)
				require.NoError(t, err)
				defer func() { _ = alt.Close() }()
				w.importBase = &transferParent{transferManager: x, transferRoot: w.importBase.transferRoot, transferWitness: w.importBase.transferWitness, transferDevice: alt}
			case "inheriting parent":
				require.NoError(t, (linuxXFSProjectAttributes{}).SetProjectID(w.importBase.transferRoot, 74))
			case "setgid parent":
				require.NoError(t, w.importBase.transferDevice.Chmod(os.ModeSetgid|0o700))
				info, err := w.importBase.transferDevice.Stat()
				require.NoError(t, err)
				require.NotZero(t, info.Mode()&os.ModeSetgid)
			case "parent default ACL":
				// Linux ACL v2 with owner, group and other entries.
				acl := binary.LittleEndian.AppendUint32(nil, 2)
				for _, entry := range [][2]uint16{{1, 7}, {4, 5}, {32, 0}} {
					acl = binary.LittleEndian.AppendUint16(acl, entry[0])
					acl = binary.LittleEndian.AppendUint16(acl, entry[1])
					acl = binary.LittleEndian.AppendUint32(acl, math.MaxUint32)
				}
				require.NoError(t, unix.Fsetxattr(int(w.importBase.transferDevice.Fd()), "system.posix_acl_default", acl, 0))
			case "invalid sizing":
				w.selectedImport.instanceVolume.bookedInodes = 0
			case "no grant":
				w.recheckGrant = nil
			case "existing directory":
				require.NoError(t, os.Mkdir(dir, 0o700))
			case "symlink":
				require.NoError(t, os.Symlink(other, dir))
			}
			stage, err := w.makeStage(ctx)
			require.Error(t, err)
			require.Zero(t, stage)
			_, err = readImportQuota(t.Context(), w.importBase.transferDevice, expected.importID)
			require.ErrorIs(t, err, errAbsentProject)
			children, err := os.ReadDir(other)
			require.NoError(t, err)
			require.Empty(t, children)
			if special == "existing directory" || special == "symlink" {
				require.Equal(t, expected, x.liveImports[expected.attemptHash])
				children, err = os.ReadDir(dir)
				require.NoError(t, err)
				require.Empty(t, children)
				return
			}
			require.Empty(t, x.activeIDs)
			require.Empty(t, x.volumeToID)
			require.Empty(t, x.importNames)
			require.Empty(t, x.liveImports)
			_, err = w.importBase.transferRoot.Lstat(expected.value())
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

func TestIntegration_XFS_ImportRecheck(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	for _, fault := range []string{
		"epoch", "size", "allocation", "restart", "closed directory", "closed marker",
		"directory inode", "marker inode", "directory bind", "marker bind", "parent bind",
		"directory mode", "directory project", "directory inheritance", "marker hard link",
		"marker contents", "marker permissions", "extra file", "changed quota", "cancellation",
	} {
		t.Run(fault, func(t *testing.T) {
			w := importTestWork(t, mount)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stage, err := w.makeStage(ctx)
			require.NoError(t, err)
			selected, x, files := w.selectedImport, w.importBase.transferManager, w.pendingFiles
			n := stage.freshName
			root := filepath.Join(x.dataPath, n.value())
			marker := filepath.Join(root, projectIDFile)
			for _, f := range []*os.File{files.heldDirectory, files.heldMarker} {
				flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFL, 0)
				require.NoError(t, err)
				require.Equal(t, unix.O_RDONLY, flags&unix.O_ACCMODE)
				flags, err = unix.FcntlInt(f.Fd(), unix.F_GETFD, 0)
				require.NoError(t, err)
				require.Equal(t, unix.FD_CLOEXEC, flags&unix.FD_CLOEXEC)
			}
			check := func() error { return x.confirmFreshImport(ctx, selected, stage, files) }
			for range 2 {
				require.NoError(t, check())
			}
			switch fault {
			case "epoch":
				selected.instanceScope.Epoch++
			case "size":
				selected.instanceVolume.bookedDiskBytes += xfsQuotaBasicBlock
			case "allocation":
				delete(x.liveImports, n.attemptHash)
			case "restart":
				x = importTestManager(t, mount, x.dataPath)
			case "closed directory":
				require.NoError(t, files.heldDirectory.Close())
			case "closed marker":
				require.NoError(t, files.heldMarker.Close())
			case "directory inode":
				require.NoError(t, os.Rename(root, root+"-prior"))
				require.NoError(t, os.Mkdir(root, 0o700))
			case "marker inode":
				require.NoError(t, os.Remove(marker))
				require.NoError(t, os.WriteFile(marker, []byte(strconv.FormatUint(uint64(n.importID), 10)), 0o600))
				require.True(t, containsProjectID(files.heldMarker, n.importID))
			case "directory mode":
				require.NoError(t, os.Chmod(root, 0o755))
			case "directory project", "directory inheritance":
				attr, err := readXFSProjectAttributes(files.heldDirectory)
				require.NoError(t, err)
				if fault == "directory project" {
					attr.ProjectID = 0
				} else {
					attr.XFlags &^= linuxFSXFlagProjInherit
				}
				require.Zero(t, xfsAttributeIoctl(int(files.heldDirectory.Fd()), linuxFSIOCFSSetXAttr, &attr))
			case "marker hard link":
				require.NoError(t, os.Link(marker, filepath.Join(x.dataPath, "marker-link")))
			case "directory bind", "marker bind", "parent bind":
				target := root
				if fault == "marker bind" {
					target = marker
				} else if fault == "parent bind" {
					target = x.dataPath
				}
				require.NoError(t, unix.Mount(target, target, "", unix.MS_BIND, ""))
				t.Cleanup(func() { require.NoError(t, unix.Unmount(target, 0)) })
			case "marker contents":
				require.NoError(t, os.WriteFile(marker, []byte("0"), 0o600))
			case "marker permissions":
				require.NoError(t, os.Chmod(marker, 0o644))
			case "extra file":
				require.NoError(t, os.WriteFile(filepath.Join(root, "extra"), nil, 0o600))
			case "changed quota":
				output, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(xfsLimitCmd(n.importID, "12m", 99), mount)...).CombinedOutput()
				require.NoError(t, err, "%s", output)
			case "cancellation":
				cancel()
			}
			require.Error(t, check())
			// Failure never releases the project or forgets the original stage.
			original := w.importBase.transferManager
			require.Equal(t, n, original.importNames[n.attemptHash])
			require.Equal(t, importAllocation(n.attemptHash), original.activeIDs[n.importID])
			require.Equal(t, n.importID, original.volumeToID[importAllocation(n.attemptHash)])
		})
	}
}

func TestIntegration_XFS_ImportWorkingStage(t *testing.T) {
	mount := testutil.SetupXFSLoopback(t)
	for _, cause := range []string{"unchanged", "quota", "allocation", "marker", "owner", "inheritance", "directory mode", "directory bind"} {
		t.Run(cause, func(t *testing.T) {
			w := importTestWork(t, mount)
			x, ctx := w.importBase.transferManager, t.Context()
			stage, err := w.makeStage(ctx)
			require.NoError(t, err)
			selected := w.selectedImport
			check := func(phase importContents) error {
				return x.inspectPinnedImport(ctx, selected, stage, w.pendingFiles, phase)
			}
			require.ErrorIs(t, check(0), errImportSetup)
			require.NoError(t, check(importEmpty))
			require.Error(t, check(importDelivered))
			n := stage.freshName
			root := filepath.Join(x.dataPath, n.value())
			for _, name := range selected.instanceVolume.durableBindings.Targets() {
				target := filepath.Join(root, name)
				require.NoError(t, os.MkdirAll(target, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(target, "entry"), []byte("payload"), 0o600))
			}
			require.Error(t, check(importEmpty))
			require.NoError(t, check(importDelivered))
			switch cause {
			case "unchanged":
				require.NoError(t, check(importDelivered))
				return
			case "quota":
				output, err := exec.CommandContext(ctx, "xfs_quota", xfsQuotaArgs(xfsLimitCmd(n.importID, "18m", 99), mount)...).CombinedOutput()
				require.NoError(t, err, "%s", output)
			case "allocation":
				delete(x.activeIDs, n.importID)
			case "marker":
				require.NoError(t, os.WriteFile(filepath.Join(root, projectIDFile), []byte("0"), 0o600))
			case "owner":
				require.NoError(t, os.Chown(root, 12273, -1))
			case "inheritance":
				attr, err := readXFSProjectAttributes(w.pendingFiles.heldDirectory)
				require.NoError(t, err)
				attr.XFlags &^= linuxFSXFlagProjInherit
				require.Zero(t, xfsAttributeIoctl(int(w.pendingFiles.heldDirectory.Fd()), linuxFSIOCFSSetXAttr, &attr))
			case "directory mode":
				require.NoError(t, os.Chmod(root, 0o755))
			case "directory bind":
				require.NoError(t, unix.Mount(root, root, "", unix.MS_BIND, ""))
				t.Cleanup(func() { require.NoError(t, unix.Unmount(root, 0)) })
			}
			require.Error(t, check(importDelivered))
			require.Equal(t, n, x.importNames[n.attemptHash])
			require.Equal(t, n, x.liveImports[n.attemptHash])
		})
	}
}
