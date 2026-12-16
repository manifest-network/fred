package docker

import (
	"context"
	"os"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/util"
)

// One setup attempt owns both read handles until the receiving action
// returns. Close them on every path, including a failed postcheck.
// Holding both inodes excludes reuse of either number in this interval.
type importFiles struct {
	heldDirectory *os.File
	heldMarker    *os.File
}

// Only the outer storage bracket can present these files to a receiver.
// The independent claim, session and command checks still apply.
type heldImport struct {
	setupFacts    freshImport
	importHandles *importFiles
}

func (p *importFiles) unusedImportFiles() bool {
	return p != nil && p.heldDirectory == nil && p.heldMarker == nil
}

func (p *importFiles) releaseImportFiles() {
	if p.heldMarker != nil {
		_ = p.heldMarker.Close()
	}
	if p.heldDirectory != nil {
		_ = p.heldDirectory.Close()
	}
}

// Take independent read references while both the original directory and
// the marker writer are open. No writable file passes to the receiver.
// The owner closes even a partial result if the second open fails.
func (a *allocatedImport) holdCreatedImport(writer *os.File) error {
	p := a.stageWork.pendingFiles
	if !p.unusedImportFiles() {
		return errImportSetup
	}
	ino, err := a.pinnedImportMarker(writer)
	if err != nil {
		return err
	}
	p.heldDirectory, err = a.allocatedRoot.Open(".")
	if err != nil {
		return err
	}
	var root unix.Stat_t
	if unix.Fstat(int(p.heldDirectory.Fd()), &root) != nil || root.Dev != a.allocatedIdentity.Device || root.Ino != a.allocatedIdentity.Inode {
		return errImportSetup
	}
	fd, err := unix.Openat2(int(p.heldDirectory.Fd()), projectIDFile, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_NOCTTY,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return err
	}
	p.heldMarker = os.NewFile(uintptr(fd), "private import marker")
	got, err := a.pinnedImportMarker(p.heldMarker)
	if err != nil || got != ino {
		return errImportSetup
	}
	return nil
}

// Reconcile the path, the still-open objects and the project after
// attestation. A bind mount can preserve device and inode, so use
// mount-confined lookups even with continuous pins.
func (x *xfsVolumeManager) confirmFreshImport(ctx context.Context, selected plannedInstance, stage freshImport, files *importFiles) error {
	if x == nil || util.IsNilInterface(ctx) || files == nil || files.heldDirectory == nil || files.heldMarker == nil ||
		!stage.freshRoot.Valid() || stage.freshMarker == 0 {
		return errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n := stage.freshName
	if x.VerifyIdentityRoot() != nil || x.checkLiveImport(selected, n) != nil {
		return errImportSetup
	}
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	x.mu.Lock()
	scanned := x.scannedVolumeRoot.Equal(parent.Identity())
	x.mu.Unlock()
	if !scanned || parent.VerifyPath() != nil {
		return errImportSetup
	}
	dir, err := openXFSRootDirectory(root)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	st, err := importEntryStat(dir, n.importEntry)
	var pinned unix.Stat_t
	if err != nil || !privateImportRoot(st, parent.Identity().Device) ||
		st.Dev != stage.freshRoot.Device || st.Ino != stage.freshRoot.Inode ||
		unix.Fstat(int(files.heldDirectory.Fd()), &pinned) != nil || pinned.Dev != st.Dev || pinned.Ino != st.Ino {
		return errImportSetup
	}
	attr, err := readXFSProjectAttributes(files.heldDirectory)
	if err != nil || attr.ProjectID != n.importID || attr.XFlags&(linuxFSXFlagProjInherit|linuxRTInherit) != linuxFSXFlagProjInherit {
		return errImportSetup
	}
	id, err := n.confirmImportMarker(files.heldDirectory, stage.freshRoot, files.heldMarker)
	if err != nil || id != stage.freshMarker || !containsProjectID(files.heldMarker, n.importID) {
		return errImportSetup
	}
	row, err := readImportQuota(ctx, files.heldDirectory, n.importID)
	if err != nil {
		return err
	}
	if err := selected.checkImportQuota(n.importID, row); err != nil {
		return err
	}
	if row.inodeCount != 2 {
		return errImportQuota
	}
	if err := checkImportEntries(files.heldDirectory, projectIDFile); err != nil {
		return err
	}
	if parent.VerifyPath() != nil || x.VerifyIdentityRoot() != nil || x.checkLiveImport(selected, n) != nil {
		return errImportSetup
	}
	return ctx.Err()
}
