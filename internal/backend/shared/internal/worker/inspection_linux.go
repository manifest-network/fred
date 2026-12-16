package worker

import (
	"context"
	"os"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
)

// A raw loan cannot cross the mount boundary. The sender must first
// account for the whole stopped namespace, including link closure. A
// receiver can write only to a freshly prepared stage.
type inspectedVolume struct{ forMount loaderVolume }

// The report socket belongs exclusively to this invocation, even on a
// refusal. No ordinary data pipe can substitute for it on the sender.
func (s loaderSpace) inspectVolume(ctx context.Context, image privateRuntime, v loaderVolume, port *os.File) (inspectedVolume, error) {
	// Reserve the attempt with an empty result. A failed attempt stays
	// spent and can never authorize a mount. Publish a separate immutable
	// result only after all the final identity checks have succeeded.
	var none inspectedVolume
	defer func() {
		if port != nil {
			_ = port.Close()
		}
	}()
	if ctx == nil || ctx.Err() != nil || !s.onLoaderThread() || !s.loaderThread.volumeSpent.Load() ||
		s.loaderThread.viewSpent.Load() || v.acceptedRoot == nil || v.acceptedRoot != s.loaderThread.receivedRoot ||
		!image.belongsTo(s, v.loaderCommitment.loanRole) ||
		(v.loaderCommitment.loanRole == stoppedTree) != (port != nil) || v.loaderAnchor.volume == nil ||
		v.loaderTransfer.Validate() != nil || !s.loaderThread.inspectionResult.CompareAndSwap(nil, &none) {
		return none, errIsolation
	}
	a := v.loaderAnchor
	root, err := duplicateMount(a.volume)
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(root) }()
	var fs unix.Statfs_t
	var st unix.Stat_t
	if unix.Fstatfs(root, &fs) != nil || fs.Type != unix.XFS_SUPER_MAGIC ||
		unix.Fstat(root, &st) != nil || !sameObservation(st, a.root) {
		return none, errIsolation
	}
	switch v.loaderCommitment.loanRole {
	case stoppedTree:
		source, err := a.observeStopped(ctx, v.loaderTransfer)
		if err != nil || ctx.Err() != nil {
			return none, errIsolation
		}
		output := port
		port = nil
		if source.sendReport(output, v.loaderTransfer, v.loaderCommitment) != nil {
			return none, errIsolation
		}
	case stagedTree:
		if !a.onlyMarker(root) {
			return none, errIsolation
		}
	default:
		return none, errIsolation
	}
	if ctx.Err() != nil || !s.onLoaderThread() || unix.Fstat(root, &st) != nil || !sameObservation(st, a.root) {
		return none, errIsolation
	}
	checked := inspectedVolume{forMount: v}
	s.loaderThread.inspectionResult.Store(&checked)
	return checked, nil
}

// A stale partial tree could contain links, mountpoints or unrelated
// files. Refuse the whole stage before starting the protocol. Reopen
// the directory, since a loan can share its offset with the parent.
func (a treeAnchor) onlyMarker(root int) bool {
	if a.root.Mode != unix.S_IFDIR|0700 || a.root.Nlink != 2 {
		return false
	}
	fd, err := unix.Openat2(root, ".", &unix.OpenHow{Flags: readDirectory, Resolve: resolveVolume})
	if err != nil {
		return false
	}
	dir := os.NewFile(uintptr(fd), "new stage")
	names, err := dir.Readdirnames(2)
	if dir.Close() != nil || err != nil || len(names) != 1 || names[0] != volumetree.ProjectMarker {
		return false
	}
	marker, err := listedIdentity(root, volumetree.ProjectMarker)
	return err == nil && sameObservation(a.marker, marker)
}
