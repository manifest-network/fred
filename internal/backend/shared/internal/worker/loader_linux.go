package worker

import (
	"context"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker/internal/bootstrap"
)

// RunRsyncLoader is the sole entry point of the disposable process.
// Only the nested command can supply its private invocation. The parent
// owns the hard lifetime bound through exec and all blocking syscalls.
// Every return requires immediate process exit. Never log to a pipe.
func RunRsyncLoader(inv bootstrap.Invocation) {
	var side treeSide
	switch inv.Role() {
	case bootstrap.Export:
		side = stoppedTree
	case bootstrap.Import:
		side = stagedTree
	default:
		return
	}
	if !inheritedLoader(side) {
		return
	}
	space, err := enterLoaderSpace()
	if err != nil || unix.Close(5) != nil {
		return
	}
	bundle := os.NewFile(4, "runtime inputs")
	image, err := space.buildRuntime(bundle, runtimeTarget{imageRole: side, imageDigest: inv.Image()})
	if err != nil || bundle.Close() != nil {
		return
	}
	expect := rootExpectation{loanRole: side, loanDigest: inv.Loan()}
	volume, err := space.acceptVolume(image, os.NewFile(3, "loan"), expect, time.Now().Add(15*time.Second))
	if err != nil {
		return
	}
	var port *os.File
	if side == stoppedTree {
		port = os.NewFile(6, "source report")
	}
	inspected, err := space.inspectVolume(context.Background(), image, volume, port)
	if err != nil {
		return
	}
	view, err := space.mountVolume(image, inspected)
	if err != nil || image.imageRoot.Close() != nil || volume.loaderAnchor.volume.Close() != nil {
		return
	}
	reduced, err := view.reducePrivileges()
	if err != nil {
		return
	}
	sealed, err := reduced.sealStreams()
	if err != nil {
		return
	}
	filtered, err := sealed.restrictSyscalls()
	if err != nil {
		return
	}
	_ = filtered.execRsync()
}

// Check the inherited slots before closing or opening files could
// recycle a missing descriptor. The loader never borrows a volume
// directly from its parent across exec.
func inheritedLoader(side treeSide) bool {
	if unix.Getpid() != 1 || !serviceCredential() {
		return false
	}
	caps, err := callingRights()
	if err != nil || !caps.bootstrapFor(side) || caps[0].Effective != uint32(loaderRights) {
		return false
	}
	in, out := pipeSlot(0, unix.O_RDONLY), pipeSlot(1, unix.O_WRONLY)
	if in == (pipeIdentity{}) || out == (pipeIdentity{}) || in == out || !nullSlot(2) {
		return false
	}
	var exe, self, bundle unix.Stat_t
	if unix.Fstat(5, &exe) != nil || exe.Mode&unix.S_IFMT != unix.S_IFREG || exe.Ino == 0 ||
		unix.Stat("/proc/self/exe", &self) != nil || exe.Dev != self.Dev || exe.Ino != self.Ino ||
		unix.Fstat(4, &bundle) != nil || bundle.Mode&unix.S_IFMT != unix.S_IFDIR {
		return false
	}
	loan := loaderSocket(3)
	if loan == 0 {
		return false
	}
	if side == stoppedTree {
		report := loaderSocket(6)
		return report != 0 && report != loan
	}
	return side == stagedTree
}

func loaderSocket(fd int) uint64 {
	var st unix.Stat_t
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil || flags&(unix.O_ACCMODE|unix.O_NONBLOCK) != unix.O_RDWR|unix.O_NONBLOCK ||
		unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return 0
	}
	kind, kindErr := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
	family, familyErr := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_DOMAIN)
	if kindErr != nil || kind != unix.SOCK_SEQPACKET || familyErr != nil || family != unix.AF_UNIX {
		return 0
	}
	return st.Ino
}
