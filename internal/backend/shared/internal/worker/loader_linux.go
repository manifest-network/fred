package worker

import (
	"context"
	"io"
	"os"
	"strconv"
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
	if err != nil {
		return
	}
	// Register the nonblocking socket while slots 4 and 5 are still
	// occupied. Lazy Go poller setup must not reclaim a slot that
	// sealStreams later requires to be vacant.
	loan := os.NewFile(3, "loan")
	if loan == nil || unix.Close(5) != nil {
		return
	}
	bundle := os.NewFile(4, "runtime inputs")
	image, err := space.buildRuntime(bundle, runtimeTarget{imageRole: side, imageDigest: inv.Image()})
	if err != nil || bundle.Close() != nil {
		return
	}
	expect := rootExpectation{loanRole: side, loanDigest: inv.Loan()}
	volume, err := space.acceptVolume(image, loan, expect, time.Now().Add(15*time.Second))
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
		return report != 0 && report != loan && onlyLoaderSlots(6)
	}
	return side == stagedTree && onlyLoaderSlots(5)
}

// Only the fixed child slots may have survived exec. Go can open its
// own poller files at startup, all marked close-on-exec. Inspect the
// table only after checking the required slots so a missing slot cannot
// be filled by opening the proc directory itself.
func onlyLoaderSlots(last uint64) bool {
	if last != 5 && last != 6 {
		return false
	}
	// Require positive evidence for every fixed descriptor and the
	// directory itself, even if procfs returns a truncated listing.
	remaining := uint64(1)<<(last+1) - 1
	seenDir := false
	fd, err := openProcDescriptors()
	if err != nil {
		return false
	}
	dir := os.NewFile(uintptr(fd), "loader descriptors")
	defer func() { _ = dir.Close() }()
	for {
		names, err := dir.Readdirnames(16)
		if err == io.EOF {
			return remaining == 0 && seenDir
		}
		if err != nil {
			return false
		}
		for _, name := range names {
			slot, err := strconv.ParseUint(name, 10, 31)
			if err != nil {
				return false
			}
			flags, err := unix.FcntlInt(uintptr(slot), unix.F_GETFD, 0)
			inherited := flags&unix.FD_CLOEXEC == 0
			if err != nil || inherited != (slot <= last) {
				return false
			}
			if slot <= last {
				remaining &^= 1 << slot
			}
			if int(slot) == fd {
				seenDir = true
			}
		}
	}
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
