package worker

import (
	"context"
	"crypto/sha256"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker/internal/bootstrap"
)

// The trusted reader needs to observe trusted.* attributes, read across
// tenant permissions and reopen with O_NOATIME even for other owners.
// It has no runtime bundle, peer connection or ownership restoration.
const readerRights = 1<<unix.CAP_SYS_ADMIN | 1<<unix.CAP_DAC_OVERRIDE | 1<<unix.CAP_FOWNER

func inheritedReader() bool {
	if unix.Getpid() != 1 || !serviceCredential() {
		return false
	}
	caps, err := callingRights()
	required := capabilitySets{{Effective: readerRights, Permitted: readerRights, Inheritable: readerRights}}
	if err != nil || caps != required || !ambientIncludes(readerRights) ||
		!nullDevice(0, unix.O_RDONLY) || !nullSlot(1) || !nullSlot(2) ||
		loaderSocket(3) == 0 || pipeSlot(6, unix.O_WRONLY) == (pipeIdentity{}) {
		return false
	}
	// Check the actual sealed executable before closing any inherited
	// slot. The source description in slot 4 is checked independently.
	// The sealed image is reopened with openPinned. Unlike a protocol
	// pipe it deliberately carries O_NONBLOCK and O_NOATIME.
	flags, err := unix.FcntlInt(5, unix.F_GETFL, 0)
	const checked = unix.O_ACCMODE | unix.O_PATH | unix.O_DIRECT | unix.O_ASYNC | unix.O_NONBLOCK | unix.O_NOATIME
	if err != nil || flags&checked != unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOATIME {
		return false
	}
	var exe, self unix.Stat_t
	seals, err := unix.FcntlInt(5, unix.F_GET_SEALS, 0)
	const needed = loaderByteSeals | unix.F_SEAL_SEAL
	return err == nil && seals&needed == needed &&
		unix.Fstat(5, &exe) == nil && exe.Mode == unix.S_IFREG|0555 && exe.Nlink == 0 && exe.Ino != 0 &&
		unix.Stat("/proc/self/exe", &self) == nil && exe.Dev == self.Dev && exe.Ino == self.Ino &&
		onlyLoaderSlots(6)
}

// RunStageReader is called only by the disposable static command. The
// supervisor enforces its lifetime and cgroup limits through Wait. This
// process can only use the submitted stage and frozen comparison input.
// It exits immediately on every return and cannot signal acceptance.
func RunStageReader(inv bootstrap.Verification) error {
	if inv.Loan() == [sha256.Size]byte{} || inv.Description() == [sha256.Size]byte{} || !inheritedReader() {
		return errIsolation
	}
	s, err := enterLoaderSpace()
	if err != nil || unix.Close(5) != nil || unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != nil {
		return errIsolation
	}
	locked, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	if err != nil || locked != 1 || !s.onLoaderThread() {
		return errIsolation
	}
	want := rootExpectation{loanRole: stagedTree, loanDigest: inv.Loan()}
	a, t, err := receiveLoan(os.NewFile(3, "stage loan"), want, time.Now().Add(15*time.Second))
	if err != nil {
		return errIsolation
	}
	defer func() { _ = a.volume.Close() }()
	var fs unix.Statfs_t
	if unix.Fstatfs(int(a.volume.Fd()), &fs) != nil || fs.Type != unix.XFS_SUPER_MAGIC {
		return errIsolation
	}
	file := os.NewFile(4, "comparison input")
	expected, err := readExpectation(file, inv.Description(), t)
	if file.Close() != nil || err != nil || !s.onLoaderThread() {
		return errIsolation
	}
	result, err := a.measureReceived(context.Background(), t, expected)
	if err != nil || !s.onLoaderThread() {
		return errIsolation
	}
	return result.publishMeasurement(inv)
}
