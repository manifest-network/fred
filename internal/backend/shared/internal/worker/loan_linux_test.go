package worker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/migration"
)

func openLoan(t *testing.T, side treeSide) (rootDelivery, *os.File, rootExpectation) {
	t.Helper()
	a := observeAnchor(t, treeFixture(t))
	d, child, err := a.prepareLoan(sampleTransfer(t), side)
	require.NoError(t, err)
	t.Cleanup(func() { d.abandonLoan(); _ = child.Close() })
	return d, child, d.pendingLoan.loanExpected
}

func TestRootLoanMaximumEncodedInputs(t *testing.T) {
	d, _, _ := openLoan(t, stoppedTree)
	p := d.pendingLoan.loanPacket
	// Make the transfer as large as the signed envelope permits.
	encoded, err := json.Marshal(p.Scope)
	require.NoError(t, err)
	p.Scope.Source.Intent.Tenant += strings.Repeat("a", migration.MaxTransferCommandBytes-len(encoded))
	encoded, err = json.Marshal(p.Scope)
	require.NoError(t, err)
	require.Len(t, encoded, migration.MaxTransferCommandBytes)
	// Sixteen sorted paths of four 255-byte components. All bytes
	// except separators require six-byte JSON escaping.
	p.Targets = nil
	total := 0
	for i := range 16 {
		var path string
		for bit := 3; bit >= 0; bit-- {
			ch := "&"
			if i&(1<<bit) != 0 {
				ch = "<"
			}
			path += "/" + strings.Repeat(ch, 255)
		}
		p.Targets = append(p.Targets, path)
		total += len(path)
	}
	require.Len(t, p.Targets, volumetree.MaxVolumes)
	require.Equal(t, volumetree.MaxVolumeBytes, total)
	bindings, err := p.validatePacket()
	require.NoError(t, err)
	wire, err := json.Marshal(p)
	require.NoError(t, err)
	require.Greater(t, len(wire), 128<<10)
	require.LessOrEqual(t, len(wire), maxRootPacket)

	// Budget the longest decimal encodings, even for values this
	// filesystem cannot produce. Only use real identities on the wire.
	const minimum = -1 << (strconv.IntSize - 1)
	longest := unix.Timespec{Sec: minimum, Nsec: minimum}
	wide := p
	wide.Directory = inodeSnapshot{Device: math.MaxUint64, Inode: math.MaxUint64, Links: math.MaxUint64,
		Mode: math.MaxUint32&^unix.S_IFMT | unix.S_IFDIR, UID: math.MaxUint32, GID: math.MaxUint32,
		Size: math.MinInt64, Modified: longest, Changed: longest}
	wide.Marker = wide.Directory
	wide.Marker.Inode--
	wide.Marker.Mode = math.MaxUint32&^unix.S_IFMT | unix.S_IFREG
	wide.Marker.Links = 1
	_, err = wide.validatePacket()
	require.NoError(t, err)
	largest, err := json.Marshal(wide)
	require.NoError(t, err)
	require.LessOrEqual(t, len(largest), maxRootPacket)

	// Probe a separate socket. The actual sender must arrange its own
	// space, including on a host with a smaller default buffer.
	requireLoanRoom(t, d, len(wire))
	a := d.pendingLoan.loanAnchor
	a.bindings = bindings
	large, child, err := a.prepareLoan(p.Scope, p.Role)
	require.NoError(t, err)
	defer large.abandonLoan()
	defer child.Close()
	want := large.pendingLoan.loanExpected
	require.Equal(t, sha256.Sum256(wire), want.loanDigest)
	require.NoError(t, large.testSubmission(want))
	got, scope, err := receiveLoan(child, want, time.Now().Add(time.Second))
	require.NoError(t, err)
	defer got.volume.Close()
	require.Equal(t, p.Scope, scope)
	require.Equal(t, bindings.Targets(), got.bindings.Targets())
	require.True(t, sameObservation(a.root, got.root))
	require.True(t, sameObservation(a.marker, got.marker))
}

func requireLoanRoom(t *testing.T, d rootDelivery, size int) {
	t.Helper()
	fd := int(d.pendingLoan.loanSocket.Fd())
	room, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUF)
	require.NoError(t, err)
	if room < size+rootPacketOverhead {
		_ = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUF, maxRootPacket)
		room, err = unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUF)
		require.NoError(t, err)
	}
	if room < size+rootPacketOverhead {
		t.Skipf("host cannot queue %d bytes after increasing the private send buffer", size)
	}
}

func (d rootDelivery) testSubmission(want rootExpectation) error {
	_, err := d.submitLoan(want)
	return err
}

func TestRootLoanIdentityAndOneSpend(t *testing.T) {
	for _, side := range []treeSide{stoppedTree, stagedTree} {
		d, child, want := openLoan(t, side)
		var empty rootDelivery
		empty.abandonLoan()
		require.ErrorIs(t, empty.testSubmission(want), errRootLoan)
		other := want
		other.loanRole = stagedTree
		if side == stagedTree {
			other.loanRole = stoppedTree
		}
		require.ErrorIs(t, d.testSubmission(other), errRootLoan)
		other = want
		other.loanDigest[0] ^= 1
		require.ErrorIs(t, d.testSubmission(other), errRootLoan)
		require.False(t, d.pendingLoan.loanSpent.Load())
		before := d.pendingLoan.loanAnchor
		require.NoError(t, d.testSubmission(want))
		require.ErrorIs(t, d.testSubmission(want), errRootLoan)
		d.abandonLoan()
		got, scope, err := receiveLoan(child, want, time.Now().Add(time.Second))
		require.NoError(t, err)
		require.Equal(t, d.pendingLoan.loanPacket.Scope, scope)
		require.Equal(t, before.bindings.Targets(), got.bindings.Targets())
		require.True(t, sameObservation(before.root, got.root))
		require.True(t, sameObservation(before.marker, got.marker))
		require.NotSame(t, before.volume, got.volume)
		flags, err := unix.FcntlInt(got.volume.Fd(), unix.F_GETFD, 0)
		require.NoError(t, err)
		require.NotZero(t, flags&unix.FD_CLOEXEC)
		require.NoError(t, got.volume.Close())
		_, err = before.volume.Stat()
		require.NoError(t, err)
		_, err = child.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}
}

func TestRootLoanEmptyExpectationClosesReceiver(t *testing.T) {
	d, child, _ := openLoan(t, stoppedTree)
	require.ErrorIs(t, d.testSubmission(rootExpectation{}), errRootLoan)
	require.False(t, d.pendingLoan.loanSpent.Load())
	got, scope, err := receiveLoan(child, rootExpectation{}, time.Now().Add(time.Second))
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, got)
	require.Zero(t, scope)
	_, err = child.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
}

func TestRootLoanConcurrentCopies(t *testing.T) {
	d, child, want := openLoan(t, stoppedTree)
	results := make(chan error, 16)
	var wg sync.WaitGroup
	for range cap(results) {
		copy := d
		wg.Go(func() { results <- copy.testSubmission(want) })
	}
	wg.Wait()
	close(results)
	n := 0
	for err := range results {
		if err == nil {
			n++
		} else {
			require.ErrorIs(t, err, errRootLoan)
		}
	}
	require.Equal(t, 1, n)
	a, _, err := receiveLoan(child, want, time.Now().Add(time.Second))
	require.NoError(t, err)
	require.NoError(t, a.volume.Close())
}

func TestRootLoanAbandonDuringSubmission(t *testing.T) {
	d, child, want := openLoan(t, stoppedTree)
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.abandonLoan()
	}()
	sent := d.testSubmission(want)
	<-done
	require.True(t, d.pendingLoan.loanSpent.Load())
	require.ErrorIs(t, d.testSubmission(want), errRootLoan)
	a, _, err := receiveLoan(child, want, time.Now().Add(time.Second))
	if sent == nil {
		require.NoError(t, err)
		require.NoError(t, a.volume.Close())
	} else {
		require.ErrorIs(t, sent, errRootLoan)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, a)
	}
}

func TestRootLoanClosesUntrustedRights(t *testing.T) {
	file, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer file.Close()
	for _, name := range []string{"inheritable", "credentials-with-rights"} {
		t.Run(name, func(t *testing.T) {
			before := descriptorsFor(t, file)
			cmd := unix.F_DUPFD
			if name == "credentials-with-rights" {
				cmd = unix.F_DUPFD_CLOEXEC
			}
			// Simulate a newly installed descriptor. The parser owns
			// this duplicate on every return, exactly as after recvmsg.
			fd, err := unix.FcntlInt(file.Fd(), cmd, 3)
			require.NoError(t, err)
			control := unix.UnixRights(fd)
			if name == "credentials-with-rights" {
				control = append(control, unix.UnixCredentials(&unix.Ucred{})...)
			}
			got, err := takeLoanDescriptor(control)
			require.ErrorIs(t, err, errRootLoan)
			require.Nil(t, got)
			require.Equal(t, before, descriptorsFor(t, file))
		})
	}
}

func TestRootLoanNoImplicitAccess(t *testing.T) {
	for _, test := range []string{"abandoned", "expired", "timeout", "marker replaced", "hardlinked", "modified after freeze", "root changed", "source closed", "child vanished"} {
		t.Run(test, func(t *testing.T) {
			d, child, want := openLoan(t, stoppedTree)
			by := time.Now().Add(time.Second)
			a := d.pendingLoan.loanAnchor
			marker := filepath.Join(a.volume.Name(), volumetree.ProjectMarker)
			switch test {
			case "abandoned":
				d.abandonLoan()
			case "expired":
				by = time.Now()
			case "timeout":
				by = time.Now().Add(10 * time.Millisecond)
			case "marker replaced":
				require.NoError(t, os.Rename(marker, marker+".prior"))
				require.NoError(t, os.Symlink(marker+".prior", marker))
			case "hardlinked":
				require.NoError(t, os.Link(marker, marker+".alias"))
			case "modified after freeze":
				d.pendingLoan.loanPacket.Scope.Epoch++
			case "root changed":
				require.NoError(t, os.Mkdir(filepath.Join(a.volume.Name(), "new"), 0700))
			case "source closed":
				require.NoError(t, a.volume.Close())
			case "child vanished":
				require.NoError(t, child.Close())
			}
			if test != "expired" && test != "timeout" {
				submitted, err := d.submitLoan(want)
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, submitted)
				require.True(t, d.pendingLoan.loanSpent.Load())
				require.ErrorIs(t, d.testSubmission(want), errRootLoan)
			}
			got, scope, err := receiveLoan(child, want, by)
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, got)
			require.Zero(t, scope)
		})
	}
	got, scope, err := receiveLoan(nil, rootExpectation{}, time.Now())
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, got)
	require.Zero(t, scope)
	a := observeAnchor(t, treeFixture(t))
	for _, v := range []struct {
		a    treeAnchor
		role treeSide
		t    migration.Transfer
	}{
		{a, 0, sampleTransfer(t)}, {a, stoppedTree, migration.Transfer{}}, {treeAnchor{}, stagedTree, sampleTransfer(t)},
	} {
		d, f, err := v.a.prepareLoan(v.t, v.role)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, d)
		require.Nil(t, f)
	}
}

// Count only the selected file. Avoid a brittle process-wide descriptor
// count while other tests, pollers and the runtime own unrelated files.
func descriptorsFor(t *testing.T, target *os.File) int {
	t.Helper()
	want, err := target.Stat()
	require.NoError(t, err)
	files, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	n := 0
	for _, f := range files {
		got, err := os.Stat("/proc/self/fd/" + f.Name())
		if err == nil && os.SameFile(want, got) {
			n++
		}
	}
	return n
}

func TestRootLoanRefusesEmptyBodyAndClosesRights(t *testing.T) {
	d, _, want := openLoan(t, stoppedTree)
	file := d.pendingLoan.loanAnchor.volume
	before := descriptorsFor(t, file)
	// x/sys adds a dummy byte to empty seqpacket sends with rights.
	// Use a datagram to exercise the same receiver with a true empty body.
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	defer unix.Close(pair[0])
	child := os.NewFile(uintptr(pair[1]), "empty loan")
	defer child.Close()
	require.NoError(t, unix.Sendmsg(pair[0], nil, unix.UnixRights(int(file.Fd())), nil, unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL))
	want.loanDigest = sha256.Sum256(nil)
	got, scope, err := receiveLoan(child, want, time.Now().Add(time.Second))
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, got)
	require.Zero(t, scope)
	require.Equal(t, before, descriptorsFor(t, file))
}

func TestRootLoanRefusesMalformedAndClosesAllRights(t *testing.T) {
	for _, name := range []string{"missing", "two", "truncated rights", "truncated body", "regular", "foreign directory", "after send", "changed in place", "wrong digest", "wrong role", "noncanonical", "duplicate", "broken json", "protocol", "bad scope", "empty targets", "forbidden target", "wrong marker", "wrong device"} {
		t.Run(name, func(t *testing.T) {
			d, child, want := openLoan(t, stoppedTree)
			a := d.pendingLoan.loanAnchor
			p := d.pendingLoan.loanPacket
			switch name {
			case "protocol":
				p.Version += "x"
			case "bad scope":
				p.Scope.Volume = 0
			case "empty targets":
				p.Targets = nil
			case "forbidden target":
				p.Targets = []string{"/_wp"}
			case "wrong marker":
				p.Marker.Inode++
			case "wrong device":
				p.Directory.Device++
			}
			wire, err := json.Marshal(p)
			require.NoError(t, err)
			file := a.volume
			count := 1
			switch name {
			case "missing":
				count = 0
			case "two":
				count = 2
			case "truncated rights":
				count = 8
			case "truncated body":
				requireLoanRoom(t, d, maxRootPacket+1)
				wire = append(wire, make([]byte, maxRootPacket+1-len(wire))...)
			case "regular":
				file, err = os.Open(filepath.Join(a.volume.Name(), volumetree.ProjectMarker))
				require.NoError(t, err)
				defer file.Close()
			case "foreign directory":
				file = observeAnchor(t, treeFixture(t)).volume
			case "noncanonical":
				wire = append(wire, ' ')
			case "duplicate":
				wire = append([]byte("{\"Version\":\"foreign\","), wire[1:]...)
			case "broken json":
				wire = wire[:len(wire)-1]
			}
			want.loanDigest = sha256.Sum256(wire)
			if name == "wrong digest" || name == "truncated body" {
				want.loanDigest = sha256.Sum256(wire[:min(len(wire)-1, maxRootPacket)])
			}
			if name == "wrong role" {
				want.loanRole = stagedTree
			}
			before := descriptorsFor(t, file)
			var fds []int
			for range count {
				fds = append(fds, int(file.Fd()))
			}
			var control []byte
			if len(fds) != 0 {
				control = unix.UnixRights(fds...)
			}
			require.NoError(t, unix.Sendmsg(int(d.pendingLoan.loanSocket.Fd()), wire, control, nil, unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL))
			if name == "changed in place" {
				require.NoError(t, os.WriteFile(filepath.Join(a.volume.Name(), volumetree.ProjectMarker), []byte("changed marker"), 0600))
			}
			if name == "after send" {
				marker := filepath.Join(a.volume.Name(), volumetree.ProjectMarker)
				require.NoError(t, os.Rename(marker, marker+".prior"))
				require.NoError(t, os.WriteFile(marker, []byte("17"), 0600))
			}
			got, scope, err := receiveLoan(child, want, time.Now().Add(time.Second))
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, got)
			require.Zero(t, scope)
			require.Equal(t, before, descriptorsFor(t, file))
		})
	}
}

// Re-exec with just the private socket. The command line contains no
// data directory. Validate both the kernel descriptor and the pre-spawn
// commitment across exec, including the missing-parent path.
func TestRootLoanChild(t *testing.T) {
	encoded := os.Getenv("FRED_TEST_ROOT_EXPECTED")
	if encoded == "" {
		return
	}
	digest, err := hex.DecodeString(encoded)
	require.NoError(t, err)
	require.Len(t, digest, sha256.Size)
	want := rootExpectation{loanRole: stoppedTree, loanDigest: [sha256.Size]byte(digest)}
	socket := os.NewFile(3, "loader")
	got, scope, err := receiveLoan(socket, want, time.Now().Add(5*time.Second))
	if os.Getenv("FRED_TEST_ROOT_ABANDON") == "true" {
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, got)
		return
	}
	require.NoError(t, err)
	defer got.volume.Close()
	require.NoError(t, scope.Validate())
	require.Equal(t, []string{"data", "var/db", "var/shared/cache"}, got.bindings.Targets())
	_, err = got.inventory(t.Context(), stoppedTree)
	require.NoError(t, err)
}

func TestRootLoanAcrossExec(t *testing.T) {
	exe, err := os.Executable()
	require.NoError(t, err)
	for _, lost := range []bool{false, true} {
		d, child, want := openLoan(t, stoppedTree)
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestRootLoanChild$")
		cmd.ExtraFiles = []*os.File{child}
		cmd.Env = []string{"GORACE=atexit_sleep_ms=0", "FRED_TEST_ROOT_EXPECTED=" + hex.EncodeToString(want.loanDigest[:]), "FRED_TEST_ROOT_ABANDON=" + strconv.FormatBool(lost)}
		var output strings.Builder
		cmd.Stdout, cmd.Stderr = &output, &output
		require.NoError(t, cmd.Start())
		require.NoError(t, child.Close())
		if lost {
			d.abandonLoan()
		} else {
			require.NoError(t, d.testSubmission(want))
		}
		err := cmd.Wait()
		require.NoError(t, err, "%s", output.String())
	}
}
