package worker

import (
	"os"
	"os/exec"
	"sync"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

type inspectionFixture struct {
	cmd        *exec.Cmd
	inbox      reportInbox
	send       *os.File
	submission submittedRoot
	scope      migration.Transfer
	expect     rootExpectation
}

func newInspectionFixture(t *testing.T, success bool) inspectionFixture {
	t.Helper()
	d, _, want := openLoan(t, stoppedTree)
	cmd := exec.CommandContext(t.Context(), "/bin/true")
	if !success {
		cmd = exec.CommandContext(t.Context(), "/bin/false")
	}
	inbox, port, err := d.prepareReport(cmd)
	require.NoError(t, err)
	t.Cleanup(func() { inbox.abandonReport(); _ = port.Close() })
	root, err := d.submitLoan(want)
	require.NoError(t, err)
	return inspectionFixture{cmd, inbox, port, root, d.pendingLoan.loanPacket.Scope, want}
}

func TestReportOrderedOnce(t *testing.T) {
	a := newInspectionFixture(t, true)
	holes := make([]hole, maxHoles)
	for j := range holes {
		holes[j] = hole{start: int64(2 * j), end: int64(2*j + 1)}
	}
	source := reportFixture(t, a.scope, sparseFile{ordinal: 1, gaps: holes})
	want, err := source.encodeDescription(a.scope)
	require.NoError(t, err)
	require.Len(t, want, maxDescription)
	require.NoError(t, source.sendReport(a.send, a.scope, a.expect))
	_, err = a.send.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
	b := newInspectionFixture(t, true)
	deny := func(cmd *exec.Cmd, root submittedRoot, scope migration.Transfer) {
		t.Helper()
		got, err := a.inbox.collectReport(cmd, root, scope)
		require.ErrorIs(t, err, errRootLoan)
		require.Nil(t, got)
	}
	deny(a.cmd, a.submission, a.scope)
	require.NoError(t, a.cmd.Start())
	deny(a.cmd, a.submission, a.scope)
	require.NoError(t, a.cmd.Wait())
	require.NoError(t, b.cmd.Run())
	deny(nil, a.submission, a.scope)
	deny(b.cmd, a.submission, a.scope)
	deny(a.cmd, submittedRoot{}, a.scope)
	deny(a.cmd, b.submission, a.scope)
	other := a.scope
	other.Epoch++
	deny(a.cmd, a.submission, other)
	require.False(t, a.inbox.pendingReport.reportSpent.Load())

	results := make(chan []byte, 16)
	var wg sync.WaitGroup
	for range cap(results) {
		inbox := a.inbox
		wg.Go(func() {
			got, err := inbox.collectReport(a.cmd, a.submission, a.scope)
			if (got == nil && err != errRootLoan) || (got != nil && err != nil) {
				t.Errorf("unexpected result %d %v", len(got), err)
			}
			results <- got
		})
	}
	wg.Wait()
	close(results)
	count := 0
	for got := range results {
		if got != nil {
			count++
			require.Equal(t, want, got)
		}
	}
	require.Equal(t, 1, count)
	deny(a.cmd, a.submission, a.scope)
	_, err = a.inbox.pendingReport.reportSocket.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
}

func raceReportCalls(calls ...func()) {
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(len(calls))
	for _, call := range calls {
		done.Go(func() {
			ready.Done()
			<-start
			call()
		})
	}
	ready.Wait()
	close(start)
	done.Wait()
}

func TestReportConcurrentReservation(t *testing.T) {
	d, _, want := openLoan(t, stoppedTree)
	var attempts [16]struct {
		cmd   *exec.Cmd
		inbox reportInbox
		port  *os.File
		err   error
	}
	var calls [len(attempts)]func()
	for i := range attempts {
		a := &attempts[i]
		a.cmd = exec.CommandContext(t.Context(), "/bin/true")
		loan := d
		calls[i] = func() { a.inbox, a.port, a.err = loan.prepareReport(a.cmd) }
	}
	raceReportCalls(calls[:]...)

	var winners []int
	for i, a := range attempts {
		if a.err != nil {
			require.ErrorIs(t, a.err, errRootLoan)
			require.Zero(t, a.inbox)
			require.Nil(t, a.port)
			continue
		}
		require.NotNil(t, a.port)
		defer a.port.Close()
		defer a.inbox.abandonReport()
		winners = append(winners, i)
	}
	require.Len(t, winners, 1)

	// The only reservation must work with the original loan and its own command.
	a := attempts[winners[0]]
	root, err := d.submitLoan(want)
	require.NoError(t, err)
	scope := d.pendingLoan.loanPacket.Scope
	source := reportFixture(t, scope)
	body, err := source.encodeDescription(scope)
	require.NoError(t, err)
	require.NoError(t, source.sendReport(a.port, scope, want))
	require.NoError(t, a.cmd.Run())
	got, err := a.inbox.collectReport(a.cmd, root, scope)
	require.NoError(t, err)
	require.Equal(t, body, got)
}

func TestReportReservationDuringLoanSpend(t *testing.T) {
	for range 16 {
		for _, action := range []string{"submit", "abandon"} {
			t.Run(action, func(t *testing.T) {
				d, _, want := openLoan(t, stoppedTree)
				cmd := exec.CommandContext(t.Context(), "/bin/true")
				var inbox reportInbox
				var port *os.File
				var grant submittedRoot
				var err, submitErr error
				raceReportCalls(func() {
					inbox, port, err = d.prepareReport(cmd)
				}, func() {
					if action == "submit" {
						grant, submitErr = d.submitLoan(want)
					} else {
						d.abandonLoan()
					}
				})
				require.NoError(t, submitErr)
				require.True(t, d.pendingLoan.loanSpent.Load())
				if action == "submit" {
					require.Same(t, d.pendingLoan, grant.submittedLoan)
				} else {
					grant, submitErr = d.submitLoan(want)
					require.ErrorIs(t, submitErr, errRootLoan)
					require.Zero(t, grant)
				}

				// Either operation can win. No reservation can start after both return.
				late, writer, lateErr := d.prepareReport(cmd)
				require.ErrorIs(t, lateErr, errRootLoan)
				require.Zero(t, late)
				require.Nil(t, writer)
				if err != nil {
					require.ErrorIs(t, err, errRootLoan)
					require.Zero(t, inbox)
					require.Nil(t, port)
					return
				}
				require.NotNil(t, port)
				defer port.Close()
				defer inbox.abandonReport()
				require.True(t, d.pendingLoan.reportReserved.Load())
				scope := d.pendingLoan.loanPacket.Scope
				report := reportFixture(t, scope)
				require.NoError(t, report.sendReport(port, scope, want))
				require.NoError(t, cmd.Run())
				got, err := inbox.collectReport(cmd, grant, scope)
				if action == "abandon" {
					require.ErrorIs(t, err, errRootLoan)
					require.Nil(t, got)
					return
				}
				require.NoError(t, err)
				body, err := report.encodeDescription(scope)
				require.NoError(t, err)
				require.Equal(t, body, got)
			})
		}
	}
}

func TestReportBeforeDispatch(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "/bin/true")
	refuse := func(d rootDelivery, cmd *exec.Cmd) {
		t.Helper()
		inbox, port, err := d.prepareReport(cmd)
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, inbox)
		require.Nil(t, port)
	}
	refuse(rootDelivery{}, cmd)
	receiver, _, _ := openLoan(t, stagedTree)
	refuse(receiver, cmd)
	require.False(t, receiver.pendingLoan.reportReserved.Load())
	sender, _, want := openLoan(t, stoppedTree)
	refuse(sender, nil)
	require.False(t, sender.pendingLoan.reportReserved.Load())
	inbox, port, err := sender.prepareReport(cmd)
	require.NoError(t, err)
	defer port.Close()
	refuse(sender, cmd)
	inbox.abandonReport()
	require.ErrorIs(t, reportFixture(t, sender.pendingLoan.loanPacket.Scope).sendReport(port, sender.pendingLoan.loanPacket.Scope, want), errRootLoan)
	submitted, _, target := openLoan(t, stoppedTree)
	_, err = submitted.submitLoan(target)
	require.NoError(t, err)
	refuse(submitted, cmd)
	require.False(t, submitted.pendingLoan.reportReserved.Load())
	unused, _, expected := openLoan(t, stoppedTree)
	unused.abandonLoan()
	refuse(unused, cmd)
	grant, err := unused.submitLoan(expected)
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, grant)
	require.NoError(t, cmd.Run())
	d, _, _ := openLoan(t, stoppedTree)
	refuse(d, cmd)
}

func TestReportImmutable(t *testing.T) {
	scope := sampleTransfer(t)
	source := reportFixture(t, scope)
	f, err := source.sealReport(scope)
	require.NoError(t, err)
	defer f.Close()
	_, err = f.WriteAt([]byte("x"), 0)
	require.ErrorIs(t, err, unix.EPERM)
	require.ErrorIs(t, f.Truncate(0), unix.EPERM)
	require.ErrorIs(t, f.Truncate(int64(maxDescription+1)), unix.EPERM)
	got, err := readSealedReport(f, scope)
	require.NoError(t, err)
	want, err := source.encodeDescription(scope)
	require.NoError(t, err)
	require.Equal(t, want, got)
	other := scope
	other.Volume++
	got, err = readSealedReport(f, other)
	require.ErrorIs(t, err, errRootLoan)
	require.Nil(t, got)
	_, err = source.sealReport(other)
	require.ErrorIs(t, err, errRootLoan)

	regular, err := os.CreateTemp(t.TempDir(), "report")
	require.NoError(t, err)
	defer regular.Close()
	_, err = regular.Write(want)
	require.NoError(t, err)
	require.NoError(t, regular.Chmod(0400))
	require.NoError(t, os.Remove(regular.Name()))
	got, err = readSealedReport(regular, scope)
	require.ErrorIs(t, err, errRootLoan)
	require.Nil(t, got)

	for _, scenario := range []string{"unsealed", "mutable", "grow", "shrink", "reseal", "short", "large", "wrong mode", "invalid"} {
		t.Run(scenario, func(t *testing.T) {
			fd, err := unix.MemfdCreate("report-test", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
			require.NoError(t, err)
			file := os.NewFile(uintptr(fd), "wrong report")
			defer file.Close()
			require.NoError(t, file.Chmod(0400))
			_, err = file.Write(want)
			require.NoError(t, err)
			seals := reportSeals
			switch scenario {
			case "unsealed":
				seals = 0
			case "mutable":
				seals &^= unix.F_SEAL_WRITE
			case "grow":
				seals &^= unix.F_SEAL_GROW
			case "shrink":
				seals &^= unix.F_SEAL_SHRINK
			case "reseal":
				seals &^= unix.F_SEAL_SEAL
			case "short":
				require.NoError(t, file.Truncate(int64(descriptionHeader-1)))
			case "large":
				require.NoError(t, file.Truncate(int64(maxDescription+1)))
			case "wrong mode":
				require.NoError(t, file.Chmod(0600))
			case "invalid":
				_, err = file.WriteAt([]byte("x"), 0)
				require.NoError(t, err)
			}
			_, err = unix.FcntlInt(file.Fd(), unix.F_ADD_SEALS, seals)
			require.NoError(t, err)
			got, err := readSealedReport(file, scope)
			require.ErrorIs(t, err, errRootLoan)
			require.Nil(t, got)
		})
	}
}

func TestReportRefusesSubstitution(t *testing.T) {
	for _, scenario := range []string{"failed command", "wrong loan", "wrong version", "wrong epoch", "empty open", "empty closed", "empty then data", "half close", "extra bytes", "extra rights", "missing rights", "duplicate", "open writer", "empty", "role"} {
		t.Run(scenario, func(t *testing.T) {
			f := newInspectionFixture(t, scenario != "failed command")
			o := reportFixture(t, f.scope)
			if scenario == "role" {
				f.expect.loanRole = stagedTree
				require.ErrorIs(t, o.sendReport(f.send, f.scope, f.expect), errRootLoan)
			} else if scenario == "empty" {
				require.NoError(t, f.send.Close())
			} else {
				scope := f.scope
				if scenario == "wrong epoch" {
					scope.Epoch++
					o = reportFixture(t, scope)
				}
				fd, err := o.sealReport(scope)
				require.NoError(t, err)
				defer fd.Close()
				packet := append([]byte(reportVersion), f.expect.loanDigest[:]...)
				control := unix.UnixRights(int(fd.Fd()))
				switch scenario {
				case "wrong version":
					packet[0] ^= 1
				case "wrong loan":
					packet[len(packet)-1] ^= 1
				case "extra bytes":
					packet = append(packet, 1)
				case "extra rights":
					control = unix.UnixRights(int(fd.Fd()), int(fd.Fd()))
				case "missing rights":
					control = nil
				}
				send := func() { require.NoError(t, unix.Sendmsg(int(f.send.Fd()), packet, control, nil, unix.MSG_DONTWAIT)) }
				send()
				if scenario == "duplicate" {
					send()
				}
				switch scenario {
				case "empty open", "empty closed", "empty then data":
					require.NoError(t, unix.Sendmsg(int(f.send.Fd()), nil, nil, nil, unix.MSG_DONTWAIT))
					if scenario == "empty then data" {
						send()
					}
				case "half close":
					require.NoError(t, unix.Shutdown(int(f.send.Fd()), unix.SHUT_WR))
				}
				if scenario != "open writer" && scenario != "empty open" && scenario != "half close" {
					require.NoError(t, f.send.Close())
				}
			}
			err := f.cmd.Run()
			require.Equal(t, scenario == "failed command", err != nil)
			got, err := f.inbox.collectReport(f.cmd, f.submission, f.scope)
			require.ErrorIs(t, err, errRootLoan)
			require.Nil(t, got)
			require.Equal(t, scenario != "failed command", f.inbox.pendingReport.reportSpent.Load())
		})
	}
}

// Keep Go's socket registration and shared file status flags intact.
func withReportSocket(t *testing.T, socket *os.File, use func(uintptr)) {
	t.Helper()
	raw, err := socket.SyscallConn()
	require.NoError(t, err)
	var flags int
	var flagErr error
	require.NoError(t, raw.Control(func(fd uintptr) {
		flags, flagErr = unix.FcntlInt(fd, unix.F_GETFL, 0)
		if flagErr == nil {
			use(fd)
		}
	}))
	require.NoError(t, flagErr)
	require.NotZero(t, flags&unix.O_NONBLOCK)
}

func TestReportRefusesEmptyPacketWithDescriptor(t *testing.T) {
	for _, position := range []string{"first", "after report"} {
		t.Run(position, func(t *testing.T) {
			f := newInspectionFixture(t, true)
			if position == "after report" {
				// Keep the original writer open to append a packet to a valid report.
				var fd int
				var err error
				withReportSocket(t, f.send, func(socket uintptr) {
					fd, err = unix.FcntlInt(socket, unix.F_DUPFD_CLOEXEC, 3)
				})
				require.NoError(t, err)
				port := os.NewFile(uintptr(fd), "report writer")
				require.NoError(t, reportFixture(t, f.scope).sendReport(port, f.scope, f.expect))
			}

			var pipe [2]int
			require.NoError(t, unix.Pipe2(pipe[:], unix.O_NONBLOCK|unix.O_CLOEXEC))
			defer unix.Close(pipe[0])
			writer := os.NewFile(uintptr(pipe[1]), "descriptor witness")
			defer writer.Close()

			// unix.Sendmsg adds a dummy byte to empty SOCK_SEQPACKET
			// messages with control data. Send SCM_RIGHTS with no iovec.
			rights := unix.UnixRights(pipe[1])
			msg := unix.Msghdr{Control: &rights[0]}
			msg.SetControllen(len(rights))
			var sent uintptr
			var errno unix.Errno
			withReportSocket(t, f.send, func(socket uintptr) {
				sent, _, errno = unix.Syscall(unix.SYS_SENDMSG, socket,
					uintptr(unsafe.Pointer(&msg)), unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL) // #nosec G103 -- test-only Linux msghdr
			})
			require.Zero(t, errno)
			require.Zero(t, sent)
			require.NoError(t, writer.Close())
			require.NoError(t, f.send.Close())

			// The queued packet now holds the only pipe writer.
			var b [1]byte
			_, err := unix.Read(pipe[0], b[:])
			require.ErrorIs(t, err, unix.EAGAIN)
			if position == "first" {
				var n, flags int
				withReportSocket(t, f.inbox.pendingReport.reportSocket, func(fd uintptr) {
					n, _, flags, _, err = unix.Recvmsg(int(fd), b[:], nil, unix.MSG_PEEK|unix.MSG_DONTWAIT)
				})
				require.NoError(t, err)
				require.Zero(t, n)
				require.NotZero(t, flags&unix.MSG_CTRUNC)
			}

			require.NoError(t, f.cmd.Run())
			got, err := f.inbox.collectReport(f.cmd, f.submission, f.scope)
			require.ErrorIs(t, err, errRootLoan)
			require.Nil(t, got)
			require.True(t, f.inbox.pendingReport.reportSpent.Load())

			// EOF before fixture cleanup proves the rejected right was released.
			n, err := unix.Read(pipe[0], b[:])
			require.NoError(t, err)
			require.Zero(t, n)
		})
	}
}

func TestReportRejectsPollError(t *testing.T) {
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	defer unix.Close(pair[0])
	// Closing the peer with unread data reports both a hangup and an error.
	err = unix.Sendmsg(pair[0], []byte{1}, nil, nil, unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL)
	require.NoError(t, unix.Close(pair[1]))
	require.NoError(t, err)
	poll := []unix.PollFd{{Fd: int32(pair[0]), Events: unix.POLLIN}}
	n, err := unix.Poll(poll, 0)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.NotZero(t, poll[0].Revents&unix.POLLHUP)
	require.NotZero(t, poll[0].Revents&unix.POLLERR)
	require.False(t, reportEnded(pair[0]))
}

func TestReportNonblockingLocalPacketOnly(t *testing.T) {
	f := newInspectionFixture(t, true)
	fd := int(f.send.Fd())
	require.NoError(t, unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 4096))
	packet := make([]byte, len(reportVersion)+len(f.expect.loanDigest))
	var full error
	for range 1024 {
		full = unix.Sendmsg(fd, packet, nil, nil, unix.MSG_DONTWAIT)
		if full != nil {
			break
		}
	}
	require.ErrorIs(t, full, unix.EAGAIN)
	observation := reportFixture(t, f.scope)
	require.ErrorIs(t, observation.sendReport(f.send, f.scope, f.expect), errRootLoan)
	_, err := f.send.Stat()
	require.ErrorIs(t, err, os.ErrClosed)

	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	defer unix.Close(pair[0])
	writer := os.NewFile(uintptr(pair[1]), "stream")
	require.ErrorIs(t, observation.sendReport(writer, f.scope, f.expect), errRootLoan)
	n, err := unix.Read(pair[0], packet)
	require.NoError(t, err)
	require.Zero(t, n)
}
