//go:build integration && amd64

package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// Replace only the local journal read. Both paired sessions, grant
// signatures, cgroups, XFS mounts and disposable processes are real.
type testClaim struct {
	scope   migration.Transfer
	stamp   string
	claim   LaunchClaim
	dev     Device
	pair    relayPair
	role    treeSide
	checks  int
	atCheck func(int) error
}

func (c *testClaim) CheckExportClaim(ctx context.Context, link stream.SenderLink, scope migration.Transfer, a LaunchAttempt) error {
	if !liveDeadline(ctx) || c.role != stoppedTree || !link.Matches(c.pair.source) {
		return ErrDomain
	}
	return c.current(scope, a)
}

func (c *testClaim) CheckImportClaim(ctx context.Context, link stream.ReceiverLink, scope migration.Transfer, a LaunchAttempt) error {
	if !liveDeadline(ctx) || c.role != stagedTree || !link.Matches(c.pair.target) {
		return ErrDomain
	}
	return c.current(scope, a)
}

func (c *testClaim) current(scope migration.Transfer, a LaunchAttempt) error {
	if scope != c.scope {
		return ErrDomain
	}
	local := c.scope.Source.Intent.Source
	if c.role == stagedTree {
		local = c.scope.Source.Intent.Destination
	}
	stamp, err := c.claim.CheckAttempt(a, local, c.dev)
	if err != nil || stamp == "" || stamp != c.stamp {
		return ErrDomain
	}
	c.checks++
	if c.atCheck != nil {
		return c.atCheck(c.checks)
	}
	return nil
}

type launchFixture struct {
	custody  *testClaim
	local    migration.Peer
	domain   Domain
	dev      Device
	install  loaderInstall
	tree     treeAnchor
	source   SourceRoot
	target   StageRoot
	imported ImportReturn
	plan     *loaderCommand
	sent     ExportReturn
	stage    Comparison
	reader   *readerCommand
}

// Use the test release directory for both roles. The qualification
// helper runs in the trusted test parent, outside the worker API.
func releaseFixturePins(t *testing.T, installed loaderInstall) ReleasePins {
	t.Helper()
	require.NotNil(t, installed.releaseDir)
	digest := func(role treeSide) [32]byte {
		if role == installed.qualifiedImage.imageRole {
			return installed.qualifiedImage.imageDigest
		}
		image := filepath.Join(installed.releaseDir.Name(), "runtime")
		return testutil.RsyncRuntimeDigest(t, image, runtimeTestRole(t, role), "")
	}
	return ReleasePins{
		LoaderSHA256: installed.staticRelease.loaderSHA256,
		SenderSHA256: digest(stoppedTree), ReceiverSHA256: digest(stagedTree),
		ServiceUID: installed.serviceUID, ServiceGID: installed.serviceGID,
	}
}

func newLaunchFixture(t *testing.T, scope migration.Transfer, pair relayPair, role treeSide, root string, installed loaderInstall) *launchFixture {
	t.Helper()
	a := observeAnchor(t, root)
	local := scope.Source.Intent.Source
	if role == stagedTree {
		local = scope.Source.Intent.Destination
	}
	var source SourceRoot
	var target StageRoot
	m, err := os.Open(filepath.Join(root, volumetree.ProjectMarker))
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	if role == stoppedTree {
		source, err = CaptureSource(scope, a.root.Dev, a.volume, m, a.bindings)
	} else {
		target, err = CaptureStage(scope, a.root.Dev, a.volume, m, a.bindings)
	}
	require.NoError(t, err)
	d, dev := commandDomain(t, local, a)
	d, err = d.BindRelease(installed.releaseDir, releaseFixturePins(t, installed))
	require.NoError(t, err)
	return &launchFixture{
		custody: &testClaim{scope: scope, pair: pair, role: role, stamp: d.assigned.stamp, dev: dev},
		local:   local, domain: d, dev: dev, install: installed, tree: a, source: source, target: target,
	}
}

func (f *launchFixture) withLaunchBorrow(ctx context.Context, run func(Exclusive) error) error {
	return f.domain.WithIdle(ctx, f.local, f.dev, func(i Idle) error {
		claim, stamp, err := i.ReserveLaunch(f.local, f.dev)
		if err != nil || stamp != f.custody.stamp {
			return ErrDomain
		}
		f.custody.claim = claim
		installed, err := claim.releaseFor(f.custody.role)
		if err != nil || installed != f.install {
			return errIsolation
		}
		return i.WithExclusive(f.local, f.dev, run)
	})
}

func (f *launchFixture) withLaunchSlot(ctx context.Context, run func(birthSlot) error) error {
	return f.withLaunchBorrow(ctx, func(x Exclusive) error {
		return x.withBirth(f.local, f.dev, run)
	})
}

func (f *launchFixture) run(ctx context.Context) error {
	p := f.custody.pair
	return f.withLaunchBorrow(ctx, func(x Exclusive) error {
		defer func() {
			if birth := x.activeBorrow.birth; birth != nil {
				f.plan, f.reader = birth.issuedCommand, birth.issuedReader
			}
		}()
		var err error
		claim := f.custody.claim
		if f.custody.role == stoppedTree {
			f.sent, err = claim.SendExport(ctx, x, f.dev, p.sender, p.source, p.a, f.custody, f.source)
			return err
		}
		f.imported, err = claim.ReceiveImport(ctx, x, f.dev, p.receiver, p.target, p.b, f.custody, f.target)
		if err != nil {
			return err
		}
		checked, err := claim.CheckImportReturn(x, f.imported, f.target, p.receiver, f.custody.scope, f.dev)
		if err != nil {
			return err
		}
		_, f.stage, err = checked.CheckReturnedImportDomain()
		return err
	})
}

func (f *launchFixture) checkExit(t *testing.T, success bool) {
	t.Helper()
	require.NotNil(t, f.plan)
	c := f.plan
	require.NotNil(t, c.privateCommand.ProcessState)
	require.Equal(t, success, c.privateCommand.ProcessState.Success(), c.privateCommand.ProcessState.String())
	require.NotNil(t, c.childHandle)
	files := []*os.File{c.childHandle, c.commandLoan.pendingLoan.loanSocket}
	for _, handle := range []any{c.privateCommand.Stdin, c.privateCommand.Stdout} {
		f, ok := handle.(*os.File)
		require.True(t, ok)
		files = append(files, f)
	}
	if inbox := c.commandInbox.pendingReport; inbox != nil {
		files = append(files, inbox.reportSocket)
	}
	for _, file := range append(files, c.privateCommand.ExtraFiles...) {
		_, err := file.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}
	requireEmptyAfterWait(t, func() error {
		return f.domain.WithIdle(t.Context(), f.local, f.dev, func(Idle) error { return nil })
	})
}

// Wait can complete while cgroup.events still reports a departing task.
// Require eventual emptiness and never retry a missing or changed domain.
func requireEmptyAfterWait(t *testing.T, probe func() error) {
	t.Helper()
	var last error
	require.Eventually(t, func() bool {
		last = probe()
		return !errors.Is(last, ErrOccupied)
	}, time.Second, time.Millisecond)
	require.NoError(t, last)
}

func freshTestStage(t *testing.T, fs string) string {
	t.Helper()
	dir := filepath.Join(fs, "stage")
	require.NoError(t, os.Mkdir(dir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, volumetree.ProjectMarker), []byte("127"), 0600))
	return dir
}

func TestIntegration_WorkerPairedLaunch(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	to := freshTestStage(t, testutil.SetupXFSLoopback(t))
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	left := newLaunchFixture(t, scope, p, stoppedTree, from, commandRelease(t, stoppedTree))
	right := newLaunchFixture(t, scope, p, stagedTree, to, commandRelease(t, stagedTree))
	stopped, err := left.tree.observeStopped(t.Context(), scope)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- left.run(ctx) }()
	recvErr := right.run(ctx)
	sendErr := <-done
	require.NoError(t, ctx.Err())
	require.NoError(t, sendErr, "receiver error %v", recvErr)
	require.NoError(t, recvErr)
	require.NotZero(t, left.sent)
	require.NotZero(t, right.imported)
	require.Equal(t, 2, left.custody.checks)
	require.Equal(t, 5, right.custody.checks)
	left.checkExit(t, true)
	right.checkExit(t, true)
	require.Nil(t, left.reader)
	right.checkReader(t, true, true)
	got, err := right.stage.Facts(scope)
	require.NoError(t, err)
	foreign := scope
	foreign.Epoch++
	_, err = right.stage.Facts(foreign)
	require.Error(t, err)
	data, err := os.ReadFile(filepath.Join(to, volumetree.ProjectMarker))
	require.NoError(t, err)
	require.Equal(t, "127", string(data))
	// Independent test oracle. The worker's receipt by itself is
	// insufficient to verify or accept the destination.
	compared, err := observeAnchor(t, to).compareReceived(t.Context(), scope, stopped)
	require.NoError(t, err)
	want, err := compared.Facts(scope)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestIntegration_WorkerPairedRefusals(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	for _, role := range []treeSide{stoppedTree, stagedTree} {
		action := "export"
		if role == stagedTree {
			action = "import"
		}
		cfg := commandRelease(t, role)
		for _, tc := range []struct {
			name string
			edge int
		}{
			{"foreign-claim", 1}, {"retired", 1}, {"closed-session", 1},
			{"changed-marker", 1}, {"canceled", 1}, {"retired", 2},
			{"closed-session", 2}, {"changed-marker", 2}, {"canceled", 2}, {"exited", 2},
		} {
			name := action + "-" + tc.name + "-before-start"
			if tc.edge == 2 {
				name = action + "-" + tc.name + "-before-loan"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				p := pairWorkers(t, scope)
				dir := filepath.Join(fs, name)
				require.NoError(t, os.Mkdir(dir, 0700))
				path := filepath.Join(dir, volumetree.ProjectMarker)
				require.NoError(t, os.WriteFile(path, []byte("127"), 0600))
				f := newLaunchFixture(t, scope, p, role, dir, cfg)
				if tc.name == "foreign-claim" {
					f.custody.scope.Epoch++
				}
				want := "127"
				f.custody.atCheck = func(turn int) error {
					if turn != tc.edge {
						return nil
					}
					switch tc.name {
					case "closed-session":
						if role == stoppedTree {
							return p.source.Close()
						}
						return p.target.Close()
					case "exited":
						cmd := f.custody.claim.claimBinding.boundCommand
						require.NoError(t, cmd.privateCommand.Process.Kill())
						// Observe exit without taking Wait from the relay.
						fds := []unix.PollFd{{Fd: int32(cmd.parentPIDFD), Events: unix.POLLIN}}
						require.Eventually(t, func() bool {
							n, err := unix.Poll(fds, 0)
							return err == nil && n == 1 && fds[0].Revents&unix.POLLIN != 0
						}, 5*time.Second, time.Millisecond)
						return nil
					case "changed-marker":
						want = "replacement"
						return os.WriteFile(path, []byte(want), 0600)
					case "canceled":
						cancel()
						return nil
					default:
						return ErrDomain
					}
				}
				require.Error(t, f.run(ctx))
				require.Zero(t, f.stage)
				require.Zero(t, f.imported)
				require.Zero(t, f.sent)
				require.NotNil(t, f.plan)
				if tc.name == "foreign-claim" {
					require.Zero(t, f.custody.checks)
				} else {
					require.Equal(t, tc.edge, f.custody.checks)
				}
				if tc.name == "canceled" {
					require.ErrorIs(t, ctx.Err(), context.Canceled)
				} else {
					require.NoError(t, ctx.Err(), "teardown waited for process timeout")
				}
				if tc.edge == 1 {
					requireDiscarded(t, f.plan)
					require.Nil(t, f.plan.childHandle)
				} else {
					f.checkExit(t, false)
				}
				entries, err := os.ReadDir(dir)
				require.NoError(t, err)
				require.Len(t, entries, 1)
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, want, string(data))
			})
		}
	}
}

func TestIntegration_WorkerClaimScope(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	other := scope
	other.Epoch++
	for name, role := range map[string]treeSide{"export": stoppedTree, "import": stagedTree} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			dir := filepath.Join(fs, name)
			require.NoError(t, os.Mkdir(dir, 0700))
			f := newLaunchFixture(t, scope, pairWorkers(t, scope), role, freshTestStage(t, dir), commandRelease(t, role))
			require.NoError(t, f.withLaunchSlot(ctx, func(s birthSlot) error {
				c, _, err := s.reserveCommand(f.local, unix.Mkdev(f.dev.Major, f.dev.Minor))
				require.NoError(t, err)
				require.True(t, s.spendCreation(c))
				a := LaunchAttempt{checkingCommand: c}
				// A different epoch on the same device must leave the
				// original journal owner's attempt unbound.
				require.ErrorIs(t, f.custody.current(other, a), ErrDomain)
				require.Zero(t, f.custody.checks)
				require.Nil(t, f.custody.claim.claimBinding.boundCommand)
				require.NoError(t, f.custody.current(scope, a))
				require.Same(t, c, f.custody.claim.claimBinding.boundCommand)
				return nil
			}))
		})
	}
}

// Check the creation and submission gates before abandonLoan closes
// the socket. An early send can be queued without any observable file
// open by the child, so a watch on the retained tree alone is insufficient.
func TestIntegration_WorkerRefusedSourceLoan(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	installed := commandRelease(t, stoppedTree)
	for _, at := range []string{"creation", "submission", "lease-canceled", "work-canceled", "child-canceled", "wrong-child"} {
		t.Run(at, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			pair := pairWorkers(t, scope)
			dir := filepath.Join(fs, at)
			require.NoError(t, os.Mkdir(dir, 0700))
			f := newLaunchFixture(t, scope, pair, stoppedTree, freshTestStage(t, dir), installed)
			lease, stopLease := context.WithCancel(ctx)
			defer stopLease()
			work, stopWork := context.WithCancel(ctx)
			defer stopWork()
			guard := &cancelAtBirthObservation{Context: lease, stop: stopLease}
			loan := &cancelAtBirthObservation{Context: work, stop: stopWork}
			var process loaderProcess
			refuse := 2
			if at == "creation" {
				refuse = 1
			}
			f.custody.atCheck = func(turn int) error {
				if turn != refuse {
					return nil
				}
				switch at {
				case "creation", "submission":
					return ErrDomain
				case "lease-canceled":
					// At the end of occupiedBirth, after the two binding checks.
					guard.remaining.Store(3)
				case "work-canceled":
					// Pass the post-claim check, then stop after occupiedBirth.
					loan.remaining.Store(2)
				case "child-canceled":
					// exec.CommandContext can kill the child
					// before the separate lease learns about cancellation.
					guard.stop = func() {
						stopWork()
						require.Eventually(t, func() bool { return !process.liveLoader() }, 2*time.Second, time.Millisecond)
					}
					guard.remaining.Store(1)
				}
				return nil
			}
			require.NoError(t, f.withLaunchSlot(guard, func(s birthSlot) error {
				c, err := s.prepareCommand(work, installed, stoppedTree, scope, f.tree)
				require.NoError(t, err)
				f.plan = c
				defer c.discardCommand()
				w, err := c.commandInbox.attachSender(pair.sender, pair.source, pair.a, f.custody)
				require.NoError(t, err)
				runtime.LockOSThread()
				defer runtime.UnlockOSThread()
				defer w.discardSender()
				child, err := s.startLoader(ctx, c, w)
				if at == "creation" {
					require.ErrorIs(t, err, errRootLoan)
					require.Zero(t, child)
					require.Nil(t, c.privateCommand.Process)
				} else {
					require.NoError(t, err)
					require.NotNil(t, c.privateCommand.Process)
					bound, err := w.bindOutput()
					require.NoError(t, err)
					process = child.exactChild
					want := errRootLoan
					if at == "wrong-child" {
						child.exactChild.loaderPID++
						want = ErrDomain
					}
					got, err := child.lendRoot(loan, s, bound)
					require.ErrorIs(t, err, want)
					require.Equal(t, at == "lease-canceled", errors.Is(lease.Err(), context.Canceled))
					require.Equal(t, at == "work-canceled" || at == "child-canceled", errors.Is(work.Err(), context.Canceled))
					require.Zero(t, got)
				}
				require.Equal(t, refuse, f.custody.checks)
				require.False(t, c.commandLoan.pendingLoan.loanSpent.Load())
				return nil
			}))
			require.NoError(t, ctx.Err())
			if at != "creation" {
				f.checkExit(t, false)
			} else {
				requireDiscarded(t, f.plan)
			}
		})
	}
}

func TestIntegration_WorkerBindingLoss(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	for _, role := range []treeSide{stoppedTree, stagedTree} {
		name := "export"
		if role == stagedTree {
			name = "import"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			pair := pairWorkers(t, scope)
			dir := filepath.Join(fs, name)
			require.NoError(t, os.Mkdir(dir, 0700))
			f := newLaunchFixture(t, scope, pair, role, freshTestStage(t, dir), commandRelease(t, role))
			require.NoError(t, f.withLaunchSlot(ctx, func(s birthSlot) error {
				c, err := s.prepareCommand(ctx, f.install, role, scope, f.tree)
				require.NoError(t, err)
				defer c.discardCommand()
				f.plan = c
				runtime.LockOSThread()
				defer runtime.UnlockOSThread()
				if role == stoppedTree {
					w, err := c.commandInbox.attachSender(pair.sender, pair.source, pair.a, f.custody)
					require.NoError(t, err)
					defer w.discardSender()
					_, err = s.startLoader(ctx, c, w)
					require.NoError(t, err)
					require.NoError(t, pair.source.Close())
					bound, err := w.bindOutput()
					require.ErrorIs(t, err, errRootLoan)
					require.Zero(t, bound)
				} else {
					w, err := c.commandLoan.attachReceiver(pair.receiver, pair.target, pair.b, c.privateCommand, f.custody)
					require.NoError(t, err)
					defer w.discardReceiver()
					_, err = s.startLoader(ctx, c, w)
					require.NoError(t, err)
					require.NoError(t, pair.target.Close())
					bound, err := w.bindInput()
					require.ErrorIs(t, err, errRootLoan)
					require.Zero(t, bound)
				}
				require.False(t, c.commandLoan.pendingLoan.loanSpent.Load())
				return nil
			}))
			require.NoError(t, ctx.Err())
			require.Equal(t, 1, f.custody.checks)
			f.checkExit(t, false)
		})
	}
}

// A missing release after a successful transfer prevents preparing
// the reader. Even restoring the exact original cannot renew the slot.
func TestIntegration_WorkerReaderPreparationFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	to := freshTestStage(t, testutil.SetupXFSLoopback(t))
	left := newLaunchFixture(t, scope, p, stoppedTree, from, commandRelease(t, stoppedTree))
	right := newLaunchFixture(t, scope, p, stagedTree, to, commandRelease(t, stagedTree))
	loader := filepath.Join(right.install.releaseDir.Name(), "loader")
	right.custody.atCheck = func(turn int) error {
		if turn == 2 {
			// The receiving loader has started using its own sealed copy.
			return os.Rename(loader, loader+".held")
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- left.run(ctx) }()
	err := right.withLaunchSlot(ctx, func(s birthSlot) error {
		got, err := s.runImport(ctx, p.receiver, p.target, p.b, right.custody, right.install, right.tree)
		require.ErrorIs(t, err, errIsolation)
		require.Nil(t, got)
		right.plan = s.retainedBirth.issuedCommand
		right.reader = s.retainedBirth.issuedReader
		require.NotNil(t, right.reader)
		require.Nil(t, right.reader.readerExec.Process)
		require.NoError(t, os.Rename(loader+".held", loader))
		_, err = s.vacantBirth()
		require.NoError(t, err)
		_, _, err = s.reserveReader(right.plan)
		require.ErrorIs(t, err, ErrDomain)
		return nil
	})
	require.NoError(t, <-done)
	require.NoError(t, err)
	require.NoError(t, ctx.Err())
	require.Equal(t, 2, right.custody.checks)
	left.checkExit(t, true)
	right.checkExit(t, true)
	r := right.reader
	require.Zero(t, r.readerOutput)
	require.Len(t, r.readerExec.ExtraFiles, 2)
	for _, file := range append([]*os.File{r.readerLoan.pendingLoan.loanSocket}, r.readerExec.ExtraFiles...) {
		_, err := file.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}
}

func TestIntegration_WorkerPairedExecFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	to := freshTestStage(t, testutil.SetupXFSLoopback(t))
	f := newLaunchFixture(t, scope, p, stagedTree, to, commandRelease(t, stagedTree))
	require.NoError(t, f.withLaunchSlot(ctx, func(s birthSlot) error {
		f.custody.atCheck = func(turn int) error {
			// Simulate an exec failure after the command was
			// prepared. Never redirect execution to another file.
			c := s.retainedBirth.issuedCommand
			require.Equal(t, 1, turn)
			require.False(t, s.spendCreation(c), "a second start lost")
			return c.privateCommand.ExtraFiles[2].Close()
		}
		got, err := s.runImport(ctx, p.receiver, p.target, p.b, f.custody, f.install, f.tree)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, got)
		c := s.retainedBirth.issuedCommand
		requireDiscarded(t, c)
		require.False(t, s.spendCreation(c))
		_, err = s.vacantBirth()
		return err
	}))
	require.Equal(t, 1, f.custody.checks)
	require.NoError(t, ctx.Err())
}

func (f *launchFixture) checkReader(t *testing.T, started, success bool) {
	t.Helper()
	r := f.reader
	require.NotNil(t, r)
	cmd := r.readerExec
	require.NotNil(t, cmd)
	if started {
		require.NotNil(t, cmd.ProcessState)
		require.Equal(t, success, cmd.ProcessState.Success(), cmd.ProcessState.String())
		require.NotNil(t, r.readerHandle)
		_, err := r.readerHandle.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	} else {
		require.Nil(t, cmd.Process)
		require.Nil(t, r.readerHandle)
	}
	for _, file := range append([]*os.File{r.readerLoan.pendingLoan.loanSocket, r.readerOutput.resultRead}, cmd.ExtraFiles...) {
		_, err := file.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}
	s := birthSlot{retainedBirth: f.plan.commandBirth}
	_, _, err := s.reserveReader(f.plan)
	require.ErrorIs(t, err, ErrDomain)
}

// Failures after clean rsync exit cannot produce a comparison. Interrupt
// before the reader starts, before its loan and after a clean reader exit.
func TestIntegration_WorkerPairedReaderRefusals(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	sender, receiver := commandRelease(t, stoppedTree), commandRelease(t, stagedTree)
	for _, tc := range []struct {
		name string
		turn int
	}{
		{"retired-before-create", 3}, {"retired-before-loan", 4}, {"retired-before-result", 5},
		{"marker-before-loan", 4}, {"marker-before-result", 5},
		{"closed-session", 3}, {"closed-before-loan", 4}, {"closed-before-result", 5}, {"canceled", 4},
		{"corrupt-contents", 4}, {"reader-placement", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(fs, tc.name)
			require.NoError(t, os.Mkdir(dir, 0700))
			to := freshTestStage(t, dir)
			p := pairWorkers(t, scope)
			left := newLaunchFixture(t, scope, p, stoppedTree, from, sender)
			right := newLaunchFixture(t, scope, p, stagedTree, to, receiver)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			rightCtx, stopReader := context.WithCancel(ctx)
			defer stopReader()
			marker := filepath.Join(to, volumetree.ProjectMarker)
			want := "127"
			right.custody.atCheck = func(n int) error {
				if n != tc.turn {
					return nil
				}
				switch tc.name {
				case "closed-session", "closed-before-loan", "closed-before-result":
					return p.target.Close()
				case "canceled":
					stopReader()
				case "marker-before-loan", "marker-before-result":
					want = "999"
					require.NoError(t, os.WriteFile(marker, []byte(want), 0600))
				case "reader-placement":
					cmd := right.custody.claim.claimBinding.boundCommand
					slot := birthSlot{retainedBirth: cmd.commandBirth}
					_, _, err := slot.reserveReader(cmd)
					require.ErrorIs(t, err, ErrDomain)
					cmd.commandBirth.issuedReader.readerExec.SysProcAttr.UseCgroupFD = false
				case "corrupt-contents":
					require.NoError(t, os.WriteFile(filepath.Join(to, "var/db/x"), []byte("384"), 0600))
				default:
					return ErrDomain
				}
				return nil
			}
			done := make(chan error, 1)
			go func() { done <- left.run(ctx) }()
			err := right.run(rightCtx)
			require.NoError(t, <-done)
			require.Error(t, err)
			require.Zero(t, right.stage)
			require.Zero(t, right.imported)
			require.Equal(t, tc.turn, right.custody.checks)
			require.NoError(t, ctx.Err())
			if tc.name == "canceled" {
				require.ErrorIs(t, rightCtx.Err(), context.Canceled)
			} else {
				require.NoError(t, rightCtx.Err())
			}
			left.checkExit(t, true)
			right.checkExit(t, true)
			right.checkReader(t, tc.turn >= 4, tc.turn == 5)
			data, err := os.ReadFile(marker)
			require.NoError(t, err)
			require.Equal(t, want, string(data))
			require.FileExists(t, filepath.Join(to, "var/db/x"))
			require.FileExists(t, filepath.Join(from, "var/db/x"))
		})
	}
}

func TestIntegration_WorkerPostWaitExclusion(t *testing.T) {
	d, local, device := exclusiveDomain(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, d.WithIdle(ctx, local, device, func(i Idle) error {
		stamp, err := i.Check(local, device)
		require.NoError(t, err)
		return i.WithExclusive(local, device, func(x Exclusive) error {
			return x.withBirth(local, device, func(s birthSlot) error {
				c := &loaderCommand{commandBirth: s.retainedBirth, commandStamp: stamp}
				require.ErrorIs(t, s.afterChild(ctx, &loaderCommand{commandStamp: stamp}), ErrDomain)
				require.ErrorIs(t, s.afterChild(ctx, &loaderCommand{commandBirth: s.retainedBirth, commandStamp: "foreign"}), ErrDomain)
				other, _ := liveProcessFixture(t, i.idleLease.directory)
				short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
				defer stop()
				require.ErrorIs(t, s.afterChild(short, c), ErrDomain)
				_, err = s.vacantBirth()
				require.ErrorIs(t, err, ErrOccupied)
				// Neither timeout nor a successful leader exit may
				// terminate another live member or grant a new birth.
				require.ErrorIs(t, s.afterChild(ctx, c), ErrDomain)
				require.NoError(t, ctx.Err())
				require.NoError(t, other.Process.Kill())
				require.Error(t, other.Wait())
				require.NoError(t, s.afterChild(ctx, c))
				return nil
			})
		})
	}))
}
