//go:build integration && amd64

package worker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// Join the receiver before releasing the test mounts, even on FailNow.
// A normal receive consumes the one result and cleanup observes close.
func runExportPeer(t *testing.T, ctx context.Context, peer *launchFixture) <-chan error {
	t.Helper()
	work, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- peer.run(work)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return done
}

// Keep the source borrow open after a real send. A second launch and a
// return check have different preconditions on this exact same lock.
func TestIntegration_WorkerExportReturn(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	to := freshTestStage(t, testutil.SetupXFSLoopback(t))
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	left := newLaunchFixture(t, scope, p, stoppedTree, from, commandRelease(t, stoppedTree))
	right := newLaunchFixture(t, scope, p, stagedTree, to, commandRelease(t, stagedTree))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	done := runExportPeer(t, ctx, right)
	err := left.domain.WithIdle(ctx, left.local, left.dev, func(i Idle) error {
		claim, stamp, err := i.ReserveLaunch(left.local, left.dev)
		require.NoError(t, err)
		left.custody.claim = claim
		other, same, err := i.ReserveLaunch(left.local, left.dev)
		require.NoError(t, err)
		require.Equal(t, stamp, same)
		call, stop := context.WithCancel(ctx)
		defer stop()
		var escaped Exclusive
		var sent ExportReturn
		var verified CheckedExport
		err = i.WithExclusive(left.local, left.dev, func(x Exclusive) error {
			escaped = x
			check := func() error {
				proof, err := claim.CheckExportReturn(x, sent, left.source, p.sender, scope, left.dev)
				if err != nil {
					return err
				}
				observed, err := proof.CheckReturnedDomain()
				if err == nil && observed != stamp {
					return ErrDomain
				}
				return err
			}
			require.ErrorIs(t, check(), ErrDomain)
			sent, err = claim.SendExport(call, x, left.dev, p.sender, p.source, p.a, left.custody, left.source)
			require.NoError(t, err)
			require.NoError(t, check())
			verified, err = claim.CheckExportReturn(x, sent, left.source, p.sender, scope, left.dev)
			require.NoError(t, err)
			left.plan = sent.returnedExport.exportCommand
			pins := left.source.sourcePins
			require.Same(t, pins, sent.returnedSource)
			require.ErrorIs(t, left.source.CheckSource(LaunchAttempt{checkingCommand: left.plan}, scope), errRootLoan)
			// Recapturing the very same pair of handles is still a new reservation.
			again, err := CaptureSource(scope, left.tree.root.Dev, left.tree.volume, pins.sourceReference, left.tree.bindings)
			require.NoError(t, err)
			for _, other := range []SourceRoot{{}, again} {
				_, err := claim.CheckExportReturn(x, sent, other, p.sender, scope, left.dev)
				require.ErrorIs(t, err, ErrDomain)
			}
			require.NoError(t, check())
			select {
			case <-x.activeBorrow.birth.returned:
			default:
				t.Fatal("return escaped the birth callback")
			}
			// Replay the interval between publication and finishBirth. All
			// other facts still match, including the now empty cgroup.
			birth := x.activeBorrow.birth
			func() {
				l := x.activeBorrow.slot
				l.mu.Lock()
				returned := birth.returned
				birth.returned = make(chan struct{})
				l.mu.Unlock()
				defer func() {
					l.mu.Lock()
					birth.returned = returned
					l.mu.Unlock()
				}()
				require.ErrorIs(t, check(), ErrDomain)
			}()
			require.NoError(t, check())
			// A sender birth must never carry an issued reader.
			func() {
				l := x.activeBorrow.slot
				l.mu.Lock()
				birth.issuedReader = &readerCommand{}
				l.mu.Unlock()
				defer func() {
					l.mu.Lock()
					birth.issuedReader = nil
					l.mu.Unlock()
				}()
				require.ErrorIs(t, check(), ErrDomain)
			}()
			require.NoError(t, check())
			for _, file := range append([]*os.File{left.plan.childHandle}, left.plan.privateCommand.ExtraFiles...) {
				_, err := file.Stat()
				require.ErrorIs(t, err, os.ErrClosed)
			}
			_, err = claim.CheckBorrow(x, left.local, left.dev)
			require.ErrorIs(t, err, ErrOccupied)
			err = x.withBirth(left.local, left.dev, func(birthSlot) error {
				t.Fatal("a completed launch allowed a second birth")
				return nil
			})
			require.ErrorIs(t, err, ErrOccupied)
			_, err = other.CheckExportReturn(x, sent, left.source, p.sender, scope, left.dev)
			require.ErrorIs(t, err, ErrDomain)
			_, err = claim.CheckExportReturn(x, sent, left.source, stream.SenderLink{}, scope, left.dev)
			require.ErrorIs(t, err, ErrDomain)
			secondPair := pairWorkers(t, scope)
			_, err = claim.CheckExportReturn(x, sent, left.source, secondPair.sender, scope, left.dev)
			require.ErrorIs(t, err, ErrDomain)
			foreign := scope
			foreign.Epoch++
			_, err = claim.CheckExportReturn(x, sent, left.source, p.sender, foreign, left.dev)
			require.ErrorIs(t, err, ErrDomain)
			_, err = claim.CheckExportReturn(x, sent, left.source, p.sender, scope, Device{})
			require.ErrorIs(t, err, ErrDomain)

			swapped := *sent.returnedExport
			copied := *left.plan
			swapped.exportCommand = &copied
			_, err = claim.CheckExportReturn(x, ExportReturn{returnedExport: &swapped, returnedSource: sent.returnedSource}, left.source, p.sender, scope, left.dev)
			require.ErrorIs(t, err, ErrDomain)
			missing := *sent.returnedExport
			missing.exportNotice = stream.Publication{}
			_, err = claim.CheckExportReturn(x, ExportReturn{returnedExport: &missing, returnedSource: sent.returnedSource}, left.source, p.sender, scope, left.dev)
			require.ErrorIs(t, err, ErrDomain)
			late := *sent.returnedExport
			late.exportUntil = time.Now()
			_, err = claim.CheckExportReturn(x, ExportReturn{returnedExport: &late, returnedSource: sent.returnedSource}, left.source, p.sender, scope, left.dev)
			require.ErrorIs(t, err, ErrDomain)

			dir := filepath.Join(groupRoot, left.domain.assigned.policy.Group, "nested")
			require.NoError(t, os.Mkdir(dir, 0755))
			err = check()
			require.NoError(t, os.Remove(dir))
			require.ErrorIs(t, err, ErrDomain)
			child, _ := liveProcessFixture(t, i.idleLease.directory)
			require.ErrorIs(t, check(), ErrOccupied)
			got, err := verified.CheckReturnedDomain()
			require.ErrorIs(t, err, ErrOccupied)
			require.Empty(t, got)
			require.NoError(t, child.Process.Kill())
			require.Error(t, child.Wait())
			requireEmptyAfterWait(t, check)
			canceled := *sent.returnedExport
			abandoned, abandon := context.WithCancel(call)
			abandon()
			canceled.exportCaller = abandoned
			_, err = claim.CheckExportReturn(x, ExportReturn{returnedExport: &canceled, returnedSource: sent.returnedSource}, left.source, p.sender, scope, left.dev)
			require.ErrorIs(t, err, ErrDomain)
			require.NoError(t, check())
			return nil
		})
		require.NoError(t, err)
		return i.WithExclusive(left.local, left.dev, func(next Exclusive) error {
			_, err := next.Check(left.local, left.dev)
			require.NoError(t, err)
			require.NoError(t, call.Err())
			require.True(t, time.Now().Before(sent.returnedExport.exportUntil))
			require.NoError(t, sent.returnedExport.exportNotice.CheckSenderWindow(p.sender, left.plan.privateCommand, scope))
			got, err := verified.CheckReturnedDomain()
			require.ErrorIs(t, err, ErrDomain)
			require.Empty(t, got)
			for _, stale := range []Exclusive{escaped, next} {
				_, err := claim.CheckExportReturn(stale, sent, left.source, p.sender, scope, left.dev)
				require.ErrorIs(t, err, ErrDomain)
			}
			return nil
		})
	})
	require.NoError(t, err)
	require.NoError(t, <-done)
	left.checkExit(t, true)
	right.checkExit(t, true)
}

// The child and relay have succeeded and the borrow and session are
// still live. A later storage change must invalidate that same receipt.
func TestIntegration_WorkerExportSourceChanges(t *testing.T) {
	checkExportRevocation(t, func(left *launchFixture, _ relayPair) {
		require.NoError(t, os.WriteFile(left.source.sourcePins.sourceReference.Name(), []byte("changed"), 0600))
	}, errRootLoan)
}

// Both workers have finished and the caller still owns the original
// borrow and unchanged files. Closing the session alone revokes the return.
func TestIntegration_WorkerExportSessionClosed(t *testing.T) {
	checkExportRevocation(t, func(_ *launchFixture, p relayPair) {
		require.NoError(t, p.source.Close())
	}, ErrDomain)
}

func checkExportRevocation(t *testing.T, revoke func(*launchFixture, relayPair), want error) {
	t.Helper()
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	to := freshTestStage(t, testutil.SetupXFSLoopback(t))
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	left := newLaunchFixture(t, scope, p, stoppedTree, from, commandRelease(t, stoppedTree))
	right := newLaunchFixture(t, scope, p, stagedTree, to, commandRelease(t, stagedTree))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	done := runExportPeer(t, ctx, right)
	original, release, err := p.sender.ExportContext(ctx, p.source, p.a)
	require.NoError(t, err)
	sessionEnd, ok := original.Deadline()
	require.True(t, ok)
	release()
	callerEnd, ok := ctx.Deadline()
	require.True(t, ok)
	require.True(t, sessionEnd.Before(callerEnd))

	err = left.withLaunchBorrow(ctx, func(x Exclusive) error {
		claim := left.custody.claim
		sent, err := claim.SendExport(ctx, x, left.dev, p.sender, p.source, p.a, left.custody, left.source)
		require.NoError(t, err)
		left.plan = sent.returnedExport.exportCommand
		require.NoError(t, <-done)
		require.Equal(t, sessionEnd, sent.returnedExport.exportUntil)
		check := func() (string, error) {
			observed, err := claim.CheckExportReturn(x, sent, left.source, p.sender, scope, left.dev)
			if err != nil {
				return "", err
			}
			return observed.CheckReturnedDomain()
		}
		stamp, err := check()
		require.NoError(t, err)
		require.Equal(t, left.custody.stamp, stamp)
		verified, err := claim.CheckExportReturn(x, sent, left.source, p.sender, scope, left.dev)
		require.NoError(t, err)
		revoke(left, p)
		stamp, err = check()
		require.ErrorIs(t, err, want)
		require.Empty(t, stamp)
		require.NoError(t, ctx.Err())
		require.True(t, time.Now().Before(sessionEnd))
		stamp, err = verified.CheckReturnedDomain()
		if want == ErrDomain {
			require.ErrorIs(t, err, ErrDomain)
			require.Empty(t, stamp)
			by, err := left.plan.publicationDeadline(ctx, p.sender, scope, sent.returnedExport.exportNotice)
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, by)
		} else {
			require.NoError(t, err)
			require.Equal(t, left.custody.stamp, stamp)
			require.NoError(t, sent.returnedExport.exportNotice.CheckSenderWindow(p.sender, left.plan.privateCommand, scope))
		}
		return nil
	})
	require.NoError(t, err)
	left.checkExit(t, true)
	right.checkExit(t, true)
}

func TestIntegration_WorkerExportSendRefusesMismatchedClaims(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	to1 := freshTestStage(t, testutil.SetupXFSLoopback(t))
	to2 := freshTestStage(t, testutil.SetupXFSLoopback(t))
	scope := sampleTransfer(t)
	release := commandRelease(t, stoppedTree)
	recvRelease := commandRelease(t, stagedTree)

	t.Run("competing-claim-on-same-lease", func(t *testing.T) {
		p := pairWorkers(t, scope)
		left := newLaunchFixture(t, scope, p, stoppedTree, from, release)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		err := left.domain.WithIdle(ctx, left.local, left.dev, func(i Idle) error {
			claim, _, err := i.ReserveLaunch(left.local, left.dev)
			require.NoError(t, err)
			other, _, err := i.ReserveLaunch(left.local, left.dev)
			require.NoError(t, err)
			left.custody.claim = claim
			return i.WithExclusive(left.local, left.dev, func(x Exclusive) error {
				got, err := other.SendExport(ctx, x, left.dev, p.sender, p.source, p.a, left.custody, left.source)
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, got)
				require.Equal(t, 1, left.custody.checks)
				require.NotNil(t, x.activeBorrow.birth)
				c := x.activeBorrow.birth.issuedCommand
				requireDiscarded(t, c)
				require.Nil(t, c.childHandle)
				require.Nil(t, c.privateCommand.Process)
				require.Nil(t, other.claimBinding.boundCommand)
				require.Same(t, c, claim.claimBinding.boundCommand)
				return nil
			})
		})
		require.NoError(t, err)
	})

	t.Run("owner-omits-claim-binding", func(t *testing.T) {
		p := pairWorkers(t, scope)
		left := newLaunchFixture(t, scope, p, stoppedTree, from, release)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		checks := 0
		omit := funcExportCustody(func(context.Context, stream.SenderLink, migration.Transfer, LaunchAttempt) error {
			checks++
			return nil
		})
		err := left.domain.WithIdle(ctx, left.local, left.dev, func(i Idle) error {
			claim, _, err := i.ReserveLaunch(left.local, left.dev)
			require.NoError(t, err)
			return i.WithExclusive(left.local, left.dev, func(x Exclusive) error {
				got, err := claim.SendExport(ctx, x, left.dev, p.sender, p.source, p.a, omit, left.source)
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, got)
				require.Equal(t, 1, checks)
				require.NotNil(t, x.activeBorrow.birth)
				c := x.activeBorrow.birth.issuedCommand
				requireDiscarded(t, c)
				require.Nil(t, c.childHandle)
				require.Nil(t, c.privateCommand.Process)
				require.Nil(t, claim.claimBinding.boundCommand)
				return nil
			})
		})
		require.NoError(t, err)
	})

	t.Run("claim-switch-before-loan", func(t *testing.T) {
		p := pairWorkers(t, scope)
		left := newLaunchFixture(t, scope, p, stoppedTree, from, release)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		err := left.domain.WithIdle(ctx, left.local, left.dev, func(i Idle) error {
			first, stamp, err := i.ReserveLaunch(left.local, left.dev)
			require.NoError(t, err)
			second, same, err := i.ReserveLaunch(left.local, left.dev)
			require.NoError(t, err)
			require.Equal(t, stamp, same)
			left.custody.claim = first
			left.custody.atCheck = func(turn int) error {
				// Change only the claim after a successful creation check.
				// The original command, session, files and borrow stay live.
				if turn == 1 {
					left.custody.claim = second
				}
				return nil
			}
			return i.WithExclusive(left.local, left.dev, func(x Exclusive) error {
				got, err := first.SendExport(ctx, x, left.dev, p.sender, p.source, p.a, left.custody, left.source)
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, got)
				require.NoError(t, ctx.Err())
				require.Equal(t, 1, left.custody.checks)
				left.plan = x.activeBorrow.birth.issuedCommand
				require.Same(t, left.plan, first.claimBinding.boundCommand)
				require.Nil(t, second.claimBinding.boundCommand)
				return nil
			})
		})
		require.NoError(t, err)
		left.checkExit(t, false)
	})

	t.Run("fresh-borrow-after-prior-send", func(t *testing.T) {
		p1 := pairWorkers(t, scope)
		p2 := pairWorkers(t, scope)
		left := newLaunchFixture(t, scope, p1, stoppedTree, from, release)
		right1 := newLaunchFixture(t, scope, p1, stagedTree, to1, recvRelease)
		right2 := newLaunchFixture(t, scope, p2, stagedTree, to2, recvRelease)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		done1 := runExportPeer(t, ctx, right1)
		var done2 <-chan error
		var sent ExportReturn
		err := left.domain.WithIdle(ctx, left.local, left.dev, func(i Idle) error {
			first, stamp, err := i.ReserveLaunch(left.local, left.dev)
			require.NoError(t, err)
			second, same, err := i.ReserveLaunch(left.local, left.dev)
			require.NoError(t, err)
			require.Equal(t, stamp, same)
			left.custody.claim = first
			err = i.WithExclusive(left.local, left.dev, func(x1 Exclusive) error {
				sent, err = first.SendExport(ctx, x1, left.dev, p1.sender, p1.source, p1.a, left.custody, left.source)
				require.NoError(t, err)
				require.NotZero(t, sent)
				left.plan = sent.returnedExport.exportCommand
				return nil
			})
			require.NoError(t, err)
			require.NoError(t, <-done1)

			secondCustody := &testClaim{scope: scope, pair: p2, role: stoppedTree, stamp: stamp, dev: left.dev, claim: second}
			return i.WithExclusive(left.local, left.dev, func(x2 Exclusive) error {
				// Reusing an already-bound claim must fail before entering
				// withBirth, leaving x2 unspent and p2 untouched.
				got, err := first.SendExport(ctx, x2, left.dev, p2.sender, p2.source, p2.a, secondCustody, left.source)
				require.ErrorIs(t, err, ErrDomain)
				require.Zero(t, got)
				require.Nil(t, x2.activeBorrow.birth)
				require.Zero(t, secondCustody.checks)
				gotStamp, err := x2.Check(left.local, left.dev)
				require.NoError(t, err)
				require.Equal(t, stamp, gotStamp)

				done2 = runExportPeer(t, ctx, right2)
				sent2, err := second.SendExport(ctx, x2, left.dev, p2.sender, p2.source, p2.a, secondCustody, left.source)
				require.NoError(t, err)
				require.NotZero(t, sent2)
				checked, err := second.CheckExportReturn(x2, sent2, left.source, p2.sender, scope, left.dev)
				require.NoError(t, err)
				gotStamp, err = checked.CheckReturnedDomain()
				require.NoError(t, err)
				require.Equal(t, stamp, gotStamp)
				_, err = first.CheckExportReturn(x2, sent2, left.source, p2.sender, scope, left.dev)
				require.ErrorIs(t, err, ErrDomain)
				_, err = second.CheckExportReturn(x2, sent, left.source, p2.sender, scope, left.dev)
				require.ErrorIs(t, err, ErrDomain)
				return nil
			})
		})
		require.NoError(t, err)
		require.NoError(t, <-done2)
		left.checkExit(t, true)
		right1.checkExit(t, true)
		right2.checkExit(t, true)
	})
}

func TestIntegration_WorkerExportReturnRefusesLostAuthority(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	scope := sampleTransfer(t)
	release := commandRelease(t, stoppedTree)
	recvRelease := commandRelease(t, stagedTree)

	for _, tc := range []string{"closed-session", "canceled-idle", "replaced-cgroup"} {
		t.Run(tc, func(t *testing.T) {
			to := freshTestStage(t, testutil.SetupXFSLoopback(t))
			p := pairWorkers(t, scope)
			left := newLaunchFixture(t, scope, p, stoppedTree, from, release)
			right := newLaunchFixture(t, scope, p, stagedTree, to, recvRelease)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			idleCtx, cancelIdle := context.WithCancel(ctx)
			defer cancelIdle()
			done := runExportPeer(t, ctx, right)
			err := left.domain.WithIdle(idleCtx, left.local, left.dev, func(i Idle) error {
				claim, stamp, err := i.ReserveLaunch(left.local, left.dev)
				require.NoError(t, err)
				left.custody.claim = claim
				return i.WithExclusive(left.local, left.dev, func(x Exclusive) error {
					sent, err := claim.SendExport(ctx, x, left.dev, p.sender, p.source, p.a, left.custody, left.source)
					require.NoError(t, err)
					left.plan = sent.returnedExport.exportCommand
					checked, err := claim.CheckExportReturn(x, sent, left.source, p.sender, scope, left.dev)
					require.NoError(t, err)
					got, err := checked.CheckReturnedDomain()
					require.NoError(t, err)
					require.Equal(t, stamp, got)
					require.NoError(t, <-done)

					want := ErrDomain
					switch tc {
					case "closed-session":
						require.NoError(t, p.source.Close())
					case "canceled-idle":
						cancelIdle()
						// Only the group lease has lost its context. Its
						// cancellation must propagate through boundLocked.
						require.NoError(t, ctx.Err())
						require.NoError(t, sent.returnedExport.exportNotice.CheckSenderWindow(p.sender, left.plan.privateCommand, scope))
						want = context.Canceled
					case "replaced-cgroup":
						dir := filepath.Join(groupRoot, left.domain.assigned.policy.Group)
						require.NoError(t, os.Remove(dir))
						require.NoError(t, os.Mkdir(dir, 0755))
						root, err := os.OpenRoot(dir)
						require.NoError(t, err)
						defer root.Close()
						for control, limit := range map[string]string{
							"cpu.max":         "100000 100000",
							"memory.max":      "268435456",
							"memory.swap.max": "0",
							"pids.max":        "48",
							"io.max":          left.dev.name() + " rbps=16777216 wbps=16777216 riops=1024 wiops=1024",
						} {
							f, err := root.OpenFile(control, os.O_WRONLY, 0)
							require.NoError(t, err)
							_, err = f.WriteString(limit + "\n")
							require.NoError(t, f.Close())
							require.NoError(t, err)
						}
					}
					refused, err := claim.CheckExportReturn(x, sent, left.source, p.sender, scope, left.dev)
					require.ErrorIs(t, err, want)
					require.Zero(t, refused)
					got, err = checked.CheckReturnedDomain()
					require.ErrorIs(t, err, want)
					require.Empty(t, got)
					return nil
				})
			})
			require.NoError(t, err)
			if tc == "replaced-cgroup" {
				require.ErrorIs(t, left.domain.WithIdle(t.Context(), left.local, left.dev, func(Idle) error { return nil }), ErrDomain)
			} else {
				left.checkExit(t, true)
			}
			right.checkExit(t, true)
		})
	}
}

// The storage callback binds the claim but does not verify either
// handle. The worker must still refuse stale pins before any birth and
// require the original marker again before start and root submission.
func TestIntegration_WorkerExportPins(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	release := commandRelease(t, stoppedTree)
	for _, name := range []string{"missing", "wrong-scope", "closed-marker", "changed-dir", "before-start", "before-loan"} {
		t.Run(name, func(t *testing.T) {
			from := comparableFixtureIn(t, filepath.Join(fs, name), "931")
			p := pairWorkers(t, scope)
			left := newLaunchFixture(t, scope, p, stoppedTree, from, release)
			source := left.source
			pins := source.sourcePins
			at := 0
			switch name {
			case "missing":
				source = SourceRoot{}
			case "wrong-scope":
				other := scope
				other.Epoch++
				var err error
				source, err = CaptureSource(other, left.tree.root.Dev, left.tree.volume, pins.sourceReference, left.tree.bindings)
				require.NoError(t, err)
			case "closed-marker":
				require.NoError(t, pins.sourceReference.Close())
			case "changed-dir":
				require.NoError(t, os.Mkdir(filepath.Join(from, "extra"), 0700))
			case "before-start":
				at = 1
			case "before-loan":
				at = 2
			}
			left.custody.atCheck = func(turn int) error {
				if turn > at {
					return errRootLoan
				}
				if turn == at {
					return pins.sourceReference.Close()
				}
				return nil
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			err := left.withLaunchBorrow(ctx, func(x Exclusive) error {
				claim := left.custody.claim
				got, err := claim.SendExport(ctx, x, left.dev, p.sender, p.source, p.a, left.custody, source)
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, got)
				require.NoError(t, ctx.Err())
				require.Equal(t, at, left.custody.checks)
				if at == 0 {
					require.Nil(t, x.activeBorrow.birth)
					require.Nil(t, claim.claimBinding.boundCommand)
					stamp, err := claim.CheckBorrow(x, left.local, left.dev)
					require.NoError(t, err)
					require.Equal(t, left.custody.stamp, stamp)
					return nil
				}
				require.NotNil(t, x.activeBorrow.birth)
				left.plan = x.activeBorrow.birth.issuedCommand
				require.NotNil(t, left.plan)
				require.Same(t, left.plan, claim.claimBinding.boundCommand)
				return nil
			})
			require.NoError(t, err)
			switch at {
			case 1:
				require.Nil(t, left.plan.privateCommand.Process)
				requireDiscarded(t, left.plan)
			case 2:
				left.checkExit(t, false)
			}
		})
	}
}
