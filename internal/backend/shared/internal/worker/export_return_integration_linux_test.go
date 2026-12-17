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
	"github.com/manifest-network/fred/internal/testutil"
)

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
	done := make(chan error, 1)
	go func() { done <- right.run(ctx) }()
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
	done := make(chan error, 1)
	go func() { done <- right.run(ctx) }()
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
