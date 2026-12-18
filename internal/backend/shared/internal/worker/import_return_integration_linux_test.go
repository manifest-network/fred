//go:build integration && amd64

package worker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// Keep the destination borrow through both waits and the file recheck.
// Even a second capture of the same handles, or the next borrower of the
// same kernel lock, cannot recover the original comparison.
func TestIntegration_WorkerImportReturn(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	to := freshTestStage(t, testutil.SetupXFSLoopback(t))
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	left := newLaunchFixture(t, scope, p, stoppedTree, from, commandRelease(t, stoppedTree))
	right := newLaunchFixture(t, scope, p, stagedTree, to, commandRelease(t, stagedTree))
	a, pins := right.tree, right.target.stagedPins
	again, err := CaptureStage(scope, a.root.Dev, a.volume, pins.markerReference, a.bindings)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	done := runExportPeer(t, ctx, left)
	err = right.domain.WithIdle(ctx, right.local, right.dev, func(i Idle) error {
		claim, stamp, err := i.ReserveLaunch(right.local, right.dev)
		require.NoError(t, err)
		right.custody.claim = claim
		other, same, err := i.ReserveLaunch(right.local, right.dev)
		require.NoError(t, err)
		require.Equal(t, stamp, same)
		var escaped Exclusive
		var received ImportReturn
		var verified CheckedImport
		err = i.WithExclusive(right.local, right.dev, func(x Exclusive) error {
			escaped = x
			check := func() error {
				current, err := claim.CheckImportReturn(x, received, right.target, p.receiver, scope, right.dev)
				if err != nil {
					return err
				}
				got, compared, err := current.CheckReturnedImportDomain()
				if err != nil {
					return err
				}
				require.Equal(t, stamp, got)
				require.Same(t, received.returnedImport.importComparison.compared, compared.compared)
				return nil
			}
			require.ErrorIs(t, check(), ErrDomain)
			missing, err := claim.CheckImportReturn(x, ImportReturn{returnedStage: pins}, right.target, p.receiver, scope, right.dev)
			require.ErrorIs(t, err, ErrDomain)
			require.Zero(t, missing)
			received, err = claim.ReceiveImport(ctx, x, right.dev, p.receiver, p.target, p.b, right.custody, right.target)
			require.NoError(t, err)
			require.Same(t, pins, received.returnedStage)
			right.plan = received.returnedImport.importCommand
			right.reader = received.returnedImport.importReader
			require.NoError(t, check())
			verified, err = claim.CheckImportReturn(x, received, right.target, p.receiver, scope, right.dev)
			require.NoError(t, err)
			_, err = claim.CheckBorrow(x, right.local, right.dev)
			require.ErrorIs(t, err, ErrOccupied)
			_, err = other.CheckImportReturn(x, received, right.target, p.receiver, scope, right.dev)
			require.ErrorIs(t, err, ErrDomain)
			_, err = claim.CheckImportReturn(x, received, again, p.receiver, scope, right.dev)
			require.ErrorIs(t, err, ErrDomain)
			foreign := scope
			foreign.Epoch++
			_, err = claim.CheckImportReturn(x, received, right.target, p.receiver, foreign, right.dev)
			require.ErrorIs(t, err, ErrDomain)
			_, err = claim.CheckImportReturn(x, received, right.target, p.receiver, scope, Device{})
			require.ErrorIs(t, err, ErrDomain)
			reconnected := pairWorkers(t, scope)
			_, err = claim.CheckImportReturn(x, received, right.target, reconnected.receiver, scope, right.dev)
			require.ErrorIs(t, err, ErrDomain)

			canceled, end := context.WithCancel(ctx)
			end()
			for _, change := range []func(*comparedImport){
				func(r *comparedImport) { r.importCaller = nil },
				func(r *comparedImport) { r.importCaller = canceled },
				func(r *comparedImport) { c := *r.importCommand; r.importCommand = &c },
				func(r *comparedImport) { reader := *r.importReader; r.importReader = &reader },
				func(r *comparedImport) { r.importReader = nil },
				func(r *comparedImport) { r.importCommand = nil },
				func(r *comparedImport) { r.importNotice = stream.Delivery{} },
				func(r *comparedImport) { r.importUntil = time.Now() },
			} {
				wrong := *received.returnedImport
				change(&wrong)
				bad := ImportReturn{returnedImport: &wrong, returnedStage: pins}
				got, err := claim.CheckImportReturn(x, bad, right.target, p.receiver, scope, right.dev)
				require.ErrorIs(t, err, ErrDomain)
				require.Zero(t, got)
			}
			missingResult := *received.returnedImport
			missingResult.importComparison = Comparison{}
			noResult := ImportReturn{returnedImport: &missingResult, returnedStage: pins}
			rejected, err := claim.CheckImportReturn(x, noResult, right.target, p.receiver, scope, right.dev)
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, rejected)
			require.NoError(t, check())
			child, _ := liveProcessFixture(t, i.idleLease.directory)
			got, compared, err := verified.CheckReturnedImportDomain()
			require.ErrorIs(t, err, ErrOccupied)
			require.Empty(t, got)
			require.Zero(t, compared)
			require.NoError(t, child.Process.Kill())
			require.Error(t, child.Wait())
			requireEmptyAfterWait(t, check)
			return nil
		})
		require.NoError(t, err)
		return i.WithExclusive(right.local, right.dev, func(next Exclusive) error {
			_, err := next.Check(right.local, right.dev)
			require.NoError(t, err)
			require.NoError(t, received.returnedImport.importNotice.CheckReaderWindow(p.receiver, right.plan.privateCommand, scope))
			got, compared, err := verified.CheckReturnedImportDomain()
			require.ErrorIs(t, err, ErrDomain)
			require.Empty(t, got)
			require.Zero(t, compared)
			for _, stale := range []Exclusive{escaped, next} {
				_, err = claim.CheckImportReturn(stale, received, right.target, p.receiver, scope, right.dev)
				require.ErrorIs(t, err, ErrDomain)
			}
			return nil
		})
	})
	require.NoError(t, err)
	require.NoError(t, <-done)
	left.checkExit(t, true)
	right.checkExit(t, true)
	right.checkReader(t, true, true)
}

func TestIntegration_WorkerImportChanges(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	sender, receiver := commandRelease(t, stoppedTree), commandRelease(t, stagedTree)
	for _, scenario := range []string{"marker", "root handle", "caller", "session"} {
		t.Run(scenario, func(t *testing.T) {
			dir := filepath.Join(fs, scenario)
			require.NoError(t, os.Mkdir(dir, 0700))
			to := freshTestStage(t, dir)
			p := pairWorkers(t, scope)
			left := newLaunchFixture(t, scope, p, stoppedTree, from, sender)
			right := newLaunchFixture(t, scope, p, stagedTree, to, receiver)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			call, stop := context.WithCancel(ctx)
			defer stop()
			done := runExportPeer(t, ctx, left)
			err := right.withLaunchBorrow(ctx, func(x Exclusive) error {
				claim := right.custody.claim
				receipt, err := claim.ReceiveImport(call, x, right.dev, p.receiver, p.target, p.b, right.custody, right.target)
				require.NoError(t, err)
				require.NoError(t, <-done)
				check := func() (CheckedImport, error) {
					return claim.CheckImportReturn(x, receipt, right.target, p.receiver, scope, right.dev)
				}
				checked, err := check()
				require.NoError(t, err)
				stamp, compared, err := checked.CheckReturnedImportDomain()
				require.NoError(t, err)
				require.Equal(t, right.custody.stamp, stamp)
				require.NotZero(t, compared)
				want := errRootLoan
				switch scenario {
				case "marker":
					require.NoError(t, os.WriteFile(receipt.returnedStage.markerReference.Name(), []byte("changed"), 0600))
				case "root handle":
					require.NoError(t, right.tree.volume.Close())
				case "caller":
					stop()
					want = ErrDomain
				case "session":
					require.NoError(t, p.target.Close())
					want = ErrDomain
				}
				got, err := check()
				require.ErrorIs(t, err, want)
				require.Zero(t, got)
				if want == ErrDomain {
					stamp, compared, err = checked.CheckReturnedImportDomain()
					require.ErrorIs(t, err, ErrDomain)
					require.Empty(t, stamp)
					require.Zero(t, compared)
				}
				require.NoError(t, ctx.Err())
				return nil
			})
			require.NoError(t, err)
		})
	}
}

type omittedImportClaim struct{ calls int }

func (o *omittedImportClaim) CheckImportClaim(context.Context, stream.ReceiverLink, migration.Transfer, LaunchAttempt) error {
	o.calls++
	if o.calls > 1 {
		return ErrDomain
	}
	return nil
}

// Two launches see the same domain stamp. Only the claim that owns the
// command can admit creation, either loan, reader start or comparison.
func TestIntegration_WorkerImportCompetingClaims(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	send, recv := commandRelease(t, stoppedTree), commandRelease(t, stagedTree)
	for edge, name := range []string{"omitted", "writer-start", "writer-loan", "reader-start", "reader-loan", "comparison"} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(fs, name)
			require.NoError(t, os.Mkdir(dir, 0700))
			to := freshTestStage(t, dir)
			p := pairWorkers(t, scope)
			right := newLaunchFixture(t, scope, p, stagedTree, to, recv)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			var left *launchFixture
			var done <-chan error
			if edge >= 3 {
				left = newLaunchFixture(t, scope, p, stoppedTree, from, send)
				done = runExportPeer(t, ctx, left)
			}
			err := right.domain.WithIdle(ctx, right.local, right.dev, func(i Idle) error {
				first, stamp, err := i.ReserveLaunch(right.local, right.dev)
				require.NoError(t, err)
				second, same, err := i.ReserveLaunch(right.local, right.dev)
				require.NoError(t, err)
				require.Equal(t, stamp, same)
				right.custody.claim = first
				var owner importCustody = right.custody
				var omit omittedImportClaim
				switch edge {
				case 0:
					owner = &omit
				case 1:
					right.custody.claim = second
				default:
					right.custody.atCheck = func(turn int) error {
						if turn == edge-1 {
							right.custody.claim = second
						}
						return nil
					}
				}
				return i.WithExclusive(right.local, right.dev, func(x Exclusive) error {
					got, err := first.ReceiveImport(ctx, x, right.dev, p.receiver, p.target, p.b, owner, right.target)
					require.ErrorIs(t, err, errRootLoan)
					require.Zero(t, got)
					require.NoError(t, ctx.Err())
					birth := x.activeBorrow.birth
					require.NotNil(t, birth)
					right.plan, right.reader = birth.issuedCommand, birth.issuedReader
					require.NotNil(t, right.plan)
					switch edge {
					case 0:
						require.Equal(t, 1, omit.calls)
						require.Nil(t, right.plan.boundClaim)
					case 1:
						require.Equal(t, 1, right.custody.checks)
						require.Same(t, second.claimBinding, right.plan.boundClaim)
					default:
						require.Equal(t, edge-1, right.custody.checks)
						require.Same(t, first.claimBinding, right.plan.boundClaim)
						require.Nil(t, second.claimBinding.boundCommand)
					}
					return nil
				})
			})
			require.NoError(t, err)
			if edge < 2 {
				require.Nil(t, right.plan.privateCommand.Process)
				requireDiscarded(t, right.plan)
			} else {
				right.checkExit(t, edge >= 3)
			}
			if edge < 3 {
				require.Nil(t, right.reader)
				require.NoFileExists(t, filepath.Join(to, "var/db/x"))
				return
			}
			require.NoError(t, <-done)
			left.checkExit(t, true)
			right.checkReader(t, edge >= 4, edge == 5)
		})
	}
}

// A claim alone cannot replace the original marker. Losing it at any
// stage must prevent the next effect even if the owner returns nil.
func TestIntegration_WorkerImportPins(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	send, recv := commandRelease(t, stoppedTree), commandRelease(t, stagedTree)
	for edge, name := range []string{"preflight", "writer-start", "writer-loan", "reader-start", "reader-loan", "comparison"} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(fs, name)
			require.NoError(t, os.Mkdir(dir, 0700))
			to := freshTestStage(t, dir)
			p := pairWorkers(t, scope)
			right := newLaunchFixture(t, scope, p, stagedTree, to, recv)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			var left *launchFixture
			var done <-chan error
			if edge >= 3 {
				left = newLaunchFixture(t, scope, p, stoppedTree, from, send)
				done = runExportPeer(t, ctx, left)
			}
			marker := right.target.stagedPins.markerReference
			if edge == 0 {
				require.NoError(t, marker.Close())
				checkImportPreflight(t, ctx, right, right.target, errRootLoan)
				return
			}
			right.custody.atCheck = func(turn int) error {
				if turn > edge {
					return errRootLoan
				}
				if turn == edge {
					return marker.Close()
				}
				return nil
			}
			require.ErrorIs(t, right.run(ctx), errRootLoan)
			require.NoError(t, ctx.Err())
			require.Zero(t, right.imported)
			require.Zero(t, right.stage)
			require.Equal(t, edge, right.custody.checks)
			switch edge {
			case 1:
				require.NotNil(t, right.plan)
				require.Nil(t, right.plan.privateCommand.Process)
				requireDiscarded(t, right.plan)
			default:
				right.checkExit(t, edge >= 3)
			}
			if edge < 3 {
				require.Nil(t, right.reader)
				require.NoFileExists(t, filepath.Join(to, "var/db/x"))
				return
			}
			require.NoError(t, <-done)
			left.checkExit(t, true)
			right.checkReader(t, edge >= 4, edge == 5)
		})
	}
}

func checkImportPreflight(t *testing.T, ctx context.Context, f *launchFixture, stage StageRoot, want error) {
	t.Helper()
	p := f.custody.pair
	check := func(x Exclusive) error {
		claim := f.custody.claim
		got, err := claim.ReceiveImport(ctx, x, f.dev, p.receiver, p.target, p.b, f.custody, stage)
		require.ErrorIs(t, err, want)
		require.Zero(t, got)
		require.Zero(t, f.custody.checks)
		require.Nil(t, claim.claimBinding.boundCommand)
		require.Nil(t, x.activeBorrow.birth)
		stamp, err := claim.CheckBorrow(x, f.local, f.dev)
		require.NoError(t, err)
		require.Equal(t, f.custody.stamp, stamp)
		return ctx.Err()
	}
	if want != errIsolation {
		require.NoError(t, f.withLaunchBorrow(ctx, check))
		return
	}
	// withLaunchBorrow requires an installed release. Exercise a real
	// assignment before BindRelease on the very same cgroup.
	bare, err := Open(f.local, f.domain.assigned.policy)
	require.NoError(t, err)
	require.NoError(t, bare.WithIdle(ctx, f.local, f.dev, func(i Idle) error {
		claim, stamp, err := i.ReserveLaunch(f.local, f.dev)
		require.NoError(t, err)
		f.custody.claim, f.custody.stamp = claim, stamp
		return i.WithExclusive(f.local, f.dev, check)
	}))
}

func TestIntegration_WorkerImportPreflight(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	recv := commandRelease(t, stagedTree)
	for _, fault := range []string{"marker changed", "root closed", "root populated", "other scope", "no release"} {
		t.Run(fault, func(t *testing.T) {
			dir := filepath.Join(fs, fault)
			require.NoError(t, os.Mkdir(dir, 0700))
			to := freshTestStage(t, dir)
			p := pairWorkers(t, scope)
			f := newLaunchFixture(t, scope, p, stagedTree, to, recv)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			target := f.target
			marker := target.stagedPins.markerReference
			want := errRootLoan
			switch fault {
			case "marker changed":
				require.NoError(t, os.WriteFile(marker.Name(), []byte("432101"), 0600))
			case "root closed":
				require.NoError(t, f.tree.volume.Close())
			case "root populated":
				require.NoError(t, os.Mkdir(filepath.Join(to, "occupied"), 0700))
			case "other scope":
				other := scope
				other.Epoch++
				var err error
				target, err = CaptureStage(other, f.tree.root.Dev, f.tree.volume, marker, f.tree.bindings)
				require.NoError(t, err)
			case "no release":
				want = errIsolation
			}
			checkImportPreflight(t, ctx, f, target, want)
		})
	}
}

func TestIntegration_WorkerImportAfterGrant(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	to := freshTestStage(t, testutil.SetupXFSLoopback(t))
	send, recv := commandRelease(t, stoppedTree), commandRelease(t, stagedTree)
	scope := sampleTransfer(t)
	// Age the grant so it runs out before the one-minute session.
	// Complete the real transfer before advancing the test clock.
	p, grant := pairWorkersAt(t, scope, time.Now().Add(-4*time.Minute-20*time.Second))
	left := newLaunchFixture(t, scope, p, stoppedTree, from, send)
	right := newLaunchFixture(t, scope, p, stagedTree, to, recv)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	done := runExportPeer(t, ctx, left)
	require.NoError(t, right.withLaunchBorrow(ctx, func(x Exclusive) error {
		claim := right.custody.claim
		proof, err := claim.ReceiveImport(ctx, x, right.dev, p.receiver, p.target, p.b, right.custody, right.target)
		require.NoError(t, err)
		require.NoError(t, <-done)
		_, err = stream.ConfirmImport(p.target, p.b)
		require.NoError(t, err)
		now := time.Now()
		synctest.Test(t, func(t *testing.T) {
			time.Sleep(time.Until(now))
			_, err := p.b.Import(grant)
			require.NoError(t, err)
			// Use the real verifier to locate expiry, including the
			// signature's second precision. The live session must last
			// through the first refusal of the original grant.
			for err == nil && time.Now().Before(proof.returnedImport.importUntil) {
				time.Sleep(100 * time.Millisecond)
				_, err = p.b.Import(grant)
			}
			require.Error(t, err)
			_, err = stream.ConfirmImport(p.target, p.b)
			require.ErrorIs(t, err, stream.ErrPeer)
			require.NoError(t, ctx.Err())
			checked, err := claim.CheckImportReturn(x, proof, right.target, p.receiver, scope, right.dev)
			require.NoError(t, err)
			stamp, comparison, err := checked.CheckReturnedImportDomain()
			require.NoError(t, err)
			require.Equal(t, right.custody.stamp, stamp)
			require.Same(t, proof.returnedImport.importComparison.compared, comparison.compared)
		})
		return nil
	}))
}
