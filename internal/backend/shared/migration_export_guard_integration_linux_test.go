//go:build integration

package shared

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

// Borrow a real local worker lock with both ends of a paired mTLS
// connection. Refusals must preserve both journals, including the charge.
func TestIntegration_WorkerExportGuard(t *testing.T) {
	p := newAdmissionPair(t)
	x, _ := p.paired(t)
	store := p.a.stores.retentions
	local := p.scope.Source.Intent.Source
	enter := liveWorker(t, local)
	require.NoError(t, enter(func(g workerGuard) error {
		l, err := g.claimExport(x)
		require.NoError(t, err)
		permit, copyOfPermit := l.exportPermit(), l.exportPermit()
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		other := p.scope
		other.Epoch++
		check := p.unchanged(t)
		var count atomic.Int32
		refused := func(ExportGuard) error { count.Add(1); return nil }
		type nilContext struct{ context.Context }
		require.ErrorIs(t, permit.WithSource((*nilContext)(nil), store, p.scope, dev, refused), ErrTransferConflict)
		require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, nil), ErrTransferConflict)
		require.ErrorIs(t, permit.WithSource(t.Context(), p.b.store, p.scope, dev, refused), ErrTransferConflict)
		require.ErrorIs(t, permit.WithSource(t.Context(), store, other, dev, refused), ErrTransferConflict)
		require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev+1, refused), ErrTransferConflict)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, permit.WithSource(ctx, store, p.scope, dev, refused), context.Canceled)
		require.NoError(t, g.idleGroup.WithExclusive(local, g.volumeDevice, func(worker.Exclusive) error {
			require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, refused), ErrTransferBusy)
			return nil
		}))
		// A second live connection authenticated for the same transfer
		// cannot substitute for the session that owns the paired link.
		fresh, _ := p.connect(t, p.scope)
		wrong := *l.sendingPair.exportAttemptReceipt.sending
		wrong.channel = fresh
		foreign := l
		foreign.sendingPair.exportAttemptReceipt.sending = &wrong
		require.ErrorIs(t, foreign.exportPermit().WithSource(t.Context(), store, p.scope, dev, refused), ErrTransferConflict)
		blocked := func() {
			err := copyOfPermit.WithSource(t.Context(), store, p.scope, dev, refused)
			require.ErrorIs(t, err, errExportLockBusy)
			require.ErrorIs(t, err, ErrTransferBusy)
			require.False(t, l.sourceOpenSpent.Load())
			require.ErrorIs(t, l.checkExportJournal(t.Context(), x.senderLink, p.scope, worker.Exclusive{}, worker.LaunchAttempt{}), errExportLockBusy)
		}
		func() {
			defer p.a.settlement.lockLease(p.scope.Source.Intent.SourceLease)()
			blocked()
		}()
		func() {
			store.sourceCommands.Lock()
			defer store.sourceCommands.Unlock()
			blocked()
		}()
		require.False(t, l.sourceOpenSpent.Load())
		require.Zero(t, count.Load())
		check()
		drain := func() error {
			return g.drainExport(p.a.settlement, p.pin, p.booking.Target, p.signer().drain(t, p.scope))
		}
		var escaped ExportGuard
		err = permit.WithSource(t.Context(), store, p.scope, dev, func(a ExportGuard) error {
			escaped = a
			count.Add(1)
			require.NoError(t, a.Check(store, p.scope, dev))
			require.ErrorIs(t, a.Check(p.b.store, p.scope, dev), ErrTransferConflict)
			require.ErrorIs(t, a.Check(store, other, dev), ErrTransferConflict)
			require.ErrorIs(t, a.Check(store, p.scope, dev+1), ErrTransferConflict)
			// The source owner must not wait for either journal lock
			// while a storage reservation may be held by this callback.
			func() {
				defer p.a.settlement.lockLease(p.scope.Source.Intent.SourceLease)()
				require.ErrorIs(t, a.Check(store, p.scope, dev), ErrTransferBusy)
			}()
			func() {
				store.sourceCommands.Lock()
				defer store.sourceCommands.Unlock()
				require.ErrorIs(t, a.Check(store, p.scope, dev), ErrTransferBusy)
			}()
			// The callback owns no journal lock. A concurrent drain
			// can inspect the worker and must leave the claim intact.
			require.ErrorIs(t, drain(), ErrTransferBusy)
			done := make(chan error, 1)
			go func() { done <- copyOfPermit.WithSource(t.Context(), store, p.scope, dev, refused) }()
			require.ErrorIs(t, <-done, ErrTransferBusy)
			return a.Check(store, p.scope, dev)
		})
		require.NoError(t, err)
		require.ErrorIs(t, escaped.Check(store, p.scope, dev), ErrTransferBusy)
		require.ErrorIs(t, copyOfPermit.WithSource(t.Context(), store, p.scope, dev, refused), ErrTransferBusy)
		require.Equal(t, int32(1), count.Load())
		check()
		return drain()
	}))
}

func TestIntegration_WorkerExportLoss(t *testing.T) {
	for _, fault := range []string{"returned", "drained", "closed", "canceled", "disconnect", "failed", "postcheck", "panic"} {
		t.Run(fault, func(t *testing.T) {
			p := newAdmissionPair(t)
			x, _ := p.paired(t)
			store := p.a.stores.retentions
			enter := liveWorker(t, p.scope.Source.Intent.Source)
			var permit ExportPermit
			var dev uint64
			var calls int
			refused := func(ExportGuard) error { calls++; return nil }
			require.NoError(t, enter(func(g workerGuard) error {
				l, err := g.claimExport(x)
				require.NoError(t, err)
				permit = l.exportPermit()
				dev = unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
				drain := func() error {
					return g.drainExport(p.a.settlement, p.pin, p.booking.Target, p.signer().drain(t, p.scope))
				}
				closeSession := x.exportAttemptReceipt.sending.channel.Close
				var escaped ExportGuard
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				disk := errors.New("inspection failed")
				check := p.unchanged(t)
				switch fault {
				case "returned":
					return nil
				case "drained":
					require.NoError(t, drain())
					check = p.unchanged(t)
				case "closed":
					require.NoError(t, closeSession())
				case "postcheck":
					// The initial guard passed. Only the final check collides.
					func() {
						locked := false
						defer func() {
							if locked {
								store.sourceCommands.Unlock()
							}
						}()
						err := permit.WithSource(ctx, store, p.scope, dev, func(a ExportGuard) error {
							escaped = a
							store.sourceCommands.Lock()
							locked = true
							return nil
						})
						require.True(t, locked)
						require.ErrorIs(t, err, errExportLockBusy)
						require.True(t, l.sourceOpenSpent.Load())
					}()
				case "panic":
					require.PanicsWithValue(t, "inspect", func() {
						_ = permit.WithSource(ctx, store, p.scope, dev, func(a ExportGuard) error { escaped = a; panic("inspect") })
					})
				default:
					err := permit.WithSource(ctx, store, p.scope, dev, func(a ExportGuard) error {
						escaped = a
						switch fault {
						case "canceled":
							cancel()
						case "disconnect":
							require.NoError(t, closeSession())
						case "failed":
							return disk
						}
						return nil
					})
					want := map[string]error{"canceled": context.Canceled, "disconnect": ErrTransferConflict, "failed": disk}
					require.ErrorIs(t, err, want[fault])
				}
				require.Error(t, escaped.Check(store, p.scope, dev))
				check()
				want := ErrTransferBusy
				if fault == "closed" || fault == "drained" {
					want = ErrTransferConflict
				}
				require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, refused), want)
				require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, refused), ErrTransferBusy)
				check()
				return drain()
			}))
			check := p.unchanged(t)
			require.ErrorIs(t, permit.WithSource(t.Context(), store, p.scope, dev, refused), ErrTransferBusy)
			require.Zero(t, calls)
			check()
		})
	}
}

func TestIntegration_WorkerExportWrongClaim(t *testing.T) {
	p := newAdmissionPair(t)
	x, _ := p.paired(t)
	local := p.scope.Source.Intent.Source
	enter := liveWorker(t, local)
	var stale worker.LaunchClaim
	var prior string
	require.NoError(t, enter(func(g workerGuard) error {
		var err error
		stale, prior, err = g.idleGroup.ReserveLaunch(local, g.volumeDevice)
		return err
	}))
	require.NoError(t, enter(func(g workerGuard) error {
		current, err := g.checkWorker(local)
		require.NoError(t, err)
		require.Equal(t, prior, current)
		l, err := g.claimExport(x)
		require.NoError(t, err)
		check := p.unchanged(t)
		original := l.exportPermit()
		l.executionClaim = stale
		dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
		refuse := func(ExportGuard) error { t.Fatal("spent or stale permission entered storage"); return nil }
		store := p.a.stores.retentions
		err = l.exportPermit().WithSource(t.Context(), store, p.scope, dev, refuse)
		require.ErrorIs(t, err, ErrTransferBusy)
		require.NotErrorIs(t, err, errExportLockBusy)
		require.True(t, l.sourceOpenSpent.Load())
		require.ErrorIs(t, original.WithSource(t.Context(), store, p.scope, dev, refuse), ErrTransferBusy)
		check()
		return g.drainExport(p.a.settlement, p.pin, p.booking.Target, p.signer().drain(t, p.scope))
	}))
}

func TestIntegration_WorkerExportExpired(t *testing.T) {
	for _, expiry := range []string{"grant", "session"} {
		t.Run(expiry, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newAdmissionPair(t)
				req, body := p.signer().signed(t, p.scope, migration.ExportPath)
				if expiry == "grant" {
					stamp := time.Now().Add(-4*time.Minute - 50*time.Second)
					req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignWithTime(migrationSecret, req.Method, req.URL.RequestURI(), body, stamp))
				}
				grant, err := p.a.verifier.VerifyExport(req, body)
				require.NoError(t, err)
				out, in := p.peers.connect(t, t.Context(), grant, p.b.receive(t, p.scope))
				a, b := p.admit(t, out, in)
				x, _ := pairAdmitted(t, a, b)
				store := p.a.stores.retentions
				enter := liveWorker(t, p.scope.Source.Intent.Source)
				require.NoError(t, enter(func(g workerGuard) error {
					l, err := g.claimExport(x)
					require.NoError(t, err)
					check := p.unchanged(t)
					dev := unix.Mkdev(g.volumeDevice.Major, g.volumeDevice.Minor)
					if expiry == "grant" {
						// The signature expires while both sessions remain live.
						time.Sleep(11 * time.Second)
						_, err = store.migrationAuthority.Export(grant)
						require.Error(t, err)
						_, err = stream.ConfirmImport(in, p.b.store.migrationAuthority)
						require.NoError(t, err)
					} else {
						// The one-minute session ends with the signature still valid.
						time.Sleep(61 * time.Second)
						_, err = store.migrationAuthority.Export(grant)
						require.NoError(t, err)
					}
					require.True(t, x.senderLink.Matches(out))
					_, err = stream.ConfirmExport(out, store.migrationAuthority)
					require.ErrorIs(t, err, stream.ErrPeer)
					err = l.exportPermit().WithSource(t.Context(), store, p.scope, dev, func(ExportGuard) error {
						t.Fatal("expired permission entered storage")
						return nil
					})
					require.ErrorIs(t, err, ErrTransferConflict)
					require.True(t, l.sourceOpenSpent.Load())
					check()
					return g.drainExport(p.a.settlement, p.pin, p.booking.Target, p.signer().drain(t, p.scope))
				}))
			})
		})
	}
}
