//go:build integration && amd64

package worker

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/testutil"
)

type recheckProbe func(context.Context, ReaderAttempt) error

func (f recheckProbe) CheckReaderClaim(ctx context.Context, a ReaderAttempt) error { return f(ctx, a) }

// Check the creation and submission boundaries independently. A failed
// check must consume the exact reservation and leave no process or
// success for the journal owner to mistake for a comparison.
func TestIntegration_WorkerRecheckSupervisor(t *testing.T) {
	root := testutil.SetupXFSLoopback(t)
	dir := comparableFixtureIn(t, filepath.Join(root, "stage"), "625")
	scope := sampleTransfer(t)
	peer := scope.Source.Intent.Destination
	original := observeAnchor(t, dir)
	observation, err := original.observeReceived(t.Context(), scope)
	require.NoError(t, err)
	record := ReaderRecord{Scope: scope, CheckpointSHA256: sha256.Sum256([]byte("committed checkpoint")),
		TreeSHA256: observation.stageSummary.stageDigest(), RootInode: original.root.Ino, MarkerInode: original.marker.Ino}
	bare, device := commandDomain(t, peer, original)
	installed := commandRelease(t, stagedTree)
	configured, err := bare.BindRelease(installed.releaseDir, releaseFixturePins(t, installed))
	require.NoError(t, err)
	for _, mode := range []string{"valid", "after-cancel", "after-borrow", "before-start", "before-submit", "after-wait", "foreign-row", "caller-canceled", "lease-canceled", "marker-closed", "panic", "bare", "bad-tree", "wrong-pins", "wrong-device", "unknown-claim", "no-deadline"} {
		t.Run(mode, func(t *testing.T) {
			domain := configured
			if mode == "bare" {
				domain = bare
			}
			r := record
			if mode == "bad-tree" {
				r.TreeSHA256[0] ^= 1
			}
			if mode == "wrong-pins" {
				r.RootInode += 1000000
			}
			if mode == "unknown-claim" {
				clear(r.CheckpointSHA256[:])
			}
			marker, err := os.Open(filepath.Join(dir, volumetree.ProjectMarker))
			require.NoError(t, err)
			defer marker.Close()
			user, stop := context.WithTimeout(t.Context(), 45*time.Second)
			defer stop()
			leaseCtx, end := context.WithTimeout(t.Context(), 30*time.Second)
			defer end()
			var claim ReaderClaim
			var match LocalMatch
			var last ReaderAttempt
			var stamp string
			var checks int
			err = domain.WithIdle(leaseCtx, peer, device, func(i Idle) error {
				dev := device
				if mode == "wrong-device" {
					dev.Minor++
				}
				claim, stamp, err = i.ReserveRecheck(r, dev)
				if mode == "wrong-device" || mode == "unknown-claim" {
					require.Error(t, err)
					require.Zero(t, claim)
					return nil
				}
				require.NoError(t, err)
				require.Equal(t, domain.assigned.stamp, stamp)
				unrelated, _, err := i.ReserveRecheck(r, device)
				require.NoError(t, err)
				saved := claim
				probe := recheckProbe(func(ctx context.Context, a ReaderAttempt) error {
					checks++
					last = a
					deadline, ok := ctx.Deadline()
					require.True(t, ok)
					limit, _ := leaseCtx.Deadline()
					require.Equal(t, limit, deadline)
					seen, checkErr := claim.CheckReaderAttempt(a, r, device)
					require.NoError(t, checkErr)
					require.Equal(t, stamp, seen)
					_, checkErr = unrelated.CheckReaderAttempt(a, r, device)
					require.ErrorIs(t, checkErr, ErrDomain)
					copied := *a.checkingReader
					_, checkErr = saved.CheckReaderAttempt(ReaderAttempt{checkingReader: &copied}, r, device)
					require.ErrorIs(t, checkErr, ErrDomain)
					command := a.checkingReader.issuedRecheck
					cmd := command.readerExec
					require.Equal(t, "recheck", cmd.Args[1])
					require.Equal(t, checks == 3, command.readerLoan.pendingLoan.loanSpent.Load())
					switch checks {
					case 1:
						require.Nil(t, cmd.Process)
						if mode == "before-start" {
							return errors.New("authority lost before start")
						}
					case 2:
						require.NotNil(t, cmd.Process)
						require.Nil(t, cmd.ProcessState)
						require.NotNil(t, command.readerHandle)
						switch mode {
						case "before-submit":
							return errors.New("authority lost before submission")
						case "caller-canceled":
							stop()
						case "lease-canceled":
							end()
						case "marker-closed":
							require.NoError(t, marker.Close())
						case "panic":
							panic("revoke at submission")
						}
					case 3:
						require.True(t, cmd.ProcessState.Success())
						if mode == "after-wait" {
							return errors.New("authority lost after wait")
						}
						if mode == "foreign-row" {
							other := r
							other.CheckpointSHA256[0] ^= 1
							_, checkErr = claim.CheckReaderAttempt(a, other, device)
							return checkErr
						}
					default:
						t.Fatal("unexpected custody check")
					}
					return nil
				})
				attempt := func(x Exclusive) error {
					ctx := user
					if mode == "no-deadline" {
						ctx = t.Context()
					}
					var runErr error
					match, runErr = saved.Recheck(ctx, x, probe, original.volume, marker, original.bindings)
					if runErr == nil {
						_, checkErr := claim.CheckLocalMatch(i, match, r, device)
						require.ErrorIs(t, checkErr, ErrDomain)
					}
					return runErr
				}
				if mode == "panic" {
					require.PanicsWithValue(t, "revoke at submission", func() { _ = i.WithExclusive(peer, device, attempt) })
				} else {
					runErr := i.WithExclusive(peer, device, attempt)
					if mode == "valid" || mode == "after-cancel" || mode == "after-borrow" {
						require.NoError(t, runErr)
					} else {
						require.Error(t, runErr)
					}
				}
				want := 2
				switch mode {
				case "no-deadline", "wrong-pins", "bare":
					want = 0
				case "before-start":
					want = 1
				case "valid", "after-wait", "foreign-row", "after-cancel", "after-borrow":
					want = 3
				}
				require.Equal(t, want, checks)
				_, attemptErr := claim.CheckReaderAttempt(last, r, device)
				require.ErrorIs(t, attemptErr, ErrDomain)
				if checks >= 2 {
					cmd := last.checkingReader.issuedRecheck
					require.NotNil(t, cmd.readerExec.ProcessState)
					_, statErr := cmd.readerHandle.Stat()
					require.ErrorIs(t, statErr, os.ErrClosed)
				}
				if mode != "lease-canceled" {
					requireEmptyAfterWait(t, func() error { _, checkErr := i.Check(peer, device); return checkErr })
				}
				resultStamp, resultErr := claim.CheckLocalMatch(i, match, r, device)
				if mode == "valid" || mode == "after-cancel" || mode == "after-borrow" {
					require.NoError(t, resultErr)
					require.Equal(t, stamp, resultStamp)
					_, wrong := unrelated.CheckLocalMatch(i, match, r, device)
					require.ErrorIs(t, wrong, ErrDomain)
					other := r
					other.Scope.Epoch++
					_, wrong = claim.CheckLocalMatch(i, match, other, device)
					require.ErrorIs(t, wrong, ErrDomain)
					if mode == "after-cancel" || mode == "after-borrow" {
						if mode == "after-cancel" {
							stop()
						} else {
							require.NoError(t, i.WithExclusive(peer, device, func(Exclusive) error { return nil }))
						}
						_, late := claim.CheckLocalMatch(i, match, r, device)
						require.ErrorIs(t, late, ErrDomain, "old success survived %s", mode)
					}
				} else {
					require.Zero(t, match)
					require.ErrorIs(t, resultErr, ErrDomain)
				}
				if mode != "lease-canceled" && mode != "no-deadline" {
					// A fresh borrow under the original lease cannot
					// recover a consumed attempt, even after refusal.
					require.ErrorIs(t, i.WithExclusive(peer, device, func(x Exclusive) error {
						retry, again := claim.Recheck(leaseCtx, x, probe, original.volume, marker, original.bindings)
						require.Zero(t, retry)
						return again
					}), ErrDomain)
					require.Equal(t, want, checks)
				}
				return nil
			})
			require.NoError(t, err)
			requireEmptyAfterWait(t, func() error {
				return configured.WithIdle(t.Context(), peer, device, func(Idle) error { return nil })
			})
			require.NoError(t, configured.WithIdle(t.Context(), peer, device, func(i Idle) error {
				_, resultErr := claim.CheckLocalMatch(i, match, r, device)
				require.ErrorIs(t, resultErr, ErrDomain)
				return i.WithExclusive(peer, device, func(x Exclusive) error {
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					got, secondErr := claim.Recheck(ctx, x, recheckProbe(func(context.Context, ReaderAttempt) error {
						t.Error("reopened group used prior claim")
						return ErrDomain
					}), original.volume, marker, original.bindings)
					require.Zero(t, got)
					require.ErrorIs(t, secondErr, ErrDomain)
					return nil
				})
			}))
		})
	}
}
