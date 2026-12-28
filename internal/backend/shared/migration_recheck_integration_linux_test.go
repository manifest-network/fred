//go:build integration && amd64

package shared

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

// Receive and commit real bytes on B, then discard both files and both
// database openings. Only the stage metadata checks are fixtures here.
func TestIntegration_WorkerRecheckCommittedImport(t *testing.T) {
	p, b, other, receipt, stage := completedPrivateImport(t)
	s := p.b.store
	charge := p.b.pool.destinations.total
	d, err := s.DrainPrivateImport(t.Context(), receipt, b.group, p.b.drain(t, p.scope))
	require.NoError(t, err)
	require.NoError(t, s.CommitPrivateImport(t.Context(), d, stage))
	prior, err := s.RecordedRetainedImport(t.Context(), p.reservation, 1)
	require.NoError(t, err)
	require.NoError(t, b.root.Close())
	require.NoError(t, b.marker.Close())
	p = p.reopen(t)
	s = p.b.store
	root, err := os.Open(b.root.Name())
	require.NoError(t, err)
	defer root.Close()
	marker, err := os.Open(b.marker.Name())
	require.NoError(t, err)
	defer marker.Close()
	layout := StageLayout{Bindings: b.paths, Durable: receipt.receiptDurable, ProjectID: receipt.receiptMember.ProjectID}
	fresh := func() RecordedImport {
		t.Helper()
		v, err := s.RecordedRetainedImport(t.Context(), p.reservation, 1)
		require.NoError(t, err)
		require.Equal(t, receipt.receiptMember, v.recordedMember)
		require.Equal(t, p.scope, v.recordedScope)
		require.Equal(t, charge, p.b.pool.destinations.total)
		return v
	}
	unexpected := func(context.Context) error { t.Fatal("invalid claim reached storage"); return nil }
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	compare := func(ctx context.Context, reader RecordedReader, dir, marker *os.File, layout StageLayout, inspect func(context.Context) error) error {
		t.Helper()
		got, err := s.RecheckRecordedImport(ctx, reader, dir, marker, layout, inspect)
		if err != nil {
			require.Zero(t, got)
		} else {
			require.Equal(t, reader, got.comparedReading)
		}
		return err
	}
	original := fresh()
	request := original.ReaderOn(b.group, b.device)
	require.Equal(t, original, request.Observation())
	for _, bad := range []RecordedReader{{}, prior.ReaderOn(b.group, b.device), original.ReaderOn(worker.Domain{}, b.device), original.ReaderOn(b.group, worker.Device{})} {
		require.Error(t, compare(ctx, bad, root, marker, layout, unexpected))
	}
	require.ErrorIs(t, compare(t.Context(), request, root, marker, layout, unexpected), ErrTransferConflict)
	require.ErrorIs(t, compare(pastClaimDeadline{ctx}, request, root, marker, layout, unexpected), context.DeadlineExceeded)
	require.ErrorIs(t, compare(ctx, request, marker, marker, layout, unexpected), ErrTransferConflict)
	require.ErrorIs(t, compare(ctx, request, root, marker, layout, nil), ErrTransferConflict)
	badLayout := layout
	badLayout.ProjectID++
	require.ErrorIs(t, compare(ctx, request, root, marker, badLayout, unexpected), ErrTransferConflict)
	// Reject malformed pins before leaving a durable reader behind.
	require.ErrorIs(t, compare(ctx, request, marker, root, layout, unexpected), ErrTransferConflict)
	require.Equal(t, original, fresh())
	closed, err := os.Open(marker.Name())
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	require.ErrorIs(t, compare(ctx, request, root, closed, layout, unexpected), ErrTransferConflict)
	require.Equal(t, original, fresh())

	for _, mode := range []string{"success", "creation", "submit", "post-wait", "post-join", "cancel", "accounting", "panic", "retry", "modified"} {
		t.Run(mode, func(t *testing.T) {
			before := fresh()
			work, stop := context.WithCancel(ctx)
			defer stop()
			checks := 0
			if mode == "modified" {
				require.NoError(t, os.WriteFile(filepath.Join(root.Name(), "data/file"), []byte("changed"), 0640))
			}
			var release func()
			defer func() {
				if release != nil {
					release()
				}
			}()
			lost := errors.New("lost original storage")
			inspect := func(c context.Context) error {
				checks++
				// Calls back into both the pool and the same domain.
				// The journal must be unlocked and the file lock held.
				_, err := s.CheckRecordedImport(c, before)
				require.ErrorIs(t, err, ErrTransferBusy)
				require.ErrorIs(t, s.ReconcileRetainedReader(c, p.reservation, b.group), worker.ErrOccupied)
				require.Equal(t, charge, p.b.pool.destinations.total)
				if checks == 2 {
					switch mode {
					case "cancel":
						stop()
					case "panic":
						panic("lost before loan")
					case "accounting":
						release = p.b.pool.HoldUnaccountedFootprint().Release
					}
				}
				if checks == map[string]int{"creation": 1, "submit": 2, "post-wait": 3, "post-join": 4}[mode] {
					return lost
				}
				return nil
			}
			run := func() error {
				return compare(work, before.ReaderOn(b.group, b.device), root, marker, layout, inspect)
			}
			switch mode {
			case "success", "retry":
				require.NoError(t, run())
				require.Equal(t, 4, checks)
				require.ErrorIs(t, compare(ctx, before.ReaderOn(b.group, b.device), root, marker, layout, unexpected), ErrTransferConflict)
			default:
				if mode == "panic" {
					require.PanicsWithValue(t, "lost before loan", func() { _ = run() })
				} else {
					fail := run()
					require.Error(t, fail)
					if mode == "cancel" {
						require.ErrorIs(t, fail, context.Canceled)
					}
					if mode == "post-join" {
						require.ErrorIs(t, fail, lost)
					}
				}
				want := map[string]int{"creation": 1, "post-wait": 3, "post-join": 4}[mode]
				if want == 0 {
					want = 2
				}
				require.Equal(t, want, checks)
				if release != nil {
					require.ErrorIs(t, s.ReconcileRetainedReader(ctx, p.reservation, b.group), ErrResourceAccountingIncomplete)
					release()
					release = nil
				}
				_, err := s.RecordedRetainedImport(ctx, p.reservation, 1)
				require.ErrorIs(t, err, ErrTransferBusy)
				require.Error(t, s.ReconcileRetainedReader(ctx, p.reservation, other))
				require.Eventually(t, func() bool { return s.ReconcileRetainedReader(ctx, p.reservation, b.group) == nil }, 2*time.Second, 10*time.Millisecond)
			}
			after := fresh()
			require.NotEqual(t, before.recordedChecksum, after.recordedChecksum)
			_, abort := p.b.commands(t, p.booking)
			require.ErrorIs(t, s.AbortDestination(abort), ErrTransferBusy)
		})
	}
}
