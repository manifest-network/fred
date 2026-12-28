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
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

// Receive and commit real bytes on B, then discard both files and both
// database openings. Only the stage metadata checks are fixtures here.
func TestIntegration_WorkerRecheckCommittedImport(t *testing.T) {
	// Each mode owns its import. A modified tree, canceled caller or
	// unreconciled hold must not mask the outcome of a later case.
	for _, mode := range []string{"entry", "modified", "success", "creation", "submit", "post-wait", "post-join", "cancel", "caller-submit", "domain-submit", "caller-join", "domain-join", "accounting", "panic"} {
		t.Run(mode, func(t *testing.T) { runCommittedRead(t, mode) })
	}
}

func runCommittedRead(t *testing.T, mode string) {
	t.Helper()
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
	if mode == "entry" {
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

		return
	}
	before := fresh()
	work, stop := context.WithCancel(ctx)
	defer stop()
	domain, stopDomain := context.WithCancel(ctx)
	defer stopDomain()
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
		// Lose storage and one independent lifetime on the same callback.
		if checks == 2 && mode == "caller-submit" || checks == 4 && mode == "caller-join" {
			stop()
			return lost
		}
		if checks == 2 && mode == "domain-submit" || checks == 4 && mode == "domain-join" {
			stopDomain()
			return lost
		}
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
		switch mode {
		case "caller-submit", "caller-join", "domain-submit", "domain-join":
			return withinWorkerDomain(domain, b.group, before.recordedScope.Source.Intent.Destination, b.device, func(g workerGuard) error {
				a, err := g.startRecordedCheck(work, before, inspect)
				if err != nil {
					return err
				}
				return a.compareRecorded(work, root, marker, layout)
			})
		}
		return compare(work, before.ReaderOn(b.group, b.device), root, marker, layout, inspect)
	}
	switch mode {
	case "success":
		require.NoError(t, run())
		require.Equal(t, 4, checks)
	default:
		if mode == "panic" {
			require.PanicsWithValue(t, "lost before loan", func() { _ = run() })
		} else {
			fail := run()
			require.Error(t, fail)
			switch mode {
			case "cancel":
				require.ErrorIs(t, fail, context.Canceled)
				require.ErrorIs(t, work.Err(), context.Canceled)
			case "caller-submit", "caller-join":
				require.ErrorIs(t, fail, context.Canceled)
				require.ErrorIs(t, work.Err(), context.Canceled)
				require.NoError(t, domain.Err())
			case "domain-submit", "domain-join":
				require.ErrorIs(t, fail, context.Canceled)
				require.NoError(t, work.Err())
				require.ErrorIs(t, domain.Err(), context.Canceled)
			case "accounting":
				require.ErrorIs(t, fail, ErrResourceAccountingIncomplete)
			case "creation", "submit", "post-wait", "post-join":
				require.ErrorIs(t, fail, lost)
			case "modified":
				require.ErrorIs(t, fail, ErrTransferConflict)
			}
		}
		want := map[string]int{"creation": 1, "post-wait": 3, "post-join": 4, "caller-join": 4, "domain-join": 4}[mode]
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
	require.ErrorIs(t, compare(ctx, before.ReaderOn(b.group, b.device), root, marker, layout, unexpected), ErrTransferConflict)
	after := fresh()
	require.NotEqual(t, before.recordedChecksum, after.recordedChecksum)
	if mode != "modified" && mode != "success" {
		// The failed attempt is spent. After exact reconciliation a
		// fresh observation can recheck the original bytes.
		require.NoError(t, compare(ctx, after.ReaderOn(b.group, b.device), root, marker, layout, func(context.Context) error { return nil }))
		require.NotEqual(t, after.recordedChecksum, fresh().recordedChecksum)
	}
	_, abort := p.b.commands(t, p.booking)
	require.ErrorIs(t, s.AbortDestination(abort), ErrTransferBusy)
}

// Exercise a matching nonzero device number with major zero even on
// hosts with a disk-backed temporary directory. No import is needed.
func TestIntegration_WorkerReaderPins(t *testing.T) {
	paths, err := volumetree.Parse([]string{"/data"})
	require.NoError(t, err)
	path := t.TempDir()
	require.NoError(t, unix.Mount("tmpfs", path, "tmpfs", unix.MS_NODEV|unix.MS_NOSUID|unix.MS_NOEXEC, "mode=0700,size=1m"))
	defer func() { require.NoError(t, unix.Unmount(path, 0)) }()
	file := filepath.Join(path, "marker")
	require.NoError(t, os.WriteFile(file, []byte("1"), 0600))
	require.NoError(t, os.Chmod(file, 0600))
	dir, err := os.Open(path)
	require.NoError(t, err)
	defer dir.Close()
	marker, err := os.Open(file)
	require.NoError(t, err)
	defer marker.Close()
	var root, id unix.Stat_t
	require.NoError(t, unix.Fstat(int(dir.Fd()), &root))
	require.NoError(t, unix.Fstat(int(marker.Fd()), &id))
	require.Equal(t, uint32(unix.S_IFDIR|0700), root.Mode)
	require.Equal(t, uint32(unix.S_IFREG|0600), id.Mode)
	require.NotZero(t, root.Dev)
	require.Equal(t, root.Dev, id.Dev)
	d := worker.Device{Major: unix.Major(root.Dev), Minor: unix.Minor(root.Dev)}
	require.Zero(t, d.Major)
	require.Error(t, d.CheckReaderPins(dir, marker, paths, root.Ino, id.Ino))
}
