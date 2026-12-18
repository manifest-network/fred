//go:build integration && amd64

package shared

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// A real dispatch, two signed journals and two separately bounded groups.
// The project and sync checks here are fixtures. XFS covers them separately.
func completedPrivateImport(t *testing.T) (admissionPair, journalWorker, worker.Domain, PrivateImportReceipt, ComparedStage) {
	t.Helper()
	from, to := testutil.SetupXFSLoopback(t), testutil.SetupXFSLoopback(t)
	release := transfertest.Release(t)
	p := newAdmissionPair(t)
	local := p.scope.Source.Intent
	a := newJournalWorker(t, local.Source, filepath.Join(from, "source"), "931", release)
	b := newJournalWorker(t, local.Destination, filepath.Join(to, "target"), "127", release)
	require.NoError(t, os.Mkdir(filepath.Join(a.root.Name(), "data"), 0750))
	require.NoError(t, os.WriteFile(filepath.Join(a.root.Name(), "data", "file"), []byte("initial"), 0640))
	other, device := release.OpenWorker(t, b.local, b.dev)
	require.Equal(t, b.device, device)
	receipt, stage := p.checkDispatch(t, a, b, "success")
	return p, b, other, receipt, stage
}

func TestIntegration_WorkerPrivateDrain(t *testing.T) {
	p, b, replacement, evidence, _ := completedPrivateImport(t)
	s, ctx := p.b.store, t.Context()
	cmd := p.b.drain(t, p.scope)
	require.Equal(t, b.device, evidence.receiptDevice)
	charge := p.b.pool.destinations.total
	before := p.unchanged(t)
	refuse := func(c context.Context, store *RetentionStore, receipt PrivateImportReceipt, d worker.Domain, command migration.DrainImport) {
		t.Helper()
		got, err := store.DrainPrivateImport(c, receipt, d, command)
		require.Error(t, err)
		require.Zero(t, got)
		before()
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	type nilContext struct{ context.Context }
	refuse((*nilContext)(nil), s, evidence, b.group, cmd)
	refuse(pastClaimDeadline{ctx}, s, evidence, b.group, cmd)
	refuse(canceled, s, evidence, b.group, cmd)
	checkAccounting := func() {
		t.Helper()
		hold := p.b.pool.HoldUnaccountedFootprint()
		defer before()
		defer hold.Release()
		whileHeld := p.unchanged(t)
		got, err := s.DrainPrivateImport(ctx, evidence, b.group, cmd)
		require.ErrorIs(t, err, ErrResourceAccountingIncomplete)
		require.Zero(t, got)
		whileHeld()
	}
	checkAccounting()
	other := newAdmissionPair(t)
	foreignCmd, err := other.b.verifier.VerifyDrainImport(p.b.signed(t, p.scope, migration.DrainImportPath))
	require.NoError(t, err)
	refuse(ctx, s, evidence, b.group, foreignCmd)
	synctest.Test(t, func(t *testing.T) {
		d := p.b.drain(t, p.scope)
		_, err := s.migrationAuthority.DrainImport(d)
		require.NoError(t, err)
		time.Sleep(6 * time.Minute)
		require.NoError(t, t.Context().Err())
		_, err = s.migrationAuthority.DrainImport(d)
		require.Error(t, err)
		got, err := s.DrainPrivateImport(t.Context(), evidence, b.group, d)
		require.Error(t, err)
		require.Zero(t, got)
	})
	before()
	refuse(ctx, s, PrivateImportReceipt{}, b.group, cmd)
	refuse(ctx, s, evidence, b.group, migration.DrainImport{})
	refuse(ctx, p.a.stores.retentions, evidence, b.group, cmd)
	refuse(ctx, s, evidence, replacement, cmd)
	another := p.scope
	another.Epoch++
	newer := p.b.drain(t, another)
	refuse(ctx, s, evidence, b.group, newer)
	stale := evidence
	stale.receiptScope = another
	refuse(ctx, s, stale, b.group, newer)
	badDevice := evidence
	badDevice.receiptDevice.Minor++
	refuse(ctx, s, badDevice, b.group, cmd)
	foreign := evidence
	foreign.receiptDomain.expectedDomain = strings.Repeat("f", 64)
	refuse(ctx, s, foreign, b.group, cmd)
	require.NoError(t, b.group.WithIdle(ctx, b.local, b.device, func(worker.Idle) error {
		got, err := s.DrainPrivateImport(ctx, evidence, b.group, cmd)
		require.ErrorIs(t, err, worker.ErrOccupied)
		require.Zero(t, got)
		return nil
	}))
	before()

	// Lose the first reply. No second mutation, new launch, appended
	// member, exposure or refund follows from a successful drain.
	_, err = s.DrainPrivateImport(ctx, evidence, b.group, cmd)
	require.NoError(t, err)
	require.NoError(t, s.view(func(tx *bolt.Tx) error {
		r, _, err := readDestination(tx, p.scope.Source.Intent.Key())
		require.NoError(t, err)
		require.NotNil(t, r)
		require.Equal(t, workerDirty, r.importCheckpoint.Phase)
		require.Equal(t, evidence.receiptDomain.expectedDomain, r.importCheckpoint.DomainSHA256)
		require.Nil(t, r.Received)
		return nil
	}))
	require.Equal(t, charge, p.b.pool.destinations.total)
	before = p.unchanged(t)
	checkAccounting()
	refuse(canceled, s, evidence, b.group, cmd)
	refuse(ctx, other.b.store, evidence, b.group, cmd)
	refuse(ctx, s, badDevice, b.group, cmd)
	require.NoError(t, b.group.WithIdle(ctx, b.local, b.device, func(worker.Idle) error {
		got, err := s.DrainPrivateImport(ctx, evidence, b.group, cmd)
		require.ErrorIs(t, err, worker.ErrOccupied)
		require.Zero(t, got)
		return nil
	}))
	before()
	refuse(ctx, s, evidence, replacement, cmd)
	refuse(ctx, s, foreign, b.group, cmd)
	refuse(ctx, s, evidence, b.group, foreignCmd)
	refuse(ctx, s, stale, b.group, newer)
	refuse(ctx, s, evidence, b.group, migration.DrainImport{})
	drained, err := s.DrainPrivateImport(ctx, evidence, b.group, p.b.drain(t, p.scope))
	require.NoError(t, err)
	require.Equal(t, evidence, drained.drainedReceipt)
	_, abort := p.b.commands(t, p.booking)
	require.ErrorIs(t, s.AbortDestination(abort), ErrTransferBusy)
	before()
	p = p.reopen(t)
	before = p.unchanged(t)
	refuse(ctx, p.b.store, evidence, b.group, p.b.drain(t, p.scope))
	require.Equal(t, charge, p.b.pool.destinations.total)
}
