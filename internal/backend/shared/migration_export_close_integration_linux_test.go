//go:build integration

package shared

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

func TestIntegration_WorkerCloseExports(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	p := newAdmissionPair(t)
	out, _ := p.paired(t)
	actor := p.scope.Source.Intent.Source
	assigned := drainTestPolicy(t)
	group := func() worker.Domain {
		t.Helper()
		d, err := worker.Open(actor, assigned)
		require.NoError(t, err)
		return d
	}
	denied := func() {
		t.Helper()
		check := p.unchanged(t)
		got, err := p.a.settlement.CloseExports(ctx, p.pin, p.booking.Target, p.signer().closeExports(t, p.scope))
		require.ErrorIs(t, err, ErrTransferBusy)
		require.Zero(t, got)
		check()
	}
	require.NoError(t, withinWorkerDomain(ctx, group(), actor, assigned.Device, func(g workerGuard) error {
		_, err := g.claimExport(out)
		if err != nil {
			return err
		}
		denied()
		return nil
	}))
	p = p.reopen(t)
	withExportOccupant(t, ctx, assigned, denied)
	// Even a visibly empty group needs the separately authenticated drain.
	denied()
	s := p.a.settlement
	require.NoError(t, s.ReconcileExportWorker(ctx, p.pin, p.booking.Target, p.signer().drain(t, p.scope), group(), assigned.Device))
	read := func() epochCheckpoint {
		t.Helper()
		var e epochCheckpoint
		require.NoError(t, p.a.stores.retentions.view(func(tx *bolt.Tx) error {
			r, err := p.pin.exportOwner(tx)
			if err == nil {
				e = r.exportCheckpoint
			}
			return err
		}))
		return e
	}
	before := read()
	require.Equal(t, workerDrained, before.Phase)
	require.NotEmpty(t, before.DomainSHA256)
	for _, altered := range []string{"", strings.Repeat("a", 64)} {
		require.NotEqual(t, before.DomainSHA256, altered)
		err := p.editExportForTest(t, func(e epochCheckpoint) (epochCheckpoint, error) {
			e.Phase = workerExportClosed
			e.DomainSHA256 = altered
			return e, nil
		})
		require.ErrorIs(t, err, errInvalidCheckpoint)
		require.Equal(t, before, read())
	}
	closed, err := s.CloseExports(ctx, p.pin, p.booking.Target, p.signer().closeExports(t, p.scope))
	require.NoError(t, err)
	require.True(t, closed.ClosesTransfer(p.scope))
	after := read()
	require.Equal(t, workerExportClosed, after.Phase)
	require.Equal(t, closed.closingChecksum, after.Checksum)
	require.NotEqual(t, before.Checksum, after.Checksum)
	require.Equal(t, before.DomainSHA256, after.DomainSHA256)
	p = p.reopen(t)
	require.Equal(t, after, read())
	replay, err := p.a.settlement.CloseExports(ctx, p.pin, p.booking.Target, p.signer().closeExports(t, p.scope))
	require.NoError(t, err)
	require.Equal(t, closed.closingChecksum, replay.closingChecksum)
	require.Equal(t, after, read())
	next := p.scope
	next.Epoch++
	check := p.unchanged(t)
	_, err = p.a.settlement.InspectExport(p.pin, p.booking.Target, p.signer().export(t, next))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.ErrorIs(t, p.a.settlement.RetireExport(p.pin, p.booking.Target, p.signer().retire(t, next)), ErrTransferConflict)
	_, err = p.a.stores.retentions.PinnedSource(p.pin)
	require.NoError(t, err)
	check()
}
