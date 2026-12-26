package shared

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

func TestExportWorkerDrainRequiresCurrentOwner(t *testing.T) {
	p := newAdmissionPair(t)
	p.paired(t)
	check := p.unchanged(t)
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	s := p.a.settlement
	cmd := p.signer().drain(t, p.scope)
	attempt := func(c context.Context, s *CloseSettlement, pin RetainedSourcePin, cmd migration.DrainExport) error {
		return s.ReconcileExportWorker(c, pin, p.booking.Target, cmd, worker.Domain{}, worker.Device{})
	}
	type nilContext struct{ context.Context }
	for _, c := range []context.Context{nil, (*nilContext)(nil), context.WithoutCancel(ctx)} {
		require.ErrorIs(t, attempt(c, s, p.pin, cmd), ErrTransferConflict)
	}
	require.ErrorIs(t, attempt(canceled, s, p.pin, cmd), context.Canceled)
	require.ErrorIs(t, attempt(pastClaimDeadline{ctx}, s, p.pin, cmd), context.DeadlineExceeded)
	require.ErrorIs(t, attempt(ctx, nil, p.pin, cmd), ErrTransferConflict)
	require.ErrorIs(t, attempt(ctx, s, RetainedSourcePin{}, cmd), ErrTransferConflict)
	require.Error(t, attempt(ctx, s, p.pin, migration.DrainExport{}))
	other := newAdmissionPair(t)
	require.ErrorIs(t, attempt(ctx, s, other.pin, cmd), ErrTransferConflict)
	require.Error(t, attempt(ctx, s, p.pin, other.signer().drain(t, other.scope)))
	// The same verifier signs a different intent. Refuse it before
	// an invalid worker assignment can mask the intent check.
	wrong := p.scope
	wrong.Source.Intent.Destination = other.scope.Source.Intent.Destination
	require.NotEqual(t, p.scope.Source.Intent, wrong.Source.Intent)
	require.ErrorIs(t, attempt(ctx, s, p.pin, p.signer().drain(t, wrong)), ErrTransferConflict)
	require.ErrorIs(t, attempt(ctx, s, p.pin, cmd), worker.ErrDomain)
	check()
}
