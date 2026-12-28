//go:build integration && amd64

package shared

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// Cancel only the original source opening, exactly inside the chosen
// locked journal observation. Its worker still has a live context.
// Refuse the launch regardless of the observed verdict.
type journalCancellation struct {
	attached    attachedExport
	store       *RetentionStore
	release     context.CancelFunc
	observeLast bool
	storage     *checkedSourceFixture
	observed    error
	triggered   bool
}

func (c *journalCancellation) CheckExportClaim(ctx context.Context, link stream.SenderLink, scope migration.Transfer, attempt worker.LaunchAttempt) error {
	probe := stopAfterSourceCheck{Context: ctx, stop: func() {
		if c.triggered || (c.storage.calls > 1) != c.observeLast {
			return
		}
		if c.store.sourceCommands.TryLock() {
			c.store.sourceCommands.Unlock()
			return
		}
		c.triggered = true
		c.release()
	}}
	c.observed = c.attached.CheckExportClaim(probe, link, scope, attempt)
	return ErrTransferBusy
}

func checkExportJournalCancellation(t *testing.T, ctx context.Context, out SendPermit, s *RetentionStore, scope migration.Transfer, a journalWorker, last bool) {
	t.Helper()
	original, cancel := context.WithCancel(ctx)
	defer cancel()
	check := &journalCancellation{store: s, release: cancel, observeLast: last, storage: &checkedSourceFixture{during: func() error { return nil }}}
	// Keep the derived sending context live past both observations.
	resume := make(chan struct{})
	defer close(resume)
	caller := &delayedStepCancellation{Context: original, release: resume}
	published, err := out.WithSender(caller, s, scope, a.dev, func(g ExportGuard, _ SourceSender) (SentSource, error) {
		pin, err := g.PinSource(s, scope, a.dev, a.root, a.marker, a.paths)
		require.NoError(t, err)
		check.storage.want = pin
		opening := g.activeSource
		launch := opening.launch
		check.attached, err = (ExportPermit{claimedExport: launch}).attachSource(pin, check.storage)
		require.NoError(t, err)
		pair := launch.sendingPair
		_, err = launch.executionClaim.SendExport(ctx, opening.borrow, launch.launchGuard.volumeDevice,
			pair.senderLink, pair.exportAttemptReceipt.sending.channel, s.migrationAuthority, check, pin.pinnedRead.readTree)
		require.Error(t, err)
		require.NoError(t, opening.sourceWork.Err(), "delayed cancellation reached the derived context")
		return SentSource{}, err
	})
	require.Error(t, err)
	require.Zero(t, published)
	require.NoError(t, ctx.Err())
	require.True(t, check.triggered)
	require.ErrorIs(t, original.Err(), context.Canceled)
	require.ErrorIs(t, check.observed, context.Canceled)
	if last {
		require.Equal(t, 2, check.storage.calls)
	} else {
		require.Equal(t, 1, check.storage.calls, "storage ran after the source opening ended")
	}
}
