package shared

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

type neverReadSource struct{ calls int }

func (f *neverReadSource) CheckRetainedExport(context.Context, SourcePin) error {
	f.calls++
	return nil
}

func TestIncompleteExportCannotReachStorage(t *testing.T) {
	f := new(neverReadSource)
	for _, permit := range []ExportPermit{{}, {claimedExport: &exportLaunch{}}} {
		for _, pin := range []SourcePin{{}, {pinnedRead: &sourceBinding{}}, {pinnedRead: &sourceBinding{readOrigin: &sourceOpening{launch: &exportLaunch{}}}}} {
			got, err := permit.attachSource(pin, f)
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, got)
			unbound := attachedExport{boundRead: pin, retainedStorage: f}
			checked, err := unbound.checkExportReturn(worker.ExportReturn{})
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, checked)
			require.ErrorIs(t, unbound.CheckExportClaim(t.Context(), stream.SenderLink{}, migration.Transfer{}, worker.LaunchAttempt{}), ErrTransferConflict)
		}
	}
	var missing *neverReadSource
	checked, err := (attachedExport{retainedStorage: missing}).checkExportReturn(worker.ExportReturn{})
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, checked)
	require.Zero(t, f.calls)
}
