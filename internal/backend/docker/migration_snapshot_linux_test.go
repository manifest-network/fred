package docker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
)

func TestImportSnapshotAdapterRefusals(t *testing.T) {
	identityErr := errors.New("identity refresh failed")
	for _, test := range []struct {
		name   string
		want   error
		writes int
	}{
		{"missing-caller", errImportSetup, 0},
		{"unbounded", shared.ErrTransferConflict, 0},
		{"expired", context.DeadlineExceeded, 0},
		{"stopped", shared.ErrTransferConflict, 0},
		{"missing-journal", errImportSetup, 0},
		{"missing-owner", errImportSetup, 0},
		{"missing-refresh", errImportSetup, 0},
		{"lost-between-checks", shared.ErrTransferConflict, 0},
		{"shutdown-in-refresh", shared.ErrTransferConflict, 0},
		{"blocked-refresh", shared.ErrTransferConflict, 0},
		{"identity-error", identityErr, 0},
		{"journal-refusal", shared.ErrTransferConflict, 1},
		{"journal-unknown", shared.ErrImportSnapshotUnknown, 1},
		{"lost-and-stopped", shared.ErrImportSnapshotUnknown, 1},
		{"empty-before-owner-loss", shared.ErrImportSnapshotUnknown, 1},
		{"empty-reply", shared.ErrImportSnapshotUnknown, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), time.Minute)
			defer stop()
			shutdown, halt := context.WithCancel(t.Context())
			defer halt()
			var writes, checks int
			p := importPreparer{
				importShutdown: delayedAdapterStop{shutdown},
				importInspection: storageInspection{
					stillLocal: func(context.Context) error {
						checks++
						if (test.name == "lost-between-checks" && checks == 2) || (test.name == "empty-before-owner-loss" && checks == 3) {
							return shared.ErrTransferConflict
						}
						return nil
					},
					refreshBackend: func(ctx context.Context) error {
						switch test.name {
						case "shutdown-in-refresh":
							halt()
							return context.Canceled
						case "identity-error":
							return identityErr
						case "blocked-refresh":
							halt()
							select {
							case <-ctx.Done():
								return errors.Join(ctx.Err(), identityErr)
							case <-time.After(2 * time.Second):
								t.Fatal("shutdown did not wake the first snapshot refresh")
							}
						}
						return ctx.Err()
					},
				},
				persistLayout: func(work context.Context, _ shared.PrivateImportSeal, _ shared.TransferLayout) (shared.ImportSnapshot, error) {
					writes++
					require.NoError(t, work.Err())
					switch test.name {
					case "lost-and-stopped":
						halt()
						return shared.ImportSnapshot{}, errors.Join(shared.ErrImportSnapshotUnknown, context.Canceled)
					case "empty-reply", "empty-before-owner-loss":
						return shared.ImportSnapshot{}, nil
					}
					return shared.ImportSnapshot{}, test.want
				},
			}
			caller := ctx
			switch test.name {
			case "blocked-refresh":
				p.importShutdown = shutdown
			case "missing-caller":
				caller = nil
			case "unbounded":
				caller = context.WithoutCancel(t.Context())
			case "expired":
				caller = passedAdapterDeadline{ctx}
			case "stopped":
				halt()
			case "missing-journal":
				p.persistLayout = nil
			case "missing-owner":
				p.importInspection.stillLocal = nil
			case "missing-refresh":
				p.importInspection.refreshBackend = nil
			}
			observed, err := p.saveRecordedLayout(caller, shared.PrivateImportSeal{}, shared.TransferLayout{})
			require.ErrorIs(t, err, test.want)
			require.Zero(t, observed)
			if test.want != shared.ErrImportSnapshotUnknown {
				require.NotErrorIs(t, err, shared.ErrImportSnapshotUnknown)
			}
			require.Equal(t, test.writes, writes)
			switch test.name {
			case "identity-error":
				require.NotErrorIs(t, err, shared.ErrTransferConflict)
			case "shutdown-in-refresh", "blocked-refresh":
				if test.name == "blocked-refresh" {
					require.ErrorIs(t, err, identityErr)
				}
				require.NoError(t, caller.Err())
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 1, checks)
			case "lost-between-checks":
				require.Equal(t, 2, checks)
			case "lost-and-stopped":
				require.Equal(t, 2, checks)
				require.ErrorIs(t, err, context.Canceled)
				require.NotErrorIs(t, err, shared.ErrTransferConflict)
			case "empty-before-owner-loss":
				require.Equal(t, 2, checks)
				require.NotErrorIs(t, err, shared.ErrTransferConflict)
			}
		})
	}
}
