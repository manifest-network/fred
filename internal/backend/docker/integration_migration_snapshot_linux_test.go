//go:build integration && amd64

package docker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
)

type snapshotLoss uint8

const (
	snapshotOK snapshotLoss = iota
	snapshotCallerLost
	snapshotOwnerLost
	snapshotShutdown
)

func (p transferTrial) checkSnapshot(t *testing.T, owner importPreparer, q transferTrial, read shared.PrivateImportSeal, loss snapshotLoss) string {
	t.Helper()
	// Preserve the exact stack before A can ever retire. An answer
	// lost after the journal returns needs local recovery on B.
	retained, err := p.source.backend.retentionStore.PinnedSource(p.sourcePin)
	require.NoError(t, err)
	data, err := json.Marshal(retained.StackManifest)
	require.NoError(t, err)
	digest := sha256.Sum256(data)
	want := hex.EncodeToString(digest[:])
	require.NotEqual(t, p.scope.LayoutSHA256, want)
	old, err := owner.saveRecordedLayout(p.ctx, read, shared.TransferLayout{})
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.Zero(t, old)
	other := migrationFitCase(t)
	other.source.Tenant = "another-tenant"
	_, wrong, err := planMigrationVolumes(other.source, other.images, other.target, other.sizing())
	require.NoError(t, err)
	require.Positive(t, wrong.EncodedBytes())
	require.NotEqual(t, p.destLayout.Digest(), wrong.Digest())
	refused, err := owner.saveRecordedLayout(p.ctx, read, wrong)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.NotErrorIs(t, err, shared.ErrImportSnapshotUnknown)
	require.Zero(t, refused)

	closed := owner
	shut, halt := context.WithCancel(p.ctx)
	halt()
	closed.importShutdown = shut
	closed.persistLayout = func(context.Context, shared.PrivateImportSeal, shared.TransferLayout) (shared.ImportSnapshot, error) {
		t.Fatal("entered journal after shutdown")
		return shared.ImportSnapshot{}, nil
	}
	refused, err = closed.saveRecordedLayout(p.ctx, read, p.destLayout)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.NotErrorIs(t, err, shared.ErrImportSnapshotUnknown)
	require.Zero(t, refused)
	none, err := q.destination.backend.retentionStore.ReadImportSnapshot(p.ctx, read)
	require.ErrorIs(t, err, shared.ErrImportSnapshotAbsent)
	require.Zero(t, none)
	stopped, stop := context.WithCancel(p.ctx)
	stop()
	failed, err := owner.saveRecordedLayout(stopped, read, p.destLayout)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, failed)
	saved, err := p.firstSnapshot(t, owner, read, loss)
	if loss != snapshotOK {
		require.ErrorIs(t, err, shared.ErrImportSnapshotUnknown)
		if loss == snapshotCallerLost {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.ErrorIs(t, err, shared.ErrTransferConflict)
		}
		require.Zero(t, saved)
	} else {
		require.NoError(t, err)
		require.Equal(t, want, saved.ManifestSHA256())
	}
	stale, err := owner.saveRecordedLayout(p.ctx, read, p.destLayout)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.Zero(t, stale)

	store := q.destination.backend.retentionStore
	current, err := store.RetainedImportSeal(p.ctx, q.booking)
	require.NoError(t, err)
	require.NotEqual(t, read, current)
	for _, tc := range []struct {
		name   string
		enters bool
	}{
		{"identity-before", false},
		{"identity-after", true},
		{"shutdown-before", false},
		{"shutdown-after", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := owner
			shutdown, stopBackend := context.WithCancel(p.ctx)
			defer stopBackend()
			probe.importShutdown = shutdown
			if tc.name == "shutdown-before" {
				stopBackend()
			}
			called := 0
			probe.importInspection.refreshBackend = func(ctx context.Context) error {
				if tc.name == "identity-before" || (tc.name == "identity-after" && called > 0) {
					return shared.ErrTransferConflict
				}
				return owner.importInspection.refreshBackend(ctx)
			}
			probe.persistLayout = func(ctx context.Context, v shared.PrivateImportSeal, layout shared.TransferLayout) (shared.ImportSnapshot, error) {
				called++
				saved, err := owner.persistLayout(ctx, v, layout)
				require.NoError(t, err)
				require.Equal(t, want, saved.ManifestSHA256())
				require.True(t, saved.ReplaysSeal(v))
				if tc.name == "shutdown-after" {
					stopBackend()
				}
				return saved, nil
			}
			result, err := probe.saveRecordedLayout(p.ctx, current, p.destLayout)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			require.Zero(t, result)
			// This call had no write to lose, even if the last guard failed.
			require.NotErrorIs(t, err, shared.ErrImportSnapshotUnknown)
			if tc.enters {
				require.Equal(t, 1, called)
			} else {
				require.Zero(t, called)
			}
			replay, err := owner.saveRecordedLayout(p.ctx, current, p.destLayout)
			require.NoError(t, err)
			require.Equal(t, want, replay.ManifestSHA256())
			after, err := store.RetainedImportSeal(p.ctx, q.booking)
			require.NoError(t, err)
			require.Equal(t, current, after)
		})
	}
	return want
}

// Inject loss immediately after the first durable write. Use the real
// journal and verify that the seal changed before losing the reply.
func (p transferTrial) firstSnapshot(t *testing.T, owner importPreparer, read shared.PrivateImportSeal, loss snapshotLoss) (shared.ImportSnapshot, error) {
	t.Helper()
	caller, cancel := context.WithCancel(p.ctx)
	defer cancel()
	shutdown, halt := context.WithCancel(p.ctx)
	defer halt()
	probe := owner
	probe.importShutdown = shutdown
	saved := false
	probe.importInspection.stillLocal = func(ctx context.Context) error {
		if saved && loss == snapshotOwnerLost {
			return shared.ErrTransferConflict
		}
		return owner.importInspection.stillLocal(ctx)
	}
	probe.persistLayout = func(ctx context.Context, seal shared.PrivateImportSeal, description shared.TransferLayout) (shared.ImportSnapshot, error) {
		require.False(t, saved)
		value, err := owner.persistLayout(ctx, seal, description)
		require.NoError(t, err)
		require.NotZero(t, value)
		require.False(t, value.ReplaysSeal(seal))
		saved = true
		switch loss {
		case snapshotCallerLost:
			cancel()
		case snapshotShutdown:
			halt()
		}
		return value, nil
	}
	value, err := probe.saveRecordedLayout(caller, read, p.destLayout)
	require.True(t, saved)
	return value, err
}
