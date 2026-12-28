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

func (p transferTrial) checkSnapshot(t *testing.T, owner importPreparer, q transferTrial, read shared.PrivateImportSeal, loseReply bool) string {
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
	none, err := q.destination.backend.retentionStore.ReadImportSnapshot(p.ctx, read)
	require.ErrorIs(t, err, shared.ErrImportSnapshotAbsent)
	require.Zero(t, none)
	stopped, stop := context.WithCancel(p.ctx)
	stop()
	failed, err := owner.saveRecordedLayout(stopped, read, p.destLayout)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, failed)
	freshOwner := owner
	saveCtx, cancelSave := context.WithCancel(p.ctx)
	defer cancelSave()
	if loseReply {
		freshOwner.persistLayout = func(work context.Context, seal shared.PrivateImportSeal, description shared.TransferLayout) (shared.ImportSnapshot, error) {
			value, err := owner.persistLayout(work, seal, description)
			require.NoError(t, err)
			cancelSave()
			return value, nil
		}
	}
	saved, err := freshOwner.saveRecordedLayout(saveCtx, read, p.destLayout)
	if loseReply {
		require.ErrorIs(t, err, shared.ErrImportSnapshotUnknown)
		require.ErrorIs(t, err, context.Canceled)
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
				if tc.name == "shutdown-after" {
					stopBackend()
				}
				return saved, nil
			}
			result, err := probe.saveRecordedLayout(p.ctx, current, p.destLayout)
			require.ErrorIs(t, err, shared.ErrTransferConflict)
			require.Zero(t, result)
			if tc.enters {
				require.Equal(t, 1, called)
				require.ErrorIs(t, err, shared.ErrImportSnapshotUnknown)
			} else {
				require.Zero(t, called)
				require.NotErrorIs(t, err, shared.ErrImportSnapshotUnknown)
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
