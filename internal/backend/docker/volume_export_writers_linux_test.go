package docker

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

func TestExportReaderRequiresScannedLocalAuthority(t *testing.T) {
	b, _ := newBackendWithRetention(t)
	x := newXFSVolumeManager(t.TempDir(), "", 0, slog.Default())
	b.volumes = projectVolumeRead(x)
	var missing *xfsVolumeManager
	for _, ops := range []storageMutationOperations{
		{}, {backend: b}, {backend: b, volumes: missing}, {backend: b, volumes: &noopVolumeManager{}}, {backend: b, volumes: x},
	} {
		reader, err := newExportReader(ops)
		require.ErrorIs(t, err, errExportStorage)
		require.Nil(t, reader.inspectRetained)
	}
	for _, r := range []*retainedReservation{nil, {}, {retainedManager: x}} {
		_, err := r.writerInventory("lease")
		require.ErrorIs(t, err, errExportStorage)
	}
	require.ErrorIs(t, (writerInventory{}).checkWriters(t.Context(), nil), errExportStorage)

	require.NoError(t, x.PinIdentityRoot())
	require.NoError(t, x.loadProjectIDs())
	checks := 0
	installMutationTestVerifier(t, b, func(context.Context) error { checks++; return nil })
	b.docker = &mockDockerClient{ListVolumeWritersFn: func(context.Context) ([]ContainerInfo, error) {
		t.Fatal("Docker queried without a live export grant")
		return nil, nil
	}}
	reader, err := newExportReader(storageMutationOperations{backend: b, volumes: x})
	require.NoError(t, err)
	f := planCase(t)
	plan, err := f.layout()
	require.NoError(t, err)
	scope := f.scope(t)
	scope.Source.Intent.Source = migration.Peer{Backend: b.storageAuthority.BackendName(), StorageID: b.StorageIdentity().String()}
	plan.plannedSource = scope.Source
	_, err = plan.selectInstance(scope)
	require.NoError(t, err)
	reject := func(shared.SourcePin, pinnedExport) error { t.Fatal("reached source"); return nil }
	var permit shared.ExportPermit
	ctx := t.Context()
	other := scope
	other.Source.Intent.Source = scope.Source.Intent.Destination
	require.ErrorIs(t, reader.inspectRetained(ctx, plan, other, permit, reject), shared.ErrTransferConflict)
	require.ErrorIs(t, reader.inspectRetained(ctx, plan, scope, permit, nil), shared.ErrTransferConflict)
	require.ErrorIs(t, reader.inspectRetained(ctx, transferPlan{}, scope, permit, reject), shared.ErrTransferConflict)
	require.ErrorIs(t, reader.inspectRetained(ctx, plan, scope, permit, reject), shared.ErrTransferConflict)
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, reader.inspectRetained(stopped, plan, scope, permit, reject), context.Canceled)
	b.retentionStore = nil
	require.ErrorIs(t, reader.inspectRetained(ctx, plan, scope, permit, reject), shared.ErrTransferConflict)
	require.Zero(t, checks)
	require.Empty(t, x.activeIDs)
}
