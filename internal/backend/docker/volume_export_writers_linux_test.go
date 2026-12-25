package docker

import (
	"context"
	"log/slog"
	"os"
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
		require.Nil(t, reader.senderFor)
	}
	for _, r := range []*retainedReservation{nil, {}, {retainedManager: x}} {
		_, err := r.writerInventory("lease")
		require.ErrorIs(t, err, errExportStorage)
	}
	require.ErrorIs(t, (writerInventory{}).checkWriters(t.Context(), nil), errExportStorage)

	require.NoError(t, x.PinIdentityRoot())
	require.NoError(t, x.loadProjectIDs())

	// Missing scanned mount must reject reader construction even with a valid root identity.
	savedMount := x.scannedVolumeMount
	x.scannedVolumeMount = 0
	reader, err := newExportReader(storageMutationOperations{backend: b, volumes: x})
	require.ErrorIs(t, err, errExportStorage)
	require.Nil(t, reader.inspectRetained)
	if savedMount == 0 {
		return
	}
	x.scannedVolumeMount = savedMount

	checks := 0
	installMutationTestVerifier(t, b, func(context.Context) error { checks++; return nil })
	b.docker = &mockDockerClient{ListVolumeWritersFn: func(context.Context) ([]ContainerInfo, error) {
		t.Fatal("Docker queried without a live export grant")
		return nil, nil
	}}
	reader, err = newExportReader(storageMutationOperations{backend: b, volumes: x})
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
	var permission shared.SendPermit
	send := reader.senderFor(plan)
	require.NotNil(t, send)
	for _, call := range []struct {
		ctx   context.Context
		scope migration.Transfer
		want  error
	}{
		{nil, scope, shared.ErrTransferConflict},
		{ctx, other, shared.ErrTransferConflict},
		{stopped, scope, context.Canceled},
		{ctx, scope, shared.ErrTransferConflict},
	} {
		got, err := send(call.ctx, call.scope, permission)
		require.ErrorIs(t, err, call.want)
		require.Zero(t, got)
	}
	got, err := reader.senderFor(transferPlan{})(ctx, scope, permission)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.Zero(t, got)
	b.retentionStore = nil
	got, err = send(ctx, scope, permission)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.Zero(t, got)
	require.ErrorIs(t, reader.inspectRetained(ctx, plan, scope, permit, reject), shared.ErrTransferConflict)
	require.Zero(t, checks)
	require.Empty(t, x.activeIDs)
}

func TestWriterInventoryRequiresScannedParentMount(t *testing.T) {
	b, _ := newBackendWithRetention(t)
	x := newXFSVolumeManager(t.TempDir(), "", 0, slog.Default())
	b.volumes = projectVolumeRead(x)
	require.NoError(t, x.PinIdentityRoot())
	require.NoError(t, x.loadProjectIDs())
	f := planCase(t)
	plan, err := f.layout()
	require.NoError(t, err)
	volumes := plan.plannedLayout.volumes()
	require.NotEmpty(t, volumes)
	var names []managedVolumeName
	for _, v := range volumes {
		require.NoError(t, os.Mkdir(v.retainedInstanceName.hostPath(x.dataPath), 0o700))
		names = append(names, v.retainedInstanceName)
	}
	lease := f.scope(t).Source.Intent.SourceLease
	ctx := t.Context()
	require.NoError(t, b.volumeAccess.mutateNamespace(ctx, names, func(ctx context.Context) error {
		owned, err := b.reserveManagedNamespaceRoots(ctx, names)
		require.NoError(t, err)
		defer owned.reservation.release()
		r := &retainedReservation{retainedManager: x, reservedRoots: owned}
		inv, err := r.writerInventory(lease)
		if x.scannedVolumeMount == 0 {
			require.ErrorIs(t, err, errExportStorage)
			return nil
		}
		require.NoError(t, err)
		require.Equal(t, x.scannedVolumeMount, inv.dataMount)

		orig := x.scannedVolumeMount
		x.scannedVolumeMount = 0
		_, err = r.writerInventory(lease)
		require.ErrorIs(t, err, errExportStorage)

		x.scannedVolumeMount = orig + 1
		_, err = r.writerInventory(lease)
		require.ErrorIs(t, err, errExportStorage)

		x.scannedVolumeMount = orig
		_, err = r.writerInventory(lease)
		require.NoError(t, err)
		return nil
	}))
}
