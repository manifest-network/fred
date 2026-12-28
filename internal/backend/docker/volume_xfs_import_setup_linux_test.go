package docker

import (
	"context"
	"log/slog"
	"math"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/migration"
)

func TestImportQuotaWriter(t *testing.T) {
	require.Equal(t, uintptr(0x580402), xfsSetImportLimits)
	require.Equal(t, 15, xfsImportMask)
	p := selectedQuotaInstance(t)
	const id uint32 = 0x8000ff01
	q, err := p.importLimits(id)
	require.NoError(t, err)
	require.Equal(t, linuxProjectQuota{version: 1, flags: 2, mask: 15, id: id,
		blockHard: 30 * (1 << 30) / 512, inodeHard: inodeHardFloor}, q)
	for _, badID := range []uint32{0, math.MaxUint32} {
		got, err := p.importLimits(badID)
		require.ErrorIs(t, err, errImportQuota)
		require.Zero(t, got)
	}
	for _, bad := range []func(*plannedInstance){
		func(v *plannedInstance) { v.instanceVolume.bookedDiskBytes = 0 },
		func(v *plannedInstance) { v.instanceVolume.bookedDiskBytes = -512 },
		func(v *plannedInstance) { v.instanceVolume.bookedDiskBytes = math.MaxInt64 },
		func(v *plannedInstance) { v.instanceVolume.bookedDiskBytes++ },
		func(v *plannedInstance) { v.instanceVolume.bookedInodes = 1 },
		func(v *plannedInstance) { v.instanceScope.Epoch = 0 },
	} {
		untrusted := p
		bad(&untrusted)
		got, err := untrusted.importLimits(id)
		require.ErrorIs(t, err, errImportQuota)
		require.Zero(t, got)
	}
}

func TestImportPreparationRejectsUnboundWriters(t *testing.T) {
	ctx := t.Context()
	p := selectedQuotaInstance(t)
	b, _ := newBackendWithRetention(t)
	var permit shared.StagePermit
	delivered := 0
	take := func(importDelivery) error { delivered++; return nil }
	var nilXFS *xfsVolumeManager
	x := newXFSVolumeManager(t.TempDir(), "", 0, slog.Default())
	for _, ops := range []storageMutationOperations{
		{}, {backend: b}, {backend: b, volumes: nilXFS}, {backend: b, volumes: &noopVolumeManager{}},
		{backend: &Backend{retentionStore: b.retentionStore}, volumes: x},
		{backend: &Backend{storageAuthority: b.storageAuthority, storageIdentity: b.storageIdentity}, volumes: x},
	} {
		writer, err := newImportPreparer(ops)
		require.ErrorIs(t, err, errImportSetup)
		require.Nil(t, writer.receiverFor(transferPlan{}))
		err = writer.prepareOnce(ctx, p, permit, take)
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, delivered)
	}

	require.NoError(t, x.PinIdentityRoot())
	checks := 0
	installMutationTestVerifier(t, b, func(context.Context) error { checks++; return nil })
	writer, err := newImportPreparer(storageMutationOperations{backend: b, volumes: x})
	require.NoError(t, err)
	for _, bad := range []plannedInstance{{}, p} {
		err := writer.prepareOnce(ctx, bad, permit, take)
		require.ErrorIs(t, err, shared.ErrTransferConflict)
		require.Zero(t, delivered)
	}
	require.Zero(t, checks)
	target := migration.Peer{Backend: b.storageAuthority.BackendName(), StorageID: b.StorageIdentity().String()}
	p.instanceScope.Source.Intent.Source = p.instanceScope.Source.Intent.Destination
	p.instanceScope.Source.Intent.Destination = target
	require.NoError(t, p.instanceScope.Validate())
	require.ErrorIs(t, writer.prepareOnce(ctx, p, permit, nil), errImportSetup)
	require.Zero(t, checks)
	err = writer.prepareOnce(ctx, p, permit, take)
	require.Error(t, err)
	require.Zero(t, delivered)
	require.Equal(t, 2, checks, "the substrate bracket must also postcheck a failed setup")

	f := planCase(t)
	plan, err := f.layout()
	require.NoError(t, err)
	scope := f.scope(t)
	scope.Source.Intent.Source = scope.Source.Intent.Destination
	scope.Source.Intent.Destination = target
	plan.plannedSource = scope.Source
	_, err = plan.selectInstance(scope)
	require.NoError(t, err)
	receive := writer.receiverFor(plan)
	require.NotNil(t, receive)
	var permission shared.ReceivePermit
	other := scope
	other.Volume = len(plan.plannedLayout.volumes()) + 1
	stopped, stop := context.WithCancel(ctx)
	stop()
	for _, call := range []struct {
		ctx   context.Context
		scope migration.Transfer
		want  error
	}{
		{nil, scope, errImportSetup},
		{ctx, other, shared.ErrTransferConflict},
		{stopped, scope, context.Canceled},
	} {
		got, err := receive(call.ctx, call.scope, permission)
		require.ErrorIs(t, err, call.want)
		require.Zero(t, got)
	}
	require.Equal(t, 2, checks)
	got, err := receive(ctx, scope, permission)
	require.Error(t, err)
	require.Zero(t, got)
	require.Equal(t, 4, checks, "a refused setup must not enter the delivery step")
	require.Empty(t, x.activeIDs)
	entries, err := os.ReadDir(x.dataPath)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestImportSetupRejectsIncompleteAuthority(t *testing.T) {
	ctx := t.Context()
	for _, w := range []*xfsImportWork{nil, {}, {recheckGrant: func() error { t.Fatal("grant checked without a binding"); return nil }}} {
		stage, err := w.makeStage(ctx)
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, stage)
	}
	for _, a := range []*allocatedImport{nil, {}} {
		require.ErrorIs(t, a.tagImport(ctx), errImportSetup)
		require.ErrorIs(t, a.writeImportMarker(ctx), errImportSetup)
		stage, err := a.configureImport(ctx)
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, stage)
	}
	st := unix.Stat_t{Mode: unix.S_IFDIR | 0o700, Dev: 1, Ino: 2, Nlink: 2, Uid: uint32(os.Geteuid())}
	require.True(t, privateImportRoot(st, 1))
	require.False(t, privateImportRoot(st, 2))
	for _, change := range []func(*unix.Stat_t){
		func(v *unix.Stat_t) { v.Mode = unix.S_IFLNK | 0o700 },
		func(v *unix.Stat_t) { v.Mode |= 0o040 },
		func(v *unix.Stat_t) { v.Mode |= unix.S_ISGID },
		func(v *unix.Stat_t) { v.Uid++ },
		func(v *unix.Stat_t) { v.Nlink++ },
		func(v *unix.Stat_t) { v.Ino = 0 },
	} {
		bad := st
		change(&bad)
		require.False(t, privateImportRoot(bad, 1))
	}
}

func TestImportReceiptRequiresReceiverAndDrain(t *testing.T) {
	ctx := t.Context()
	var target plannedReceiver
	request := func(context.Context, migration.Transfer) (migration.DrainImport, error) {
		t.Fatal("asked for drain before successful dispatch")
		return migration.DrainImport{}, nil
	}
	var preparer importPreparer
	require.ErrorIs(t, preparer.receiveAndRecord(ctx, target, request), errImportSetup)
	preparer.preparePrivate = func(context.Context, plannedInstance, shared.StagePermit, *importFiles) (freshImport, error) {
		t.Fatal("started preparation without a paired worker")
		return freshImport{}, nil
	}
	require.ErrorIs(t, preparer.receiveAndRecord(ctx, target, request), errImportSetup)
	preparer.receivePrivate = func(context.Context, importDelivery, shared.ReceivePermit) (shared.ComparedStage, error) {
		t.Fatal("used receiver without an issued prepare permit")
		return shared.ComparedStage{}, nil
	}
	require.ErrorIs(t, preparer.receiveAndRecord(ctx, target, request), errImportSetup)
	preparer.importInspection.stillLocal = func(ctx context.Context) error { return ctx.Err() }
	// A valid local plan cannot stand in for the paired worker or the drain.
	plan, err := planCase(t).layout()
	require.NoError(t, err)
	target.receiverPlan = plan
	require.ErrorIs(t, preparer.receiveAndRecord(ctx, target, nil), shared.ErrTransferConflict)
	require.ErrorIs(t, preparer.receiveAndRecord(ctx, target, request), shared.ErrTransferConflict)
	canceled, stop := context.WithCancel(ctx)
	stop()
	require.ErrorIs(t, preparer.receiveAndRecord(canceled, target, request), context.Canceled)
}
