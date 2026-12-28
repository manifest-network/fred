package docker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
)

func TestPrivateSealRequiresBoundOwner(t *testing.T) {
	b, original := newBackendWithRetention(t)
	x := newXFSVolumeManager(t.TempDir(), "", 0, slog.Default())
	p, err := newImportPreparer(storageMutationOperations{backend: b, volumes: x})
	require.NoError(t, err)
	require.NotNil(t, p.sealPrivate)
	plan, err := planCase(t).layout()
	require.NoError(t, err)
	target := plannedReader{readerPlan: plan}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p.importInspection.refreshBackend = func(context.Context) error {
		t.Fatal("unbound seal reached storage")
		return nil
	}
	type nilContext struct{ context.Context }
	refused := func(permit importPreparer, caller context.Context, want error) {
		t.Helper()
		got, err := permit.sealRecordedSet(caller, target)
		require.Zero(t, got)
		require.ErrorIs(t, err, want)
	}
	refused(p, nil, errImportSetup)
	refused(p, (*nilContext)(nil), errImportSetup)
	refused(p, context.WithoutCancel(ctx), shared.ErrTransferConflict)
	refused(p, passedAdapterDeadline{ctx}, context.DeadlineExceeded)
	invalid := p
	invalid.sealPrivate = nil
	refused(invalid, ctx, errImportSetup)
	invalid = p
	invalid.importInspection.stageJournal = nil
	refused(invalid, ctx, errImportSetup)
	invalid = p
	invalid.importShutdown = (*nilContext)(nil)
	refused(invalid, ctx, shared.ErrTransferConflict)
	// A different manager cannot inherit the storage owner's closure.
	invalid = p
	invalid.importInspection.stageManager = nil
	refused(invalid, ctx, errImportSetup)

	oldSettlement := b.closeSettlement
	b.closeSettlement = nil
	refused(p, ctx, errImportSetup)
	b.closeSettlement = &shared.CloseSettlement{}
	refused(p, ctx, errImportSetup)
	b.closeSettlement = oldSettlement
	client := b.docker
	b.docker = nil
	refused(p, ctx, errImportSetup)
	b.docker = client

	shutdown, stop := context.WithCancel(t.Context())
	defer stop()
	losesReply := p
	losesReply.importShutdown = shutdown
	losesReply.sealPrivate = func(context.Context, *recordedStorage, plannedReader) (shared.PrivateImportSeal, error) {
		stop()
		return shared.PrivateImportSeal{}, nil
	}
	refused(losesReply, ctx, shared.ErrImportSealUnknown)
	for _, cause := range []string{"caller", "shutdown", "unknown", "wrapped", "own-error"} {
		t.Run(cause, func(t *testing.T) {
			shutdown, stop := context.WithCancel(t.Context())
			defer stop()
			work, end := context.WithCancel(ctx)
			defer end()
			adapter := p
			adapter.importShutdown = shutdown
			adapter.sealPrivate = func(linked context.Context, _ *recordedStorage, _ plannedReader) (shared.PrivateImportSeal, error) {
				var none shared.PrivateImportSeal
				if cause == "own-error" {
					return none, context.Canceled
				}
				if cause == "caller" {
					end()
				}
				stop()
				<-linked.Done()
				if cause == "unknown" {
					return none, errors.Join(shared.ErrImportSealUnknown, linked.Err())
				}
				if cause == "wrapped" {
					return none, fmt.Errorf("reserve volume: %w", linked.Err())
				}
				return none, linked.Err()
			}
			got, err := adapter.sealRecordedSet(work, target)
			require.Zero(t, got)
			require.Equal(t, cause == "unknown", errors.Is(err, shared.ErrImportSealUnknown))
			if cause == "caller" || cause == "own-error" {
				require.ErrorIs(t, err, context.Canceled)
				require.NotErrorIs(t, err, shared.ErrTransferConflict)
			} else {
				require.NoError(t, work.Err())
				require.ErrorIs(t, err, shared.ErrTransferConflict)
				require.NotErrorIs(t, err, context.Canceled)
			}
		})
	}
	calls := 0
	p.sealPrivate = func(work context.Context, v *recordedStorage, _ plannedReader) (shared.PrivateImportSeal, error) {
		calls++
		require.NoError(t, v.stillLocal(work))
		return shared.PrivateImportSeal{}, nil
	}
	// A missing proof after a nil response is ambiguous, even when the
	// storage owner remains healthy.
	refused(p, ctx, shared.ErrImportSealUnknown)
	require.Equal(t, 1, calls)
	b.retentionStore = nil
	refused(p, ctx, shared.ErrTransferConflict)
	require.Equal(t, 1, calls)
	b.retentionStore = original
	cancel()
	refused(p, ctx, context.Canceled)
	require.Equal(t, 1, calls)
}

func TestPrivateSealEmptyReservations(t *testing.T) {
	for _, p := range []*privateImportSet{nil, {}} {
		checked, err := p.ReservePrivateSet(t.Context(), shared.PrivateInventory{})
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, checked)
		checked, err = p.CheckPrivateSet(t.Context(), shared.PrivateInventory{})
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, checked)
		result, err := p.ComparePrivateMember(t.Context(), shared.RecordedReader{})
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, result)
	}
}

func TestPrivateSealRootIDs(t *testing.T) {
	members := make([]privateImportMember, 2)
	for i := range members {
		name, err := newXFSImportName(uint32(i+1), [32]byte{1})
		require.NoError(t, err)
		members[i].sealIdentity = importIdentity{directoryName: name, directoryID: fsidentity.Identity{Device: 9, Inode: uint64(20 - i)}, importMarkerInode: uint64(i + 1)}
	}
	ids, err := privateRootIDs(members)
	require.NoError(t, err)
	require.Equal(t, []fsidentity.Identity{members[0].sealIdentity.directoryID, members[1].sealIdentity.directoryID}, ids)
	for _, bad := range []func(*importIdentity){
		func(id *importIdentity) { id.directoryName = xfsImportName{} },
		func(id *importIdentity) { id.directoryName = members[0].sealIdentity.directoryName },
		func(id *importIdentity) { id.directoryID = members[0].sealIdentity.directoryID },
		func(id *importIdentity) { id.directoryID.Device = 0 },
		func(id *importIdentity) { id.directoryID.Inode = 0 },
		func(id *importIdentity) { id.importMarkerInode = 0 },
		func(id *importIdentity) { id.directoryID.Device++ },
		func(id *importIdentity) { id.importMarkerInode = id.directoryID.Inode },
		func(id *importIdentity) { id.importMarkerInode = members[0].sealIdentity.importMarkerInode },
		func(id *importIdentity) { id.importMarkerInode = members[0].sealIdentity.directoryID.Inode },
		func(id *importIdentity) { id.directoryID.Inode = members[0].sealIdentity.importMarkerInode },
	} {
		broken := slices.Clone(members)
		bad(&broken[1].sealIdentity)
		got, err := privateRootIDs(broken)
		require.ErrorIs(t, err, errImportSetup)
		require.Empty(t, got)
	}
	got, err := privateRootIDs(nil)
	require.ErrorIs(t, err, errImportSetup)
	require.Empty(t, got)
}

func TestPrivateSealReleasesPartialReservation(t *testing.T) {
	var empty *privateImportSet
	require.NoError(t, empty.releasePrivateSet())
	for _, broken := range []bool{false, true} {
		var access volumeAccessCoordinator
		parent, err := os.Open(t.TempDir())
		require.NoError(t, err)
		if broken {
			require.NoError(t, parent.Close())
		}
		ids := []fsidentity.Identity{{Device: 2, Inode: 4}, {Device: 2, Inode: 3}}
		roots, err := access.reserve(t.Context(), ids)
		require.NoError(t, err)
		released := 0
		p := &privateImportSet{sealAccess: &access, sealParent: parent, sealRoots: roots,
			releaseLayout: func() {
				released++
				require.True(t, roots.lifetime.released.Load())
				require.Empty(t, access.active)
				_, err := parent.Stat()
				require.ErrorIs(t, err, os.ErrClosed)
			}}
		err = p.releasePrivateSet()
		if broken {
			require.ErrorIs(t, err, errImportSetup)
		} else {
			require.NoError(t, err)
		}
		require.NoError(t, p.releasePrivateSet())
		require.Equal(t, 1, released)
		require.False(t, p.hasPrivateSet())
		require.Empty(t, access.active)
		require.Nil(t, p.releaseLayout)
		require.Nil(t, p.sealParent)
		require.Nil(t, p.sealRoots)
	}
}
