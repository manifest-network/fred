package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
)

// Override only the lookup. The other methods must never be reached
// before a successful storage refresh.
type recordedLookup struct {
	recordedJournal
	lookup func(context.Context, shared.RecordedImport) (migration.Transfer, error)
}

func (v recordedLookup) CheckRecordedImport(ctx context.Context, record shared.RecordedImport) (migration.Transfer, error) {
	return v.lookup(ctx, record)
}

func TestRecordedStageRejectsBeforeOpeningFiles(t *testing.T) {
	fixture := planCase(t)
	plan, err := fixture.layout()
	require.NoError(t, err)
	scope := fixture.scope(t)
	rejected := errors.New("backend no longer current")
	var calls []string
	v := storageInspection{
		stageManager: new(xfsVolumeManager),
		stillLocal: func(ctx context.Context) error {
			calls = append(calls, "local")
			return ctx.Err()
		},
		stagePeer: scope.Source.Intent.Destination, stageJournal: recordedLookup{lookup: func(context.Context, shared.RecordedImport) (migration.Transfer, error) {
			calls = append(calls, "journal")
			return scope, nil
		}},
		refreshBackend: func(context.Context) error {
			calls = append(calls, "refresh")
			return rejected
		},
	}
	// An ignored booking error must not let even a valid plan get
	// as far as a backend refresh or storage lookup.
	store := new(shared.RetentionStore)
	record, err := store.RecordedRetainedImport(t.Context(), shared.DestinationReservation{}, 1)
	require.ErrorIs(t, err, shared.ErrTransferConflict)
	require.Zero(t, record)
	denied := v
	denied.stageJournal = store
	require.ErrorIs(t, denied.checkRecordedStage(t.Context(), plan, record), shared.ErrTransferConflict)
	require.Equal(t, []string{"local"}, calls)
	calls = nil
	type nilContext struct{ context.Context }
	for _, invalid := range []context.Context{nil, (*nilContext)(nil)} {
		require.ErrorIs(t, v.checkRecordedStage(invalid, plan, record), errImportSetup)
	}
	for _, remove := range []func(*storageInspection){
		func(w *storageInspection) { w.stageManager = nil },
		func(w *storageInspection) { w.stillLocal = nil },
		func(w *storageInspection) { w.stageJournal = nil },
		func(w *storageInspection) { w.refreshBackend = nil },
		func(w *storageInspection) { w.stageJournal = (*shared.RetentionStore)(nil) },
		func(w *storageInspection) { w.stagePeer = migration.Peer{} },
	} {
		incomplete := v
		remove(&incomplete)
		require.ErrorIs(t, incomplete.checkRecordedStage(t.Context(), plan, record), errImportSetup)
	}
	require.Empty(t, calls)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, v.checkRecordedStage(ctx, plan, record), context.Canceled)
	require.Equal(t, []string{"local"}, calls)
	calls = nil
	require.ErrorIs(t, v.checkRecordedStage(t.Context(), transferPlan{}, record), shared.ErrTransferConflict)
	require.Equal(t, []string{"local", "journal"}, calls)
	calls = nil
	wrongPeer := v
	wrongPeer.stagePeer = scope.Source.Intent.Source
	require.ErrorIs(t, wrongPeer.checkRecordedStage(t.Context(), plan, record), shared.ErrTransferConflict)
	require.Equal(t, []string{"local", "journal"}, calls)
	calls = nil
	require.ErrorIs(t, v.checkRecordedStage(t.Context(), plan, record), rejected)
	require.Equal(t, []string{"local", "journal", "refresh"}, calls)
}

func TestPinnedImportPrioritizesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	x := new(xfsVolumeManager)
	require.ErrorIs(t, x.inspectPinnedImport(ctx, plannedInstance{}, freshImport{}, nil, importEmpty), context.Canceled)
}

func TestRecordedStageCanceledBeforeLocalLookup(t *testing.T) {
	x := new(xfsVolumeManager)
	files := new(importFiles)
	defer files.releaseImportFiles()
	type nilContext struct{ context.Context }
	for _, ctx := range []context.Context{nil, (*nilContext)(nil)} {
		_, err := x.openRecordedPair(ctx, plannedInstance{}, files)
		require.ErrorIs(t, err, errImportSetup)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := x.openRecordedPair(ctx, plannedInstance{}, files)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, files.unusedImportFiles())
}

func TestRecordedStageRejectsMissingScannedMount(t *testing.T) {
	ctx := t.Context()
	fixture := planCase(t)
	plan, err := fixture.layout()
	require.NoError(t, err)
	scope := fixture.scope(t)
	selected, err := plan.selectInstance(scope)
	require.NoError(t, err)
	sum, err := scope.Digest()
	require.NoError(t, err)
	n, err := newXFSImportName(51, sum)
	require.NoError(t, err)

	dir := t.TempDir()
	stageDir := filepath.Join(dir, n.value())
	require.NoError(t, os.Mkdir(stageDir, 0o700))
	markerPath := filepath.Join(stageDir, projectIDFile)
	require.NoError(t, os.WriteFile(markerPath, []byte("51"), 0o600))

	x := newXfsManagerForTest(dir)
	require.NoError(t, x.PinIdentityRoot())
	require.NoError(t, x.loadProjectIDs())
	require.Equal(t, importAllocation(sum), x.activeIDs[51])
	require.Equal(t, uint32(51), x.volumeToID[importAllocation(sum)])
	require.Equal(t, n, x.importNames[sum])

	// Recover using the mount evidence the kernel actually supplies.
	// Then withhold that evidence from all transfer operations.
	require.NoError(t, x.RecoverInterruptedVolumeMutations(ctx))
	x.scannedVolumeMount = 0
	gotName, err := x.recordedImportName(selected)
	require.NoError(t, err)
	require.Equal(t, n, gotName)
	require.ErrorContains(t, x.RequireNoInterruptedVolumeMutations(ctx), n.value())

	files := new(importFiles)
	defer files.releaseImportFiles()
	_, err = x.openRecordedPair(ctx, selected, files)
	require.ErrorIs(t, err, errImportSetup)
	require.Nil(t, files.heldDirectory)
	require.Nil(t, files.heldMarker)

	v := storageInspection{
		stageManager: x,
		stillLocal:   func(ctx context.Context) error { return ctx.Err() },
		stagePeer:    scope.Source.Intent.Destination, stageJournal: recordedLookup{lookup: func(context.Context, shared.RecordedImport) (migration.Transfer, error) { return scope, nil }},
		refreshBackend: func(context.Context) error { return nil },
	}
	require.ErrorIs(t, v.checkRecordedStage(ctx, plan, shared.RecordedImport{}), errImportSetup)

	heldDir, err := os.Open(stageDir)
	require.NoError(t, err)
	defer func() { _ = heldDir.Close() }()
	heldMarker, err := os.Open(markerPath)
	require.NoError(t, err)
	defer func() { _ = heldMarker.Close() }()
	pinned := &importFiles{heldDirectory: heldDir, heldMarker: heldMarker}
	id := importIdentity{directoryName: n, directoryID: fsidentity.Identity{Device: 1, Inode: 2}, importMarkerInode: 3}
	require.ErrorIs(t, x.inspectImportObjects(ctx, selected, id, pinned, importDelivered), errImportSetup)

	root, parent, err := openXFSRootCapabilities(dir)
	require.NoError(t, err)
	defer func() { _ = root.Close(); _ = parent.Close() }()
	parentFile, err := root.Open(".")
	require.NoError(t, err)
	defer func() { _ = parentFile.Close() }()
	work := &xfsImportWork{
		importBase:     &transferParent{transferManager: x, transferRoot: root, transferWitness: parent, transferDevice: parentFile},
		selectedImport: selected,
		pendingFiles:   new(importFiles),
		recheckGrant:   func() error { t.Fatal("checked grant without a scanned mount"); return nil },
	}
	require.ErrorIs(t, work.currentImport(ctx), errImportSetup)
}

func TestRecordedStageRequiresSelection(t *testing.T) {
	for _, owner := range []*recordedStorage{nil, {}} {
		_, err := owner.selectRecordedStage(t.Context(), transferPlan{}, shared.RecordedImport{})
		require.ErrorIs(t, err, errImportSetup)
		require.ErrorIs(t, owner.compareSet(t.Context(), plannedReader{}), errImportSetup)
		proof, err := (selectedStage{stageOwner: owner}).inspectRecordedStage(t.Context(), nil)
		require.ErrorIs(t, err, errImportSetup)
		require.Zero(t, proof)
	}
}
