package docker

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
)

// No missing owner, stale observation or unbounded call may reach a
// storage refresh, even if the caller ignores a prior lookup failure.
func TestRecordedReaderRejectsBeforeStorage(t *testing.T) {
	b, original := newBackendWithRetention(t)
	x := newXFSVolumeManager(t.TempDir(), "", 0, slog.Default())
	p, err := newImportPreparer(storageMutationOperations{backend: b, volumes: x})
	require.NoError(t, err)
	require.NotNil(t, p.importInspection.stageJournal)
	plan, err := planCase(t).layout()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var calls int
	local := p.importInspection.stillLocal
	p.importInspection.stillLocal = func(c context.Context) error {
		calls++
		return local(c)
	}
	p.importInspection.refreshBackend = func(context.Context) error {
		t.Fatal("refused reader refreshed storage")
		return nil
	}
	target := plannedReader{readerPlan: plan}
	type nilContext struct{ context.Context }
	for _, invalid := range []context.Context{nil, (*nilContext)(nil)} {
		require.ErrorIs(t, p.recheckRecordedStage(invalid, target), errImportSetup)
	}
	require.ErrorIs(t, p.recheckRecordedStage(context.WithoutCancel(ctx), target), shared.ErrTransferConflict)
	require.ErrorIs(t, p.recheckRecordedStage(passedAdapterDeadline{ctx}, target), context.DeadlineExceeded)
	invalid := p
	invalid.importShutdown = (*nilContext)(nil)
	require.ErrorIs(t, invalid.recheckRecordedStage(ctx, target), shared.ErrTransferConflict)
	invalid = p
	invalid.importInspection.stageJournal = nil
	require.ErrorIs(t, invalid.recheckRecordedStage(ctx, target), errImportSetup)
	invalid = p
	invalid.importInspection.stillLocal = nil
	require.ErrorIs(t, invalid.recheckRecordedStage(ctx, target), errImportSetup)
	require.Zero(t, calls)
	// A different journal on the same backend cannot stand in for
	// the original store. Reject before looking up the member.
	_, other := newBackendWithRetention(t)
	b.retentionStore = other
	defer func() { b.retentionStore = original }()
	require.ErrorIs(t, p.recheckRecordedStage(ctx, target), shared.ErrTransferConflict)
	require.Equal(t, 1, calls)
	b.retentionStore = original
	require.ErrorIs(t, p.recheckRecordedStage(ctx, target), shared.ErrTransferConflict)
	require.Equal(t, 3, calls)
	require.ErrorIs(t, p.recheckRecordedStage(ctx, plannedReader{}), shared.ErrTransferConflict)
	require.Equal(t, 5, calls)
}

type recordedSetProbe struct {
	recordedJournal
	calls int
}

func (p *recordedSetProbe) RecheckRecordedSet(work context.Context, r shared.RecordedReader, read func(context.Context, shared.RecordedReader) (shared.RecordedComparison, error)) error {
	p.calls++
	_, err := read(work, r)
	return err
}

// The set reader is subject to the same adapter boundary as a single
// comparison. Invalid requests cannot produce even an in-memory answer.
func TestRecordedSetRejectsBeforeStorage(t *testing.T) {
	b, original := newBackendWithRetention(t)
	x := newXFSVolumeManager(t.TempDir(), "", 0, slog.Default())
	p, err := newImportPreparer(storageMutationOperations{backend: b, volumes: x})
	require.NoError(t, err)
	require.NotNil(t, p.importInspection.stageJournal)
	plan, err := planCase(t).layout()
	require.NoError(t, err)
	target := plannedReader{readerPlan: plan}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p.importInspection.refreshBackend = func(context.Context) error {
		t.Fatal("invalid set reached storage")
		return nil
	}
	type nilContext struct{ context.Context }
	for _, invalid := range []context.Context{nil, (*nilContext)(nil)} {
		require.ErrorIs(t, p.recheckRecordedSet(invalid, target), errImportSetup)
	}
	require.ErrorIs(t, p.recheckRecordedSet(context.WithoutCancel(ctx), target), shared.ErrTransferConflict)
	require.ErrorIs(t, p.recheckRecordedSet(passedAdapterDeadline{ctx}, target), context.DeadlineExceeded)
	require.ErrorIs(t, p.recheckRecordedSet(ctx, target), shared.ErrTransferConflict)
	invalid := p
	invalid.importInspection.stageJournal = (*shared.RetentionStore)(nil)
	require.ErrorIs(t, invalid.recheckRecordedSet(ctx, target), errImportSetup)
	invalid = p
	invalid.importInspection.stageJournal = nil
	require.ErrorIs(t, invalid.recheckRecordedSet(ctx, target), errImportSetup)
	invalid = p
	invalid.importShutdown = (*nilContext)(nil)
	require.ErrorIs(t, invalid.recheckRecordedSet(ctx, target), shared.ErrTransferConflict)
	probe := &recordedSetProbe{recordedJournal: p.importInspection.stageJournal}
	p.importInspection.stageJournal = probe
	for _, missing := range []func(*storageInspection){
		func(v *storageInspection) { v.stageManager = nil },
		func(v *storageInspection) { v.refreshBackend = nil },
		func(v *storageInspection) { v.stagePeer.Backend = "" },
		func(v *storageInspection) { v.stillLocal = nil },
	} {
		incomplete := p
		missing(&incomplete.importInspection)
		require.ErrorIs(t, incomplete.recheckRecordedSet(ctx, target), errImportSetup)
		require.Zero(t, probe.calls, "incomplete storage reached the journal")
	}
	_, other := newBackendWithRetention(t)
	b.retentionStore = other
	defer func() { b.retentionStore = original }()
	require.ErrorIs(t, p.recheckRecordedSet(ctx, target), shared.ErrTransferConflict)
	require.Zero(t, probe.calls)
	b.retentionStore = original
	require.ErrorIs(t, p.recheckRecordedSet(ctx, target), shared.ErrTransferConflict)
	require.Equal(t, 1, probe.calls)
	cancel()
	require.ErrorIs(t, p.recheckRecordedSet(ctx, target), context.Canceled)
	require.Equal(t, 1, probe.calls)
}
