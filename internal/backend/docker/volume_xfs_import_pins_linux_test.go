package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
)

func (p importPreparer) prepareOnce(ctx context.Context, selected plannedInstance, permit shared.StagePermit, use func(importDelivery) error) error {
	return withImportFiles(func(files *importFiles) error {
		return p.prepareStage(ctx, selected, permit, files, use)
	})
}

func TestPrepareStageBorrowLifetime(t *testing.T) {
	for _, mode := range []string{"success", "partial", "missing marker", "failed postcheck", "canceled", "prepare panic", "callback error", "callback panic"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, projectIDFile)
			require.NoError(t, os.WriteFile(path, []byte("123"), 0o600))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stop := errors.New("stop")
			var escaped *importFiles
			var copyOfLoan importDelivery
			var permit shared.StagePermit
			p := importPreparer{preparePrivate: func(_ context.Context, _ plannedInstance, _ shared.StagePermit, files *importFiles) (freshImport, error) {
				require.True(t, files.unusedImportFiles())
				escaped = files
				d, err := os.Open(dir)
				require.NoError(t, err)
				files.heldDirectory = d
				switch mode {
				case "partial":
					return freshImport{}, stop
				case "missing marker":
					return freshImport{}, nil
				}
				f, err := os.Open(path)
				require.NoError(t, err)
				files.heldMarker = f
				switch mode {
				case "failed postcheck":
					return freshImport{}, stop
				case "canceled":
					cancel()
				case "prepare panic":
					panic(stop)
				}
				return freshImport{freshMarker: 123}, nil
			}}
			p.importInspection = storageInspection{
				stageManager:   &xfsVolumeManager{},
				stillLocal:     func(context.Context) error { return stop },
				refreshBackend: func(context.Context) error { t.Fatal("reached storage after refusal"); return nil },
			}
			calls := 0
			run := func() error {
				return p.prepareOnce(ctx, plannedInstance{}, permit, func(delivery importDelivery) error {
					h := delivery.deliveryView
					calls++
					copyOfLoan = delivery
					require.ErrorIs(t, h.observeImport(ctx, importEmpty), stop)
					require.Equal(t, uint64(123), h.setupFacts.freshMarker)
					require.True(t, containsProjectID(escaped.heldMarker, 123))
					require.NoError(t, checkImportEntries(escaped.heldDirectory, projectIDFile))
					switch mode {
					case "callback error":
						return stop
					case "callback panic":
						panic(stop)
					}
					return nil
				})
			}
			switch mode {
			case "success":
				require.NoError(t, run())
			case "canceled":
				require.ErrorIs(t, run(), context.Canceled)
			case "missing marker":
				require.ErrorIs(t, run(), errImportSetup)
			case "callback panic", "prepare panic":
				require.PanicsWithValue(t, stop, func() { _ = run() })
			default:
				require.ErrorIs(t, run(), stop)
			}
			switch mode {
			case "success", "callback error", "callback panic":
				require.Equal(t, 1, calls)
				require.ErrorIs(t, copyOfLoan.deliveryView.observeImport(t.Context(), importEmpty), errImportSetup)
				var receiver shared.StageReceiver
				got, err := copyOfLoan.receiveAndSync(t.Context(), receiver)
				require.ErrorIs(t, err, errImportSetup)
				require.Zero(t, got)
			default:
				require.Zero(t, calls)
			}
			require.NotNil(t, escaped)
			require.False(t, escaped.unusedImportFiles())
			_, err := escaped.heldDirectory.Stat()
			require.ErrorIs(t, err, os.ErrClosed)
			if escaped.heldMarker != nil {
				_, err = escaped.heldMarker.Stat()
				require.ErrorIs(t, err, os.ErrClosed)
			}
		})
	}
}

func TestImportScanClosed(t *testing.T) {
	var files *importFiles
	files.releaseImportFiles()
	require.ErrorIs(t, checkImportEntries(nil), errImportSetup)
	f, err := os.Open(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.ErrorIs(t, checkImportEntries(f), errImportSetup)
	require.Zero(t, pinnedMountID(f))
	require.Zero(t, pinnedMountID(nil))
}

func TestImportScanIndependentOffsets(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, projectIDFile), []byte("123"), 0o600))
	pinned, err := os.Open(dir)
	require.NoError(t, err)
	defer func() { _ = pinned.Close() }()
	for range 2 {
		require.NoError(t, checkImportEntries(pinned, projectIDFile))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "stray"), nil, 0o600))
	for range 2 {
		require.ErrorIs(t, checkImportEntries(pinned, projectIDFile), errImportSetup)
	}
	entries, err := pinned.Readdirnames(0)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{projectIDFile, "stray"}, entries)
}

func TestImportStageRefusesMissingEvidenceBeforeDisk(t *testing.T) {
	var zero shared.StagePin
	calls := 0
	h := heldImport{observeImport: func(context.Context, importContents) error {
		calls++
		return nil
	}}
	require.ErrorIs(t, h.CheckEmptyImport(t.Context(), zero), errImportSetup)
	require.ErrorIs(t, h.CheckDeliveredImport(t.Context(), zero), errImportSetup)
	h.holdDelivery = func(context.Context) (func(), error) {
		calls++
		return nil, nil
	}
	type missing struct{ context.Context }
	for _, ctx := range []context.Context{t.Context(), nil, (*missing)(nil)} {
		release, err := h.HoldDeliveredImport(ctx, zero)
		require.ErrorIs(t, err, errImportSetup)
		require.Nil(t, release)
	}
	require.Zero(t, calls)
}

// Exercise the real descriptor update without an XFS fixture. Replacing
// the original name must leave the replacement and the root atime alone.
func TestImportRootStampFollowsPin(t *testing.T) {
	parent := t.TempDir()
	path, moved := filepath.Join(parent, "stage"), filepath.Join(parent, "moved")
	require.NoError(t, os.Mkdir(path, 0o700))
	dir, err := os.Open(path)
	require.NoError(t, err)
	files := &importFiles{heldDirectory: dir}
	defer files.releaseImportFiles()
	require.NoError(t, os.Rename(path, moved))
	require.NoError(t, os.Mkdir(path, 0o700))
	replacement, err := os.Stat(path)
	require.NoError(t, err)

	access := time.Unix(1_600_000_000, 123)
	require.NoError(t, os.Chtimes(moved, access, access))
	probe, err := dir.Stat()
	require.NoError(t, err)
	if !probe.ModTime().Equal(access) {
		t.Skip("temporary filesystem cannot preserve nanosecond timestamps")
	}
	for _, tc := range []struct{ before, after int64 }{{0, 1}, {999_999_999, 999_999_998}} {
		observed := time.Unix(1_700_000_000, tc.before)
		require.NoError(t, os.Chtimes(moved, access, observed))
		require.NoError(t, files.stampImportRoot(observed))
		var st unix.Stat_t
		require.NoError(t, unix.Stat(moved, &st))
		require.Equal(t, access, time.Unix(st.Atim.Unix()))
		require.Equal(t, time.Unix(observed.Unix(), tc.after), time.Unix(st.Mtim.Unix()))
	}
	after, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, replacement.ModTime(), after.ModTime())
}

func TestImportRootStampRejectsChangedOrClosedPin(t *testing.T) {
	path := t.TempDir()
	dir, err := os.Open(path)
	require.NoError(t, err)
	files := &importFiles{heldDirectory: dir}
	defer files.releaseImportFiles()
	before, err := dir.Stat()
	require.NoError(t, err)
	changed := before.ModTime().Add(time.Second)
	require.NoError(t, os.Chtimes(path, changed, changed))
	require.ErrorIs(t, files.stampImportRoot(before.ModTime()), errImportSetup)
	after, err := dir.Stat()
	require.NoError(t, err)
	require.Equal(t, changed, after.ModTime())

	require.NoError(t, dir.Close())
	require.Error(t, files.stampImportRoot(changed))
}

func TestImportSyncRequiresComparisonBeforeStorage(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	root, err := os.Open(dir)
	require.NoError(t, err)
	files := &importFiles{heldDirectory: root}
	defer files.releaseImportFiles()
	files.heldMarker, err = os.Create(filepath.Join(dir, projectIDFile))
	require.NoError(t, err)
	reached := func(context.Context) error { t.Fatal("storage reached without a comparison"); return nil }
	v := storageInspection{stageManager: &xfsVolumeManager{}, refreshBackend: reached, stillLocal: reached}
	var selected plannedInstance
	var stage freshImport
	var grant shared.StageSync
	var receiver shared.StageReceiver
	for _, tc := range []struct {
		ctx  context.Context
		want error
	}{{nil, errImportSetup}, {ctx, shared.ErrTransferConflict}} {
		result, err := v.receiveImport(tc.ctx, selected, stage, files, receiver)
		require.ErrorIs(t, err, tc.want)
		require.Zero(t, result)
	}
	var missingContext context.Context
	require.ErrorIs(t, v.syncPinnedImport(missingContext, selected, stage, files, grant), errImportSetup)
	require.ErrorIs(t, storageInspection{}.syncPinnedImport(ctx, selected, stage, files, grant), errImportSetup)
	require.ErrorIs(t, v.syncPinnedImport(ctx, selected, stage, files, grant), shared.ErrTransferConflict)
	files.releaseImportFiles()
	result, err := v.receiveImport(ctx, selected, stage, files, receiver)
	require.ErrorIs(t, err, errImportSetup)
	require.Zero(t, result)
	require.ErrorIs(t, v.syncPinnedImport(ctx, selected, stage, files, grant), errImportSetup)
}

func TestReturningImportWaitsForReadback(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, projectIDFile)
	require.NoError(t, os.WriteFile(marker, []byte("34"), 0o600))
	root, err := os.Open(dir)
	require.NoError(t, err)
	file, err := os.Open(marker)
	require.NoError(t, err)
	files := &importFiles{heldDirectory: root, heldMarker: file}
	defer files.releaseImportFiles()
	borrowed := make(chan struct{})
	resume := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- files.whilePinned(func() error {
			close(borrowed)
			<-resume
			if !containsProjectID(file, 34) {
				return errImportSetup
			}
			return checkImportEntries(root, projectIDFile)
		})
	}()
	<-borrowed
	closing := make(chan struct{})
	closed := make(chan struct{})
	go func() { close(closing); files.releaseImportFiles(); close(closed) }()
	<-closing
	locked := files.pinLock.TryLock()
	if locked {
		files.pinLock.Unlock()
	}
	close(resume)
	require.False(t, locked)
	require.NoError(t, <-result)
	<-closed
	var called bool
	require.ErrorIs(t, files.whilePinned(func() error { called = true; return nil }), errImportSetup)
	require.False(t, called)
	for _, f := range []*os.File{root, file} {
		_, err := f.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}
	p := new(importFiles)
	p.releaseImportFiles()
	require.False(t, p.unusedImportFiles())
}

func TestImportJournalPinsExcludeClose(t *testing.T) {
	root, err := os.Open(t.TempDir())
	require.NoError(t, err)
	marker, err := os.CreateTemp(root.Name(), "marker")
	require.NoError(t, err)
	files := &importFiles{heldDirectory: root, heldMarker: marker}
	defer files.releaseImportFiles()
	failure := errors.New("inspection lost")
	release, err := files.holdForJournal(func() error { return failure })
	require.ErrorIs(t, err, failure)
	require.Nil(t, release)
	requireJournalUnlocked(t, files)
	require.PanicsWithValue(t, failure, func() {
		_, _ = files.holdForJournal(func() error { panic(failure) })
	})
	requireJournalUnlocked(t, files)
	ready := make(chan struct{})
	closed := make(chan struct{})
	func() {
		unlock, err := files.holdForJournal(func() error { return nil })
		require.NoError(t, err)
		defer unlock()
		competing, err := files.holdForJournal(func() error {
			t.Fatal("competing caller reached inspection")
			return nil
		})
		require.ErrorIs(t, err, errImportSetup)
		require.Nil(t, competing)
		go func() {
			close(ready)
			files.releaseImportFiles()
			close(closed)
		}()
		<-ready
		for _, file := range []*os.File{root, marker} {
			_, err := file.Stat()
			require.NoError(t, err)
		}
		select {
		case <-closed:
			t.Fatal("pins closed before journal returned")
		default:
		}
	}()
	<-closed
	for _, file := range []*os.File{root, marker} {
		_, err := file.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}
	release, err = files.holdForJournal(func() error {
		t.Fatal("retired pins reached inspection")
		return nil
	})
	require.ErrorIs(t, err, errImportSetup)
	require.Nil(t, release)
}

func TestImportJournalReleaseIsScoped(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	marker, err := os.CreateTemp(dir.Name(), "marker")
	require.NoError(t, err)
	p := &importFiles{heldDirectory: dir, heldMarker: marker}
	defer p.releaseImportFiles()

	old, err := p.holdForJournal(func() error { return nil })
	require.NoError(t, err)
	copied := old
	old()
	current, err := p.holdForJournal(func() error { return nil })
	require.NoError(t, err)
	// Reusing an earlier callback must never release the current hold.
	// Probe the mutex directly so the negative case fails without a
	// double unlock in the test itself.
	copied()
	if p.pinLock.TryLock() {
		p.pinLock.Unlock()
		t.Fatal("stale release unlocked the next journal holder")
	}
	current()
	requireJournalUnlocked(t, p)
}

// Called synchronously with no competing pin user. Restore the lock
// on failure so deferred file cleanup cannot hang the test.
func requireJournalUnlocked(t *testing.T, p *importFiles) {
	t.Helper()
	unlocked := p.pinLock.TryLock()
	p.pinLock.Unlock()
	require.True(t, unlocked, "journal inspection leaked its pin lock")
}
