package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
)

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
			var copyOfLoan heldImport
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
			calls := 0
			run := func() error {
				return p.prepareStage(ctx, plannedInstance{}, permit, func(h heldImport) error {
					calls++
					copyOfLoan = h
					require.Same(t, escaped, h.importHandles)
					require.Equal(t, uint64(123), h.setupFacts.freshMarker)
					require.True(t, containsProjectID(h.importHandles.heldMarker, 123))
					require.NoError(t, checkImportEntries(h.importHandles.heldDirectory, projectIDFile))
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
				require.Same(t, escaped, copyOfLoan.importHandles)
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
