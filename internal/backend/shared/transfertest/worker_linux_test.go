//go:build integration && amd64

package transfertest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

func TestWorkerExitObservation(t *testing.T) {
	require.ErrorIs(t, waitWorkerExit(t.Context(), WorkerProbe{}.controls()), os.ErrInvalid)
	for _, test := range []string{"settles", "live", "appears", "missing", "stuck"} {
		t.Run(test, func(t *testing.T) {
			dir := t.TempDir()
			procs := filepath.Join(dir, "cgroup.procs")
			events := filepath.Join(dir, "cgroup.events")
			require.NoError(t, os.WriteFile(procs, nil, 0600))
			if test != "missing" {
				require.NoError(t, os.WriteFile(events, []byte("populated 1\nfrozen 0\n"), 0600))
			}
			if test == "live" {
				require.NoError(t, os.WriteFile(procs, []byte("123\n"), 0600))
			}
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if test == "settles" || test == "appears" {
					time.AfterFunc(time.Millisecond, func() {
						file, value := events, "populated 0\nfrozen 0\n"
						if test == "appears" {
							file, value = procs, "123\n"
						}
						if err := os.WriteFile(file, []byte(value), 0600); err != nil {
							t.Error(err)
						}
					})
				}
				err := waitWorkerExit(ctx, os.DirFS(dir))
				switch test {
				case "settles":
					require.NoError(t, err)
					require.Positive(t, time.Since(start))
				case "live":
					require.ErrorIs(t, err, worker.ErrOccupied)
					require.Zero(t, time.Since(start))
				case "appears":
					require.ErrorIs(t, err, worker.ErrOccupied)
				case "missing":
					require.ErrorIs(t, err, os.ErrNotExist)
				case "stuck":
					require.ErrorIs(t, err, context.DeadlineExceeded)
				}
			})
		})
	}
}
