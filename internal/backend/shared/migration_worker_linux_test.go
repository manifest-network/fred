package shared

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

func TestTransferWorkerRequiresLiveLock(t *testing.T) {
	p := newAdmissionPair(t)
	x, y := p.paired(t)
	check := p.unchanged(t)
	var g workerGuard
	calls := 0
	err := withinWorkerDomain(t.Context(), worker.Domain{}, p.scope.Source.Intent.Source, worker.Device{}, func(workerGuard) error {
		calls++
		return nil
	})
	require.ErrorIs(t, err, worker.ErrDomain)
	require.Zero(t, calls)
	for _, bad := range []PairedExport{{}, x} {
		none, err := g.claimExport(bad)
		require.Error(t, err)
		require.Zero(t, none)
	}
	for _, bad := range []PairedImport{{}, y} {
		none, err := g.claimImport(bad)
		require.Error(t, err)
		require.Zero(t, none)
	}
	_, err = g.claimExport(x)
	require.ErrorIs(t, err, worker.ErrDomain)
	_, err = g.claimImport(y)
	require.ErrorIs(t, err, worker.ErrDomain)
	_, err = x.Current()
	require.NoError(t, err)
	_, err = y.Current()
	require.NoError(t, err)
	check()
	for _, a := range []any{exportLaunch{}, importLaunch{}} {
		for _, b := range []any{exportLaunch{}, importLaunch{}, worker.Idle{}, workerGuard{}, x, y} {
			if reflect.TypeOf(a) != reflect.TypeOf(b) {
				require.False(t, reflect.TypeOf(a).ConvertibleTo(reflect.TypeOf(b)))
			}
		}
		raw, err := json.Marshal(a)
		require.NoError(t, err)
		require.JSONEq(t, "{}", string(raw))
	}
}
