package shared

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
)

func TestTransferPreparationZeroAndForeignReceipts(t *testing.T) {
	p := newAdmissionPair(t)
	_, paired := p.paired(t)
	check := p.unchanged(t)
	var entered int
	fn := func(StageGuard) error { entered++; return nil }
	for _, permit := range []StagePermit{{}, (importLaunch{}).stagePermit()} {
		got, err := permit.WithStage(t.Context(), p.b.store, p.scope, 1, fn)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, got)
	}
	require.ErrorIs(t, (StageGuard{}).Check(p.b.store, p.scope, 1), ErrTransferConflict)
	for _, w := range []any{StagePermit{}, StageReceipt{}, StageGuard{}, PrivateImportReceipt{}, DrainedImport{}} {
		for _, other := range []any{StagePermit{}, StageReceipt{}, StageGuard{}, PrivateImportReceipt{}, DrainedImport{}, ReceivedStage{}, SyncedStage{}, ComparedStage{}, receivedMember{}, paired, p.scope, p.reservation, importLaunch{}, migration.ImportGrant{}} {
			if reflect.TypeOf(w) != reflect.TypeOf(other) {
				require.False(t, reflect.TypeOf(w).ConvertibleTo(reflect.TypeOf(other)))
			}
		}
		raw, err := json.Marshal(w)
		require.NoError(t, err)
		require.JSONEq(t, "{}", string(raw))
	}
	require.Zero(t, entered)
	check()
}
