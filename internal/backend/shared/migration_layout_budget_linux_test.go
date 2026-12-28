package shared

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDestinationLayoutChargeThroughSeal(t *testing.T) {
	const prepaid = 32768
	f := receivedWithLayout(t, prepaid)
	charged := f.b.pool.destinations.budget.bytes
	key := f.scope.Source.Intent.Key()
	require.Equal(t, int64(len(key)+len(f.b.snapshot(t)[key].([]byte))+fixtureImportAllowance+len(`,"snapshot":`)+prepaid), charged)
	for i := range 2 {
		if i != 0 {
			f.scope.Epoch++
			f.scope.Volume++
		}
		f.dirty(t)
		require.Equal(t, charged, f.b.pool.destinations.budget.bytes)
		f.submit(t)
		require.Equal(t, charged, f.b.pool.destinations.budget.bytes)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err := f.b.store.SealRecordedSet(ctx, f.lookupReader(t, 1), &testSealStorage{t: t, f: f})
	require.NoError(t, err)
	require.Equal(t, charged, f.b.pool.destinations.budget.bytes)
	f.reopen(t)
	require.Equal(t, charged, f.b.pool.destinations.budget.bytes)
	_, err = f.b.store.RetainedImportSeal(ctx, f.receipt)
	require.NoError(t, err)
	f.denyRefund(t)
}
