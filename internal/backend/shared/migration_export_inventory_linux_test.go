package shared

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/fsidentity"
)

func TestReservedSourceIDsRequireAnExactPhysicalSet(t *testing.T) {
	const dev = 42
	a, b := fsidentity.Identity{Device: dev, Inode: 17}, fsidentity.Identity{Device: dev, Inode: 18}
	roots := map[string]fsidentity.Identity{"a": a, "b": b}
	names := []string{"b", "a"}
	ids, err := reservedSourceIDs(names, roots, dev)
	require.NoError(t, err)
	require.Equal(t, map[fsidentity.Identity]struct{}{a: {}, b: {}}, ids)

	reject := func(names []string, roots map[string]fsidentity.Identity, device uint64) {
		t.Helper()
		got, err := reservedSourceIDs(names, roots, device)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Nil(t, got)
	}
	reject(nil, nil, dev)
	reject(names, roots, 0)
	reject(names, roots, dev+1)
	reject([]string{"a"}, roots, dev)
	reject([]string{"a", "a"}, roots, dev)
	reject(names, map[string]fsidentity.Identity{"a": a}, dev)
	reject(names, map[string]fsidentity.Identity{"a": a, "c": b}, dev)
	reject(names, map[string]fsidentity.Identity{"a": a, "b": a}, dev)
	reject(names, map[string]fsidentity.Identity{"a": a, "b": {Device: dev}}, dev)
	reject(names, map[string]fsidentity.Identity{"a": a, "b": {Device: dev + 1, Inode: b.Inode}}, dev)
}

func TestReservationReadFailurePreservesJournalRefusal(t *testing.T) {
	corrupt := errors.New("private row detail")
	for _, ctxErr := range []error{nil, context.Canceled, context.DeadlineExceeded} {
		require.Equal(t, ErrTransferConflict, reservationReadFailure(corrupt, ctxErr))
		require.Equal(t, ErrTransferConflict, reservationReadFailure(ErrTransferConflict, ctxErr))
		require.Equal(t, ErrTransferBusy, reservationReadFailure(ErrVolumeLaunchUnsettled, ctxErr))
		if ctxErr != nil {
			require.Equal(t, ctxErr, reservationReadFailure(fmt.Errorf("journal scan: %w", ctxErr), ctxErr))
		}
	}
	require.Equal(t, ErrTransferConflict, reservationReadFailure(context.Canceled, context.DeadlineExceeded))
}
