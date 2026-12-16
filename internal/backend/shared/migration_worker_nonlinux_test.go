//go:build !linux

package shared

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUnsupportedWorkerCannotConfirmDrain(t *testing.T) {
	scope := newAdmissionPair(t).scope
	set, err := transferSet(scope)
	require.NoError(t, err)
	guard := workerGuard{}
	stamp, err := guard.checkWorker(scope.Source.Intent.Source)
	require.ErrorIs(t, err, ErrTransferBusy)
	require.Empty(t, stamp)
	checkpoint := epochCheckpoint{SetSHA256: set, Volume: scope.Volume, Epoch: scope.Epoch, Phase: workerClaimed, DomainSHA256: strings.Repeat("a", 64)}
	for _, journal := range []epochJournal{exportEpochs, importEpochs} {
		got, err := journal.reconcileWorker(checkpoint, scope, guard)
		require.ErrorIs(t, err, ErrTransferBusy)
		require.Zero(t, got)
	}
}
