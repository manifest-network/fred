//go:build integration && amd64

package shared

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The dispatch, comparison and signed drain are real. This test supplies
// the storage inspection fixture directly at the private journal boundary.
// The Docker owner must perform the inspection on its original files.
func TestIntegration_WorkerReceiptJournal(t *testing.T) {
	p, b, _, evidence := completedPrivateImport(t)
	s := p.b.store
	charge := p.b.pool.destinations.total
	source := p.signer().stoppedBytes(t)
	src := epochRows(t, p.a.stores.retentions, exportEpochs)
	d, err := s.DrainPrivateImport(t.Context(), evidence, b.group, p.b.drain(t, p.scope))
	require.NoError(t, err)
	i := inspectedImport{inspectedDrain: d, inspectionContext: t.Context()}
	require.NoError(t, s.recordPrivateImport(i))
	unchanged := p.unchanged(t)
	require.NoError(t, s.recordPrivateImport(i))
	got, err := s.DrainPrivateImport(t.Context(), evidence, b.group, p.b.drain(t, p.scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, got)
	_, abort := p.b.commands(t, p.booking)
	require.ErrorIs(t, s.AbortDestination(abort), ErrTransferBusy)
	unchanged()
	require.Equal(t, source, p.signer().stoppedBytes(t))
	require.Equal(t, src, epochRows(t, p.a.stores.retentions, exportEpochs))

	p = p.reopen(t)
	s = p.b.store
	require.ErrorIs(t, s.recordPrivateImport(i), ErrTransferConflict)
	r, err := s.heldDestination(s, p.scope.Source.Intent.Key(), p.scope.DestinationFence)
	require.NoError(t, err)
	require.Equal(t, workerReceived, r.importCheckpoint.Phase)
	require.Equal(t, evidence.receiptDomain.expectedDomain, r.importCheckpoint.DomainSHA256)
	require.Equal(t, &receivedPrefix{Durable: evidence.receiptDurable, Members: []receivedMember{evidence.receiptMember}}, r.Received)
	require.Equal(t, charge, p.b.pool.destinations.total)
	_, abort = p.b.commands(t, p.booking)
	require.ErrorIs(t, s.AbortDestination(abort), ErrTransferBusy)
}
