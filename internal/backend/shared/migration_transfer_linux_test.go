package shared

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
)

func TestSentSourceRequiresOriginalOpening(t *testing.T) {
	first, other := &sourceOpening{}, &sourceOpening{}
	guard := ExportGuard{activeSource: first}
	require.ErrorIs(t, (ExportGuard{}).CheckSentSource(SentSource{}), ErrTransferConflict)
	require.ErrorIs(t, guard.CheckSentSource(SentSource{}), ErrTransferConflict)
	require.ErrorIs(t, guard.CheckSentSource(SentSource{sentOpening: other}), ErrTransferConflict)
}

func TestWorkerTransferZeroPermissions(t *testing.T) {
	ctx := t.Context()
	var out SendPermit
	var in ReceivePermit
	var scope migration.Transfer
	var issuer exportLaunch
	var target importLaunch
	require.Zero(t, issuer.sendPermit())
	require.Zero(t, target.receivePermit())
	require.Zero(t, in.Preparation())
	sender := func(ExportGuard, SourceSender) (SentSource, error) {
		t.Fatal("invalid export reached storage")
		return SentSource{}, nil
	}
	receiver := func(StageReceiver) (ReceivedStage, error) {
		t.Fatal("invalid import reached storage")
		return ReceivedStage{}, nil
	}
	for _, call := range []context.Context{nil, ctx} {
		writes := new(checkedStageFixture)
		reads := new(neverReadSource)
		pub, err := out.WithSender(call, nil, scope, 0, sender)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, pub)
		got, err := in.WithReceiver(call, StageReceipt{}, StagePin{}, writes, receiver)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, got)
		sent, err := (SourceSender{}).SendSource(SourcePin{}, reads)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, sent)
		received, err := (StageReceiver{}).ReceiveStage(call)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, received)
		require.Zero(t, reads.calls)
		require.Zero(t, writes.emptyChecks)
		require.Zero(t, writes.deliveredChecks)
	}
}
