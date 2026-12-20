package shared

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// Model a timer whose cancellation has not run yet.
type pastClaimDeadline struct{ context.Context }

func (pastClaimDeadline) Deadline() (time.Time, bool) { return time.Unix(1, 0), true }

func TestWorkerClaimRefusesExpiredInspection(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	stop()
	for _, tc := range []struct {
		ctx  context.Context
		want error
	}{
		{nil, ErrTransferConflict},
		{(*pastClaimDeadline)(nil), ErrTransferConflict},
		{ctx, context.Canceled},
		{pastClaimDeadline{t.Context()}, context.DeadlineExceeded},
	} {
		var sender exportLaunch
		var reader preparedImport
		var scope migration.Transfer
		var attempt worker.LaunchAttempt
		require.ErrorIs(t, sender.checkExportJournal(tc.ctx, stream.SenderLink{}, scope, worker.Exclusive{}, attempt), tc.want)
		require.ErrorIs(t, reader.checkImportJournal(tc.ctx, stream.ReceiverLink{}, scope, attempt), tc.want)
	}
}

func TestWorkerClaimDomainIsBoundToExactTransfer(t *testing.T) {
	_, _, _, scope := newEpochSource(t)
	stamp := strings.Repeat("1", 64)
	admitted, err := (epochCheckpoint{}).admitWorker(scope)
	require.NoError(t, err)
	e, err := admitted.spendLaunch(scope, stamp)
	require.NoError(t, err)
	reject := func(c epochCheckpoint, scope migration.Transfer) {
		t.Helper()
		d, err := c.requireWorkerClaim(scope)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, d)
		require.ErrorIs(t, d.requireDomain("", nil), ErrTransferBusy)
		require.ErrorIs(t, d.requireDomain(stamp, nil), ErrTransferBusy)
	}
	reject(e, migration.Transfer{})
	reject(admitted, scope)
	for _, phase := range []workerPhase{workerUnused, workerAdmitted, workerDrained, workerDirty, workerReceived, workerCleared, "unknown"} {
		c := e
		c.Phase = phase
		reject(c, scope)
	}
	for _, digest := range []string{"", "invalid", strings.Repeat("A", 64), strings.Repeat("0", 64)} {
		c := e
		c.DomainSHA256 = digest
		reject(c, scope)
	}
	other := scope
	other.Epoch++
	reject(e, other)
	other = scope
	other.Volume++
	reject(e, other)
	other = scope
	other.DestinationFence++
	reject(e, other)
	d, err := e.requireWorkerClaim(scope)
	require.NoError(t, err)
	require.ErrorIs(t, d.requireDomain(strings.Repeat("2", 64), nil), ErrTransferBusy)
	require.ErrorIs(t, d.requireDomain(stamp, worker.ErrDomain), ErrTransferBusy)
	require.NoError(t, d.requireDomain(stamp, nil))
}

func TestWorkerClaimRequiresRoleAndPreparation(t *testing.T) {
	type source interface {
		CheckExportClaim(context.Context, stream.SenderLink, migration.Transfer, worker.LaunchAttempt) error
	}
	type target interface {
		CheckImportClaim(context.Context, stream.ReceiverLink, migration.Transfer, worker.LaunchAttempt) error
	}
	p := newAdmissionPair(t)
	x, y := p.paired(t)
	check := p.unchanged(t)
	for _, v := range []any{PairedExport{}, PairedImport{}, exportLaunch{}, ExportGuard{}, ExportPermit{}, SourcePin{}, worker.SourceRoot{}, importLaunch{}, StagePermit{}, StageGuard{}, StageReceipt{}, StagePin{}, preparedImport{}, worker.StageRoot{}, worker.LaunchClaim{}, worker.LaunchAttempt{}} {
		for _, typ := range []reflect.Type{reflect.TypeOf(v), reflect.PointerTo(reflect.TypeOf(v))} {
			require.False(t, typ.Implements(reflect.TypeFor[source]()))
			require.False(t, typ.Implements(reflect.TypeFor[target]()))
		}
	}
	require.False(t, reflect.TypeFor[attachedExport]().Implements(reflect.TypeFor[target]()))
	require.False(t, reflect.TypeFor[preparedImport]().Implements(reflect.TypeFor[source]()))
	var (
		out source = attachedExport{}
		in  target = attachedImport{}
	)
	require.ErrorIs(t, out.CheckExportClaim(t.Context(), x.senderLink, p.scope, worker.LaunchAttempt{}), ErrTransferConflict)
	require.ErrorIs(t, in.CheckImportClaim(t.Context(), y.receiverLink, p.scope, worker.LaunchAttempt{}), ErrTransferConflict)
	none, err := (importLaunch{}).afterSetup(StageReceipt{})
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, none)
	check()
}

func TestExportStorageRequiresClaim(t *testing.T) {
	p := newAdmissionPair(t)
	for _, permit := range []ExportPermit{{}, (exportLaunch{}).exportPermit(), {claimedExport: &exportLaunch{}}} {
		err := permit.WithSource(t.Context(), p.a.stores.retentions, p.scope, 1, func(ExportGuard) error {
			t.Fatal("opened a source without a claim")
			return nil
		})
		require.ErrorIs(t, err, ErrTransferConflict)
	}
	require.ErrorIs(t, (ExportGuard{}).Check(p.a.stores.retentions, p.scope, 1), ErrTransferConflict)
}
