package shared

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
)

// A paired receipt attests that the other host confirmed its admission
// on this exact connection. It grants neither process access nor proof
// of completion. A future launch still has to recheck local custody.
type PairedExport struct {
	exportAttemptReceipt ExportAttempt
	senderLink           stream.SenderLink
}

type PairedImport struct {
	importAttemptReceipt ImportAttempt
	receiverLink         stream.ReceiverLink
}

// Pair exchanges readiness once per session. No journal or capacity
// locks cross the network wait. An interrupted exchange leaves both
// durable obligations in place until independently reconciled.
func (e ExportAttempt) Pair(ctx context.Context) (PairedExport, error) {
	var none PairedExport
	if _, err := e.Current(); err != nil {
		return none, err
	}
	v := e.sending
	link, err := stream.PairExport(ctx, v.channel, v.settlement.retentions.migrationAuthority)
	if err != nil {
		return none, err
	}
	paired := PairedExport{exportAttemptReceipt: e, senderLink: link}
	if _, err := paired.Current(); err != nil {
		_ = v.channel.Close()
		return none, err
	}
	if ctx.Err() != nil {
		_ = v.channel.Close()
		return none, stream.ErrPair
	}
	return paired, nil
}

func (i ImportAttempt) Pair(ctx context.Context) (PairedImport, error) {
	var none PairedImport
	if _, err := i.Current(); err != nil {
		return none, err
	}
	v := i.pulling
	link, err := stream.PairImport(ctx, v.channel, v.store.migrationAuthority)
	if err != nil {
		return none, err
	}
	paired := PairedImport{importAttemptReceipt: i, receiverLink: link}
	if _, err := paired.Current(); err != nil {
		_ = v.channel.Close()
		return none, err
	}
	if ctx.Err() != nil {
		_ = v.channel.Close()
		return none, stream.ErrPair
	}
	return paired, nil
}

func (p PairedExport) Current() (migration.Transfer, error) {
	e := p.exportAttemptReceipt
	if e.sending == nil || !p.senderLink.Matches(e.sending.channel) {
		return migration.Transfer{}, ErrTransferConflict
	}
	return e.Current()
}

func (p PairedImport) Current() (migration.Transfer, error) {
	i := p.importAttemptReceipt
	if i.pulling == nil || !p.receiverLink.Matches(i.pulling.channel) {
		return migration.Transfer{}, ErrTransferConflict
	}
	return i.Current()
}
