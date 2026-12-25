package shared

import (
	"context"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// ReconcileExportWorker drains one claimed sender, including after a
// process restart. The provider names the attempt. Only the assigned
// group can establish vacancy. Success leaves the source pin in place
// and says nothing about the destination or the success of the copy.
func (s *CloseSettlement) ReconcileExportWorker(ctx context.Context, pin RetainedSourcePin, target migration.Target,
	cmd migration.DrainExport, group worker.Domain, device worker.Device) error {
	if err := checkClaimContext(ctx); err != nil {
		return err
	}
	if _, bounded := ctx.Deadline(); !bounded || !s.valid() || pin.issuer != s.retentions || pin.Fence() == 0 {
		return ErrTransferConflict
	}
	scope, err := s.retentions.migrationAuthority.DrainExport(cmd)
	if err != nil {
		return err
	}
	if scope.Source.Intent != pin.sourceClaim.Request.Intent {
		return ErrTransferConflict
	}
	// Acquire the kernel lock before the source command lock. Re-read
	// the exact claim and signed command in the journal transaction.
	err = withinWorkerDomain(ctx, group, scope.Source.Intent.Source, device, func(g workerGuard) error {
		return g.drainExport(s, pin, target, cmd)
	})
	// A late cancellation can hide an already durable drain. Retry the
	// same epoch with a fresh command and the original vacant group.
	if stopped := checkClaimContext(ctx); stopped != nil {
		return stopped
	}
	if err != nil {
		return err
	}
	_, err = s.retentions.migrationAuthority.DrainExport(cmd)
	return err
}
