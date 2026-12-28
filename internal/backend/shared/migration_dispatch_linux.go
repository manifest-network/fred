package shared

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// SendRetained and ReceivePrivate are the storage adapters for one
// locally admitted instance. Neither adapter selects the peer, worker
// or command. Use the supplied session context or a shorter child for
// all storage waits. On return or panic dispatch cancels the context
// before the domain waits for any outstanding permit borrow.
type SendRetained func(context.Context, migration.Transfer, SendPermit) (PublishedSource, error)
type ReceivePrivate func(context.Context, migration.Transfer, ReceivePermit) (ComparedStage, error)

// RunSender holds the local group from the durable claim through the
// adapter's return. Success describes a local publication only. Even
// on failure, an issued claim stays charged for reconciliation.
func (p PairedExport) RunSender(ctx context.Context, d worker.Domain, device worker.Device, send SendRetained) error {
	if send == nil {
		return ErrTransferConflict
	}
	if err := checkClaimContext(ctx); err != nil {
		return err
	}
	t, err := p.Current()
	if err != nil {
		return err
	}
	v := p.exportAttemptReceipt.sending
	work, stop, err := p.senderLink.ExportContext(ctx, v.channel, v.settlement.retentions.migrationAuthority)
	if err != nil {
		return err
	}
	defer stop()
	local := t.Source.Intent.Source
	var until time.Time
	err = withinWorkerDomain(work, d, local, device, func(g workerGuard) error {
		// This defer runs before the domain joins its exclusive borrower.
		// The outer defer also covers failure to acquire the domain.
		defer stop()
		if err := checkClaimPair(ctx, work); err != nil {
			return err
		}
		l, err := g.claimExport(p)
		if err != nil {
			return err
		}
		if err := checkClaimPair(ctx, work); err != nil {
			return err
		}
		permit := l.sendPermit()
		pub, err := send(work, t, permit)
		if err != nil {
			return err
		}
		if pub.publishedFor == nil || pub.publishedFor != permit.sourcePermit.claimedExport {
			return ErrTransferConflict
		}
		return l.withExportOwner(p.senderLink, t, func(domain claimedWorkerDomain) error {
			if err := domain.requireDomain(g.checkWorker(local)); err != nil {
				return err
			}
			if err := p.senderLink.CheckExportRun(v.channel, t); err != nil {
				return err
			}
			until = pub.publishedUntil
			return checkAdapterReturn(work, until)
		})
	})
	if err != nil {
		return err
	}
	// Cleanup canceled the adapter context. The original caller,
	// retained deadline and bound session must survive the group join.
	if err := checkAdapterReturn(ctx, until); err != nil {
		return err
	}
	return p.senderLink.CheckExportRun(v.channel, t)
}

// PrivateImportReceipt is local evidence for one fully returned receiver.
// It carries no file, worker or session handle. Its store still owes an
// independent drain and a durable journal transaction. A receipt alone
// cannot release storage, advance the volume prefix or activate data.
type PrivateImportReceipt struct {
	receiptStore   *RetentionStore
	receiptScope   migration.Transfer
	receiptDomain  claimedWorkerDomain
	receiptDevice  worker.Device
	receiptDurable int
	receiptMember  receivedMember
	// Opaque identity of the worker observation, without open handles.
	receiptComparison worker.Comparison
}

// RunReceiver accepts only a comparison from the preparation issued
// inside this call. Withhold the receipt on any adapter, journal or
// worker error, including a failure after the adapter returns.
func (p PairedImport) RunReceiver(ctx context.Context, d worker.Domain, device worker.Device, receive ReceivePrivate) (PrivateImportReceipt, error) {
	var none, result PrivateImportReceipt
	if receive == nil {
		return none, ErrTransferConflict
	}
	if err := checkClaimContext(ctx); err != nil {
		return none, err
	}
	t, err := p.Current()
	if err != nil {
		return none, err
	}
	v := p.importAttemptReceipt.pulling
	work, stop, err := p.receiverLink.ImportContext(ctx, v.channel, v.store.migrationAuthority)
	if err != nil {
		return none, err
	}
	defer stop()
	local := t.Source.Intent.Destination
	var until time.Time
	err = withinWorkerDomain(work, d, local, device, func(g workerGuard) error {
		// This defer runs before the domain joins its exclusive borrower.
		// The outer defer also covers failure to acquire the domain.
		defer stop()
		if err := checkClaimPair(ctx, work); err != nil {
			return err
		}
		l, err := g.claimImport(p)
		if err != nil {
			return err
		}
		if err := checkClaimPair(ctx, work); err != nil {
			return err
		}
		permit := l.receivePermit()
		got, err := receive(work, t, permit)
		if err != nil {
			return err
		}
		if got.comparedSetup.completedSetup == nil || got.comparedSetup.completedSetup != permit.setupPermit.claimedImport {
			return ErrTransferConflict
		}
		i, err := l.afterSetup(got.comparedSetup)
		if err != nil {
			return err
		}
		layout := got.comparedLayout
		facts, err := got.localComparison.Facts(t)
		if err != nil || !layout.coversInstance(t, l.layoutLimit) || facts.Device == 0 ||
			facts.Device != unix.Mkdev(device.Major, device.Minor) ||
			facts.RootInode == 0 || facts.MarkerInode == 0 || facts.RootInode == facts.MarkerInode ||
			facts.TreeSHA256 == [sha256.Size]byte{} {
			return ErrTransferConflict
		}
		// Device numbers may change after a restart. Recovery must
		// establish the filesystem identity again under the local owner.
		member := receivedMember{
			Epoch: t.Epoch, ProjectID: layout.ProjectID,
			RootInode: facts.RootInode, MarkerInode: facts.MarkerInode,
			TreeSHA256: hex.EncodeToString(facts.TreeSHA256[:]),
		}
		return i.withImportOwner(p.receiverLink, t, func(domain claimedWorkerDomain) error {
			if err := domain.requireDomain(g.checkWorker(local)); err != nil {
				return err
			}
			if err := p.receiverLink.CheckImportRun(v.channel, t); err != nil {
				return err
			}
			until = got.comparedUntil
			if err := checkAdapterReturn(work, until); err != nil {
				return err
			}
			result = PrivateImportReceipt{
				receiptStore: v.store, receiptScope: t, receiptDomain: domain, receiptDevice: device,
				receiptDurable: layout.Durable, receiptMember: member,
				receiptComparison: got.localComparison,
			}
			return nil
		})
	})
	if err != nil {
		return none, err
	}
	// The caller can outlive the earlier storage or session deadline.
	// Neither check inside the journal covers the wait for domain release.
	if err := checkAdapterReturn(ctx, until); err != nil {
		return none, err
	}
	if err := p.receiverLink.CheckImportRun(v.channel, t); err != nil {
		return none, err
	}
	return result, nil
}

// A storage step may have had an earlier deadline. Its own context
// can already be canceled by cleanup after a successful postcheck.
func checkAdapterReturn(ctx context.Context, by time.Time) error {
	if err := checkClaimContext(ctx); err != nil {
		return err
	}
	return checkReturnDeadline(by)
}

func checkReturnDeadline(by time.Time) error {
	if by.IsZero() || !time.Now().Before(by) {
		return context.DeadlineExceeded
	}
	return nil
}
