package shared

import (
	"context"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

// CommitPrivateImport joins a separately signed drain to the original
// comparison. Only the storage owner captured at receipt time can lend
// the pins. Acquire them before entering the journal, release them on
// every return and repeat the entire inspection on an exact replay.
func (s *RetentionStore) CommitPrivateImport(ctx context.Context, d DrainedImport, c ComparedStage) error {
	if err := checkClaimContext(ctx); err != nil {
		return err
	}
	v := d.drainedReceipt
	if s == nil || v.receiptStore != s || c.holdReceipt == nil ||
		v.receiptComparison == (worker.Comparison{}) || c.localComparison != v.receiptComparison ||
		c.comparedLayout.ProjectID != v.receiptMember.ProjectID || c.comparedLayout.Durable != v.receiptDurable {
		return ErrTransferConflict
	}
	if err := func() error {
		release, err := c.holdReceipt(ctx)
		if release != nil {
			defer release()
		}
		if err != nil {
			return err
		}
		if release == nil {
			return ErrTransferConflict
		}
		return s.recordPrivateImport(inspectedImport{inspectedDrain: d, inspectionContext: ctx})
	}(); err != nil {
		return err
	}
	// A caller can lose the acknowledgment during storage teardown.
	// The committed row remains available to an exact, fresh retry.
	return checkClaimContext(ctx)
}

// An inspectedImport lives inside the storage owner's pin bracket. Only
// that owner can establish that the same private allocation is still
// present. Never reconstruct this value from the checkpoint on restart.
type inspectedImport struct {
	inspectedDrain    DrainedImport
	inspectionContext context.Context
}

// recordPrivateImport is the journal half of receipt commit. Storage
// inspection must finish before entering the transaction. The owner
// keeps both original files pinned until this call returns.
func (s *RetentionStore) recordPrivateImport(i inspectedImport) error {
	v := i.inspectedDrain.drainedReceipt
	if s == nil || v.receiptStore != s || v.receiptScope.Validate() != nil {
		return ErrTransferConflict
	}
	ctx := i.inspectionContext
	if err := checkClaimContext(ctx); err != nil {
		return err
	}
	err := s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		r, err := s.receiptOwner(tx, v)
		if err != nil {
			return nil, err
		}
		next, err := r.recordMember(v)
		if err != nil {
			return nil, err
		}
		// Waiting for the writer and reading the booking can outlast
		// the inspection. Roll back before publishing either row.
		if err := checkClaimContext(ctx); err != nil {
			return nil, err
		}
		return next, nil
	})
	if err != nil {
		return err
	}
	// A canceled caller may have lost the acknowledgment. Replaying
	// still requires another inspection and an exact journal match.
	return checkClaimContext(ctx)
}

// The authenticated booking and epoch rederive the whole transfer,
// including the protected source, layout and ordinal. The sink checks
// the previous dirty checksum and preserves every earlier member.
func (r *destinationRecord) recordMember(v PrivateImportReceipt) (*destinationRecord, error) {
	e := r.importCheckpoint
	if e.Reading != (readerHold{}) {
		return nil, ErrTransferBusy
	}
	t, err := r.describedImport(e.Volume, e.Epoch)
	if err != nil || t != v.receiptScope || v.receiptMember.Epoch != e.Epoch ||
		!validImportProject(v.receiptMember.ProjectID) {
		return nil, ErrTransferConflict
	}
	if err := v.receiptDomain.requireDomain(e.DomainSHA256, nil); err != nil {
		return nil, err
	}
	p := r.Received
	if p != nil && p.Durable != v.receiptDurable {
		return nil, ErrTransferConflict
	}
	switch e.Phase {
	case workerReceived:
		if p == nil || len(p.Members) != t.Volume || p.Members[t.Volume-1] != v.receiptMember {
			return nil, ErrTransferConflict
		}
		return nil, nil
	case workerDirty:
		if !r.nextInstance(t.Volume) {
			return nil, ErrTransferConflict
		}
	default:
		return nil, ErrTransferConflict
	}
	if p == nil {
		p = &receivedPrefix{Durable: v.receiptDurable}
		r.Received = p
	}
	p.Members = append(p.Members, v.receiptMember)
	r.importCheckpoint.Phase = workerReceived
	// The locked read already validated the persisted prefix. An
	// invalid extension conflicts with that prefix. Keep corruption
	// errors from the original read distinct from refused evidence.
	if err := r.validateReceived(); err != nil {
		return nil, ErrTransferConflict
	}
	return r, nil
}
