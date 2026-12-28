package shared

import (
	"encoding/json"
	"errors"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

// The observations below perform no admission. A worker must consume a
// fresh epoch under the same custody locks, including all these checks.
var ErrTransferConflict = errors.New("migration transfer does not match current custody")

// ObserveExportSource describes the exact protected row for the provider
// to name in its two signed grants. Never expose a release, callback or
// host path as the identity of a transfer.
func (s *CloseSettlement) ObserveExportSource(pin RetainedSourcePin, target migration.Target) (migration.ProtectedSource, error) {
	if !s.valid() || pin.issuer != s.retentions || pin.Fence() == 0 {
		return migration.ProtectedSource{}, ErrTransferConflict
	}
	unlock := s.lockMigrationSource(pin.sourceClaim.Request.Intent.SourceLease)
	defer unlock()
	source, _, err := s.currentExportLocked(pin, target)
	return source, err
}

// InspectExport checks the provider's request on A. The digest of the
// actual Docker layout and its exact ordinal must still be checked by the
// adapter. A DTO returned here does not authorize filesystem access.
func (s *CloseSettlement) InspectExport(pin RetainedSourcePin, target migration.Target, grant migration.ExportGrant) (migration.Transfer, error) {
	var none migration.Transfer
	if !s.valid() || pin.issuer != s.retentions || pin.Fence() == 0 {
		return none, ErrTransferConflict
	}
	if _, err := s.retentions.migrationAuthority.Export(grant); err != nil {
		return none, err
	}
	unlock := s.lockMigrationSource(pin.sourceClaim.Request.Intent.SourceLease)
	defer unlock()
	source, volumes, err := s.currentExportLocked(pin, target)
	if err != nil {
		return none, err
	}
	transfer, err := s.retentions.migrationAuthority.Export(grant)
	if err != nil {
		return none, err
	}
	if err := pin.checkExportScope(source, volumes, transfer); err != nil {
		return none, err
	}
	if err := s.retentions.view(func(tx *bolt.Tx) error {
		current, err := pin.exportOwner(tx)
		if err != nil {
			return err
		}
		return current.exportCheckpoint.next(transfer)
	}); err != nil {
		return none, err
	}
	return transfer, nil
}

func (pin RetainedSourcePin) checkExportScope(source migration.ProtectedSource, volumes int, transfer migration.Transfer) error {
	if transfer.Source != source || transfer.Volume > volumes ||
		(pin.sourceClaim.RunningFence != 0 && pin.stopBinding.DestinationFence != transfer.DestinationFence) {
		return ErrTransferConflict
	}
	return nil
}

func (s *CloseSettlement) currentExportLocked(pin RetainedSourcePin, target migration.Target) (migration.ProtectedSource, int, error) {
	var none migration.ProtectedSource
	record := pin.sourceClaim
	i := record.Request.Intent
	row, err := s.retentions.PinnedSource(pin)
	if err != nil {
		return none, 0, err
	}
	if err := checkTransferTarget(i, row, target); err != nil {
		return none, 0, err
	}
	n := len(row.RetainedVolumeNames)
	if record.RunningFence != 0 {
		receipt, err := s.requireArmedReceipt(pin.stopBinding)
		if err != nil {
			return none, 0, err
		}
		var stopped migration.StoppedSource
		err = s.retentions.view(func(tx *bolt.Tx) error {
			current, exact, err := receipt.stoppedRecord(tx)
			if err != nil {
				return err
			}
			if current.pinIdentity() != record {
				return ErrTransferConflict
			}
			stopped = exact
			return nil
		})
		if err != nil {
			return none, 0, err
		}
		protected, err := stopped.Protected()
		return protected, n, err
	}
	receipts, err := s.callbacks.LookupClosedLeaseReceipts([]string{i.SourceLease})
	if err != nil {
		return none, 0, err
	}
	if len(receipts) != 1 || !receipts[0].Valid() || receipts[0].CleanupOnly() ||
		receipts[0].Backend() != i.Source.Backend || receipts[0].BackendStorageID().String() != i.Source.StorageID ||
		receipts[0].Tenant() != i.Tenant || receipts[0].ProviderUUID() != i.ProviderUUID || receipts[0].LeaseUUID() != i.SourceLease {
		return none, 0, ErrTransferConflict
	}
	_, _, found, err := s.releases.claimForClose(i.SourceLease)
	if err != nil {
		return none, 0, err
	}
	if found || pin.stopBinding != (migration.CloseBinding{}) {
		return none, 0, ErrTransferConflict
	}
	if err := s.retentions.view(func(tx *bolt.Tx) error {
		return record.requireOriginalReceipt(tx, receipts[0])
	}); err != nil {
		return none, 0, err
	}
	protected, err := record.Request.Protected(record.Fence, record.ProtectedSHA256)
	return protected, n, err
}

// Check the source's immutable sizing instead of resolving an old SKU on
// the destination. Item order is signed. The service mapping and instance
// counts must survive a tier change even if the two orders differ.
func checkTransferTarget(i migration.Intent, row RetentionEntry, target migration.Target) error {
	hash, err := target.Digest()
	if err != nil || hash != i.IntentSHA256 {
		return ErrTransferConflict
	}
	profiles, err := json.Marshal(row.ResourceProfiles)
	if err != nil || len(row.ResourceProfiles) == 0 || sourceDigest(profiles) != target.SourceProfilesSHA256 {
		return ErrTransferConflict
	}
	return checkTransferShape(row.Items, target.Items)
}

// Service order and tiers may differ, but every positive instance count
// has to match exactly. Consuming a name also rejects repeated services.
func checkTransferShape(source, target []backend.LeaseItem) error {
	if len(source) != len(target) {
		return ErrTransferConflict
	}
	if _, err := backend.ValidateOperationQuantities(target); err != nil {
		return ErrTransferConflict
	}
	shape := make(map[string]int, len(target))
	for _, item := range target {
		shape[item.ServiceName] = item.Quantity
	}
	for _, item := range source {
		if item.Quantity <= 0 || shape[item.ServiceName] != item.Quantity {
			return ErrTransferConflict
		}
		delete(shape, item.ServiceName)
	}
	return nil
}

// Only a receipt for a retained origin or a fully bound running source
// may reach the import check. Capacity alone is insufficient.
func (s *RetentionStore) InspectRetainedImport(receipt DestinationReservation, grant migration.ImportGrant) (migration.Transfer, error) {
	record, err := s.heldDestination(receipt.issuer, receipt.bookingKey, receipt.bookingFence)
	if err != nil {
		return migration.Transfer{}, err
	}
	if record.Phase != destinationHeld {
		return migration.Transfer{}, ErrTransferConflict
	}
	return s.inspectImport(record, grant)
}

func (s *RetentionStore) InspectBoundImport(receipt BoundDestination, grant migration.ImportGrant) (migration.Transfer, error) {
	r := receipt.boundReservation
	record, err := s.heldDestination(r.issuer, r.liveBookingKey, r.liveBookingFence)
	if err != nil {
		return migration.Transfer{}, err
	}
	stop, err := record.stopped()
	if err != nil || stop != receipt.boundCohort {
		return migration.Transfer{}, ErrTransferConflict
	}
	return s.inspectImport(record, grant)
}

func (s *RetentionStore) inspectImport(record *destinationRecord, grant migration.ImportGrant) (migration.Transfer, error) {
	var none migration.Transfer
	scope, err := s.migrationAuthority.Import(grant)
	if err != nil {
		return none, err
	}
	if err := record.checkImportInstance(scope); err != nil {
		return none, err
	}
	if err := record.importCheckpoint.next(scope); err != nil {
		return none, err
	}
	return scope, nil
}

func (record *destinationRecord) checkImportScope(scope migration.Transfer) error {
	count, err := backend.ValidateOperationQuantities(record.Booking.Target.Items)
	if err != nil || record.Fence != scope.DestinationFence || scope.Volume > count {
		return ErrTransferConflict
	}
	source, err := record.importSource(scope.Source.SourceFence, scope.Source.RowSHA256)
	if err != nil || scope.Source != source {
		return ErrTransferConflict
	}
	return nil
}

// ValidateTransfer checks descriptions only. The exact source and
// destination owners must independently confirm their live claims at
// admission. The row hash covers the same versioned representation A
// recorded, including metadata outside the Docker layout.
func (q DestinationQuote) ValidateTransfer(source migration.ProtectedSource, row RetentionEntry, target migration.Target) error {
	i := source.Intent
	if source.Validate() != nil || row.Status != RetentionStatusMigrating || row.MigrationKey != i.Key() ||
		row.ProviderUUID != i.ProviderUUID || row.Tenant != i.Tenant || row.Generation != source.Generation ||
		row.NewLeaseUUID != "" || !row.RestoringSince.IsZero() || !row.ReapingSince.IsZero() ||
		len(row.RetainedVolumeNames) == 0 || len(row.RetainedVolumeNames) > backend.MaxOperationQuantity ||
		validateAuthoritativeRetentionIdentity([]byte(i.SourceLease), &row) != nil ||
		validateRetentionSourceAuthorityForBinding(&row) != nil || validateRetentionEntryResourceProfiles(&row) != nil ||
		checkTransferTarget(i, row, target) != nil {
		return ErrTransferConflict
	}
	encoded, err := marshalRetentionEntry(row)
	if err != nil || len(encoded) > maxAuthoritativeRecordBytes || sourceDigest(encoded) != source.RowSHA256 {
		return ErrTransferConflict
	}
	hash, err := q.Digest()
	if err != nil || hash != target.DestinationQuoteSHA256 || q.PolicyRevision != target.PolicyRevision {
		return ErrTransferConflict
	}
	if _, err := q.charge(target.Items); err != nil {
		return ErrTransferConflict
	}
	return nil
}
