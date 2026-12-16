package shared

import "github.com/manifest-network/fred/internal/migration"

// The role journal holds a digest of the entire set. Retain just enough
// of the signed scope to rederive an exact transfer after restart. The
// origin, intent, generation and B's fence come from the owner itself.
// This is an observation, never a grant to access or release a stage.
type importSetBinding struct {
	SourceFence  uint64 `json:"source_fence"`
	RowSHA256    string `json:"row_sha256"`
	LayoutSHA256 string `json:"layout_sha256"`
}

func (r *destinationRecord) importSource(fence uint64, row string) (migration.ProtectedSource, error) {
	var none migration.ProtectedSource
	switch r.Phase {
	case destinationHeld:
		if r.Source != nil {
			return r.Source.Protected(fence, row)
		}
	case destinationBound:
		stopped, err := r.stopped()
		if err != nil {
			return none, err
		}
		if stopped.RetentionFence == fence && stopped.RowSHA256 == row {
			return stopped.Protected()
		}
	}
	return none, ErrTransferConflict
}

// Called only after authenticating the first admission or retirement,
// and advancing the matching checkpoint under the booking lock.
func (r *destinationRecord) bindImportSet(t migration.Transfer) (*destinationRecord, error) {
	set := importSetBinding{SourceFence: t.Source.SourceFence, RowSHA256: t.Source.RowSHA256, LayoutSHA256: t.LayoutSHA256}
	if old := r.Booking.ImportSet; old == nil {
		r.Booking.ImportSet = &set
	} else if *old != set {
		return nil, ErrTransferConflict
	}
	return r, nil
}

func (r *destinationRecord) describedImport(volume int, epoch uint64) (migration.Transfer, error) {
	var none migration.Transfer
	if r.Booking == nil || r.Booking.ImportSet == nil {
		return none, errInvalidCheckpoint
	}
	set := r.Booking.ImportSet
	source, err := r.importSource(set.SourceFence, set.RowSHA256)
	if err != nil {
		return none, errInvalidCheckpoint
	}
	t := migration.Transfer{
		Source: source, DestinationFence: r.Fence, LayoutSHA256: set.LayoutSHA256,
		Volume: volume, Epoch: epoch,
	}
	digest, err := transferSet(t)
	if err != nil || digest != r.importCheckpoint.SetSHA256 || r.checkImportScope(t) != nil {
		return none, errInvalidCheckpoint
	}
	return t, nil
}

func (r *destinationRecord) validateImportSet() error {
	e := r.importCheckpoint
	if e.Epoch == 0 {
		if r.Booking.ImportSet != nil {
			return errInvalidCheckpoint
		}
		return nil
	}
	_, err := r.describedImport(e.Volume, e.Epoch)
	return err
}
