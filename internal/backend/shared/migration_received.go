package shared

import (
	"encoding/json"
	"math"
	"slices"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

// Distinguish a verified instance from an independently reclaimed
// attempt. Neither phase authorizes an abort of previously received
// volumes. Only imports can ever hold these checkpoints.
const (
	workerReceived      workerPhase      = "received"
	workerCleared       workerPhase      = "cleared"
	destinationReceived destinationPhase = "good"
	destinationCleared  destinationPhase = "gone"
)

// Ordered, one-based by position. Reconstruct each exact transfer from
// the frozen set and its own epoch. These observations are not evidence
// of current physical ownership and cannot authorize an effect.
type receivedPrefix struct {
	Durable        int              `json:"durable"`
	Members        []receivedMember `json:"members"`
	ReaderRevision uint64           `json:"reader_revision,omitempty"`
}

type receivedMember struct {
	Epoch       uint64 `json:"epoch"`
	ProjectID   uint32 `json:"project_id"`
	RootInode   uint64 `json:"root_inode"`
	MarkerInode uint64 `json:"marker_inode"`
	TreeSHA256  string `json:"tree_sha256"`
}

// XFS import allocation and quota checks exclude both sentinels.
// Apply the same boundary when admitting a stage and replaying the journal.
func validImportProject(id uint32) bool {
	return id != 0 && id != math.MaxUint32
}

func (p *receivedPrefix) sameMembers(other *receivedPrefix) bool {
	if p == nil || other == nil {
		return p == other
	}
	return p.Durable == other.Durable && p.ReaderRevision == other.ReaderRevision && slices.Equal(p.Members, other.Members)
}

// The temporary receipt must not name a project or inode that already
// belongs to a committed member, even across directory and marker roles.
func (p *receivedPrefix) distinctStage(project uint32, root, marker uint64) bool {
	if !validImportProject(project) || root == 0 || marker == 0 || root == marker {
		return false
	}
	if p == nil {
		return true
	}
	for _, m := range p.Members {
		if project == m.ProjectID || root == m.RootInode || root == m.MarkerInode ||
			marker == m.RootInode || marker == m.MarkerInode {
			return false
		}
	}
	return true
}

// The exact durable count is known after independent layout verification.
// Reservation still prepays the larger service count at admission.
func (p *receivedPrefix) encodedSize() (int, error) {
	if p == nil {
		return 0, nil
	}
	body, err := json.Marshal(p)
	if err != nil {
		return 0, err
	}
	return len(body) + len(`,"received":`), nil
}

func (r *destinationRecord) nextInstance(volume int) bool {
	p := r.Received
	if p == nil {
		return volume == 1
	}
	return volume == len(p.Members)+1 && volume <= p.Durable
}

// No worker may skip a volume, repeat a verified one or start after
// the complete set. Retirement of an unseen grant remains possible.
func (r *destinationRecord) checkImportInstance(scope migration.Transfer) error {
	if err := r.checkImportScope(scope); err != nil {
		return err
	}
	if !r.nextInstance(scope.Volume) {
		return ErrTransferConflict
	}
	return nil
}

func (r *destinationRecord) validateReceived() error {
	p, e := r.Received, r.importCheckpoint
	if !r.validReaderRevision() {
		return errInvalidCheckpoint
	}
	if p != nil {
		if r.Booking == nil || r.Booking.ImportSet == nil || e.Epoch == 0 {
			return errInvalidCheckpoint
		}
		count, err := backend.ValidateOperationQuantities(r.Booking.Target.Items)
		if err != nil || p.Durable > count || len(p.Members) == 0 || len(p.Members) > p.Durable {
			return errInvalidCheckpoint
		}
		projects := make(map[uint32]bool, len(p.Members))
		inodes := make(map[uint64]bool, 2*len(p.Members))
		var previous uint64
		for _, m := range p.Members {
			if m.Epoch <= previous || m.Epoch > e.Epoch || !validImportProject(m.ProjectID) || projects[m.ProjectID] ||
				m.RootInode == 0 || m.MarkerInode == 0 || m.MarkerInode == m.RootInode ||
				inodes[m.RootInode] || inodes[m.MarkerInode] || !validCheckpointDigest(m.TreeSHA256) {
				return errInvalidCheckpoint
			}
			projects[m.ProjectID] = true
			inodes[m.RootInode], inodes[m.MarkerInode] = true, true
			previous = m.Epoch
		}
		if e.Phase == workerReceived && previous == e.Epoch && e.Volume == len(p.Members) {
			return nil
		}
		if previous >= e.Epoch {
			return errInvalidCheckpoint
		}
	}
	if e.Phase == workerReceived || (e.Phase != workerUnused && !r.nextInstance(e.Volume)) {
		return errInvalidCheckpoint
	}
	return nil
}

// At the transaction sink, compare the previous durable value, not an
// alias of the in-memory slice. Ordinary retirement, drain, retry and
// cancellation can never shrink or rewrite a verified prefix. A new
// entry requires the exact dirty predecessor. writeEpoch separately
// compares every field of that predecessor, including its checksum.
func (r destinationRecord) preserveReceived(before *destinationRecord) error {
	after := r.Received
	if before == nil || before.Received == nil {
		if after == nil {
			return nil
		}
		if before == nil || len(after.Members) != 1 || after.ReaderRevision != 0 {
			return errInvalidCheckpoint
		}
	} else {
		prior := before.Received
		if !r.active() || after == nil {
			return ErrTransferBusy
		}
		n := len(prior.Members)
		if prior.ReaderRevision != after.ReaderRevision || prior.Durable != after.Durable || len(after.Members) < n || !slices.Equal(prior.Members, after.Members[:n]) {
			return errInvalidCheckpoint
		}
		if len(after.Members) == n {
			return nil
		}
		if len(after.Members) != n+1 {
			return errInvalidCheckpoint
		}
	}
	if before.importCheckpoint.Phase != workerDirty || r.importCheckpoint.Phase != workerReceived {
		return errInvalidCheckpoint
	}
	return nil
}
