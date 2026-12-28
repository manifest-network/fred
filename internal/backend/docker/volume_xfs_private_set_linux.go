package docker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/util"
)

// Keep the selected volume and its expected physical identity together.
type privateImportMember struct {
	sealInstance plannedInstance
	sealIdentity importIdentity
}

// The complete prefix excludes another writer through the import
// journal. Keep the startup layout gate, original XFS mount and every
// physical reservation until the journal owner returns. Unrelated
// launches can still reserve their own volumes. Only one private pair
// needs to be open at a time, including during the final inspection.
type privateImportSet struct {
	sealInspection *recordedStorage
	sealPlan       transferPlan
	sealAccess     *volumeAccessCoordinator
	sealSettlement *shared.CloseSettlement
	sealWriters    func(context.Context) ([]ContainerInfo, error)

	releaseLayout func()
	sealParent    *os.File
	sealRoots     *reservedVolumeSet
	sealMembers   []privateImportMember
	sealCompared  int
}

func (p importPreparer) sealRecordedSet(ctx context.Context, target plannedReader) (shared.PrivateImportSeal, error) {
	var none, result shared.PrivateImportSeal
	if p.sealPrivate == nil {
		return none, errImportSetup
	}
	err := p.withRecordedReader(ctx, func(work context.Context, v *recordedStorage) error {
		var err error
		// Classify a missing reply before the lifetime postcheck. Shutdown
		// cannot turn a possibly committed write into a known refusal.
		result, err = privateSealReply(p.sealPrivate(work, v, target))
		// The linked context wakes every wait, including the namespace
		// gate, root reservations, Docker and the journal. Only the
		// original owners can distinguish shutdown from caller loss.
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			if ownerErr := v.stillLocal(work); ownerErr != nil {
				if errors.Is(err, shared.ErrImportSealUnknown) {
					return errors.Join(shared.ErrImportSealUnknown, ownerErr)
				}
				return ownerErr
			}
		}
		return err
	})
	return privateSealReply(result, err)
}

// At either return boundary a seal accompanied by a cleanup error must
// be recovered from the journal. Never expose it as a usable answer.
func privateSealReply(result shared.PrivateImportSeal, err error) (shared.PrivateImportSeal, error) {
	var none shared.PrivateImportSeal
	if err == nil {
		if result == none {
			return none, shared.ErrImportSealUnknown
		}
		return result, nil
	}
	if result != none && !errors.Is(err, shared.ErrImportSealUnknown) {
		err = errors.Join(shared.ErrImportSealUnknown, err)
	}
	return none, err
}

func (p *privateImportSet) releasePrivateSet() error {
	if p == nil {
		return nil
	}
	// The synchronous owner consumes the entire set, including a
	// partially acquired reservation. The outer defer may run again.
	held := *p
	*p = privateImportSet{}
	if held.releaseLayout != nil {
		defer held.releaseLayout()
	}
	held.sealRoots.release()
	if held.sealParent != nil {
		if err := held.sealParent.Close(); err != nil {
			return errImportSetup
		}
	}
	return nil
}

func (p *privateImportSet) checkPrivateOwner(ctx context.Context) error {
	v := p.sealInspection
	if err := v.stillLocal(ctx); err != nil {
		return err
	}
	if err := v.refreshBackend(ctx); err != nil {
		return err
	}
	if !v.stageManager.sameTransferMount(p.sealParent) {
		return errImportSetup
	}
	return v.stillLocal(ctx)
}

// Reserve the original journal inodes on the startup-scanned device
// before opening any private pair. Only a fresh inspection under those
// reservations can confirm that the current names still match.
func (p *privateImportSet) ReservePrivateSet(ctx context.Context, inventory shared.PrivateInventory) (check shared.PrivateReservationCheck, err error) {
	var none shared.PrivateReservationCheck
	count := inventory.PrivateCount()
	if p == nil || util.IsNilInterface(ctx) || count == 0 || p.sealAccess == nil || p.sealWriters == nil ||
		p.sealSettlement == nil || p.releaseLayout != nil {
		return none, errImportSetup
	}
	v := p.sealInspection
	if v == nil || v.stageManager == nil {
		return none, errImportSetup
	}
	x := v.stageManager
	if err := v.stillLocal(ctx); err != nil {
		return none, err
	}
	// The private names are outside every managed lease namespace.
	p.releaseLayout, err = p.sealAccess.retainNamespace(ctx, nil)
	if err != nil {
		return none, err
	}
	// Only a successful inspection transfers cleanup to the seal owner.
	// A panic can unwind with a nil named error.
	reserved := false
	defer func() {
		if !reserved {
			if closeErr := p.releasePrivateSet(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
	}()
	if err := v.refreshBackend(ctx); err != nil {
		return none, err
	}
	if err := v.stillLocal(ctx); err != nil {
		return none, err
	}
	p.sealParent, err = x.pinTransferParent()
	if err != nil {
		return none, errImportSetup
	}
	x.mu.Lock()
	data := x.scannedVolumeRoot
	x.mu.Unlock()
	if !data.Valid() || data.Device == 0 {
		return none, errImportSetup
	}
	p.sealMembers = make([]privateImportMember, count)
	for i := range count {
		if err := v.stillLocal(ctx); err != nil {
			return none, err
		}
		scope, facts, err := inventory.PrivateMember(i + 1)
		if err != nil {
			return none, err
		}
		selected, err := p.sealPlan.selectInstance(scope)
		if err != nil || scope.Volume != i+1 || selected.durableCount != count || facts.Durable != count {
			return none, shared.ErrTransferConflict
		}
		name, err := x.recordedImportName(selected)
		if err != nil || name.importID != facts.ProjectID {
			return none, errImportSetup
		}
		p.sealMembers[i] = privateImportMember{
			sealInstance: selected,
			sealIdentity: importIdentity{directoryName: name, directoryID: fsidentity.Identity{Device: data.Device, Inode: facts.RootInode}, importMarkerInode: facts.MarkerInode},
		}
	}
	roots, err := privateRootIDs(p.sealMembers)
	if err != nil {
		return none, err
	}
	p.sealRoots, err = p.sealAccess.reserve(ctx, roots)
	if err != nil {
		return none, err
	}
	check, err = p.inspectPrivateSet(ctx, inventory)
	reserved = err == nil
	return check, err
}

// The access coordinator intentionally coalesces aliases. A private
// prefix instead requires one physical reservation per journal member.
// Reject invalid mappings before waiting on another owner's roots.
func privateRootIDs(members []privateImportMember) ([]fsidentity.Identity, error) {
	if len(members) == 0 {
		return nil, errImportSetup
	}
	roots := make([]fsidentity.Identity, len(members))
	names := make(map[string]bool, len(members))
	device := members[0].sealIdentity.directoryID.Device
	var inodes volumetree.ProjectInodes
	for i, m := range members {
		id := m.sealIdentity
		name, root := id.directoryName.value(), id.directoryID
		if name == "" || names[name] || !root.Valid() || device == 0 || root.Device != device ||
			!inodes.Add(root.Inode, id.importMarkerInode) {
			return nil, errImportSetup
		}
		names[name] = true
		roots[i] = root
	}
	return roots, nil
}

func (p *privateImportSet) ComparePrivateMember(ctx context.Context, r shared.RecordedReader) (shared.RecordedComparison, error) {
	var none shared.RecordedComparison
	if !p.hasPrivateSet() || p.sealCompared >= len(p.sealMembers) || util.IsNilInterface(ctx) {
		return none, errImportSetup
	}
	if err := p.checkPrivateOwner(ctx); err != nil {
		return none, err
	}
	v := p.sealInspection
	stage, err := v.selectRecordedStage(ctx, p.sealPlan, r.Observation())
	if err != nil {
		return none, err
	}
	if stage.stagePlan.instanceScope != p.sealMembers[p.sealCompared].sealInstance.instanceScope {
		return none, shared.ErrTransferConflict
	}
	proof, err := stage.inspectRecordedStage(ctx, &r)
	if err != nil {
		return none, err
	}
	if err := p.checkPrivateOwner(ctx); err != nil {
		return none, err
	}
	p.sealCompared++
	return proof, nil
}

func (p *privateImportSet) hasPrivateSet() bool {
	return p != nil && p.sealInspection != nil && p.sealAccess != nil && p.releaseLayout != nil && p.sealParent != nil &&
		p.sealRoots != nil && p.sealRoots.owner == p.sealAccess && p.sealRoots.lifetime != nil && !p.sealRoots.lifetime.released.Load() &&
		len(p.sealMembers) > 0 && len(p.sealMembers) == len(p.sealRoots.ids)
}

func (p *privateImportSet) CheckPrivateSet(ctx context.Context, inventory shared.PrivateInventory) (shared.PrivateReservationCheck, error) {
	var none shared.PrivateReservationCheck
	if !p.hasPrivateSet() || p.sealCompared != len(p.sealMembers) {
		return none, errImportSetup
	}
	return p.inspectPrivateSet(ctx, inventory)
}

func (p *privateImportSet) inspectPrivateSet(ctx context.Context, inventory shared.PrivateInventory) (shared.PrivateReservationCheck, error) {
	var none shared.PrivateReservationCheck
	if !p.hasPrivateSet() || util.IsNilInterface(ctx) || len(p.sealMembers) != inventory.PrivateCount() {
		return none, errImportSetup
	}
	if err := p.checkPrivateOwner(ctx); err != nil {
		return none, err
	}
	x := p.sealInspection.stageManager
	x.mu.Lock()
	data, mount := x.scannedVolumeRoot, x.scannedVolumeMount
	x.mu.Unlock()
	if !data.Valid() || mount == 0 || !x.sameTransferMount(p.sealParent) {
		return none, errImportSetup
	}
	roots := make([]fsidentity.Identity, len(p.sealMembers))
	w := writerInventory{rootsByName: make(map[string]retainedWriterRoot, len(roots)), lease: p.sealMembers[0].sealInstance.instanceScope.Source.Intent.SourceLease, dataDevice: data.Device, dataMount: mount}
	for i, member := range p.sealMembers {
		id := member.sealIdentity
		if p.sealRoots.entries[id.directoryID] == nil || id.directoryID.Device != data.Device {
			return none, errImportSetup
		}
		roots[i] = id.directoryID
		name := id.directoryName.value()
		path := filepath.Join(x.dataPath, name)
		w.rootsByName[name] = retainedWriterRoot{retainedPath: path, canonicalPath: path, physicalRoot: id.directoryID}
	}
	if len(w.rootsByName) != len(roots) {
		return none, errImportSetup
	}
	return p.sealSettlement.CheckPrivateReservations(ctx, inventory, roots, func() error {
		if err := p.excludePrivateMounts(ctx, w); err != nil {
			return err
		}
		return p.inspectPrivateRoots(ctx)
	})
}

func (p *privateImportSet) inspectPrivateRoots(ctx context.Context) error {
	// Revisit every earlier quota and marker after the last reader.
	// Only a bounded worker may walk below these private directories.
	x := p.sealInspection.stageManager
	for _, member := range p.sealMembers {
		selected := member.sealInstance
		if err := p.checkPrivateOwner(ctx); err != nil {
			return err
		}
		if err := withImportFiles(func(files *importFiles) error {
			id, err := x.openRecordedPair(ctx, selected, files)
			if err != nil {
				return err
			}
			if id != member.sealIdentity || p.sealRoots.entries[id.directoryID] == nil {
				return errImportSetup
			}
			return x.inspectImportObjects(ctx, selected, id, files, importDelivered)
		}); err != nil {
			return err
		}
	}
	return p.checkPrivateOwner(ctx)
}

// Even a read-only exposure of a private root is forbidden.
func (p *privateImportSet) excludePrivateMounts(ctx context.Context, w writerInventory) error {
	writers, err := p.sealWriters(ctx)
	if err != nil {
		if ownerErr := p.sealInspection.stillLocal(ctx); ownerErr != nil {
			return ownerErr
		}
		return errImportSetup
	}
	if err := p.checkPrivateOwner(ctx); err != nil {
		return err
	}
	// Do not change the listing owned by the Docker client. Refuse
	// direct paths before looking up even one tenant-controlled leaf.
	all := slices.Clone(writers)
	for i, written := range writers {
		all[i].Mounts = slices.Clone(written.Mounts)
		for j, m := range written.Mounts {
			if m.Type == "tmpfs" {
				continue
			}
			for _, root := range w.rootsByName {
				if root.writerOverlaps(m.Source) {
					return errImportSetup
				}
			}
			all[i].Mounts[j].ReadOnly = false
		}
	}
	return w.checkWriters(ctx, all)
}
