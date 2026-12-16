package docker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/manifest-network/fred/internal/backend/shared"
)

// A protected close owns only the canonical instance names in its frozen
// topology. It cannot adopt a similarly prefixed orphan or a retained name.
func closeInstanceNames(claim shared.CloseIntentClaim) map[string]struct{} {
	names := make(map[string]struct{})
	for _, item := range claim.Items() {
		for i := range item.Quantity {
			names[canonicalVolumeName(claim.LeaseUUID(), item.ServiceName, i)] = struct{}{}
		}
	}
	return names
}

// The physical inventory must match the original persisted cohort across
// partial renames. Never infer a smaller set from a failed or partial retry.
func (b *Backend) retainProtectedVolumes(ctx context.Context, mutations *storageMutations, op *volumeOp, canonical, all []string) error {
	subject := mutations.closeSubject
	if !subject.ProtectedRetention() || op.owner != subject.LeaseUUID() {
		return shared.ErrRunningSourceConflict
	}
	claim := subject.Intent()
	allowed := closeInstanceNames(claim)
	consume := func(name string) bool {
		if _, ok := allowed[name]; !ok {
			return false
		}
		delete(allowed, name)
		return true
	}
	var move, reclaim, expected []string
	for _, name := range canonical {
		if !consume(name) {
			return shared.ErrRunningSourceConflict
		}
		parsed, err := parseManagedVolumeName(name)
		if err != nil {
			return err
		}
		verdict, err := b.volumes.PrecheckDestroy(parsed)
		if err != nil {
			return err
		}
		if verdict != destroyPrecheckNeedsLock {
			return shared.ErrRunningSourceConflict
		}
		if b.isWritablePathOnly(name) {
			reclaim = append(reclaim, name)
			continue
		}
		move = append(move, name)
		expected = append(expected, retainedName(name))
	}
	remaining := len(expected)
	prefix := retainedVolumePrefix + subject.LeaseUUID() + "-"
	for _, name := range all {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		if !consume(canonicalFromRetained(name)) {
			return shared.ErrRunningSourceConflict
		}
		expected = append(expected, name)
	}
	if len(expected) == 0 {
		return errors.New("protected close requires a durable source volume")
	}
	// A retained name must already belong to a prior committed record.
	// On a first pass record the entire set before any namespace mutation.
	if remaining == len(expected) {
		ok, err := b.closeSettlement.RecordRetention(claim, "", expected)
		if err != nil {
			return err
		}
		if !ok {
			return shared.ErrRunningSourceConflict
		}
	}
	frozen, err := b.closeSettlement.ProtectedVolumeNames(subject)
	if err != nil {
		return err
	}
	slices.Sort(frozen)
	slices.Sort(expected)
	if !slices.Equal(frozen, expected) {
		return shared.ErrRunningSourceConflict
	}
	for _, name := range move {
		if err := mutations.renameVolume(ctx, name, retainedName(name)); err != nil {
			return fmt.Errorf("retain protected volume %q: %w", name, err)
		}
	}
	for _, name := range reclaim {
		report := op.destroy(mutations, ctx, destroySiteDeprovisionDestroy, name)
		if err := errors.Join(report.failures()...); err != nil {
			return err
		}
		if report.leftOnDisk() {
			return shared.ErrRunningSourceConflict
		}
		retentionWritablePathReclaimedTotal.Inc()
	}
	return nil
}

// Re-check the current execution and the recorded cohort at the mutation
// boundary. No destructive fallback can consume a durable instance.
func (m *storageMutations) requireProtectedDestroy(id string) error {
	claim := m.closeSubject.Intent()
	if _, ok := closeInstanceNames(claim)[id]; !ok {
		return shared.ErrRunningSourceConflict
	}
	frozen, err := m.ops.backend.closeSettlement.ProtectedVolumeNames(m.closeSubject)
	if err != nil {
		return err
	}
	if slices.Contains(frozen, retainedName(id)) || !m.ops.backend.isWritablePathOnly(id) {
		return shared.ErrRunningSourceConflict
	}
	return nil
}

func (m *storageMutations) requireProtectedRename(from, to string) error {
	claim := m.closeSubject.Intent()
	if _, ok := closeInstanceNames(claim)[from]; !ok || to != retainedName(from) {
		return shared.ErrRunningSourceConflict
	}
	frozen, err := m.ops.backend.closeSettlement.ProtectedVolumeNames(m.closeSubject)
	if err != nil {
		return err
	}
	if !slices.Contains(frozen, to) {
		return shared.ErrRunningSourceConflict
	}
	return nil
}
