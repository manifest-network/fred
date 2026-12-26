package worker

import (
	"crypto/sha256"
	"os"

	"golang.org/x/sys/unix"
)

// ReleasePins are trusted local configuration. Provision the two runtime
// digests independently for this kernel and reserve the service account.
// A release never grants a transfer, a source pin or an import stage.
type ReleasePins struct {
	LoaderSHA256   [sha256.Size]byte
	SenderSHA256   [sha256.Size]byte
	ReceiverSHA256 [sha256.Size]byte
	ServiceUID     uint32
	ServiceGID     uint32
}

type domainRelease struct {
	releaseRoot *os.File
	releasePins ReleasePins
}

// BindRelease returns a new assignment. Existing claims, including those
// on an unconfigured domain, cannot acquire or change their release.
// Retain a read-only, close-on-exec directory for the assignment. On
// rotation, stop admitting users of every assignment sharing that file
// and drain all their WithIdle calls before closing it. Keep FD_CLOEXEC
// set throughout. Each use still verifies the loader and runtime bytes.
func (d Domain) BindRelease(dir *os.File, pins ReleasePins) (Domain, error) {
	if d.assigned == nil || d.assigned.boundRelease != nil || dir == nil ||
		pins.LoaderSHA256 == pins.SenderSHA256 || pins.LoaderSHA256 == pins.ReceiverSHA256 ||
		pins.SenderSHA256 == pins.ReceiverSHA256 {
		return Domain{}, errIsolation
	}
	release := domainRelease{releaseRoot: dir, releasePins: pins}
	if _, err := release.installFor(stoppedTree); err != nil {
		return Domain{}, err
	}
	if _, err := release.installFor(stagedTree); err != nil {
		return Domain{}, err
	}
	root, err := readReference(dir)
	if err != nil || !trustedReleaseRoot(root) {
		return Domain{}, errIsolation
	}
	assigned := *d.assigned
	assigned.boundRelease = &release
	return Domain{assigned: &assigned}, nil
}

func trustedReleaseRoot(root unix.Stat_t) bool {
	return root.Uid == 0 && root.Mode&unix.S_IFMT == unix.S_IFDIR && root.Mode&0022 == 0
}

func (r domainRelease) installFor(role treeSide) (loaderInstall, error) {
	pins := r.releasePins
	var digest [sha256.Size]byte
	switch role {
	case stoppedTree:
		digest = pins.SenderSHA256
	case stagedTree:
		digest = pins.ReceiverSHA256
	default:
		return loaderInstall{}, errIsolation
	}
	result := loaderInstall{
		releaseDir:     r.releaseRoot,
		staticRelease:  loaderRelease{loaderSHA256: pins.LoaderSHA256},
		qualifiedImage: runtimeTarget{imageRole: role, imageDigest: digest},
		serviceUID:     pins.ServiceUID, serviceGID: pins.ServiceGID,
	}
	if !result.installedFor(role) {
		return loaderInstall{}, errIsolation
	}
	return result, nil
}

// Resolve configuration only through the original lock. Another opening
// can have the same group stamp but different trusted binaries.
func (v LaunchClaim) releaseFor(role treeSide) (loaderInstall, error) {
	var none loaderInstall
	b := v.claimBinding
	if b == nil || b.claimLease == nil {
		return none, errIsolation
	}
	return b.claimLease.lockedRelease(role)
}

func (l *lease) lockedRelease(role treeSide) (loaderInstall, error) {
	var none loaderInstall
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closing || l.directory == nil || leaseContextError(l.ctx) != nil ||
		l.owner == nil || l.owner.boundRelease == nil {
		return none, errIsolation
	}
	// Selection reads immutable configuration only. Opening the release
	// and verifying its contents happen after this lock is released.
	return l.owner.boundRelease.installFor(role)
}
