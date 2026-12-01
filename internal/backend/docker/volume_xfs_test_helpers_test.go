package docker

import (
	"context"
	"errors"
	"os"
	"sync"
)

// noQuotaRecord is the kernel read of a filesystem on which no project has
// usage or a limit.
func noQuotaRecord(context.Context, uint32) (bool, error) { return false, nil }

type xfsProjectAttributeReaderFunc func(*os.Root) (linuxFSXAttr, error)

func (read xfsProjectAttributeReaderFunc) ReadProjectAttributes(root *os.Root) (linuxFSXAttr, error) {
	return read(root)
}

func (xfsProjectAttributeReaderFunc) SetProjectID(*os.Root, uint32) error {
	return errors.New("unexpected project-ID write")
}

func (xfsProjectAttributeReaderFunc) DetachCondemnedAnchor(int, uint64) error {
	return errors.New("unexpected cut-anchor detach")
}

func (xfsProjectAttributeReaderFunc) DetachTombstoneRoot(*os.Root) error {
	return errors.New("unexpected tombstone-root detach")
}

type xfsProjectAttributeFuncs struct {
	read       func(*os.Root) (linuxFSXAttr, error)
	set        func(*os.Root, uint32) error
	detach     func(anchorFD int, volumeRootDevice uint64) error
	detachRoot func(*os.Root) error
}

func (a xfsProjectAttributeFuncs) DetachTombstoneRoot(root *os.Root) error {
	if a.detachRoot == nil {
		return errors.New("unexpected tombstone-root detach")
	}
	return a.detachRoot(root)
}

func (a xfsProjectAttributeFuncs) ReadProjectAttributes(root *os.Root) (linuxFSXAttr, error) {
	return a.read(root)
}

func (a xfsProjectAttributeFuncs) SetProjectID(root *os.Root, projectID uint32) error {
	return a.set(root, projectID)
}

func (a xfsProjectAttributeFuncs) DetachCondemnedAnchor(anchorFD int, volumeRootDevice uint64) error {
	if a.detach == nil {
		return errors.New("unexpected cut-anchor detach")
	}
	return a.detach(anchorFD, volumeRootDevice)
}

// fixedXFSProjectAttributeReader reads every directory as attr, except the
// roots of tombstones it has detached, which read as project 0 without
// inheritance from then on. It is a stand-in for a filesystem that has no
// project attributes, such as the one a unit test's temporary directory is on.
type fixedXFSProjectAttributeReader struct {
	attr      linuxFSXAttr
	err       error
	setErr    error
	detachErr error
	// detachRootErr, when set, refuses every tombstone-root detach.
	detachRootErr error
	// detached holds the directories whose root was detached. A zero value
	// keeps none: use newFixedXFSProjectAttributes for a manager that deletes.
	detached *detachedXFSRoots
}

// detachedXFSRoots remembers directories by identity, across the roots opened
// on them.
type detachedXFSRoots struct {
	mu    sync.Mutex
	roots []os.FileInfo
}

func (d *detachedXFSRoots) has(root *os.Root) bool {
	info, err := root.Stat(".")
	if err != nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, known := range d.roots {
		if os.SameFile(known, info) {
			return true
		}
	}
	return false
}

func newFixedXFSProjectAttributes(attr linuxFSXAttr) fixedXFSProjectAttributeReader {
	return fixedXFSProjectAttributeReader{attr: attr, detached: &detachedXFSRoots{}}
}

func (r fixedXFSProjectAttributeReader) ReadProjectAttributes(root *os.Root) (linuxFSXAttr, error) {
	if r.err == nil && r.detached != nil && r.detached.has(root) {
		return linuxFSXAttr{}, nil
	}
	return r.attr, r.err
}

func (r fixedXFSProjectAttributeReader) SetProjectID(*os.Root, uint32) error {
	return r.setErr
}

func (r fixedXFSProjectAttributeReader) DetachCondemnedAnchor(int, uint64) error {
	return r.detachErr
}

func (r fixedXFSProjectAttributeReader) DetachTombstoneRoot(root *os.Root) error {
	if r.detachRootErr != nil {
		return r.detachRootErr
	}
	if r.detached == nil {
		return errors.New("unexpected tombstone-root detach")
	}
	info, err := root.Stat(".")
	if err != nil {
		return err
	}
	r.detached.mu.Lock()
	defer r.detached.mu.Unlock()
	r.detached.roots = append(r.detached.roots, info)
	return nil
}

// The path-scoped wrappers below are test fixtures. Production code already
// holds an attested directory root and uses the root-scoped primitives, which
// keeps path re-resolution out of the mutation boundary.
func (x *xfsVolumeManager) assignProjectID(volumeID string) (uint32, error) {
	projectID, _, err := x.reserveProjectIDWith(context.Background(), volumeID, noQuotaRecord)
	return projectID, err
}

func writeProjectIDFile(dirPath string, id uint32) error {
	root, err := os.OpenRoot(dirPath)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return writeProjectIDFileInVolumeRoot(root, id)
}

func readProjectIDFile(dirPath string) (uint32, error) {
	root, err := os.OpenRoot(dirPath)
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()
	return readProjectIDFileInVolumeRoot(root)
}

func writeProjectIDFileAtRoot(root *os.Root, volumeID managedVolumeName, id uint32) error {
	volumeRoot, err := openAttestedManagedVolumeRoot(root, volumeID)
	if err != nil {
		return err
	}
	defer func() { _ = volumeRoot.Close() }()
	return writeProjectIDFileInVolumeRoot(volumeRoot, id)
}
