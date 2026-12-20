package docker

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Import directories can already contain tenant data when the host
// restarts. They must never be ordinary create stages, tombstones or
// managed volumes. This name only excludes reuse. It grants no access.
const xfsImportPrefix = ".fred-xfs-import-"

type xfsImportName struct {
	importEntry storagePathComponent
	importID    uint32
	attemptHash [sha256.Size]byte
}

// Keep the namespace grammar in one place. A locally allocated ID
// must pass the same checks and path rules as an entry found on restart.
func newXFSImportName(id uint32, sum [sha256.Size]byte) (xfsImportName, error) {
	return parseXFSImportName(xfsImportPrefix + strconv.FormatUint(uint64(id), 10) + "-" + hex.EncodeToString(sum[:]))
}

func parseXFSImportName(value string) (xfsImportName, error) {
	var none xfsImportName
	entry, err := parseStoragePathComponent(value)
	if err != nil || !strings.HasPrefix(value, xfsImportPrefix) {
		return none, errors.New("invalid xfs import component")
	}
	idText, hash, ok := strings.Cut(strings.TrimPrefix(value, xfsImportPrefix), "-")
	id, err := strconv.ParseUint(idText, 10, 32)
	if !ok || err != nil || id == 0 || strconv.FormatUint(id, 10) != idText || len(hash) != 2*sha256.Size {
		return none, errors.New("invalid xfs import allocation")
	}
	var sum [sha256.Size]byte
	if _, err := hex.Decode(sum[:], []byte(hash)); err != nil || sum == ([sha256.Size]byte{}) || hex.EncodeToString(sum[:]) != hash {
		return none, errors.New("invalid xfs import commitment")
	}
	return xfsImportName{importEntry: entry, importID: uint32(id), attemptHash: sum}, nil
}

func (n xfsImportName) value() string { return string(n.importEntry) }

// The reverse index has a stable key before allocation. It cannot be
// parsed as a directory name or as a managed volume.
func importAllocation(sum [sha256.Size]byte) string {
	return xfsImportPrefix + hex.EncodeToString(sum[:])
}

// scanXFSImports reserves parent-level names without reading anything
// under a possibly live receiver. A crash before the marker, a torn
// marker and a partial payload all retain their allocation. A strictly
// parsed name is never enough to re-enter, publish or remove the tree.
func scanXFSImports(root *os.Root, entries []os.DirEntry, active map[uint32]string, reverse map[string]uint32) (map[[sha256.Size]byte]xfsImportName, uint64, error) {
	found := make(map[[sha256.Size]byte]xfsImportName)
	parent, err := root.Open(".")
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = parent.Close() }()
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), xfsImportPrefix) {
			continue
		}
		n, err := parseXFSImportName(entry.Name())
		if err != nil {
			return nil, 0, fmt.Errorf("malformed entry in reserved xfs import namespace: %w", err)
		}
		// Reject overmounts, links and non-directories without following an
		// entry or requiring read permission on a tenant-controlled inode.
		fd, err := unix.Openat2(int(parent.Fd()), n.value(), &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
		})
		if err != nil {
			return nil, 0, fmt.Errorf("inspect xfs import directory %q: %w", n.value(), err)
		}
		_ = unix.Close(fd)
		if _, exists := active[n.importID]; exists {
			return nil, 0, fmt.Errorf("duplicate project ID %d in xfs import", n.importID)
		}
		key := importAllocation(n.attemptHash)
		if _, exists := reverse[key]; exists {
			return nil, 0, errors.New("multiple xfs import allocations for one transfer")
		}
		active[n.importID], reverse[key] = key, n.importID
		found[n.attemptHash] = n
	}
	// A missing mount observation disables recovery only. Always
	// reserve the namespace, even on a kernel without STATX_MNT_ID.
	return found, pinnedMountID(parent), nil
}
