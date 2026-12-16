package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

var errMetadata = errors.New("cannot verify migration metadata")

// Bound both single-inode work and the cumulative metadata in one walk.
// Never rely on an untrusted size query to allocate the next buffer.
const (
	maxAttrBytes     = 64 << 10
	maxAttrNames     = 256
	maxTreeAttrBytes = 64 << 20
)

type attributeReader struct {
	names, value  []byte
	attrBytesLeft int
}

func newAttributeReader() *attributeReader {
	return &attributeReader{
		names: make([]byte, maxAttrBytes), value: make([]byte, maxAttrBytes), attrBytesLeft: maxTreeAttrBytes,
	}
}

// Include raw Linux names and values, with byte lengths. Converting
// arbitrary tenant bytes to JSON strings can merge invalid UTF-8 names.
func writeField(h hash.Hash, b []byte) {
	writeNumber(h, uint64(len(b)))
	_, _ = h.Write(b)
}

// Filesystem identities, ctime, access time, link counts and allocation
// do not belong in this cross-host digest. File size is bound by the
// content digest. Group inheritance is permitted on directories. Reject
// set-ID executables even when execution would be disabled on this mount.
func metadataHash(st unix.Stat_t) (hash.Hash, error) {
	kind := st.Mode & unix.S_IFMT
	if st.Ino == 0 || st.Nlink == 0 || st.Mtim.Nsec < 0 || st.Mtim.Nsec >= 1_000_000_000 ||
		(kind != unix.S_IFREG && kind != unix.S_IFDIR && kind != unix.S_IFLNK) ||
		st.Mode&unix.S_ISUID != 0 || (kind != unix.S_IFDIR && st.Mode&unix.S_ISGID != 0) {
		return nil, errMetadata
	}
	h := sha256.New()
	_, _ = h.Write([]byte("fred/metadata/v1\x00"))
	writeNumber(h, uint64(st.Mode))
	writeNumber(h, uint64(st.Uid))
	writeNumber(h, uint64(st.Gid))
	writeNumber(h, uint64(st.Mtim.Sec))
	writeNumber(h, uint64(st.Mtim.Nsec))
	return h, nil
}

func supportedAttribute(name string, dir bool) bool {
	switch name {
	case "system.posix_acl_access":
		return true
	case "system.posix_acl_default":
		return dir
	}
	return len(name) > len("user.") && strings.HasPrefix(name, "user.") &&
		!strings.HasPrefix(name, "user.rsync.") && !strings.HasPrefix(name, "user.overlay.")
}

const (
	xfsAccessACL  = "trusted.SGI_ACL_FILE"
	xfsDefaultACL = "trusted.SGI_ACL_DEFAULT"
)

// Preserve both names until the owner has checked the filesystem of the
// same open descriptor. Neither private name can stand in for a POSIX ACL.
func attributeNames(raw []byte, dir bool) ([]string, error) {
	var names []string
	for len(raw) > 0 {
		name, rest, ok := bytes.Cut(raw, []byte{0})
		if !ok || len(name) > 255 || len(names) >= maxAttrNames {
			return nil, errMetadata
		}
		if string(name) != xfsAccessACL && string(name) != xfsDefaultACL && !supportedAttribute(string(name), dir) {
			return nil, errMetadata
		}
		names = append(names, string(name))
		raw = rest
	}
	slices.Sort(names)
	for i := 1; i < len(names); i++ {
		if names[i] == names[i-1] {
			return nil, errMetadata
		}
	}
	if (slices.Contains(names, xfsAccessACL) && !slices.Contains(names, "system.posix_acl_access")) ||
		(slices.Contains(names, xfsDefaultACL) && !slices.Contains(names, "system.posix_acl_default")) {
		return nil, errMetadata
	}
	return names, nil
}

type inodeMetadata struct{ metadataSHA256 [sha256.Size]byte }

// The trusted inspector must have complete attribute visibility. In
// particular Linux can hide trusted.* from an unprivileged list call.
// A successful read by itself cannot prove a trustworthy execution
// environment or authorize a copy. Symlinks need a separate no-follow
// observation and are never opened as regular files.
func (r *attributeReader) readMetadata(ctx context.Context, fd int, want unix.Stat_t) (inodeMetadata, error) {
	var none inodeMetadata
	if ctx == nil || r == nil || len(r.names) != maxAttrBytes || len(r.value) != maxAttrBytes ||
		r.attrBytesLeft < 0 || r.attrBytesLeft > maxTreeAttrBytes || want.Mode&unix.S_IFMT == unix.S_IFLNK {
		return none, errMetadata
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	h, err := metadataHash(want)
	if err != nil {
		return none, err
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || !sameObservation(want, st) {
		return none, errMetadata
	}
	n, err := unix.Flistxattr(fd, r.names)
	if err != nil || n < 0 || n > len(r.names) || n > r.attrBytesLeft {
		return none, errMetadata
	}
	r.attrBytesLeft -= n
	names, err := attributeNames(r.names[:n], st.Mode&unix.S_IFMT == unix.S_IFDIR)
	if err != nil {
		return none, err
	}
	// A privileged XFS listing includes aliases for the same on-disk
	// ACLs. Never copy or hash a filesystem's private representation.
	// Both names have already counted against the byte and name limits.
	if slices.Contains(names, xfsAccessACL) || slices.Contains(names, xfsDefaultACL) {
		var fs unix.Statfs_t
		if unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.XFS_SUPER_MAGIC {
			return none, errMetadata
		}
		names = slices.DeleteFunc(names, func(name string) bool {
			return name == xfsAccessACL || name == xfsDefaultACL
		})
	}
	writeNumber(h, uint64(len(names)))
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return none, err
		}
		n, err := unix.Fgetxattr(fd, name, r.value)
		if err != nil || n < 0 || n > len(r.value) || n > r.attrBytesLeft {
			return none, errMetadata
		}
		r.attrBytesLeft -= n
		writeField(h, []byte(name))
		writeField(h, r.value[:n])
	}
	if unix.Fstat(fd, &st) != nil || !sameObservation(want, st) {
		return none, errMetadata
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	return inodeMetadata{metadataSHA256: [sha256.Size]byte(h.Sum(nil))}, nil
}
