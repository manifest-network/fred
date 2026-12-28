package worker

import (
	"context"
	"crypto/sha256"
	"debug/elf"
	"errors"
	"io"
	"math"
	"os"
	"runtime"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/util"
)

// Only local release configuration can provide the expected loader
// digest. It is distinct from the kernel- and role-specific image.
type loaderRelease struct{ loaderSHA256 [sha256.Size]byte }

// Only the read-only sealed copy can occupy the launcher's executable
// slot. Neither the provisioning directory nor its input file escape.
type pinnedLoader struct{ executableFile *os.File }

func (p pinnedLoader) closeLoader() {
	if p.executableFile != nil {
		_ = p.executableFile.Close()
	}
}

func (r loaderRelease) pinLoader(ctx context.Context, install *os.File) (pinnedLoader, error) {
	var none pinnedLoader
	if util.IsNilInterface(ctx) || ctx.Err() != nil || runtime.GOARCH != "amd64" || install == nil || r.loaderSHA256 == [sha256.Size]byte{} {
		return none, errIsolation
	}
	dir, err := duplicateMount(install)
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(dir) }()
	var root unix.Stat_t
	if unix.Fstat(dir, &root) != nil || !trustedReleaseRoot(root) {
		return none, errIsolation
	}
	entry, err := listedIdentity(dir, "loader")
	if err != nil || !loaderEntry(entry) {
		return none, errIsolation
	}
	proc, err := openProcDescriptors()
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(proc) }()
	reader := treeReader{rootFD: dir, procFD: proc}
	pin, err := reader.pinMember("loader", entry)
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = unix.Close(pin) }()
	fd, err := reader.openPinned(pin, entry)
	if err != nil {
		return none, errIsolation
	}
	source := os.NewFile(uintptr(fd), "loader input")
	defer func() { _ = source.Close() }()
	return r.copyLoader(ctx, reader, source, entry)
}

func loaderEntry(st unix.Stat_t) bool {
	return st.Uid == 0 && st.Mode&unix.S_IFMT == unix.S_IFREG && st.Mode&06022 == 0 && st.Nlink == 1 &&
		st.Size > 0 && st.Size <= maxRuntimeBytes
}

// Request an executable memfd explicitly. Linux 5.15 predates MFD_EXEC
// and rejects the flag with EINVAL. Never retry a policy denial.
func loaderMemory() (*os.File, int, error) {
	const flags = unix.MFD_CLOEXEC | unix.MFD_ALLOW_SEALING
	fd, err := unix.MemfdCreate("fred-loader", flags|unix.MFD_EXEC)
	last := unix.F_SEAL_SEAL | unix.F_SEAL_EXEC
	if errors.Is(err, unix.EINVAL) {
		fd, err = unix.MemfdCreate("fred-loader", flags)
		last = unix.F_SEAL_SEAL
	}
	if err != nil {
		return nil, 0, errIsolation
	}
	if unix.Fchmod(fd, 0600) != nil {
		_ = unix.Close(fd)
		return nil, 0, errIsolation
	}
	return os.NewFile(uintptr(fd), "private loader"), last, nil
}

const loaderByteSeals = unix.F_SEAL_WRITE | unix.F_SEAL_GROW | unix.F_SEAL_SHRINK

func (r loaderRelease) copyLoader(ctx context.Context, reader treeReader, src *os.File, entry unix.Stat_t) (pinnedLoader, error) {
	var none pinnedLoader
	dst, last, err := loaderMemory()
	if err != nil {
		return none, errIsolation
	}
	defer func() { _ = dst.Close() }()
	n, err := io.CopyN(dst, src, entry.Size)
	var after unix.Stat_t
	if err != nil || n != entry.Size || unix.Fstat(int(src.Fd()), &after) != nil || !sameObservation(entry, after) || ctx.Err() != nil {
		return none, errIsolation
	}
	if _, err := unix.FcntlInt(dst.Fd(), unix.F_ADD_SEALS, loaderByteSeals); err != nil || !r.matchesLoader(dst, entry.Size) {
		return none, errIsolation
	}
	if unix.Fchmod(int(dst.Fd()), 0555) != nil {
		return none, errIsolation
	}
	if _, err := unix.FcntlInt(dst.Fd(), unix.F_ADD_SEALS, last); err != nil {
		return none, errIsolation
	}
	var st unix.Stat_t
	if unix.Fstat(int(dst.Fd()), &st) != nil || st.Mode != unix.S_IFREG|0555 || st.Size != entry.Size || st.Nlink != 0 {
		return none, errIsolation
	}
	fd, err := reader.openPinned(int(dst.Fd()), st)
	if err != nil {
		return none, errIsolation
	}
	file := os.NewFile(uintptr(fd), "sealed loader")
	seals, err := unix.FcntlInt(file.Fd(), unix.F_GET_SEALS, 0)
	required := loaderByteSeals | last
	if err != nil || seals&required != required || ctx.Err() != nil {
		_ = file.Close()
		return none, errIsolation
	}
	return pinnedLoader{executableFile: file}, nil
}

// Verify the sealed bytes before asking an ELF parser about them. A
// dynamically linked loader would execute host code outside this pin.
func (r loaderRelease) matchesLoader(file *os.File, size int64) bool {
	if size <= 0 || size > maxRuntimeBytes {
		return false
	}
	limit := uint64(size)
	h := sha256.New()
	bounded := io.NewSectionReader(file, 0, size)
	n, err := io.Copy(h, bounded)
	if err != nil || n != size || [sha256.Size]byte(h.Sum(nil)) != r.loaderSHA256 {
		return false
	}
	image, err := elf.NewFile(bounded)
	if err != nil {
		return false
	}
	defer func() { _ = image.Close() }()
	if image.Class != elf.ELFCLASS64 || image.Data != elf.ELFDATA2LSB || image.Machine != elf.EM_X86_64 ||
		image.Type != elf.ET_EXEC || image.Entry == 0 {
		return false
	}
	executable := false
	for _, p := range image.Progs {
		switch p.Type {
		case elf.PT_INTERP, elf.PT_DYNAMIC:
			return false
		case elf.PT_LOAD:
			// Bound both intervals before testing the entry. Subtract
			// first so the end of either interval cannot wrap.
			if p.Filesz > p.Memsz || p.Off > limit || p.Filesz > limit-p.Off || p.Memsz > math.MaxUint64-p.Vaddr {
				return false
			}
			if p.Flags&elf.PF_X != 0 && image.Entry >= p.Vaddr && image.Entry-p.Vaddr < p.Filesz {
				executable = true
			}
		}
	}
	return executable
}
