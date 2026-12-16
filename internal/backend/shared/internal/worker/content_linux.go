package worker

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"

	"golang.org/x/sys/unix"
)

// The budget belongs to one walk, shared across all distinct files. These
// are format and resource limits. Smaller site or quota limits apply too.
const (
	maxLogicalBytes int64 = 1 << 40
	maxHoles              = 1 << 16
	contentBlock          = 4096
)

var errContent = errors.New("cannot verify migration file contents")

type contentReader struct {
	logicalLeft int64
	holesLeft   int
	buf         []byte
}

func newContentReader() *contentReader {
	return &contentReader{logicalLeft: maxLogicalBytes, holesLeft: maxHoles, buf: make([]byte, 128<<10)}
}

// A range is half open. A logical digest can match even when a receiver
// has filled a hole with allocated zeros. Compare those facts separately.
type hole struct{ start, end int64 }
type fileContents struct {
	logicalSHA256 [sha256.Size]byte
	holes         []hole
}

// One definition of a stable observation for local walks and the
// private parent-to-loader exchange. Reads may advance atime.
type inodeSnapshot struct {
	Device, Inode, Links uint64
	Mode, UID, GID       uint32
	Size                 int64
	Modified, Changed    unix.Timespec
}

func snapshotInode(st unix.Stat_t) inodeSnapshot {
	return inodeSnapshot{Device: st.Dev, Inode: st.Ino, Links: uint64(st.Nlink), //nolint:unconvert // Stat_t.Nlink is uint32 on Linux arm64.
		Mode: st.Mode, UID: st.Uid, GID: st.Gid, Size: st.Size, Modified: st.Mtim, Changed: st.Ctim}
}

func sameObservation(a, b unix.Stat_t) bool {
	return a.Ino != 0 && snapshotInode(a) == snapshotInode(b)
}

// readRegular consumes an already open, private descriptor. Seeking
// changes its offset. The caller must first establish quiescence and
// confine the lookup. A stat comparison cannot establish either fact.
func (r *contentReader) readRegular(ctx context.Context, fd int, want unix.Stat_t) (fileContents, error) {
	var none fileContents
	if r == nil || len(r.buf) != 128<<10 || ctx == nil || want.Mode&unix.S_IFMT != unix.S_IFREG || want.Nlink == 0 ||
		want.Size < 0 || want.Size > r.logicalLeft || r.logicalLeft > maxLogicalBytes ||
		r.holesLeft < 0 || r.holesLeft > maxHoles {
		return none, errContent
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || !sameObservation(want, st) {
		return none, errContent
	}
	r.logicalLeft -= st.Size
	holes, err := r.readHoles(ctx, fd, st.Size)
	if err != nil {
		return none, err
	}
	h := sha256.New()
	_, _ = h.Write([]byte("fred/content/v1\x00"))
	writeNumber(h, uint64(st.Size))
	if err := r.hashData(ctx, fd, st.Size, holes, h); err != nil {
		return none, err
	}
	if unix.Fstat(fd, &st) != nil || !sameObservation(want, st) {
		return none, errContent
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	return fileContents{logicalSHA256: [sha256.Size]byte(h.Sum(nil)), holes: holes}, nil
}

func writeNumber(h hash.Hash, n uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], n)
	_, _ = h.Write(b[:])
}

// Record every hole reported by the filesystem. Never infer physical
// allocation or quota usage from this map. XFS project accounting is a
// separate, mandatory measurement.
func (r *contentReader) readHoles(ctx context.Context, fd int, size int64) ([]hole, error) {
	var holes []hole
	for pos := int64(0); pos < size; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		data, err := unix.Seek(fd, pos, unix.SEEK_DATA)
		if errors.Is(err, unix.ENXIO) {
			data = size
		} else if err != nil || data < pos || data >= size {
			return nil, errContent
		}
		if data > pos {
			if r.holesLeft == 0 {
				return nil, errContent
			}
			r.holesLeft--
			holes = append(holes, hole{start: pos, end: data})
		}
		if data == size {
			break
		}
		next, err := unix.Seek(fd, data, unix.SEEK_HOLE)
		if err != nil || next <= data || next > size {
			return nil, errContent
		}
		pos = next
	}
	return holes, nil
}

// Canonical encoding after the length is an ascending sequence of
// (offset, nonzero block). Block size is fixed except at EOF. A zero
// block has the same encoding whether allocated or sparse. Skip only
// whole blocks covered by a reported hole, reading both boundary blocks.
func (r *contentReader) hashData(ctx context.Context, fd int, size int64, holes []hole, h hash.Hash) error {
	for pos := int64(0); pos < size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A trailing partial block must be read. Drop the old hole
		// before sizing that batch so a nearby second hole can still
		// stop the read at its first fully sparse block.
		for len(holes) != 0 && holes[0].end < pos+contentBlock {
			holes = holes[1:]
		}
		end := min(size, pos+int64(len(r.buf)))
		if len(holes) > 0 {
			first := (holes[0].start + contentBlock - 1) / contentBlock * contentBlock
			last := holes[0].end / contentBlock * contentBlock
			if first <= pos && pos < last {
				pos = last
				continue
			}
			if first > pos {
				end = min(end, first)
			}
		}
		buf := r.buf[:end-pos]
		if err := readContentAt(ctx, fd, buf, pos); err != nil {
			return err
		}
		for len(buf) > 0 {
			block := buf[:min(len(buf), contentBlock)]
			if !allZero(block) {
				writeNumber(h, uint64(pos))
				_, _ = h.Write(block)
			}
			pos += int64(len(block))
			buf = buf[len(block):]
		}
	}
	return nil
}

// Signals can interrupt a positional read even on a local filesystem.
// Never hash an unfilled suffix left over from the previous batch.
func readContentAt(ctx context.Context, fd int, dst []byte, off int64) error {
	for len(dst) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := unix.Pread(fd, dst, off)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil || n <= 0 {
			return errContent
		}
		dst = dst[n:]
		off += int64(n)
	}
	return nil
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// Both inputs must be local observations or validated, ordered maps.
// One larger hole can cover several gaps in the original.
func preservesHoles(original, received []hole) bool {
	for _, required := range original {
		for len(received) != 0 && received[0].end <= required.start {
			received = received[1:]
		}
		if len(received) == 0 || received[0].start > required.start || received[0].end < required.end {
			return false
		}
	}
	return true
}
