package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func openFixture(t *testing.T, size int64) *os.File {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "data"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	require.NoError(t, f.Truncate(size))
	return f
}

func fileStat(t *testing.T, f *os.File) unix.Stat_t {
	t.Helper()
	var st unix.Stat_t
	require.NoError(t, unix.Fstat(int(f.Fd()), &st))
	return st
}

// Independent reference encoder reads the whole file, including zeros.
// The length and offsets are always 64-bit network-order integers.
func simpleDigest(t *testing.T, f *os.File) [32]byte {
	t.Helper()
	body, err := os.ReadFile(f.Name())
	require.NoError(t, err)
	h := sha256.New()
	h.Write([]byte("fred/content/v1\x00"))
	require.NoError(t, binary.Write(h, binary.BigEndian, int64(len(body))))
	for offset := 0; offset < len(body); offset += 4096 {
		piece := body[offset:min(offset+4096, len(body))]
		if bytes.Equal(piece, make([]byte, len(piece))) {
			continue
		}
		require.NoError(t, binary.Write(h, binary.BigEndian, int64(offset)))
		h.Write(piece)
	}
	return [32]byte(h.Sum(nil))
}

func observeFile(t *testing.T, f *os.File) fileContents {
	t.Helper()
	require.NoError(t, f.Sync())
	got, err := newContentReader().readRegular(t.Context(), int(f.Fd()), fileStat(t, f))
	require.NoError(t, err)
	require.Equal(t, simpleDigest(t, f), got.logicalSHA256)
	return got
}

func TestRegularLogicalContent(t *testing.T) {
	var previous [32]byte
	for _, size := range []int64{0, 1, 4095, 4096, 4097, 128 << 10, 128<<10 + 3, 8<<20 + 41} {
		f := openFixture(t, size)
		empty := observeFile(t, f)
		require.NotEqual(t, previous, empty.logicalSHA256)
		previous = empty.logicalSHA256
		if size == 0 {
			continue
		}
		for _, offset := range []int64{0, 4095, 4096, 4097, 128<<10 - 1, 128 << 10, 2 << 20, size - 1} {
			if offset >= size {
				continue
			}
			_, err := f.WriteAt([]byte{0xdf}, offset)
			require.NoError(t, err)
		}
		before := observeFile(t, f)
		require.NotEqual(t, empty.logicalSHA256, before.logicalSHA256)
		_, err := f.WriteAt([]byte{0xfe}, size-1)
		require.NoError(t, err)
		require.NotEqual(t, before.logicalSHA256, observeFile(t, f).logicalSHA256)
	}
}

func TestRegularSparseAndDense(t *testing.T) {
	// Use a linked inode. Even a readable anonymous descriptor cannot
	// represent a name in the stopped volume.
	const length = 2 << 20
	f := openFixture(t, length)
	fd := int(f.Fd())
	read := func() fileContents {
		require.NoError(t, f.Sync())
		t.Helper()
		var st unix.Stat_t
		require.NoError(t, unix.Fstat(fd, &st))
		got, err := newContentReader().readRegular(t.Context(), fd, st)
		require.NoError(t, err)
		return got
	}
	sparse := read()
	require.Equal(t, []hole{{0, length}}, sparse.holes)
	limited := newContentReader()
	limited.holesLeft = 0
	refused, err := limited.readRegular(t.Context(), fd, fileStat(t, f))
	require.ErrorIs(t, err, errContent)
	require.Zero(t, refused)
	limited.holesLeft = 1
	_, err = limited.readRegular(t.Context(), fd, fileStat(t, f))
	require.NoError(t, err)
	require.Zero(t, limited.holesLeft)
	n, err := unix.Pwrite(fd, make([]byte, length), 0)
	require.NoError(t, err)
	require.Equal(t, length, n)
	dense := read()
	require.Empty(t, dense.holes)
	require.Equal(t, sparse.logicalSHA256, dense.logicalSHA256)
	require.False(t, preservesHoles(sparse.holes, dense.holes))
	require.True(t, preservesHoles(dense.holes, sparse.holes))
	require.True(t, preservesHoles(sparse.holes, sparse.holes))
	require.NoError(t, os.Remove(f.Name()))
	refused, err = newContentReader().readRegular(t.Context(), fd, fileStat(t, f))
	require.ErrorIs(t, err, errContent)
	require.Zero(t, refused)
}

func TestPreserveAllReportedHoles(t *testing.T) {
	source := []hole{{3, 8}, {10, 12}, {15, 27}}
	for _, got := range [][]hole{source, {{2, 27}}, {{0, 1}, {3, 13}, {15, 32}}} {
		require.True(t, preservesHoles(source, got))
	}
	for _, got := range [][]hole{nil, {{3, 7}, {10, 27}}, {{4, 27}}, {{3, 11}, {15, 27}}, {{0, 12}, {16, 27}}, {{0, 26}}} {
		require.False(t, preservesHoles(source, got))
	}
}

func TestRegularObservationRefusals(t *testing.T) {
	f := openFixture(t, 4096)
	fd := int(f.Fd())
	st := fileStat(t, f)
	foreign := openFixture(t, st.Size)
	directory, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer directory.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = f.Seek(42, 0)
	require.NoError(t, err)
	for _, tc := range []struct {
		r    *contentReader
		ctx  context.Context
		stat unix.Stat_t
		want error
	}{
		{nil, t.Context(), st, errContent},
		{&contentReader{}, t.Context(), st, errContent},
		{newContentReader(), nil, st, errContent},
		{newContentReader(), ctx, st, context.Canceled},
		{newContentReader(), t.Context(), fileStat(t, foreign), errContent},
		{newContentReader(), t.Context(), fileStat(t, directory), errContent},
		{newContentReader(), t.Context(), unix.Stat_t{}, errContent},
	} {
		got, err := tc.r.readRegular(tc.ctx, fd, tc.stat)
		require.ErrorIs(t, err, tc.want)
		require.Zero(t, got)
	}
	remaining := newContentReader()
	remaining.logicalLeft = st.Size - 1
	got, err := remaining.readRegular(t.Context(), fd, st)
	require.ErrorIs(t, err, errContent)
	require.Zero(t, got)
	require.Equal(t, st.Size-1, remaining.logicalLeft)
	position, err := f.Seek(0, 1)
	require.NoError(t, err)
	require.Equal(t, int64(42), position, "refusals must precede reading the file map")
	remaining.logicalLeft = st.Size
	_, err = remaining.readRegular(t.Context(), fd, st)
	require.NoError(t, err)
	got, err = remaining.readRegular(t.Context(), fd, st)
	require.ErrorIs(t, err, errContent)
	require.Zero(t, got)
	require.Zero(t, remaining.logicalLeft)

	// A previously observed inode changed without changing its size.
	require.NoError(t, f.Chmod(0700))
	require.NotEqual(t, st.Mode, fileStat(t, f).Mode)
	got, err = newContentReader().readRegular(t.Context(), fd, st)
	require.ErrorIs(t, err, errContent)
	require.Zero(t, got)
}

func TestRegularUnalignedHolesAndShortRead(t *testing.T) {
	const size = 27*contentBlock + 17
	f := openFixture(t, size)
	holes := []hole{{17, 3*contentBlock + 19}, {4*contentBlock - 7, 25*contentBlock + 5}}
	for _, gap := range holes {
		for _, at := range []int64{gap.start - 1, gap.end} {
			_, err := f.WriteAt([]byte{0x5f}, at)
			require.NoError(t, err)
		}
	}
	fd := int(f.Fd())
	r := newContentReader()
	h := sha256.New()
	h.Write([]byte("fred/content/v1\x00"))
	writeNumber(h, size)
	require.NoError(t, r.hashData(t.Context(), fd, size, holes, h))
	require.Equal(t, simpleDigest(t, f), [32]byte(h.Sum(nil)))

	// The first hole ends just inside a data block. The next one
	// starts before that block ends and runs to an aligned EOF.
	// Give the primitive only the four blocks that need reading.
	// A batch accidentally extending into the second gap hits EOF.
	require.NoError(t, f.Truncate(4*contentBlock))
	const logicalEnd = 24 * contentBlock
	holes[1].end = logicalEnd
	require.NoError(t, r.hashData(t.Context(), fd, logicalEnd, holes, sha256.New()))

	// Pread fills a partial batch and hits EOF on the retry. Even the
	// prefix must stay out of this hash.
	h.Reset()
	require.ErrorIs(t, r.hashData(t.Context(), fd, size+1, nil, h), errContent)
	require.Equal(t, sha256.Sum256(nil), [32]byte(h.Sum(nil)))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, readContentAt(ctx, fd, r.buf, 0), context.Canceled)
}
