package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/binary"
	"math"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestOnlyBoundedReleaseInputs(t *testing.T) {
	for _, size := range []int64{-1, 0, 1, maxRuntimeBytes, maxRuntimeBytes + 1} {
		st := unix.Stat_t{Mode: unix.S_IFREG | 0555, Nlink: 1, Size: size}
		require.Equal(t, size > 0 && size <= maxRuntimeBytes, loaderEntry(st))
	}
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer dir.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var release loaderRelease
	pin, err := release.pinLoader(t.Context(), dir)
	require.ErrorIs(t, err, errIsolation)
	require.Zero(t, pin)
	release.loaderSHA256[0] = 1
	type nilContext struct{ context.Context }
	for _, bad := range []context.Context{nil, (*nilContext)(nil), ctx, t.Context()} {
		pin, err = release.pinLoader(bad, dir)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, pin)
		pin.closeLoader()
	}
	pin, err = release.pinLoader(t.Context(), nil)
	require.ErrorIs(t, err, errIsolation)
	require.Zero(t, pin)
}

// A tiny header with two program entries is sufficient. No fixture
// bytes are executed. Recompute the release digest for every case so
// the ELF checks cannot be masked by an unrelated digest rejection.
func TestLoaderELFProgramBounds(t *testing.T) {
	const base = 0x400000
	const size = 64 + 2*56
	header := elf.Header64{
		Ident: [elf.EI_NIDENT]byte{0x7f, 'E', 'L', 'F', byte(elf.ELFCLASS64), byte(elf.ELFDATA2LSB), byte(elf.EV_CURRENT)},
		Type:  uint16(elf.ET_EXEC), Machine: uint16(elf.EM_X86_64), Version: uint32(elf.EV_CURRENT),
		Entry: base + size - 1, Ehsize: 64, Phoff: 64, Phentsize: 56, Phnum: 2,
	}
	load := elf.Prog64{Type: uint32(elf.PT_LOAD), Flags: uint32(elf.PF_R | elf.PF_X), Vaddr: base, Filesz: size, Memsz: size}
	for _, name := range []string{"final byte", "no execute", "below segment", "zero fill", "outside file", "past memory", "extra segment", "wrapping file", "wrapping address", "unhashed table", "interpreter", "dynamic"} {
		t.Run(name, func(t *testing.T) {
			h, p := header, load
			var other elf.Prog64
			limit := size
			switch name {
			case "no execute":
				p.Flags = uint32(elf.PF_R)
			case "below segment":
				h.Entry = base - 1
			case "zero fill":
				p.Filesz--
			case "outside file":
				p.Off++
			case "past memory":
				p.Memsz--
			case "extra segment":
				other = elf.Prog64{Type: uint32(elf.PT_LOAD), Off: size + 1}
			case "wrapping file":
				other = elf.Prog64{Type: uint32(elf.PT_LOAD), Off: 1, Filesz: math.MaxUint64, Memsz: math.MaxUint64}
			case "wrapping address":
				other = elf.Prog64{Type: uint32(elf.PT_LOAD), Vaddr: math.MaxUint64, Filesz: 2, Memsz: 2}
			case "unhashed table":
				// The segment and entry are in range but the program headers
				// themselves are beyond the bytes covered by the digest.
				limit = int(h.Phoff)
				p.Filesz, p.Memsz = h.Phoff, h.Phoff
				h.Entry = base + h.Phoff - 1
			case "interpreter":
				other.Type = uint32(elf.PT_INTERP)
			case "dynamic":
				other.Type = uint32(elf.PT_DYNAMIC)
			}
			var body bytes.Buffer
			for _, part := range []any{h, p, other} {
				require.NoError(t, binary.Write(&body, binary.LittleEndian, part))
			}
			require.Equal(t, size, body.Len())
			release := loaderRelease{loaderSHA256: sha256.Sum256(body.Bytes()[:limit])}
			file, err := os.CreateTemp(t.TempDir(), "headers")
			require.NoError(t, err)
			defer file.Close()
			_, err = file.Write(body.Bytes())
			require.NoError(t, err)
			require.Equal(t, name == "final byte", release.matchesLoader(file, int64(limit)))
		})
	}
}
