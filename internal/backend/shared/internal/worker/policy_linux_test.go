package worker

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
)

func testPolicy() Policy {
	return Policy{Group: "fred.slice/migration", Device: Device{Major: 8, Minor: 16},
		MilliCPU: 250, MemoryBytes: 128 << 20, Tasks: 12,
		ReadBytesPerSecond: 500, WriteBytesPerSecond: 400, ReadIOPS: 300, WriteIOPS: 200}
}

func TestWorkerPoliciesRequireEveryBound(t *testing.T) {
	base := testPolicy()
	require.True(t, base.valid())
	for _, group := range []string{"", ".", "..", "/sys/fs/cgroup/x", "a/../x", "x/.", "fred\x00", "/", "fred//x", strings.Repeat("a", 4096)} {
		bad := base
		bad.Group = group
		require.False(t, bad.valid())
	}
	for _, mutate := range []func(*Policy){
		func(p *Policy) { p.Device.Major = 0 },
		func(p *Policy) { p.MilliCPU = 0 },
		func(p *Policy) { p.MemoryBytes = 0 },
		func(p *Policy) { p.Tasks = 0 },
		func(p *Policy) { p.ReadBytesPerSecond = 0 },
		func(p *Policy) { p.WriteBytesPerSecond = 0 },
		func(p *Policy) { p.ReadIOPS = 0 },
		func(p *Policy) { p.WriteIOPS = 0 },
		func(p *Policy) { p.MilliCPU = math.MaxUint64 },
	} {
		p := base
		mutate(&p)
		require.False(t, p.valid())
	}
	for _, bad := range []string{"", "max", "-1", "0", "01", " 1", "1.2", "1\n", "+1", "18446744073709551616"} {
		require.False(t, bounded(bad, math.MaxUint64))
	}
	require.True(t, base.cpuBounded("25000 100000"))
	require.True(t, base.cpuBounded("1000 20000"))
	require.True(t, base.cpuBounded("4611686018427387903 18446744073709551615"))
	for _, bad := range []string{"25001 100000", "1 0", "0 1", "max 100000", "25000", "2 1 0", "4611686018427387904 18446744073709551615"} {
		require.False(t, base.cpuBounded(bad), bad)
	}
}

const ioExample = "8:16 rbps=500 wbps=400 riops=300 wiops=200"

func TestWorkerIORequiresOneCompleteRecordForTheDevice(t *testing.T) {
	p := testPolicy()
	require.True(t, p.ioBounded(ioExample))
	require.True(t, p.ioBounded("8:10 rbps=max wbps=max riops=max wiops=max\n8:16 wiops=1 riops=2 rbps=3 wbps=4"))
	for _, bad := range []string{
		"", ioExample + "\n" + ioExample, strings.Replace(ioExample, "8:16", "8:17", 1),
		strings.Replace(ioExample, "500", "501", 1), strings.Replace(ioExample, "400", "401", 1),
		strings.Replace(ioExample, "300", "301", 1), strings.Replace(ioExample, "200", "201", 1),
		strings.Replace(ioExample, " wiops=200", "", 1), strings.Replace(ioExample, "500", "max", 1),
		ioExample + " wiops=200", ioExample + " extra=0", ioExample + " missing", ioExample + "\ninvalid",
	} {
		require.False(t, p.ioBounded(bad), bad)
	}
}

func TestWorkerDomainEvents(t *testing.T) {
	require.NoError(t, emptyDomain("populated 0\nfrozen 0"))
	require.NoError(t, emptyDomain("frozen 0\npopulated 0"))
	require.ErrorIs(t, emptyDomain("populated 1\nfrozen 0"), ErrOccupied)
	for _, bad := range []string{"", "populated 0", "frozen 0", "populated 0\nfrozen 1", "populated 1\npopulated 0\nfrozen 0", "populated 0\nfrozen 0\nfrozen 0", "populated 0\nfrozen 0\nunknown 0"} {
		require.ErrorIs(t, emptyDomain(bad), ErrDomain)
	}
	require.Empty(t, readReport(strings.NewReader("aaaa\n"), 4))
	require.Empty(t, readReport(strings.NewReader("ok"), 4))
	require.Equal(t, "ok", readReport(strings.NewReader("ok\n"), 3))
}

func TestWorkerFakeControlsCannotMintEvidence(t *testing.T) {
	p := testPolicy()
	peer := migration.Peer{Backend: "docker-a", StorageID: uuid.NewString()}
	dir := t.TempDir()
	controls := map[string]string{
		"cgroup.type": "domain", "cpu.max": "25000 100000", "cpu.max.burst": "0",
		"memory.max": strconv.FormatUint(p.MemoryBytes, 10), "memory.swap.max": "0", "pids.max": "12",
		"io.max": ioExample, "cgroup.events": "populated 0\nfrozen 0",
	}
	write := func(key, value string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(dir, key), []byte(value+"\n"), 0600))
	}
	for key, value := range controls {
		write(key, value)
	}
	f, err := os.Open(dir)
	require.NoError(t, err)
	defer f.Close()
	require.True(t, p.verifyLimits(f))
	for key, value := range controls {
		if key == "cgroup.events" {
			continue
		}
		write(key, "max")
		require.False(t, p.verifyLimits(f), key)
		write(key, value)
	}
	require.NoError(t, os.Symlink("memory.max", filepath.Join(dir, "fake")))
	require.Empty(t, readControl(f, "fake"))
	require.Empty(t, readControl(f, "../fake"))
	_, err = identify(f, peer)
	require.ErrorIs(t, err, ErrDomain)
	i := Idle{idleLease: &lease{owner: &assignment{local: peer, policy: p}, ctx: t.Context(), directory: f}}
	stamp, err := i.Check(peer, p.Device)
	require.ErrorIs(t, err, ErrDomain)
	require.Empty(t, stamp)
	i.idleLease.release()
	_, err = i.Check(peer, p.Device)
	require.ErrorIs(t, err, ErrDomain)
}

func TestWorkerZeroCanceledForeignOrMissingDomainDoesNothing(t *testing.T) {
	p := testPolicy()
	p.Group = "absent-" + uuid.NewString()
	peer := migration.Peer{Backend: "docker-a", StorageID: uuid.NewString()}
	_, err := (Idle{}).Check(peer, p.Device)
	require.ErrorIs(t, err, ErrDomain)
	for _, local := range []migration.Peer{{}, peer} {
		host, err := Open(local, p)
		require.ErrorIs(t, err, ErrDomain)
		require.Zero(t, host)
	}
	denied := func(Idle) error { t.Fatal("entered a worker domain without evidence"); return nil }
	host := Domain{assigned: &assignment{local: peer, policy: p}}
	require.ErrorIs(t, (Domain{}).WithIdle(t.Context(), peer, p.Device, denied), ErrDomain)
	require.ErrorIs(t, host.WithIdle(t.Context(), migration.Peer{}, p.Device, denied), ErrDomain)
	require.ErrorIs(t, host.WithIdle(t.Context(), peer, Device{}, denied), ErrDomain)
	require.ErrorIs(t, host.WithIdle(t.Context(), peer, p.Device, nil), ErrDomain)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, host.WithIdle(ctx, peer, p.Device, denied), context.Canceled)
	require.ErrorIs(t, host.WithIdle(t.Context(), peer, p.Device, denied), ErrDomain)
}

func TestWorkerGuardTracksLastReference(t *testing.T) {
	dir := t.TempDir()
	first, err := os.Open(dir)
	require.NoError(t, err)
	defer first.Close()
	other, err := os.Open(dir)
	require.NoError(t, err)
	defer other.Close()
	require.NoError(t, lockGroup(first))
	duplicate, err := unix.FcntlInt(first.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	require.NoError(t, err)
	child := os.NewFile(uintptr(duplicate), "simulated inherited directory")
	defer child.Close()
	saved := Idle{idleLease: &lease{directory: first}}
	saved.idleLease.release()
	require.ErrorIs(t, lockGroup(other), ErrOccupied)
	require.NoError(t, child.Close())
	require.NoError(t, lockGroup(other))
	_, err = saved.Check(migration.Peer{}, Device{})
	require.ErrorIs(t, err, ErrDomain)
}
